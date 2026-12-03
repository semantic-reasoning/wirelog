/* Re-evaluating a static EDB predicate in later recursive rounds can
 * repeat a callback even when the resulting set is unchanged. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog-extension.h"
#include "../wirelog/wirelog.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); exit(1); \
                      } } while (0)

typedef struct {
    wl_session_t *session;
    unsigned calls, destroyed, events;
    bool fail, fail_base, strings;
    char seen[128];
} context_t;

static int
record_predicate(const wirelog_extension_value_t *args, uint32_t count,
    wirelog_extension_value_t *result, context_t *context, bool input)
{
    wl_col_session_t *session = (wl_col_session_t *)context->session;
    CHECK(count == 1 && args[0].type == (context->strings
        ? WIRELOG_EXTENSION_VALUE_STRING : WIRELOG_EXTENSION_VALUE_INT64)
        && session->callback_configured_workers == 1
        && session->callback_active_workers == 1
        && !session->callback_parallel_execution
        && session->callback_session_key == session);
    if (context->strings) {
        CHECK(args[0].as.string_value.length == 1);
        char value = *(const char *)args[0].as.string_value.data;
        CHECK(value >= '1' && value <= '4');
        CHECK(context->calls < sizeof(context->seen));
        context->seen[context->calls] = input ? (char)('A' + value -
            '1') : value;
    }
    context->calls++;
    if (input ? context->fail_base : context->fail) return -1;
    result->type = WIRELOG_EXTENSION_VALUE_BOOL;
    result->size = 1; result->as.bool_value = 1;
    return 0;
}

static int
predicate(const wirelog_extension_value_t *args, uint32_t count,
    wirelog_extension_value_t *result, void *opaque)
{
    return record_predicate(args, count, result, opaque, false);
}

static int
base_predicate(const wirelog_extension_value_t *args, uint32_t count,
    wirelog_extension_value_t *result, void *opaque)
{
    return record_predicate(args, count, result, opaque, true);
}

static void
destroy(void *opaque)
{
    ((context_t *)opaque)->destroyed++;
}

static void
event(const char *name, const int64_t *row, uint32_t width, int diff,
    void *opaque)
{
    CHECK(strcmp(name, "out") == 0 && width == 1 && row && diff == 1);
    ((context_t *)opaque)->events++;
}

static int
step(wl_session_t *session)
{
    for (unsigned i = 0; i < 100000; i++) {
        int rc = wl_session_step(session);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false); return EIO;
}

extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);
static unsigned visits;
static bool exhaust;

static void
stop_scan(wl_evaluation_control_t *control, unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    if (phase != 131 || ++visits != 4) return;
    CHECK(!bindings && wl_evaluation_control_active_attempt_id(control));
    if (exhaust) {
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    } else wl_evaluation_control_request_cancel(control);
}

static void
history(bool controlled, bool observed, unsigned delta_mode, bool failure,
    bool reversed, bool strings)
{
    const char *facts = ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(1).\ninput(2).\n";
    if (strings) facts = ".decl input(x:string)\n.decl out(x:string)\n"
            "input(\"1\").\ninput(\"2\").\n";
    const char *seed = "out(x):-input(x),@call(\"test.seed\",x).\n";
    const char *feedback = "out(x):-out(x).\n";
    char source[256];
    snprintf(source, sizeof(source), "%s%s%s", facts,
        reversed ? feedback : seed, reversed ? seed : feedback);
    context_t context = {.fail = failure, .strings = strings};
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    uint32_t type =
        strings ? WIRELOG_EXTENSION_VALUE_STRING :
        WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.seed", .arity = 1, .argument_types = &type,
        .result_type = WIRELOG_EXTENSION_VALUE_BOOL, .invoke = predicate,
        .destroy = destroy, .user_data = &context
    };
    CHECK(registry && !wirelog_extension_register(registry, &desc));
    wirelog_extension_snapshot_t *snapshot =
        wirelog_extension_snapshot_acquire(registry);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && snapshot && !wl_plan_from_program_with_snapshot(program,
        snapshot, &plan));
    wl_session_options_t options; wl_session_options_init(&options);
    wl_evaluation_control_t *control = NULL;
    if (controlled) CHECK(!wl_evaluation_control_create(0, &control));
    options.evaluation_control = control;
    CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
        plan, 1, snapshot, &options, &context.session));
    CHECK(!wl_session_load_facts(context.session, program));
    CHECK(!wirelog_extension_unregister(registry, "test.seed"));
    wirelog_extension_snapshot_release(snapshot);
    wl_col_session_t *col = (wl_col_session_t *)context.session;
    int64_t first = strings ? wl_intern_get(plan->intern, "1") : 1;
    int64_t second = strings ? wl_intern_get(plan->intern, "2") : 2;
    CHECK(first >= 0 && second > first);
    if (delta_mode) {
        col_rel_t *full = session_find_rel(col, "input");
        col_rel_t *delta = col_rel_new_like("$d$input", full);
        CHECK(delta);
        if (delta_mode == 2) {
            int64_t one = first; bool denied = false;
            CHECK(!col_rel_append_rows_atomic(delta, &one, 1, 1, &denied));
        }
        CHECK(!session_add_rel(col, delta));
    }
    if (observed) wl_session_set_delta_cb(context.session, event, &context);
    if (failure) {
        CHECK(step(context.session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE);
        CHECK(context.calls == 1 && !context.events && !context.destroyed);
        context.fail = false;
    }
    unsigned expected_calls = failure + 2;
    unsigned expected_rows = delta_mode == 2 ? 1 : 2;
    CHECK(!step(context.session) && context.calls == expected_calls);
    col_rel_t *out = session_find_rel(col, "out");
    CHECK(out && out->nrows == expected_rows && out->ncols == 1
        && out->columns[0][0] == first
        && (expected_rows == 1 || out->columns[0][1] == second));
    CHECK(context.events == (observed ? expected_rows : 0));
    context.events = 0;
    CHECK(!step(context.session) && context.calls == expected_calls
        && !context.events);
    int64_t next = strings ? wl_intern_put(plan->intern, "3") : 3;
    CHECK(!wl_session_insert(context.session, "input", &next, 1, 1));
    if (controlled && !strings && delta_mode == 0) {
        col_relation_snapshot_t before = wl_columnar_relation_snapshot(out);
        CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000000)));
        visits = 0; exhaust = failure;
        wl_columnar_session_test_observed_transaction_checkpoint = stop_scan;
        int rc = step(context.session);
        wl_columnar_session_test_observed_transaction_checkpoint = NULL;
        CHECK(visits >= 4 && rc == (exhaust ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED));
        CHECK(!context.events && context.calls == expected_calls
            && session_find_rel(col, "out") == out
            && wl_columnar_relation_snapshot_equal(before,
            wl_columnar_relation_snapshot(out)));
        CHECK(!wl_evaluation_control_reset(control)
            && !wl_evaluation_control_configure(control, 0));
    }
    CHECK(!step(context.session));
    CHECK(context.calls == expected_calls + (delta_mode == 2 ? 2 : 3));
    out = session_find_rel(col, "out");
    CHECK(out && out->nrows == (delta_mode == 2 ? 1u : 3u)
        && out->columns[0][out->nrows-1] == (delta_mode == 2 ? first : next));
    CHECK(context.events == (observed && delta_mode != 2 ? 1u : 0u));
    CHECK(!wl_session_try_destroy(&context.session));
    if (control) wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(context.destroyed == 1 &&
        !wirelog_extension_registry_destroy(registry));
}

static void
feedback_history(bool controlled, bool reversed, bool observed, bool partial,
    bool dual)
{
    context_t context = {.strings = true};
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    uint32_t type = WIRELOG_EXTENSION_VALUE_STRING;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.seed", .arity = 1, .argument_types = &type,
        .result_type = WIRELOG_EXTENSION_VALUE_BOOL, .invoke = predicate,
        .destroy = destroy, .user_data = &context
    };
    CHECK(registry && !wirelog_extension_register(registry, &desc));
    if (dual) {
        desc.name = "test.base";
        desc.invoke = base_predicate;
        CHECK(!wirelog_extension_register(registry, &desc));
    }
    wirelog_extension_snapshot_t *snapshot =
        wirelog_extension_snapshot_acquire(registry);
    const char *edb = dual
        ? "out(trim(x)):-input(x),x != \"skip1\",@call(\"test.base\",x).\n"
        : "out(x):-input(x).\n";
    const char *idb = dual
        ?
        "out(str_replace(x,\"2\",\"3\")):-out(x),@call(\"test.seed\",x),x != \"skip2\".\n"
        : "out(str_replace(x,\"2\",\"3\")):-out(x),@call(\"test.seed\",x).\n";
    char source[256];
    snprintf(source, sizeof(source),
        ".decl input(x:string)\n.decl out(x:string)\n"
        "input(\"1\").\ninput(\"2\").\n%s%s", reversed ? idb : edb,
        reversed ? edb : idb);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && snapshot && !wl_plan_from_program_with_snapshot(program,
        snapshot, &plan));
    if (dual) {
        const wl_plan_body_t *body = &plan->strata[0].bodies[0];
        CHECK(body->op_count == 10 && body->ops[1].op == WL_PLAN_OP_FILTER
            && body->ops[2].op == WL_PLAN_OP_FILTER &&
            body->ops[5].op == WL_PLAN_OP_FILTER
            && body->ops[6].op == WL_PLAN_OP_FILTER);
    }
    wl_session_options_t options; wl_session_options_init(&options);
    wl_evaluation_control_t *control = NULL;
    if (controlled) CHECK(!wl_evaluation_control_create(0, &control));
    options.evaluation_control = control;
    CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(), plan,
        1, snapshot, &options, &context.session));
    CHECK(!wl_session_load_facts(context.session, program));
    CHECK(!wirelog_extension_unregister(registry, "test.seed"));
    if (dual) CHECK(!wirelog_extension_unregister(registry, "test.base"));
    if (partial) {
        wl_col_session_t *col = (wl_col_session_t *)context.session;
        col_rel_t *delta = col_rel_new_like("$d$input",
                session_find_rel(col, "input"));
        int64_t second = wl_intern_get(plan->intern, "2");
        bool denied = false;
        CHECK(delta && second >= 0 && !col_rel_append_rows_atomic(delta,
            &second, 1, 1, &denied));
        CHECK(!session_add_rel(col, delta));
    }
    if (observed) wl_session_set_delta_cb(context.session, event, &context);
    /* Digits are feedback arguments; A through D are input arguments 1..4. */
    static const struct { const char *failed, *cold, *mutated; } traces[] = {
        {"1", "1123", "11231243"}, {"2", "223", "22323"},
        {"AB1", "AB1AB123", "AB1AB123AABD1243"},
        {"BB2", "BB2BB2B3", "BB2BB2B3BBB2B3"},
        {"B2", "B2B2B3B", "B2B2B3BBB2B3B"},
    };
    unsigned trace =
        !dual ? (unsigned)partial : !partial ? 2 : reversed ? 4 : 3;
    context.fail = true;
    CHECK(step(context.session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
        && !strcmp(context.seen, traces[trace].failed) && !context.events);
    context.fail = false;
    CHECK(!step(context.session) && !strcmp(context.seen, traces[trace].cold));
    col_rel_t *out = session_find_rel((wl_col_session_t *)context.session,
            "out");
    unsigned rows = partial ? 2 : 3;
    CHECK(out && out->ncols == 1 && out->nrows == rows && out->column_types
        && out->column_types[0] == WIRELOG_TYPE_STRING
        && context.events == (observed ? rows : 0u));
    for (unsigned i = 0; i < rows; i++) {
        char expected[2] = {(char)((partial ? '2' : '1') + i), 0};
        CHECK(out->columns[0][i] == wl_intern_get(plan->intern, expected));
    }
    context.events = 0;
    CHECK(!step(context.session) && !strcmp(context.seen,
        traces[trace].cold) && !context.events);
    int64_t fresh = wl_intern_put(plan->intern, "4");
    CHECK(!wl_session_insert(context.session, "input", &fresh, 1, 1));
    if (dual) {
        context.fail_base = true;
        unsigned before = context.calls;
        CHECK(step(context.session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
            && context.calls == before + 1 &&
            context.seen[before] == (partial ? 'B' : 'A')
            && !context.events);
        context.fail_base = false;
    }
    CHECK(!step(context.session));
    CHECK(!strcmp(context.seen, traces[trace].mutated));
    out = session_find_rel((wl_col_session_t *)context.session, "out");
    CHECK(out && out->nrows == (partial ? 2u : 4u)
        && (partial || out->columns[0][3] == fresh)
        && context.events == (observed && !partial ? 1u : 0u));
    CHECK(!wl_session_try_destroy(&context.session));
    if (control) wl_evaluation_control_release(control);
    wirelog_extension_snapshot_release(snapshot);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(context.destroyed == (dual ? 2u : 1u) &&
        !wirelog_extension_registry_destroy(registry));
}

int main(int argc, char **argv)
{
    if (argc == 2 && (!strcmp(argv[1], "feedback") || !strcmp(argv[1],
        "dual"))) {
        for (unsigned c = 0; c < 2; c++)
            for (unsigned r = 0; r < 2; r++)
                for (unsigned o = 0; o < 2; o++)
                    for (unsigned partial = 0; partial < 2; partial++)
                        feedback_history(c, r, o, partial,
                            !strcmp(argv[1], "dual"));
        return 0;
    }
    for (unsigned c = 0; c < 2; c++)
        for (unsigned o = 0; o < 2; o++)
            for (unsigned d = 0; d < 3; d++)
                for (unsigned f = 0; f < 2; f++)
                    for (unsigned r = 0; r < 2; r++)
                        for (unsigned strings = 0; strings < 2; strings++)
                            history(c, o, d, f, r, strings);
    return 0;
}
