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
    bool fail, fail_base, strings, map, observed, stamp;
    char seen[128];
    bool trace_ints;
    wl_columnar_memory_governor_ref_t *governor;
    int changes[16];
    wirelog_program_t *program;
    wl_plan_t *plan;
    wirelog_extension_registry_t *registry;
    wl_evaluation_control_t *control;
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
    if (context->trace_ints) {
        CHECK(context->calls < sizeof(context->seen) - 1
            && args[0].as.int64_value >= 0 && args[0].as.int64_value <= 9);
        context->seen[context->calls] = (char)('0' + args[0].as.int64_value);
    }
    context->calls++;
    if (input ? context->fail_base : context->fail) return -1;
    if (context->map) {
        result->type = WIRELOG_EXTENSION_VALUE_INT64;
        result->size = sizeof(int64_t);
        result->as.int64_value = args[0].as.int64_value;
    } else {
        result->type = WIRELOG_EXTENSION_VALUE_BOOL;
        result->size = 1; result->as.bool_value = 1;
    }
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
    context_t *context = opaque;
    CHECK(strcmp(name, "out") == 0 && width == 1 && row
        && row[0] >= 0 && row[0] < 16 && (diff == 1 || diff == -1));
    context->changes[row[0]] += diff; context->events++;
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

extern void (*wl_columnar_expr_test_checkpoint)(wl_evaluation_control_t *,
    unsigned, uint64_t, bool);
static void
stop_callback(wl_evaluation_control_t *control, unsigned phase, uint64_t index,
    bool failed)
{
    if (phase != 512 || failed || visits++) return;
    if (exhaust) CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
open_session(context_t *context, const char *source, bool controlled,
    bool observed)
{
    context->observed = observed;
    context->registry =
        wirelog_extension_registry_create();
    uint32_t type =
        context->strings ? WIRELOG_EXTENSION_VALUE_STRING :
        WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.seed", .arity = 1, .argument_types = &type,
        .result_type =
            context->map ? WIRELOG_EXTENSION_VALUE_INT64 :
            WIRELOG_EXTENSION_VALUE_BOOL, .invoke = predicate,
        .destroy = destroy, .user_data = context
    };
    CHECK(context->registry && !wirelog_extension_register(context->registry,
        &desc));
    wirelog_extension_snapshot_t *snapshot =
        wirelog_extension_snapshot_acquire(context->registry);
    wirelog_error_t error;
    context->program = wirelog_parse_string(source, &error);
    CHECK(context->program && snapshot &&
        !wl_plan_from_program_with_snapshot(context->program,
        snapshot, &context->plan));
    wl_session_options_t options; wl_session_options_init(&options);
    if (controlled) CHECK(!wl_evaluation_control_create(0, &context->control));
    if (controlled && context->map) {
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        context->governor = wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(context->governor);
        options.memory_governor = context->governor;
    }
    options.evaluation_control = context->control;
    CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
        context->plan, 1, snapshot, &options, &context->session));
    CHECK(!wl_session_load_facts(context->session, context->program));
    CHECK(!wirelog_extension_unregister(context->registry, "test.seed"));
    wirelog_extension_snapshot_release(snapshot);
    if (observed) wl_session_set_delta_cb(context->session, event, context);
}

static void
close_session(context_t *context)
{
    CHECK(!wl_session_try_destroy(&context->session));
    if (context->control) wl_evaluation_control_release(context->control);
    wl_plan_free(context->plan); wirelog_program_free(context->program);
    if (context->governor) {
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                context->governor))
            && wl_columnar_memory_governor_ref_is_sole(context->governor));
        wl_columnar_memory_governor_ref_release(context->governor);
    }
    CHECK(context->destroyed == 1 &&
        !wirelog_extension_registry_destroy(context->registry));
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
    open_session(&context, source, controlled, observed);
    wl_evaluation_control_t *control = context.control;
    wl_plan_t *plan = context.plan;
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
    close_session(&context);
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

static void
map_image(context_t *context, unsigned rows, unsigned expected_events)
{
    col_rel_t *out = session_find_rel((wl_col_session_t *)context->session,
            "out");
    unsigned count = 0;
    CHECK(out && out->column_types && out->column_types[0] == WIRELOG_TYPE_INT64
        && !!out->timestamps == (context->stamp && rows));
    CHECK(out && out->ncols == 1 && out->schema_ok && !out->declared_ncols
        && out->schema.n_children == 1
        && strcmp(out->schema.children[0]->format, "l") == 0
        && context->events == expected_events);
    for (unsigned i = 0; i < 16; i++) {
        bool present = (rows & (1u << i)) != 0;
        CHECK(context->changes[i] == (context->observed && present));
        if (present) {
            const col_delta_timestamp_t *stamp =
                out->timestamps ? out->timestamps + count : NULL;
            if (stamp) CHECK(!stamp->iteration && !stamp->stratum &&
                    !stamp->worker &&
                    !stamp->_reserved && !stamp->multiplicity);
            CHECK(count < out->nrows && out->columns[0][count] == i);
            count++;
        }
    }
    CHECK(count == out->nrows && out->sorted_nrows == count);
    context->events = 0;
}

static void
map_history(unsigned kind, bool controlled, bool observed, bool reversed)
{
    static const char *const seed[] = {
        "out(strlen(to_string(x))+1):-input(x).",
        "out(10/x):-input(x).", "out(@call(\"test.seed\",x)):-input(x)."
    };
    static const char *const feedback[] = {
        "out(x+1):-out(x),x<5.", "out(x):-out(x).",
        "out(x+1):-out(x),x<4."
    };
    int64_t input = kind == 0 ? 123 : kind == 1 ? 0 : kind == 3 ? 2 : 1;
    unsigned program = kind == 3 ? 1 : kind;
    char source[384];
    snprintf(source, sizeof(source),
        ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(%d).\n%s\n%s\n", (int)input,
        reversed ? feedback[program] : seed[program],
        reversed ? seed[program] : feedback[program]);
    context_t context = {.fail = kind == 2, .map = true, .stamp = kind != 3};
    open_session(&context, source, controlled, observed);
    if (kind == 1) {
        CHECK(step(context.session) == ERANGE && !context.events);
        CHECK(step(context.session) == ERANGE && !context.events);
        close_session(&context);
        return;
    } else if (kind == 2) {
        CHECK(step(context.session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
            && context.calls == 1 && !context.events);
        context.fail = false;
    }
    CHECK(!step(context.session));
    unsigned mask = kind == 0 ? 48u : kind == 3 ? 32u : 30u;
    map_image(&context, mask,
        observed ? (kind == 0 ? 2u : kind == 3 ? 1u : 4u) : 0);
    CHECK(context.calls == (kind == 2 ? 2u : 0)
        && col_session_get_iteration_count(context.session) ==
        (kind == 2 ? 3u : kind == 3 ? 0 : 1u));
    CHECK(!step(context.session));
    map_image(&context, mask, 0);
    if (kind == 2) {
        CHECK(context.calls == 2);
        int64_t nine = 9;
        CHECK(!wl_session_insert(context.session, "input", &nine, 1, 1));
        if (controlled) {
            wl_col_session_t *col = (wl_col_session_t *)context.session;
            col_rel_t *old = session_find_rel(col, "out");
            col_relation_snapshot_t before = wl_columnar_relation_snapshot(old);
            visits = 0; exhaust = reversed;
            CHECK(!wl_evaluation_control_configure(context.control,
                UINT64_C(1000000000)));
            wl_columnar_expr_test_checkpoint = stop_callback;
            int rc = step(context.session);
            wl_columnar_expr_test_checkpoint = NULL;
            CHECK(visits && rc == (exhaust ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                WL_EVALUATION_CONTROL_CANCELLED) && context.calls == 2
                && session_find_rel(col, "out") == old
                && wl_columnar_relation_snapshot_equal(before,
                wl_columnar_relation_snapshot(old)));
            map_image(&context, mask, 0);
            CHECK(!wl_evaluation_control_reset(context.control)
                && !wl_evaluation_control_configure(context.control, 0));
        }
        CHECK(!step(context.session) && context.calls == 4);
        map_image(&context, mask | (1u << 9), observed);
        CHECK(col_session_get_iteration_count(context.session) == 3);
        CHECK(!wl_session_remove(context.session, "input", &input, 1, 1)
            && !step(context.session) && context.calls == 5);
        map_image(&context, 1u << 9, observed ? 4 : 0);
        CHECK(!col_session_get_iteration_count(context.session));
        CHECK(!wl_session_remove(context.session, "input", &nine, 1, 1)
            && !step(context.session) && context.calls == 5);
        map_image(&context, 0, observed);
        for (unsigned i = 0; i < 16; i++) CHECK(!context.changes[i]);
    }
    close_session(&context);
}

static unsigned stamp_attempt;
static col_rel_t *stamp_candidate;
static wl_mem_ledger_t stamp_ledger;
static bool attached_ledger;

static void
contend_stamp(col_rel_t *candidate, bool before, int rc)
{
    if (before) {
        CHECK(!candidate->timestamps);
        if (++stamp_attempt == 1) {
            stamp_candidate = candidate;
            attached_ledger = !candidate->mem_ledger;
            if (attached_ledger) {
                wl_mem_ledger_init(&stamp_ledger, 0);
                candidate->mem_ledger = &stamp_ledger;
                col_rel_ledger_reconcile(candidate, 0);
            }
            CHECK(!atomic_exchange_explicit(&candidate->mem_ledger->writer_gate,
                1,
                memory_order_acq_rel));
        } else CHECK(stamp_attempt == 2 && stamp_candidate == candidate);
    } else if (stamp_attempt == 1) {
        CHECK(rc == EAGAIN && !candidate->timestamps);
        CHECK(atomic_exchange_explicit(&candidate->mem_ledger->writer_gate, 0,
            memory_order_acq_rel) == 1);
        if (attached_ledger) {
            col_rel_ledger_release(candidate);
            candidate->mem_ledger = NULL;
            CHECK(!atomic_load_explicit(&stamp_ledger.current_bytes,
                memory_order_relaxed));
        }
    } else CHECK(!rc && candidate->timestamps);
}

static void
map_stamp_contention(void)
{
    context_t context = {.map = true, .stamp = true};
    open_session(&context, ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(1).\nout(@call(\"test.seed\",x)):-input(x).\nout(x+1):-out(x),x<3.",
        true, true);
    wl_columnar_session_test_candidate_stamp = contend_stamp;
    CHECK(!step(context.session));
    wl_columnar_session_test_candidate_stamp = NULL;
    CHECK(stamp_attempt == 2 && context.calls == 1);
    map_image(&context, 14, 3);
    CHECK(!step(context.session) && !context.events && context.calls == 1);
    close_session(&context);
}

static bool deny_stamp;
static wl_columnar_memory_reservation_t stamp_blocker;

static void
refuse_stamp(col_rel_t *candidate, bool before, int rc)
{
    CHECK(candidate->memory_governor && !candidate->timestamps);
    if (!before) {
        CHECK(rc == ENOMEM && candidate->memory_budget_denial_pending ==
            deny_stamp);
        ++stamp_attempt;
        if (deny_stamp) CHECK(wl_columnar_memory_release(&stamp_blocker));
        return;
    }
    if (!deny_stamp) {
        wl_columnar_relation_test_fail_next_governed_timestamp_alloc();
        return;
    }
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(candidate->memory_governor);
    uint64_t available = atomic_load_explicit(&g->usable_bytes,
            memory_order_acquire) - wl_columnar_memory_reserved(g);
    wl_columnar_memory_reservation_init(&stamp_blocker);
    CHECK(available && wl_columnar_memory_reserve_checked(g, available,
        &stamp_blocker) == WL_COLUMNAR_MEMORY_ADMISSION_OK
        && wl_columnar_memory_commit(&stamp_blocker, &stamp_blocker));
}

/* Interrupt the round and discarded head on their actual private grants. */
typedef struct {
    unsigned refused, freed, settled;
    uint64_t stopped;
} stamp_retirement_t;
static stamp_retirement_t stamp_round, stamp_head;

static stamp_retirement_t *
stamp_owner(const wl_col_session_t *session, unsigned recipient)
{
    if (recipient != WL_COLUMNAR_SESSION_MAIN_SCALAR) return NULL;
    unsigned role = wl_columnar_session_test_main_role(session);
    return role == 2 ? &stamp_round : role == 5 ? &stamp_head : NULL;
}

static uint64_t
stamp_limit(const wl_col_session_t *session, unsigned recipient,
    unsigned action, uint64_t capacity)
{
    stamp_retirement_t *owner = stamp_owner(session, recipient);
    if (owner && owner->refused < 2) {
        CHECK(action == 1 && capacity == 256);
        return 127; /* Initializer BEGIN costs 128. */
    }
    return capacity;
}

static void
stamp_advanced(wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t id, unsigned recipient, unsigned before, unsigned after,
    int result)
{
    stamp_retirement_t *owner = stamp_owner(session, recipient);
    (void)result;
    if (owner && before == 11 && after == 13) {
        CHECK(funding != session->base.evaluation_control && !owner->stopped);
        ++owner->freed;
        owner->stopped = id;
        wl_evaluation_control_request_cancel(funding);
        CHECK(wl_evaluation_control_charge_attempt(funding, id, 0) ==
            WL_EVALUATION_CONTROL_CANCELLED);
    }
}

static void
stamp_report(const wl_col_session_t *session, unsigned recipient,
    unsigned action, wl_evaluation_control_report_t report, int result)
{
    stamp_retirement_t *owner = stamp_owner(session, recipient);
    if (!owner) return;
    CHECK(action == 1);
    if (report.limit == 127) {
        CHECK(!report.consumed && result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && report.stop_reason == result);
        ++owner->refused;
    } else if (owner->stopped) {
        CHECK(report.attempt_id == owner->stopped && report.consumed == 1
            && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
        owner->stopped = 0;
        ++owner->settled;
    }
}

static void
map_stamp_failure(bool denial)
{
    context_t context = {.map = true, .stamp = true};
    open_session(&context, ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(1).\nout(@call(\"test.seed\",x)):-input(x).\nout(x+1):-out(x),x<3.",
        true, true);
    wl_col_session_t *s = (wl_col_session_t *)context.session;
    col_rel_t *input = session_find_rel(s, "input");
    col_relation_snapshot_t before = wl_columnar_relation_snapshot(input);
    stamp_round = stamp_head = (stamp_retirement_t){0};
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(context.governor);
    uint64_t denials = wl_columnar_memory_denials(g);
    wl_columnar_session_test_main_limit = stamp_limit;
    wl_columnar_session_test_main_action_advanced = stamp_advanced;
    wl_columnar_session_test_main_action_report = stamp_report;
    deny_stamp = denial;
    stamp_attempt = 0;
    wl_columnar_session_test_candidate_stamp = refuse_stamp;
    int rc = step(context.session);
    wl_columnar_session_test_candidate_stamp = NULL;
    wl_columnar_session_test_main_limit = NULL;
    wl_columnar_session_test_main_action_advanced = NULL;
    wl_columnar_session_test_main_action_report = NULL;
    wl_evaluation_control_report_t report;
    CHECK(stamp_round.refused == 2 && stamp_round.freed == 8
        && stamp_round.settled == stamp_round.freed && !stamp_round.stopped
        && stamp_head.refused == 2 && stamp_head.freed == 1
        && stamp_head.settled == 1 && !stamp_head.stopped);
    /* The Original records the allocation result. Public STEP translates
     * only the denied admission into ENOSPC. */
    CHECK(!wl_evaluation_control_report(context.control, &report)
        && report.result == ENOMEM && !report.stop_reason
        && wl_columnar_memory_denials(g) == denials + denial);
    CHECK(stamp_attempt == 1 && rc == (denial ? ENOSPC : ENOMEM) &&
        !context.events
        && context.calls == 1 && !session_find_rel(s, "out")
        && wl_session_budget_denied(context.session) == denial
        && session_find_rel(s, "input") == input
        && wl_columnar_relation_snapshot_equal(before,
        wl_columnar_relation_snapshot(input)));
    CHECK(!wl_evaluation_control_reset(context.control));
    CHECK(!step(context.session) && context.calls == 2);
    map_image(&context, 14, 3);
    CHECK(!step(context.session) && !context.events && context.calls == 2);
    close_session(&context);
}

static void
map_refusals(void)
{
    for (unsigned original = 0; original < 2; original++) {
        context_t context = {.map = true};
        open_session(&context, ".decl input(x:int64)\n.decl out(x:int64)\n"
            "input(1).\nout(x+1):-input(x).\nout(x):-out(x).", true, true);
        const wl_plan_stratum_t *stratum = context.plan->strata;
        const wl_plan_op_t *ops = original ? stratum->relations[0].ops :
            stratum->bodies[0].ops;
        wl_plan_expr_buffer_t *expr = ops[1].map_exprs;
        CHECK(expr && expr->size &&
            expr->data[expr->size-1] == WL_PLAN_EXPR_ARITH_ADD);
        expr->data[expr->size-1] = WL_PLAN_EXPR_ARITH_SUB;
        CHECK(step(context.session) == ENOTSUP && !context.events &&
            !context.calls);
        expr->data[expr->size-1] = WL_PLAN_EXPR_ARITH_ADD;
        close_session(&context);
    }
}

typedef struct {
    int64_t value;
    unsigned inserted, removed;
} scalar_events_t;

static void
scalar_event(const char *name, const int64_t *row, uint32_t width, int diff,
    void *opaque)
{
    scalar_events_t *events = opaque;
    CHECK(!strcmp(name, "out") && row && width == 1);
    if (diff == 1) {
        CHECK(!events->inserted);
        events->value = row[0];
        events->inserted++;
    } else {
        CHECK(diff == -1 && events->inserted == 1 && events->value == row[0]);
        events->removed++;
    }
}

static void
stop_replace_scan(wl_evaluation_control_t *control, unsigned phase,
    uint64_t position, bool failed)
{
    if (phase != 172 || position != 3 || failed || visits++) return;
    if (exhaust) CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
recursive_replace_stop(bool limit)
{
    const char *source = ".decl input(x:int64)\n.decl out(x:int64)\n"
        "out(strlen(str_replace(to_string(x),\"3\",\"aa\"))):-input(x).\n"
        "out(x):-out(x).";
    context_t context = {0};
    scalar_events_t events = {0};
    open_session(&context, source, true, false);
    wl_session_set_delta_cb(context.session, scalar_event, &events);
    CHECK(!step(context.session));
    wl_col_session_t *session = (wl_col_session_t *)context.session;
    col_rel_t *before = session_find_rel(session, "out");
    CHECK(before && !before->nrows);
    col_relation_snapshot_t snapshot = wl_columnar_relation_snapshot(before);
    int64_t value = 123456;
    CHECK(!wl_session_insert(context.session, "input", &value, 1, 1));
    CHECK(!wl_evaluation_control_configure(context.control,
        UINT64_C(1000000000)));
    visits = 0; exhaust = limit;
    wl_columnar_expr_test_checkpoint = stop_replace_scan;
    CHECK(step(context.session) == (limit ? WL_EVALUATION_CONTROL_WORK_LIMIT :
        WL_EVALUATION_CONTROL_CANCELLED));
    wl_columnar_expr_test_checkpoint = NULL;
    CHECK(visits == 1 && !events.inserted && !events.removed &&
        session_find_rel(session, "out") == before &&
        wl_columnar_relation_snapshot_equal(snapshot,
        wl_columnar_relation_snapshot(before)));
    CHECK(!wl_evaluation_control_reset(context.control));
    CHECK(!wl_evaluation_control_configure(context.control, 0));
    CHECK(!step(context.session) && events.inserted == 1 && events.value == 7);
    CHECK(!step(context.session) && !events.removed);
    close_session(&context);
}

typedef struct {
    unsigned mask, count;
} snapshot_rows_t;

static void
snapshot_row(const char *name, const int64_t *row, uint32_t width, void *opaque)
{
    snapshot_rows_t *rows = opaque;
    CHECK(!strcmp(name,
        "out") && row && width == 1 && row[0] >= 0 && row[0] < 16);
    unsigned bit = 1u << row[0];
    CHECK(!(rows->mask & bit));
    rows->mask |= bit;
    rows->count++;
}

static int
collect_snapshot(context_t *context, snapshot_rows_t *rows)
{
    *rows = (snapshot_rows_t){0};
    for (unsigned i = 0; i < 100000; ++i) {
        int rc = wl_session_snapshot(context->session, snapshot_row, rows);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false);
    return EIO;
}

enum snapshot_case { INSERT_NEW, INSERT_DUPLICATE, INSERT_REJECTED,
                     CALLBACK_ERROR, CANCEL_INSERT, LIMIT_INSERT };

static void
recursive_snapshot_history(bool controlled, bool observed,
    enum snapshot_case mode)
{
    context_t context = {.map = true};
    open_session(&context,
        ".decl input(x:int64)\n.decl out(x:int64)\ninput(1).\n"
        "out(@call(\"test.seed\",x)):-input(x),x<5.\n"
        "out(x+1):-out(x),x<3.", controlled, observed);
    wl_col_session_t *session = (wl_col_session_t *)context.session;
    snapshot_rows_t rows;
    CHECK(!collect_snapshot(&context,
        &rows) && rows.mask == 14 && rows.count == 3
        && context.calls == 1 && !context.events &&
        session->total_iterations == 2);
    CHECK(!collect_snapshot(&context,
        &rows) && rows.mask == 14 && context.calls == 1);
    col_rel_t *old = session_find_rel(session, "out");
    CHECK(old && old->timestamps);
    col_relation_snapshot_t snapshot = wl_columnar_relation_snapshot(old);
    int64_t input = mode == INSERT_REJECTED ? 5 : mode ==
        INSERT_DUPLICATE ? 2 : 4;
    CHECK(!wl_session_insert(context.session, "input", &input, 1, 1));
    bool stopped = mode == CANCEL_INSERT || mode == LIMIT_INSERT;
    if (stopped || mode == CALLBACK_ERROR) {
        if (stopped) {
            CHECK(!wl_evaluation_control_configure(context.control,
                UINT64_C(1000000000)));
            visits = 0; exhaust = mode == LIMIT_INSERT;
            wl_columnar_expr_test_checkpoint = stop_callback;
        } else context.fail = true;
        int expected = stopped ? (exhaust ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED) :
            WL_COLUMNAR_EXPR_CALLBACK_FAILURE;
        CHECK(collect_snapshot(&context,
            &rows) == expected && !rows.count && !context.events);
        CHECK(context.calls == (mode == CALLBACK_ERROR ? 2u : 1u));
        if (controlled) CHECK(session_find_rel(session, "out") == old &&
                wl_columnar_relation_snapshot_equal(snapshot,
                wl_columnar_relation_snapshot(old)));
        wl_columnar_expr_test_checkpoint = NULL;
        context.fail = false;
        if (stopped) {
            CHECK(visits == 1 && !wl_evaluation_control_reset(context.control));
            CHECK(!wl_evaluation_control_configure(context.control, 0));
        }
    }
    bool full = !observed || mode == CALLBACK_ERROR;
    unsigned mask = input == 4 ? 30u : 14u;
    unsigned calls = (mode == CALLBACK_ERROR ? 2u : 1u) + full + (input != 5);
    CHECK(!collect_snapshot(&context, &rows) && rows.mask == mask
        && rows.count == (input == 4 ? 4u : 3u) && !context.events &&
        context.calls == calls);
    col_rel_t *out = session_find_rel(session, "out");
    CHECK(out && out->nrows == rows.count &&
        out->column_types[0] == WIRELOG_TYPE_INT64
        && out->sorted_nrows == out->nrows && session->total_iterations ==
        (unsigned)(full && mode == INSERT_DUPLICATE ? 1 : 2));
    CHECK(!!out->timestamps == (full || mode == INSERT_REJECTED));
    CHECK(!step(context.session) && context.calls == calls && !context.events);
    CHECK(!wl_session_remove(context.session, "input", &input, 1, 1));
    CHECK(!collect_snapshot(&context,
        &rows) && rows.mask == 14 && rows.count == 3
        && context.calls == calls+1 && !context.events);
    int64_t one = 1;
    CHECK(!wl_session_remove(context.session, "input", &one, 1, 1));
    CHECK(!step(context.session) && context.calls == calls+1 &&
        context.events == (observed ? 3u : 0u));
    for (unsigned i = 1; i <= 3;
        ++i) CHECK(context.changes[i] == (observed ? -1 : 0));
    close_session(&context);
}

static void
mixed_input_history(unsigned mode, bool controlled, bool observed)
{
    static const char *const programs[] = {
        ".decl input(k:int64,y:string)\n.decl out(x:int64)\n"
        "out(strlen(y)):-input(k,y).\nout(x):-out(x).",
        ".decl input(k:int64,y:float)\n.decl out(x:int64)\n"
        "out(k+1):-input(k,y),y>0.0.\nout(x):-out(x).",
        ".decl input(y:string)\n.decl out(x:int64)\n"
        "out(strlen(y)):-input(y).\nout(x):-out(x)."
    };
    context_t context = {0};
    open_session(&context, programs[mode], controlled, observed);
    CHECK(!step(context.session));
    map_image(&context, 0, 0);
    int64_t first[2] = {2, 0}, second[2] = {1, 0};
    uint32_t width = mode == 2 ? 1 : 2;
    if (mode == 1) {
        double accept = 0.25, reject = -0.5;
        memcpy(&first[1], &accept, sizeof(accept));
        memcpy(&second[1], &reject, sizeof(reject));
    } else {
        first[width-1] = wl_intern_put(context.plan->intern, "abc");
        second[width-1] = wl_intern_put(context.plan->intern, "x");
        CHECK(first[width-1] >= 0 && second[width-1] >= 0);
    }
    CHECK(!wl_session_insert(context.session, "input", first, 1, width));
    CHECK(!wl_session_insert(context.session, "input", second, 1, width));
    CHECK(!step(context.session));
    unsigned mask = mode == 1 ? 8u : 10u;
    map_image(&context, mask, observed ? (mode == 1 ? 1u : 2u) : 0);
    CHECK(!step(context.session));
    map_image(&context, mask, 0);
    CHECK(!wl_session_remove(context.session, "input", first, 1, width));
    CHECK(!step(context.session));
    map_image(&context, mode == 1 ? 0u : 2u, observed ? 1 : 0);
    close_session(&context);
}

static void
recursive_input_types(unsigned mode, bool controlled, bool observed)
{
    static const char *const programs[] = {
        ".decl out(x:int64)\ninput(2).\n"
        "out(x+1):-input(x). out(x):-out(x).",
        ".decl out(x:int64)\ninput(7,\"abc\").\n"
        "out(strlen(s)):-input(x,s). out(x):-out(x).",
        ".decl input(x:int64)\n.decl edge(k:int64,v:int64,s:string,f:float)\n"
        ".decl out(x:int64)\ninput(1). edge(1,9,\"abc\",1.0).\n"
        "out(x):-input(x). out(strlen(s)):-out(x),edge(x,y,s,f),f>0.0."
    };
    context_t context = {0};
    open_session(&context, programs[mode], controlled, observed);
    if (mode <
        2) CHECK(context.plan->edb_declared_width[0] ==
            WL_PLAN_WIDTH_UNDECLARED);
    wl_col_session_t *session = (wl_col_session_t *)context.session;
    const char *source = mode == 2 ? "edge" : "input";
    const uint32_t width = mode == 2 ? 4 : mode+1;
    int64_t row[] = {mode == 2 ? 3 : 4, 0, 0, 0};
    const double positive = 2.0;
    if (mode) {
        row[mode == 2 ? 2 : 1] = wl_intern_put(context.plan->intern, "abcde");
        CHECK(row[mode == 2 ? 2 : 1] >= 0);
    }
    memcpy(&row[3], &positive, sizeof(positive));
    for (unsigned i = 0; i < 4; ++i) {
        if (i == 1) CHECK(!wl_session_insert(context.session, source, row, 1,
                width));
        if (i == 3) CHECK(!wl_session_remove(context.session, source, row, 1,
                width));
        CHECK(!step(context.session));
        col_rel_t *out = session_find_rel(session, "out");
        uint32_t expected = 1u + (mode == 2) + (i == 1 || i == 2);
        CHECK(out && out->ncols == 1 && out->nrows == expected &&
            out->column_types
            && out->column_types[0] == WIRELOG_TYPE_INT64);
        if (mode == 2) CHECK(out->columns[0][0] == 1);
        CHECK(out->columns[0][mode == 2] == 3);
        if (i == 1 || i == 2) CHECK(out->columns[0][expected-1] == 5);
        CHECK(context.changes[1] == (observed && mode == 2) &&
            context.changes[3] == observed
            && context.changes[5] == (observed && (i == 1 || i == 2)));
        CHECK(context.events == (observed ? (i == 0 ? expected : i != 2) : 0));
        context.events = 0;
    }
    close_session(&context);
}

static void
recursive_join_right_predicate(bool string_key, bool controlled,
    unsigned mismatch)
{
    const char *numeric =
        ".decl input(x:int64)\n.decl edge(k:int64,y:int64,t:int64)\n"
        ".decl out(x:int64)\ninput(1). edge(1,2,7). edge(1,3,8).\n"
        "out(x):-input(x). out(y+0):-out(x),edge(x,y,7).";
    const char *string =
        ".decl input(x:int64)\n.decl edge(k:int64,y:int64,t:string)\n"
        ".decl out(x:int64)\ninput(1). edge(1,2,\"yes\"). edge(1,3,\"no\").\n"
        "out(x):-input(x). out(y+0):-out(x),edge(x,y,\"yes\").";
    context_t context = {0};
    open_session(&context, string_key ? string : numeric, controlled, true);
    const wl_plan_stratum_t *s = &context.plan->strata[0];
    wl_plan_op_t *ops = (wl_plan_op_t *)(mismatch ==
        2 ? s->bodies[0].ops : s->relations[0].ops);
    uint32_t count = mismatch ==
        2 ? s->bodies[0].op_count : s->relations[0].op_count;
    uint32_t j = 0;
    while (j < count && ops[j].op != WL_PLAN_OP_JOIN) j++;
    CHECK(j < count && ops[j].right_filter_expr.size &&
        ops[j].right_filter_expr.data);
    if (mismatch) {
        wl_plan_expr_buffer_t *predicate = &ops[j].right_filter_expr;
        uint8_t *original = predicate->data;
        predicate->data = malloc(predicate->size);
        CHECK(predicate->data);
        memcpy(predicate->data, original, predicate->size);
        predicate->data[predicate->size-1] ^= 1;
        CHECK(step(context.session) == ENOTSUP && !context.events &&
            !context.calls);
        free(predicate->data); predicate->data = original;
    }
    if (controlled && !string_key && !mismatch) {
        const wl_plan_op_t *lower = s->bodies[0].ops;
        const wl_plan_op_t *upper = s->relations[0].ops;
        uint32_t k = 0;
        while (k < s->bodies[0].op_count && lower[k].op != WL_PLAN_OP_JOIN)k++;
        CHECK(k < s->bodies[0].op_count && upper[k].op == WL_PLAN_OP_JOIN);
        uint8_t *x = upper[k].right_filter_expr.data,
            *y = lower[k].right_filter_expr.data;
        CHECK(x && y && x[0] == WL_PLAN_EXPR_VAR && y[0] == WL_PLAN_EXPR_VAR);
        x[0] = y[0] = WL_PLAN_EXPR_VAR_STRING;
        CHECK(step(context.session) == ENOTSUP && !context.calls &&
            !context.events);
        x[0] = y[0] = WL_PLAN_EXPR_VAR;
    }
    CHECK(!step(context.session));
    col_rel_t *out = session_find_rel(COL_SESSION(context.session), "out");
    CHECK(out && out->nrows == 2 && out->columns[0][0] == 1 &&
        out->columns[0][1] == 2
        && context.events == 2 && context.changes[1] == 1 &&
        context.changes[2] == 1);
    int64_t edge[3] = {2, 4,
                       string_key ? wl_intern_get(context.plan->intern,
                           "yes") : 7};
    CHECK(!wl_session_insert(context.session, "edge", edge, 1,
        3) && !step(context.session));
    out = session_find_rel(COL_SESSION(context.session), "out");
    CHECK(out && out->nrows == 3 && out->columns[0][2] == 4
        && context.events == 3 && context.changes[4] == 1);
    CHECK(!wl_session_remove(context.session, "edge", edge, 1,
        3) && !step(context.session));
    out = session_find_rel(COL_SESSION(context.session), "out");
    CHECK(out && out->nrows == 2 && context.events == 4 &&
        !context.changes[3] && !context.changes[4]);
    close_session(&context);
}

static void
scalar_domains(void)
{
    static const struct {
        const char *rule;
        bool needs_crypto, random;
        enum { NO_CALLBACK, FILTER_CALLBACK, MAP_CALLBACK } callback;
    } programs[] = {
        {"out(hash(x)):-input(x).", false, false, NO_CALLBACK},
        {"out(crc32_ethernet(x)):-input(x).", false, false, NO_CALLBACK},
        {"out(sha256(x)):-input(x).", true, false, NO_CALLBACK},
        {"out(hmac_sha256(\"a\",x)):-input(x).", true, false, NO_CALLBACK},
        {"out(uuid5(17,x)):-input(x).", true, false, NO_CALLBACK},
        {"out(uuid4()):-input(x).", true, true, NO_CALLBACK},
        {"out(strlen(str_replace(to_string(x),\"2\",\"bbb\"))):-input(x).",
         false, false, NO_CALLBACK},
        {"out(to_number(cat(\"1\",to_string(x)))):-input(x).", false, false,
         NO_CALLBACK},
        {"out(hash(x)):-input(x),@call(\"test.seed\",x).", false, false,
         FILTER_CALLBACK},
        {"out(@call(\"test.seed\",x)):-input(x),to_number(to_string(x))>0.",
         false, false,
         MAP_CALLBACK},
    };
    for (unsigned i = 0; i < sizeof(programs)/sizeof(programs[0]); ++i) {
        char text[256];
        snprintf(text, sizeof(text),
            ".decl input(x:int64)\n.decl out(x:int64)\n%s\nout(x):-out(x).",
            programs[i].rule);
        int expected = 0;
#ifndef WL_MBEDTLS_ENABLED
        if (programs[i].needs_crypto) expected = ERANGE;
#endif
        scalar_events_t events[2] = {0};
        for (unsigned controlled = 0; controlled < 2; ++controlled) {
            scalar_events_t *seen = &events[controlled];
            context_t context = {.map = programs[i].callback == MAP_CALLBACK};
            open_session(&context, text, controlled != 0, false);
            wl_session_set_delta_cb(context.session, scalar_event, seen);
            CHECK(!step(context.session) && !seen->inserted);
            const int64_t input = 2;
            CHECK(!wl_session_insert(context.session, "input", &input, 1, 1));
            CHECK(step(context.session) == expected);
            CHECK(seen->inserted == (expected == 0));
            if (!expected) {
                col_rel_t *out =
                    session_find_rel((wl_col_session_t *)context.session,
                        "out");
                CHECK(out && out->nrows == 1 && out->ncols == 1 &&
                    out->column_types &&
                    out->column_types[0] == WIRELOG_TYPE_INT64 &&
                    out->columns[0][0] == seen->value);
                if (programs[i].random) {
                    uint8_t bytes[sizeof(seen->value)];
                    memcpy(bytes, &seen->value, sizeof(bytes));
                    CHECK((bytes[6] & 0xf0) == 0x40);
                } else if (controlled) CHECK(seen->value == events[0].value);
                CHECK(!step(context.session) && seen->inserted == 1 &&
                    !seen->removed);
            }
            CHECK(context.calls ==
                (unsigned)(programs[i].callback != NO_CALLBACK));
            if (expected) {
                int remove_rc = wl_session_remove(context.session, "input",
                        &input, 1, 1);
                CHECK(remove_rc == EBUSY);
                CHECK(step(context.session) == expected && !seen->inserted &&
                    !seen->removed);
            } else {
                CHECK(!wl_session_remove(context.session, "input", &input, 1,
                    1));
                CHECK(!step(context.session) &&
                    seen->removed == seen->inserted);
            }
            close_session(&context);
        }
    }
}

/* The second head reads the first head in the same sub-pass. A registered
 * round-zero delta can change the callback trace even when final rows agree. */
static void
named_peer_delta(bool controlled, unsigned kind, bool failure, unsigned heads,
    unsigned filter)
{
    const char *rules = NULL;
    if (heads == 1) {
        const char *const single[] = {
            "a(x):-input(x). a(x):-a(x).",
            "a(x):-input(x),@call(\"test.peer\",x). a(x):-a(x).",
            "a(x):-input(x). a(x):-a(x),@call(\"test.peer\",x)."
        };
        rules = single[filter];
    } else {
        const char *const paired[] = {
            "a(x):-input(x). a(x):-b(x). b(x):-a(x).",
            "a(x):-input(x),@call(\"test.peer\",x). a(x):-b(x). b(x):-a(x).",
            "a(x):-input(x). a(x):-b(x). b(x):-a(x),@call(\"test.peer\",x)."
        };
        rules = paired[filter];
    }
    char source[320];
    snprintf(source, sizeof(source),
        ".decl input(x:string)\n.decl a(x:string)\n"
        "%sinput(\"1\"). input(\"2\").\n%s",
        heads == 2 ? ".decl b(x:string)\n" : "", rules);
    context_t context = {.strings = true};
    uint32_t type = WIRELOG_EXTENSION_VALUE_STRING;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.peer", .arity = 1, .argument_types = &type,
        .result_type = WIRELOG_EXTENSION_VALUE_BOOL, .invoke = predicate,
        .destroy = destroy, .user_data = &context
    };
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    CHECK(registry && !wirelog_extension_register(registry, &desc));
    wirelog_extension_snapshot_t *snapshot =
        wirelog_extension_snapshot_acquire(registry);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && snapshot && !wl_plan_from_program_with_snapshot(program,
        snapshot, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == heads
        && !strcmp(plan->strata[0].relations[0].name, "a")
        && (heads == 1 || !strcmp(plan->strata[0].relations[1].name, "b")));
    wl_session_options_t options; wl_session_options_init(&options);
    wl_evaluation_control_t *control = NULL;
    if (controlled) CHECK(!wl_evaluation_control_create(0, &control));
    options.evaluation_control = control;
    CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(), plan,
        1, snapshot, &options, &context.session));
    CHECK(!wl_session_load_facts(context.session, program));
    CHECK(!wirelog_extension_unregister(registry, "test.peer"));
    wirelog_extension_snapshot_release(snapshot);
    wl_col_session_t *col = COL_SESSION(context.session);
    int64_t values[] = {wl_intern_get(plan->intern, "1"),
                        wl_intern_get(plan->intern, "2"),
                        wl_intern_put(plan->intern, "3")};
    CHECK(values[0] >= 0 && values[1] > values[0] && values[2] > values[1]);
    if (kind) {
        col_rel_t *delta = col_rel_new_like("$d$a",
                session_find_rel(col, "input"));
        bool denied = false;
        CHECK(delta);
        if (kind >= 2) CHECK(!col_rel_append_rows_atomic(delta,
                &values[kind - 1], 1, 1, &denied));
        CHECK(!session_add_rel(col, delta));
    }
    bool reads_peer = heads == 2 && filter == 2;
    if (failure) {
        const char *const failed[] = {"1", "1", "2", "3"};
        context.fail = true;
        CHECK(step(context.session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
            && !strcmp(context.seen,
            reads_peer ? failed[kind] : "1") && !session_find_rel(col,
            "$d$a"));
        context.fail = false;
    }
    static const char *const cold[2][4] = {
        {"1212", "1212", "212", "3123"},
        {"11212", "11212", "21212", "31212"}
    };
    const char *cold_trace =
        !filter ? "" : reads_peer ? cold[failure][kind] :
        (failure ? "112" : "12");
    CHECK(!step(context.session) && !strcmp(context.seen, cold_trace)
        && !session_find_rel(col, "$d$a"));
    for (unsigned h = 0; h < heads; h++) {
        col_rel_t *out = session_find_rel(col,
                plan->strata[0].relations[h].name);
        CHECK(out && out->ncols == 1 && out->column_types
            && out->column_types[0] == WIRELOG_TYPE_STRING
            && out->nrows == (heads == 2 && kind == 3 && !failure ? 3u : 2u));
        for (uint32_t row = 0; row < out->nrows;
            row++) CHECK(out->columns[0][row] == values[row]);
    }
    CHECK(!step(context.session) && !strcmp(context.seen, cold_trace));
    /* A new input re-evaluates the program after the named IDB delta was
     * consumed. Its former nonmember is absent from the new closures. */
    int64_t next = wl_intern_put(plan->intern, "4");
    unsigned before = context.calls;
    CHECK(next > values[2] && !wl_session_insert(context.session, "input",
        &next, 1, 1));
    CHECK(!step(context.session) && !strcmp(context.seen + before,
        !filter ? "" : reads_peer ? "124124" : "124")
        && !session_find_rel(col, "$d$a"));
    for (unsigned h = 0; h < heads; h++) {
        col_rel_t *out = session_find_rel(col,
                plan->strata[0].relations[h].name);
        CHECK(out && out->nrows == 3 && out->columns[0][0] == values[0]
            && out->columns[0][1] == values[1] && out->columns[0][2] == next);
    }
    CHECK(!wl_session_try_destroy(&context.session));
    if (control) wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(context.destroyed == 1 &&
        !wirelog_extension_registry_destroy(registry));
}

static void
compare_unary_arms(context_t *raw, context_t *controlled, const char *trace,
    unsigned values, unsigned events)
{
    CHECK(!step(raw->session) && !step(controlled->session));
    CHECK(!strcmp(raw->seen, trace) && !strcmp(controlled->seen, trace));
    col_rel_t *out = session_find_rel(COL_SESSION(raw->session), "out");
    CHECK(out);
    raw->stamp = controlled->stamp = out->timestamps != NULL;
    map_image(raw, values, events);
    map_image(controlled, values, events);
    CHECK(col_session_get_iteration_count(raw->session) ==
        col_session_get_iteration_count(controlled->session));
}

static void
unary_arm_history(bool filtered, bool reversed, bool partial)
{
    const char *seed = "out(x+1):-input(x),x>0,x<4.\n";
    const char *peer = filtered
        ? "out(@call(\"test.seed\",x)):-out(x),x<3.\n"
        : "out(@call(\"test.seed\",x)):-out(x).\n";
    char source[256];
    snprintf(source, sizeof(source),
        ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(0). input(1). input(2).\n%s%s", reversed ? peer : seed,
        reversed ? seed : peer);
    context_t pair[2] = {{.map = true, .trace_ints = true},
                         {.map = true, .trace_ints = true}};
    for (unsigned c = 0; c < 2; c++) {
        open_session(&pair[c], source, c != 0, true);
        if (partial) {
            wl_col_session_t *session = COL_SESSION(pair[c].session);
            col_rel_t *delta = col_rel_new_like("$d$input",
                    session_find_rel(session, "input"));
            int64_t one = 1;
            bool denied = false;
            CHECK(delta && !col_rel_append_rows_atomic(delta, &one, 1, 1,
                &denied) && !session_add_rel(session, delta));
        }
        pair[c].fail = true;
        CHECK(step(pair[c].session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
            && !strcmp(pair[c].seen, "2") && !pair[c].events);
        pair[c].fail = false;
    }
    compare_unary_arms(&pair[0], &pair[1], filtered || partial ? "22" : "223",
        partial ? 4 : 12, partial ? 1 : 2);
    compare_unary_arms(&pair[0], &pair[1], filtered || partial ? "22" : "223",
        partial ? 4 : 12, 0);
    int64_t three = 3, one = 1;
    for (unsigned c = 0; c < 2;
        c++) CHECK(!wl_session_insert(pair[c].session, "input", &three, 1, 1));
    compare_unary_arms(&pair[0], &pair[1],
        filtered || partial ? "222" : "223234", partial ? 4 : 28,
        partial ? 0 : 1);
    for (unsigned c = 0; c < 2;
        c++) CHECK(!wl_session_remove(pair[c].session, "input", &one, 1, 1));
    compare_unary_arms(&pair[0], &pair[1],
        partial ? "2222" : filtered ? "222" : "22323434", partial ? 4 : 24,
        partial ? 0 : 1);
    for (unsigned c = 0; c < 2; c++)close_session(&pair[c]);
}

static void
unary_filter_effects(bool feedback_filter)
{
    const char *edb = feedback_filter
        ? "out(x):-input(x),@call(\"test.seed\",x).\n"
        : "out(x):-input(x),@call(\"test.seed\",x),x!=3.\n";
    const char *peer = feedback_filter
        ? "out(x):-out(x),@call(\"test.seed\",x).\n" : "out(x):-out(x).\n";
    char source[256];
    snprintf(source, sizeof(source),
        ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(1). input(2).\n%s%s", edb, peer);
    context_t pair[2] = {{.trace_ints = true}, {.trace_ints = true}};
    for (unsigned c = 0; c < 2;
        c++) open_session(&pair[c], source, c != 0, true);
    compare_unary_arms(&pair[0], &pair[1], feedback_filter ? "1212" : "12", 6,
        2);
    compare_unary_arms(&pair[0], &pair[1], feedback_filter ? "1212" : "12", 6,
        0);
    for (unsigned c = 0; c < 2; c++)close_session(&pair[c]);
}

static void
unary_round_stop(wl_evaluation_control_t *control, uint32_t round, bool changed)
{
    if (round == 3 && changed) {
        visits++;
        CHECK(wl_evaluation_control_charge(control,
            UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

static void
unary_unfiltered(void)
{
    context_t pair[2] = {{0}, {0}};
    for (unsigned c = 0; c < 2;
        c++) open_session(&pair[c], ".decl input(x:int64)\n.decl out(x:int64)\n"
            "input(2).\nout(x):-input(x). out(12/x):-out(x).", c != 0, true);
    compare_unary_arms(&pair[0], &pair[1], "", 68, 2);
    for (unsigned c = 0; c < 2; c++)close_session(&pair[c]);

    context_t loop = {0};
    open_session(&loop, ".decl input(x:int64)\n.decl out(x:int64)\n"
        "out(x):-input(x). out(x+1):-out(x).", true, true);
    CHECK(!step(loop.session));
    col_rel_t *old = session_find_rel(COL_SESSION(loop.session), "out");
    CHECK(old && !old->nrows);
    int64_t one = 1;
    CHECK(!wl_session_insert(loop.session, "input", &one, 1, 1));
    CHECK(!wl_evaluation_control_configure(loop.control, UINT64_C(1000000000)));
    visits = 0;
    wl_columnar_session_test_iteration_checkpoint = unary_round_stop;
    CHECK(step(loop.session) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    wl_columnar_session_test_iteration_checkpoint = NULL;
    CHECK(visits == 1 && !loop.events &&
        old == session_find_rel(COL_SESSION(loop.session),
        "out") && !old->nrows);
    CHECK(!wl_evaluation_control_reset(loop.control) &&
        !wl_evaluation_control_configure(loop.control, 0));
    wl_columnar_eval_serial_test_iteration_limit = 1;
    CHECK(step(loop.session) == EOVERFLOW && !loop.events);
    wl_columnar_eval_serial_test_iteration_limit = 0;
    close_session(&loop);
}

static void
add_named_numeric_delta(wl_col_session_t *col, unsigned kind)
{
    if (kind) {
        col_rel_t *delta = col_rel_new_like("$d$out",
                session_find_rel(col, "input"));
        CHECK(delta);
        if (kind == 4) {
            wirelog_column_type_t type = WIRELOG_TYPE_STRING;
            CHECK(!col_rel_set_column_types(delta, &type, 1));
        }
        int64_t value = kind == 2 ? 2 : 3;
        bool denied = false;
        if (kind >= 2) CHECK(!col_rel_append_rows_atomic(delta, &value, 1, 1,
                &denied));
        CHECK(!session_add_rel(col, delta));
    }
}

static void
numeric_named_head(bool controlled, unsigned kind, bool failure, unsigned rule)
{
    static const char *const rules[] = {
        "out(@call(\"test.seed\",x)):-input(x). out(x):-out(x).",
        "out(x):-input(x). out(@call(\"test.seed\",x)):-out(x).",
        "out(x):-input(x),@call(\"test.seed\",x). out(x):-out(x)."
    };
    char source[256];
    snprintf(source, sizeof(source),
        ".decl input(x:int64)\n.decl out(x:int64)\n"
        "input(1). input(2).\n%s", rules[rule]);
    context_t context = {.map = rule != 2, .trace_ints = true};
    open_session(&context, source, controlled, true);
    wl_col_session_t *col = COL_SESSION(context.session);
    add_named_numeric_delta(col, kind);
    if (kind == 4) {
        CHECK(step(context.session) == ENOTSUP && !context.calls &&
            !context.events
            && session_find_rel(col, "$d$out"));
        close_session(&context); return;
    }
    if (failure) {
        context.fail = true;
        CHECK(step(context.session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
            && !strcmp(context.seen,
            "1") && !context.events && !session_find_rel(col, "$d$out"));
        context.fail = false;
    }
    const char *cold = failure ? "112" : "12";
    CHECK(!step(context.session) && !strcmp(context.seen, cold)
        && !session_find_rel(col, "$d$out"));
    col_rel_t *out = session_find_rel(col, "out");
    CHECK(out && out->ncols == 1 && out->nrows == 2 && out->columns[0][0] == 1
        && out->columns[0][1] == 2 && context.events == 2
        && context.changes[1] == 1 && context.changes[2] == 1 &&
        !context.changes[3]);
    context.events = 0;
    CHECK(!step(context.session) && !strcmp(context.seen,
        cold) && !context.events);
    int64_t two = 2;
    CHECK(!wl_session_remove(context.session, "input", &two, 1, 1));
    unsigned before = context.calls;
    CHECK(!step(context.session) && !strcmp(context.seen + before, "1")
        && context.events == 1 && context.changes[1] == 1
        && !context.changes[2] && !context.changes[3] && !session_find_rel(col,
        "$d$out"));
    out = session_find_rel(col, "out");
    CHECK(out && out->nrows == 1 && out->columns[0][0] == 1);
    close_session(&context);
}

static void
numeric_named_snapshot(bool controlled, bool observed, bool insertion,
    unsigned kind,
    bool failure, bool feedback)
{
    const char *source = feedback
        ? ".decl input(x:int64)\n.decl out(x:int64)\ninput(1). input(2).\n"
        "out(x):-input(x). out(@call(\"test.seed\",x)):-out(x)."
        : ".decl input(x:int64)\n.decl out(x:int64)\ninput(1). input(2).\n"
        "out(@call(\"test.seed\",x)):-input(x). out(x):-out(x).";
    context_t context = {.map = true, .trace_ints = true};
    open_session(&context, source, controlled, observed);
    wl_col_session_t *col = COL_SESSION(context.session);
    snapshot_rows_t rows;
    if (insertion) {
        CHECK(!collect_snapshot(&context, &rows) && rows.mask == 6
            && !strcmp(context.seen, "12"));
        context.calls = 0;
        memset(context.seen, 0, sizeof(context.seen));
        int64_t four = 4;
        CHECK(!wl_session_insert(context.session, "input", &four, 1, 1));
    }
    add_named_numeric_delta(col, kind);
    col_rel_t *prior = session_find_rel(col, "$d$out");
    bool suffix = observed && insertion;
    if (failure) {
        context.fail = true;
        CHECK(collect_snapshot(&context,
            &rows) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
            && !rows.count && !strcmp(context.seen, suffix ? "4" : "1")
            && session_find_rel(col, "$d$out") == (suffix ? prior : NULL));
        context.fail = false;
    }
    const char *trace = failure ? (suffix ? "4124" : insertion ? "1124" : "112")
        : (suffix ? "4" : insertion ? "124" : "12");
    col_rel_t *retained = suffix && !failure ? prior : NULL;
    unsigned mask = insertion ? 22 : 6;
    CHECK(!collect_snapshot(&context,
        &rows) && rows.mask == mask && !strcmp(context.seen, trace)
        && session_find_rel(col, "$d$out") == retained && !context.events);
    CHECK(!collect_snapshot(&context,
        &rows) && rows.mask == mask && !strcmp(context.seen, trace)
        && session_find_rel(col, "$d$out") == retained && !context.events);
    close_session(&context);
}

static void
prior_delta(const char *name, const int64_t *row, uint32_t width, int sign,
    void *data)
{
    if (!strcmp(name, "out")) event(name, row, width, sign, data);
    else CHECK(!strcmp(name, "pre"));
}

static void
inferred_prior(unsigned lane, bool observed)
{
    const char *programs[] = {
        ".decl input(x:int64)\n.decl out(x:int64)\ninput(1).\n"
        "pre(x):-input(x). out(x+1):-pre(x). out(@call(\"test.seed\",x)):-out(x).",
        ".decl input(x:string)\n.decl out(x:int64)\ninput(\"abc\").\n"
        "pre(x):-input(x). out(strlen(x)):-pre(x). out(@call(\"test.seed\",x)):-out(x).",
        ".decl input(k:int64,x:float)\n.decl out(x:int64)\ninput(1,1.5).\n"
        "pre(k,x):-input(k,x). out(k+1):-pre(k,x). out(@call(\"test.seed\",x)):-out(x)."
    };
    context_t ctx[2] = {{.map = true, .trace_ints = true},
                        {.map = true, .trace_ints = true}};
    uint32_t width = lane == 2 ? 2 : 1;
    int64_t old_value = lane == 1 ? 3 : 2;
    for (unsigned side = 0; side < 2; side++) {
        open_session(&ctx[side], programs[lane], side != 0, false);
        if (observed) wl_session_set_delta_cb(ctx[side].session, prior_delta,
                &ctx[side]);
        const wl_plan_idb_schema_t *prior = NULL;
        for (uint32_t i = 0; i < ctx[side].plan->idb_schema_count; i++)
            if (!strcmp(ctx[side].plan->idb_schemas[i].name, "pre"))
                prior = &ctx[side].plan->idb_schemas[i];
        CHECK(prior && !prior->declared && prior->width == width);
        /* #2520: only a FLOAT lane requires a typed placeholder. */
        if (lane == 2) {
            CHECK(prior->column_types
                && prior->column_types[0] == WIRELOG_TYPE_INT64
                && prior->column_types[1] == WIRELOG_TYPE_FLOAT);
        } else {
            CHECK(!prior->column_types);
        }
        CHECK(!step(ctx[side].session) && ctx[side].calls == 1
            && ctx[side].changes[old_value] == (int)observed);
        wl_col_session_t *s = COL_SESSION(ctx[side].session);
        col_rel_t *pre = session_find_rel(s, "pre"),
            *out = session_find_rel(s, "out");
        CHECK(pre && pre->ncols == width && pre->column_types &&
            pre->column_types[width-1]
            == (lane == 2 ? WIRELOG_TYPE_FLOAT : lane ==
            1 ? WIRELOG_TYPE_STRING : WIRELOG_TYPE_INT64));
        CHECK(out && out->nrows == 1 && out->columns[0][0] == old_value);
        col_relation_snapshot_t before = wl_columnar_relation_snapshot(out);
        int64_t row[] = {lane == 1 ? wl_intern_put(ctx[side].plan->intern,
                             "abcde") : 4, 0};
        if (lane == 2) {
            double value = -2.5;
            memcpy(&row[1], &value, sizeof(value));
        }
        CHECK(!wl_session_insert(ctx[side].session, "input", row, 1, width));
        ctx[side].events = 0;
        if (side) {
            visits = 0; exhaust = false;
            CHECK(!wl_evaluation_control_configure(ctx[side].control,
                UINT64_C(1000000000)));
            wl_columnar_expr_test_checkpoint = stop_callback;
            CHECK(step(ctx[side].session) == WL_EVALUATION_CONTROL_CANCELLED
                && visits && ctx[side].calls == 1 && !ctx[side].events);
            wl_columnar_expr_test_checkpoint = NULL;
            CHECK(!wl_evaluation_control_reset(ctx[side].control)
                && !wl_evaluation_control_configure(ctx[side].control, 0));
        }
        ctx[side].fail = true;
        CHECK(step(ctx[side].session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE &&
            !ctx[side].events);
        if (side) CHECK(out == session_find_rel(s, "out") &&
                wl_columnar_relation_snapshot_equal(before,
                wl_columnar_relation_snapshot(out)));
        ctx[side].fail = false;
        CHECK(!step(ctx[side].session));
        out = session_find_rel(s, "out");
        CHECK(out && out->nrows == 2 && out->columns[0][0] == old_value
            && out->columns[0][1] == 5 &&
            ctx[side].changes[5] == (int)observed);
        CHECK(!wl_session_remove(ctx[side].session, "input", row, 1, width)
            && !step(ctx[side].session));
        out = session_find_rel(s, "out");
        CHECK(out && out->nrows == 1 && out->columns[0][0] == old_value &&
            !ctx[side].changes[5]);
    }
    CHECK(!strcmp(ctx[0].seen, ctx[1].seen));
    close_session(&ctx[0]); close_session(&ctx[1]);
}

static void
reject_prior_lane(bool strings)
{
    const char *source = strings ?
        ".decl input(x:string)\n.decl out(x:int64)\ninput(\"abc\").\n"
        "pre(x):-input(x). out(strlen(x)):-pre(x). out(x):-out(x)." :
        ".decl input(k:int64,x:float)\n.decl out(x:int64)\ninput(1,1.5).\n"
        "pre(k,x):-input(k,x). out(k+1):-pre(k,x),x>0.0. out(x):-out(x).";
    context_t ctx = {0};
    open_session(&ctx, source, true, false);
    const wl_plan_stratum_t *stratum = &ctx.plan->strata[1];
    const wl_plan_body_t *body = &stratum->bodies[0];
    const wl_plan_relation_t *head = &stratum->relations[0];
    CHECK(body->op_count == head->op_count && body->op_count > 1
        && body->ops[0].op == WL_PLAN_OP_VARIABLE
        && !strcmp(body->ops[0].relation_name, "pre"));
    /* Exercise the FLOAT lane in a comparison, keeping the output integral. */
    const wl_plan_op_t *op = &head->ops[1], *copy = &body->ops[1];
    CHECK(op->op == copy->op
        && op->op == (strings ? WL_PLAN_OP_MAP : WL_PLAN_OP_FILTER));
    const wl_plan_expr_buffer_t *original = strings ? op->map_exprs
        : &op->filter_expr;
    const wl_plan_expr_buffer_t *lowered = strings ? copy->map_exprs
        : &copy->filter_expr;
    CHECK(original && lowered && original->size && lowered->size
        && original->data && lowered->data);
    uint8_t saved = original->data[0];
    CHECK(saved == lowered->data[0] && (strings
        ? saved == WL_PLAN_EXPR_VAR || saved == WL_PLAN_EXPR_VAR_STRING
        : saved == WL_PLAN_EXPR_VAR_FLOAT));
    original->data[0] = lowered->data[0] =
        strings ? WL_PLAN_EXPR_VAR_FLOAT : WL_PLAN_EXPR_VAR_STRING;
    CHECK(step(ctx.session) == ENOTSUP);
    wl_col_session_t *s = COL_SESSION(ctx.session);
    col_rel_t *pre = session_find_rel(s, "pre"),
        *out = session_find_rel(s, "out");
    CHECK((!pre || !pre->nrows) && (!out || !out->nrows));
    /* With the actual materialized lane, these same two tapes validate. */
    original->data[0] = lowered->data[0] =
        strings ? WL_PLAN_EXPR_VAR_STRING : WL_PLAN_EXPR_VAR_FLOAT;
    CHECK(!step(ctx.session));
    out = session_find_rel(s, "out");
    CHECK(out && out->nrows == 1 && out->columns[0][0] == (strings ? 3 : 2));
    original->data[0] = lowered->data[0] = saved;
    close_session(&ctx);
}

static void
inferred_prior_join(bool controlled)
{
    const char *source = ".decl input(x:int64)\n.decl edge(k:int64,s:string)\n"
        ".decl out(x:int64)\ninput(1). edge(1,\"abc\").\n"
        "pre(k,s):-edge(k,s). out(x):-input(x). out(strlen(s)):-out(x),pre(x,s).";
    context_t ctx = {0};
    open_session(&ctx, source, controlled, false);
    wl_col_session_t *col = COL_SESSION(ctx.session);
    for (unsigned turn = 0; turn < 3; turn++) {
        int64_t edge[] = {3, wl_intern_put(ctx.plan->intern, "abcde")};
        if (turn == 1) CHECK(!wl_session_insert(ctx.session, "edge", edge, 1,
                2));
        if (turn == 2) CHECK(!wl_session_remove(ctx.session, "edge", edge, 1,
                2));
        CHECK(!step(ctx.session));
        col_rel_t *pre = session_find_rel(col, "pre");
        col_rel_t *out = session_find_rel(col, "out");
        CHECK(pre && pre->ncols == 2 && pre->column_types &&
            pre->column_types[0] == WIRELOG_TYPE_INT64
            && pre->column_types[1] == WIRELOG_TYPE_STRING);
        CHECK(out && out->nrows == (turn == 1 ? 3u : 2u) &&
            out->columns[0][0] == 1
            && out->columns[0][1] == 3 &&
            (turn != 1 || out->columns[0][2] == 5));
    }
    close_session(&ctx);
}

int main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "inferred-prior")) {
        for (unsigned lane = 0; lane < 3; lane++)
            for (unsigned observed = 0; observed < 2; observed++)
                inferred_prior(lane, observed != 0);
        reject_prior_lane(false); reject_prior_lane(true);
        inferred_prior_join(false); inferred_prior_join(true);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "unary-arms")) {
        for (unsigned f = 0; f < 2;
            f++) for (unsigned r = 0; r < 2; r++) for (unsigned partial = 0;
                    partial < 2; partial++)
                    unary_arm_history(f != 0, r != 0, partial != 0);
        unary_filter_effects(false); unary_filter_effects(true);
        unary_unfiltered(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "snapshot")) {
        for (unsigned controlled = 0; controlled < 2; controlled++)
            for (unsigned observed = 0; observed < 2; observed++)
                for (unsigned mode = INSERT_NEW;
                    mode <= (controlled ? LIMIT_INSERT : CALLBACK_ERROR);
                    mode++)
                    recursive_snapshot_history(controlled, observed,
                        (enum snapshot_case)mode);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "join-right")) {
        for (unsigned string_key = 0; string_key < 2; ++string_key) {
            recursive_join_right_predicate(string_key != 0, false, 0);
            for (unsigned mismatch = 0; mismatch < 3; ++mismatch)
                recursive_join_right_predicate(string_key != 0, true, mismatch);
        }
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "scalar-domains")) {
        for (unsigned mode = 0; mode < 3; mode++)
            for (unsigned controlled = 0; controlled < 2; controlled++)
                for (unsigned observed = 0; observed < 2; observed++){
                    mixed_input_history(mode, controlled != 0, observed != 0);
                    recursive_input_types(mode, controlled != 0, observed != 0);
                }
        scalar_domains(); recursive_replace_stop(false);
        recursive_replace_stop(true); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "map")) {
        map_stamp_contention();
        map_stamp_failure(false);
        map_stamp_failure(true);
        map_refusals();
        for (unsigned kind = 0; kind < 4; kind++)
            for (unsigned c = 0; c < 2; c++)
                for (unsigned o = 0; o < 2; o++)
                    for (unsigned r = 0; r < 2; r++)
                        map_history(kind, c, o, r);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "numeric-named-snapshot")) {
        for (unsigned c = 0; c < 2; c++)
            for (unsigned observed = 0; observed < 2; observed++)
                for (unsigned insert = 0; insert < 2; insert++)
                    for (unsigned kind = 0; kind < 4; kind++)
                        for (unsigned fail = 0; fail < 2; fail++)
                            for (unsigned feedback = 0; feedback < 2;
                                feedback++)
                                numeric_named_snapshot(c != 0, observed != 0,
                                    insert != 0,
                                    kind, fail != 0, feedback != 0);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "numeric-named")) {
        for (unsigned c = 0; c < 2; c++)
            for (unsigned rule = 0; rule < 3; rule++)
                for (unsigned kind = 0; kind < 4; kind++)
                    for (unsigned failure = 0; failure < 2; failure++)
                        numeric_named_head(c != 0, kind, failure != 0, rule);
        numeric_named_head(true, 4, false, 0);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "named-peer")) {
        for (unsigned c = 0; c < 2; c++)
            for (unsigned kind = 0; kind < 4; kind++)
                for (unsigned heads = 1; heads <= 2; heads++)
                    for (unsigned filter = 0; filter < 3; filter++)
                        for (unsigned fail = 0; fail <= (filter != 0); fail++)
                            named_peer_delta(c != 0, kind, fail != 0, heads,
                                filter);
        return 0;
    }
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
