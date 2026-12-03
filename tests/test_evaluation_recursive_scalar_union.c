/* Multiple occurrences of the same EDB can have distinct expressions and
 * callback order, even when their resulting recursive closure is identical. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog-extension.h"
#include "../wirelog/wirelog.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #x); abort(); } } while (0)

typedef struct {
    wl_session_t *session;
    int64_t arguments[256], stop;
    unsigned calls, events;
    int changes[64];
} history_t;

typedef struct {
    history_t *current;
    unsigned destroyed;
} callback_t;

typedef struct { callback_t *state; unsigned tag; } lane_t;

static int
record(const wirelog_extension_value_t *args, uint32_t count,
    wirelog_extension_value_t *result, void *opaque)
{
    lane_t *lane = opaque;
    history_t *h = lane->state->current;
    CHECK(h && count == 1 && args[0].type == WIRELOG_EXTENSION_VALUE_INT64
        && COL_SESSION(h->session)->callback_session_key == h->session &&
        h->calls < 256);
    int64_t value = args[0].as.int64_value+lane->tag;
    h->arguments[h->calls++] = value;
    if (value == h->stop) return -1;
    result->type = WIRELOG_EXTENSION_VALUE_INT64;
    result->size = sizeof(int64_t);
    result->as.int64_value = value >= 100 ? value-100 : value;
    return 0;
}

static void
destroy(void *opaque)
{
    ((lane_t *)opaque)->state->destroyed++;
}

static void
observe(const char *name, const int64_t *row, uint32_t width, int diff,
    void *opaque)
{
    history_t *h = opaque;
    CHECK(!strcmp(name, "out") && width == 1 && row[0] >= 0 && row[0] < 64
        && (diff == 1 || diff == -1));
    h->changes[row[0]] += diff; h->events++;
}

static void
both(history_t *pair, callback_t *callback, int expected)
{
    for (unsigned side = 0; side < 2; side++) {
        callback->current = &pair[side];
        int rc = EAGAIN;
        for (unsigned n = 0; rc == EAGAIN && n < 1000000;
            n++) rc = wl_session_step(pair[side].session);
        CHECK(rc == expected);
    }
    CHECK(pair[0].calls == pair[1].calls && !memcmp(pair[0].arguments,
        pair[1].arguments,
        pair[0].calls*sizeof(int64_t)) && pair[0].events == pair[1].events &&
        !memcmp(pair[0].changes, pair[1].changes, sizeof(pair[0].changes)));
    if (expected) return;
    col_rel_t *a = session_find_rel(COL_SESSION(pair[0].session), "out"),
        *b = session_find_rel(COL_SESSION(pair[1].session), "out");
    CHECK(a && b && a->ncols == 1 && b->ncols == 1 && a->nrows == b->nrows &&
        a->column_types && b->column_types
        && a->column_types[0] == WIRELOG_TYPE_INT64 &&
        b->column_types[0] == WIRELOG_TYPE_INT64
        && a->sorted_nrows == b->sorted_nrows &&
        !!a->timestamps == !!b->timestamps
        && !memcmp(a->columns[0], b->columns[0], a->nrows*sizeof(int64_t))
        && (!a->timestamps || !memcmp(a->timestamps, b->timestamps,
        a->nrows*sizeof(*a->timestamps)))
        && col_session_get_iteration_count(pair[0].session) ==
        col_session_get_iteration_count(pair[1].session));
    for (unsigned i = 0; i < a->nrows; i++) {
        int64_t row = a->columns[0][i];
        CHECK(row >= 0 && row < 64 && pair[0].changes[row] == 1);
    }
}

static void
run(bool reversed, bool fourth, unsigned delta)
{
    const char *seed =
        fourth ? "out(@call(\"test.union\",x)):-input(x,y),strlen(y)>0.\n" :
        "out(@call(\"test.union\",x)):-input(x),x<9.\n";
    const char *again =
        fourth ? "out(@call(\"test.again\",x)):-input(x,y),x>0,x<8.\n" :
        "out(@call(\"test.again\",x)):-input(x),x>0,x<8.\n";
    const char *feedback = "out(@call(\"test.feedback\",x)):-out(x),x<10.\n";
    char program[640];
    const char *facts =
        fourth ?
        ".decl input(x:int64,y:string)\ninput(1,\"abcdefghijklmnopqrst\"). input(2,\"abcdefghijklmnopqrst\").\n"
        :
        ".decl input(x:int64)\ninput(1). input(2).\n";
    snprintf(program, sizeof(program), ".decl out(x:int64)\n%s%s%s%s%s", facts,
        reversed?feedback:seed, again, reversed?seed:feedback,
        fourth?"out(x+strlen(y)):-input(x,y),x>0.":"");
    callback_t callback = {0}; history_t pair[2] = {0};
    uint32_t argument = WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .arity = 1, .argument_types = &argument,
        .result_type = WIRELOG_EXTENSION_VALUE_INT64,
        .invoke = record, .destroy = destroy
    };
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    lane_t lanes[] = {{&callback, 0}, {&callback, 10}, {&callback, 100}};
    const char *names[] = {"test.union", "test.again", "test.feedback"};
    CHECK(registry);
    for (unsigned i = 0; i < 3; i++) {
        desc.name = names[i]; desc.user_data = &lanes[i];
        CHECK(!wirelog_extension_register(registry, &desc));
    }
    wirelog_extension_snapshot_t *snapshot =
        wirelog_extension_snapshot_acquire(registry);
    wirelog_error_t error;
    wirelog_program_t *parsed = wirelog_parse_string(program, &error);
    wl_plan_t *plan = NULL;
    CHECK(parsed && snapshot && !wl_plan_from_program_with_snapshot(parsed,
        snapshot, &plan));
    CHECK(plan->edb_count == 1 && plan->stratum_count == 1 &&
        plan->strata[0].is_recursive);
    const wl_plan_body_t *body = plan->strata[0].bodies;
    unsigned variables = 0, filters = 0;
    for (uint32_t i = 0; i < body->op_count; i++) {
        variables += body->ops[i].op == WL_PLAN_OP_VARIABLE;
        filters += body->ops[i].op == WL_PLAN_OP_FILTER;
    }
    CHECK(variables == (fourth?4u:3u) && filters == (fourth?5u:4u));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    for (unsigned side = 0; side < 2; side++) {
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = side?control:NULL;
        CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
            plan, 1, snapshot, &options, &pair[side].session));
        CHECK(!wl_session_load_facts(pair[side].session, parsed));
        wl_col_session_t *s = COL_SESSION(pair[side].session);
        if (delta) {
            col_rel_t *d = col_rel_new_like("$d$input",
                    session_find_rel(s, "input"));
            int64_t two[] = {2,
                             wl_intern_get(plan->intern,
                                 "abcdefghijklmnopqrst")}; bool denied = false;
            CHECK(d && (delta != 2 || !col_rel_append_rows_atomic(d, two, 1,
                fourth ? 2 : 1, &denied)) && !session_add_rel(s, d));
        }
        wl_session_set_delta_cb(pair[side].session, observe, &pair[side]);
        pair[side].stop = delta == 2?12:11;
    }
    for (unsigned i = 0; i < 3;
        i++) CHECK(!wirelog_extension_unregister(registry, names[i]));
    wirelog_extension_snapshot_release(snapshot);
    /* Alter one occurrence on just one immutable tape. The controlled host
     * must refuse before any callback, even in an earlier valid arm. */
    if (!delta && !fourth) {
        const wl_plan_op_t *ops =
            reversed ? body->ops : plan->strata[0].relations[0].ops;
        uint32_t i = body->op_count;
        while (i && ops[i-1].op != WL_PLAN_OP_FILTER)i--;
        CHECK(i);
        wl_plan_expr_buffer_t predicate = ops[i-1].filter_expr;
        CHECK(predicate.size && predicate.data);
        uint8_t *tag = &predicate.data[predicate.size-1];
        uint8_t saved = *tag;
        *tag = WL_PLAN_EXPR_ARITH_SUB;
        callback.current = &pair[1];
        int rc = EAGAIN;
        for (unsigned j = 0; rc == EAGAIN && j < 1000000;
            j++) rc = wl_session_step(pair[1].session);
        CHECK(rc == ENOTSUP && !pair[1].calls && !pair[1].events &&
            !session_find_rel(COL_SESSION(pair[1].session), "out"));
        *tag = saved;
    }
    both(pair, &callback, WL_COLUMNAR_EXPR_CALLBACK_FAILURE);
    CHECK(!pair[0].events && pair[0].calls == (reversed?1u:delta == 2?2u:3u));
    CHECK(pair[0].arguments[pair[0].calls-1] == pair[0].stop);
    if (!reversed) {
        CHECK(pair[0].arguments[0] == (delta == 2 ? 2 : 1));
        if (delta != 2)CHECK(pair[0].arguments[1] == 2);
    }
    for (unsigned side = 0; side < 2; side++) pair[side].stop = -1;
    both(pair, &callback, 0);
    CHECK(pair[0].changes[2] && pair[0].changes[12] &&
        (!!pair[0].changes[1] == (delta != 2)));
    CHECK(pair[0].events == (fourth?3u:2u)*(delta == 2?1:2));
    unsigned calls = pair[0].calls, events = pair[0].events;
    both(pair, &callback, 0);
    CHECK(pair[0].calls == calls && pair[0].events == events);
    int64_t three[] = {3, wl_intern_get(plan->intern, "abcdefghijklmnopqrst")};
    for (unsigned side = 0; side < 2;
        side++) CHECK(!wl_session_insert(pair[side].session, "input", three, 1,
            fourth ? 2 : 1));
    both(pair, &callback, 0);
    CHECK(!!pair[0].changes[3] == (delta != 2) &&
        !!pair[0].changes[13] == (delta != 2));
    for (unsigned side = 0; side < 2; side++)
        CHECK(!wl_session_remove(pair[side].session, "input", three, 1,
            fourth ? 2 : 1));
    both(pair, &callback, 0);
    CHECK(!pair[0].changes[3] && !pair[0].changes[13]);
    for (unsigned side = 0; side < 2;
        side++) CHECK(!wl_session_try_destroy(&pair[side].session));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(parsed);
    CHECK(callback.destroyed == 3 &&
        !wirelog_extension_registry_destroy(registry));
}

int main(void)
{
    for (unsigned reversed = 0; reversed < 2; reversed++) {
        for (unsigned fourth = 0; fourth < 2; fourth++) {
            for (unsigned delta = 0; delta < 3; delta++)
                run(reversed != 0, fourth != 0, delta);
        }
    }
    return 0;
}
