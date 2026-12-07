/* The winning value for group 3 arrives in different recursive rounds. */
#include "../wirelog/wirelog.h"
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/intern.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #x); abort(); } } while (0)

typedef struct {
    unsigned ai, seen;
    wirelog_column_type_t type;
    bool maximum;
    const wl_intern_t *intern;
} results_t;

static void
check_row(const char *name, const int64_t *row, uint32_t width, void *payload)
{
    if (strcmp(name, "out")) return;
    results_t *result = payload;
    CHECK(width == 3);
    unsigned ai = result->ai;
    int64_t group = row[ai == 0 ? 1 : 0];
    CHECK(group >= 1 && group <= 4 && row[ai == 2 ? 1 : 2] == 11);
    unsigned bit = 1u << (unsigned)(group - 1);
    CHECK(!(result->seen & bit));
    result->seen |= bit;
    bool from_four = group == 4 || (group == 3 &&
        (result->type ==
        WIRELOG_TYPE_STRING ? !result->maximum : result->maximum));
    if (result->type == WIRELOG_TYPE_STRING) {
        const char *s = wl_intern_reverse(result->intern, row[ai]);
        CHECK(s && !strcmp(s, from_four ? "alpha" : "zulu"));
    } else if (result->type == WIRELOG_TYPE_FLOAT)
        CHECK(wl_columnar_float_from_bits(row[ai]) ==
            (from_four ? -2.0 : -7.0));
    else CHECK(row[ai] == (from_four ? -2 : -7));
}

static void
run(const char *type, unsigned ai, bool maximum, wirelog_column_type_t lane)
{
    const char *fn = maximum ? "max(v)" : "min(v)";
    const char *schemas[] = {"v:%s,x:int64,k:int64", "x:int64,v:%s,k:int64",
                             "x:int64,k:int64,v:%s"};
    const char *heads[] = {"%s,%s,k", "%s,%s,k", "%s,k,%s"};
    char schema[128], base[64], recur[64], previous[64], source[1024];
    snprintf(schema, sizeof(schema), schemas[ai], type);
    snprintf(base, sizeof(base), heads[ai], ai ? "x" : fn, ai ? fn : "x");
    snprintf(recur, sizeof(recur), heads[ai], ai ? "z" : fn, ai ? fn : "z");
    snprintf(previous, sizeof(previous), heads[ai], ai ? "y" : "v",
        ai ? "v" : "y");
    const char *first = lane == WIRELOG_TYPE_STRING ? "\"zulu\"" :
        lane == WIRELOG_TYPE_FLOAT ? "-7.0" : "-7";
    const char *second = lane == WIRELOG_TYPE_STRING ? "\"alpha\"" :
        lane == WIRELOG_TYPE_FLOAT ? "-2.0" : "-2";
    snprintf(source, sizeof(source),
        ".decl edges(x:int64,y:int64)\n.decl seed(x:int64,k:int64,v:%s)\n"
        ".decl out(%s)\nedges(1,2). edges(2,3). edges(4,3).\n"
        "seed(1,11,%s). seed(4,11,%s).\nout(%s) :- seed(x,k,v).\n"
        "out(%s) :- out(%s),edges(y,z).\n",
        type, schema, first, second, base, recur, previous);
    wirelog_error_t error;
    wirelog_program_t *prog = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(prog && !wl_plan_from_program(prog, &plan));
    for (unsigned step = 0; step < 2; ++step) {
        wl_evaluation_control_t *control = NULL;
        wl_session_options_t opts;
        wl_session_options_init(&opts);
        CHECK(!wl_evaluation_control_create(0, &control));
        opts.evaluation_control = control;
        wl_session_t *sess = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &opts, &sess) && !wl_session_load_facts(sess, prog));
        if (step) {
            int rc;
            do {
                rc = wl_session_step(sess);
            } while (rc == EAGAIN);
            CHECK(!rc);
        }
        results_t result = {ai, 0, lane, maximum,
                            wirelog_program_get_intern(prog)};
        CHECK(!wl_session_snapshot(sess, check_row,
            &result) && result.seen == 15);
        const col_rel_t *out = session_find_rel(COL_SESSION(sess), "out");
        CHECK(out && out->ncols == 3 && out->column_types);
        for (unsigned c = 0; c < 3; ++c)
            CHECK(out->column_types[c] ==
                (c == ai ? lane : WIRELOG_TYPE_INT64));
        CHECK(!wl_session_try_destroy(&sess));
        wl_evaluation_control_release(control);
    }
    wl_plan_free(plan);
    wirelog_program_free(prog);
}

/* Without a common rule contract the raw engine keeps each rule's winners. */
static void
check_mixed_row(const char *name, const int64_t *row, uint32_t width,
    void *payload)
{
    if (strcmp(name, "out")) return;
    unsigned *rows = payload;
    CHECK(width == 2 && row[0] >= 1 && row[0] <= 4 && row[1] >= 0 &&
        row[1] <= 5);
    unsigned bit = 1u << (unsigned)((row[0]-1)*6 + row[1]);
    CHECK(!(*rows & bit));
    *rows |= bit;
}

static void
check_mixed(const char *source, unsigned expected)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_load_facts(session, program));
    unsigned rows = 0;
    CHECK(!wl_session_snapshot(session, check_mixed_row, &rows));
    CHECK(rows == expected);
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

extern void (*wl_columnar_relation_test_owned_constructor)(
    wl_columnar_relation_constructor_owner_t *, wl_evaluation_control_t *,
    const char *, bool, col_rel_t *);
extern void (*wl_columnar_relation_test_work_checkpoint)(
    wl_evaluation_control_t *, uint64_t);
static wl_columnar_relation_constructor_owner_t *building;
static unsigned target, visits;
static bool stop_partial, stopped;

static void
inside_constructor(wl_evaluation_control_t *control, uint64_t work)
{
    (void)work;
    if (!stopped && building && building->constructor_initialized &&
        building->constructor.names_owned >= 5 &&
        building->constructor.columns_owned >= 5) {
        stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
constructor_boundary(wl_columnar_relation_constructor_owner_t *owner,
    wl_evaluation_control_t *control, const char *name, bool entering,
    col_rel_t *result)
{
    if (strcmp(name, "out")) return;
    if (entering) {
        if (++visits == target && stop_partial) building = owner;
    } else {
        building = NULL;
        if (!stop_partial && visits == target && result) {
            stopped = true;
            wl_evaluation_control_request_cancel(control);
        }
    }
}

static void
check_wide_row(const char *name, const int64_t *row, uint32_t width, void *arg)
{
    if (strcmp(name, "out")) return;
    unsigned *seen = arg;
    CHECK(width == 9 && (row[0] == 1 || row[0] == 2));
    for (unsigned c = 1; c < 8; ++c) CHECK(row[c] == (int64_t)c);
    CHECK(!row[8]);
    unsigned bit = 1u << (unsigned)(row[0] - 1);
    CHECK(!(*seen & bit));
    *seen |= bit;
}

static void
check_created_owner(void)
{
    const char *source =
        ".decl edge(x:int64,y:int64)\n"
        ".decl base(x:int64,a:int64,b:int64,c:int64,d:int64,e:int64,f:int64,g:int64,v:symbol)\n"
        ".decl out(x:int64,a:int64,b:int64,c:int64,d:int64,e:int64,f:int64,g:int64,v:symbol)\n"
        "edge(1,2). base(1,1,2,3,4,5,6,7,\"alpha\").\n"
        "out(x,a,b,c,d,e,f,g,min(v)) :- base(x,a,b,c,d,e,f,g,v).\n"
        "out(y,a,b,c,d,e,f,g,min(v)) :- out(x,a,b,c,d,e,f,g,v),edge(x,y).\n";
    for (target = 1; target <= 2; ++target) {
        for (unsigned partial = 0; partial < 2; ++partial) {
            wl_columnar_memory_resolution_t limit = {
                .budget_bytes = 16u << 20, .usable_bytes = 16u << 20,
                    .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            wl_plan_t *plan = NULL;
            CHECK(program && !wl_plan_from_program(program, &plan));
            wl_session_options_t opts;
            wl_session_options_init(&opts);
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            opts.evaluation_control = control;
            opts.memory_governor =
                wl_columnar_memory_governor_ref_create(&limit);
            CHECK(opts.memory_governor);
            wl_session_t *session = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &opts, &session));
            CHECK(!wl_session_load_facts(session, program));
            unsigned rows = 0;
            stopped = false;
            stop_partial = partial != 0;
            visits = 0;
            wl_columnar_relation_test_work_checkpoint = inside_constructor;
            wl_columnar_relation_test_owned_constructor = constructor_boundary;
            int rc = wl_session_snapshot(session, check_wide_row, &rows);
            wl_columnar_relation_test_owned_constructor = NULL;
            wl_columnar_relation_test_work_checkpoint = NULL;
            CHECK(stopped && rc == WL_EVALUATION_CONTROL_CANCELLED && !rows);
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_session_snapshot(session, check_wide_row,
                &rows) && rows == 3);
            CHECK(!wl_session_try_destroy(&session));
            wl_evaluation_control_release(control);
            wl_plan_free(plan);
            wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(opts.memory_governor)));
            wl_columnar_memory_governor_ref_release(opts.memory_governor);
        }
    }
}

typedef struct {
    unsigned plus, minus, snapshot;
} history_t;

static unsigned
history_bit(const char *name, const int64_t *row, uint32_t width)
{
    if (strcmp(name, "out")) return 0;
    CHECK(width == 2 && row[0] >= 1 && row[0] <= 3);
    CHECK(row[1] == -7 || row[1] == -2);
    return 1u << (unsigned)((row[0]-1)*2 + (row[1] == -2));
}

static void
history_delta(const char *name, const int64_t *row, uint32_t width,
    int32_t diff, void *user)
{
    unsigned bit = history_bit(name, row, width);
    if (!bit) return;
    CHECK(diff == -1 || diff == 1);
    history_t *history = user;
    unsigned *set = diff == 1 ? &history->plus : &history->minus;
    CHECK(!(*set & bit));
    *set |= bit;
}

static void
history_row(const char *name, const int64_t *row, uint32_t width, void *user)
{
    history_t *history = user;
    unsigned bit = history_bit(name, row, width);
    CHECK(!(history->snapshot & bit));
    history->snapshot |= bit;
}

extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);

static void
stop_removal(wl_evaluation_control_t *control, unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index;
    (void)bindings;
    if (phase == 150 && !stopped) {
        stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static int
step_generation(wl_session_t *session)
{
    int rc;
    do {
        rc = wl_session_step(session);
    } while (rc == EAGAIN);
    return rc;
}

static void
signed_history(void)
{
    const char *source =
        ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,v:int64)\n"
        ".decl reach(v:int64,x:int64)\n.decl out(x:int64,v:int64)\n"
        "edge(1,3). edge(2,3). seed(1,-7). seed(2,-2).\n"
        "reach(min(v),x) :- seed(x,v).\n"
        "reach(min(v),y) :- reach(v,x),edge(x,y).\nout(x,v) :- reach(v,x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    opts.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1, &opts,
        &session));
    history_t history = {0};
    wl_session_set_delta_cb(session, history_delta, &history);
    CHECK(!wl_session_load_facts(session, program));
    const int64_t winner[] = {1, -7};
    const unsigned full = 1u|8u|16u, fewer = 8u|32u;
    unsigned before = 0;
    for (unsigned generation = 0; generation < 4; ++generation) {
        history = (history_t){0};
        if (generation == 1) {
            CHECK(!wl_session_remove(session, "seed", winner, 1, 2));
            stopped = false;
            wl_columnar_session_test_observed_transaction_checkpoint =
                stop_removal;
            CHECK(step_generation(session) == WL_EVALUATION_CONTROL_CANCELLED);
            wl_columnar_session_test_observed_transaction_checkpoint = NULL;
            CHECK(stopped && !history.minus && !history.plus);
            const col_rel_t *published = session_find_rel(COL_SESSION(session),
                    "out");
            CHECK(published && published->nrows == 3);
            for (uint32_t r = 0; r < published->nrows; ++r) {
                int64_t row[] = {published->columns[0][r],
                                 published->columns[1][r]};
                history_row("out", row, 2, &history);
            }
            CHECK(history.snapshot == before);
            history.snapshot = 0;
            CHECK(!wl_evaluation_control_reset(control));
        } else if (generation == 2)
            CHECK(!wl_session_insert(session, "seed", winner, 1, 2));
        CHECK(!step_generation(session));
        unsigned expected = generation == 1 ? fewer : full;
        CHECK(!wl_session_snapshot(session, history_row, &history));
        CHECK(history.snapshot == expected &&
            history.plus == (expected & ~before) &&
            history.minus == (before & ~expected));
        before = expected;
    }
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
stop_empty_retirement(wl_evaluation_control_t *control, unsigned phase,
    uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index;
    (void)bindings;
    if (phase == 152 && !stopped) {
        stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
check_undeclared_empty(bool floating)
{
    char source[512];
    snprintf(source, sizeof(source),
        ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,v:%s)\n"
        "edge(1,2).\nout(x,min(v)) :- seed(x,v).\n"
        "out(x,min(v)) :- out(y,v),edge(y,x).\n", floating ? "float" : "int64");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    opts.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1, &opts,
        &session));
    CHECK(!wl_session_load_facts(session, program));
    history_t history = {0};
    wl_session_set_delta_cb(session, history_delta, &history);
    stopped = false;
    wl_columnar_session_test_observed_transaction_checkpoint =
        stop_empty_retirement;
    CHECK(step_generation(session) == WL_EVALUATION_CONTROL_CANCELLED);
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    CHECK(stopped && !history.plus && !history.minus &&
        !session_find_rel(COL_SESSION(session), "out"));
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!step_generation(session) && !session_find_rel(COL_SESSION(session),
        "out"));
    CHECK(!wl_session_snapshot(session, history_row,
        &history) && !history.snapshot);
    int64_t input[2] = {1, floating ? wl_columnar_float_to_bits(-7.) : -7};
    CHECK(!wl_session_insert(session, "seed", input, 1, 2));
    if (floating) {
        CHECK(step_generation(session) == EINVAL && !history.plus &&
            !history.minus);
        CHECK(!session_find_rel(COL_SESSION(session), "out"));
    } else {
        CHECK(!step_generation(session));
        CHECK(!wl_session_snapshot(session, history_row, &history));
        CHECK(history.snapshot == 5 && history.plus == 5 && !history.minus);
    }
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
policy_delta(const char *name, const int64_t *row, uint32_t width,
    int32_t diff, void *data)
{
    if (strcmp(name, "out")) return;
    CHECK(diff == 1);
    check_row(name, row, width, data);
}

static void
check_join_policy(bool strict)
{
    const char *source =
        ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,k:int64,v:int64)\n"
        ".decl r(x:int64,v:int64,k:int64)\n.decl out(x:int64,v:int64,k:int64)\n"
        "edge(1,2). edge(2,3). edge(4,3). seed(1,11,-7). seed(4,11,-2).\n"
        "r(x,min(v),k) :- seed(x,k,v).\nr(y,min(v),k) :- r(x,v,k),edge(x,y).\n"
        "out(x,v,k) :- r(x,v,k).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    for (unsigned controlled = 0; controlled < 2; ++controlled)
        for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
            wl_session_options_t opts;
            wl_session_options_init(&opts);
            wl_evaluation_control_t *control = NULL;
            if (controlled) CHECK(!wl_evaluation_control_create(0, &control));
            opts.evaluation_control = control;
            wl_session_t *session = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &opts, &session) && !wl_session_load_facts(session,
                program));
            wl_col_session_t *backend = COL_SESSION(session);
            CHECK(strict ? backend->join_batch_bytes == 8192 &&
                backend->join_batch_strict
                : backend->join_output_limit == 1);
            results_t rows = {1, 0, WIRELOG_TYPE_INT64, false, plan->intern};
            results_t events = rows;
            wl_session_set_delta_cb(session, policy_delta, &events);
            int rc = snapshot ? wl_session_snapshot(session, check_row, &rows)
                : step_generation(session);
            CHECK(rc == (strict ? ENOTSUP : EOVERFLOW) && !rows.seen);
            if (controlled) {
                CHECK(!events.seen);
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(control, &report) &&
                    report.result == rc && !report.stop_reason);
                CHECK(!wl_evaluation_control_reset(control));
                backend->join_batch_strict = false;
                backend->join_output_limit = 64;
                if (snapshot) CHECK(wl_session_step(session) == EBUSY);
                else CHECK(!step_generation(session));
                CHECK(!wl_session_snapshot(session, check_row,
                    &rows) && rows.seen == 15 &&
                    events.seen == 15);
                events.seen = 0;
                CHECK(!step_generation(session) && !events.seen);
            }
            CHECK(!wl_session_try_destroy(&session));
            wl_evaluation_control_release(control);
        }
    wl_plan_free(plan);
    wirelog_program_free(program);
}

int
main(int argc, char **argv)
{
    if (argc == 2 && (!strcmp(argv[1], "cap") || !strcmp(argv[1], "strict"))) {
        check_join_policy(!strcmp(argv[1], "strict"));
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "empty")) {
        check_undeclared_empty(false);
        check_undeclared_empty(true);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "history")) {
        signed_history();
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "owner")) {
        check_created_owner();
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "batch")) {
        run("int64", 1, false, WIRELOG_TYPE_INT64);
        run("symbol", 0, true, WIRELOG_TYPE_STRING);
        return 0;
    }
    CHECK(argc == 1);
    for (unsigned ai = 0; ai < 3; ++ai)
        for (unsigned max = 0; max < 2; ++max) {
            run("int64", ai, max != 0, WIRELOG_TYPE_INT64);
            run("float", ai, max != 0, WIRELOG_TYPE_FLOAT);
            run("symbol", ai, max != 0, WIRELOG_TYPE_STRING);
        }
    check_mixed(
        ".decl edge(x:int64,y:int64)\n"
        ".decl out(x:int64,l:int64)\n"
        "edge(1,2). edge(2,3). edge(3,4).\n"
        "out(x,min(x)) :- edge(x,y).\n"
        "out(y,max(y)) :- edge(x,y).\n"
        "out(x,min(l)) :- out(y,l),edge(y,x).\n",
        2u | (6u << 6) | (14u << 12) | (30u << 18));
    check_mixed(
        ".decl edge(x:int64,y:int64)\n"
        ".decl out(x:int64,l:int64)\n"
        "edge(1,2). edge(2,3). edge(3,4).\n"
        "out(x,min(x)) :- edge(x,y).\n"
        "out(y,max(y)) :- edge(x,y).\n"
        "out(x,min(l)) :- out(y,l),edge(y,x).\n"
        "out(x,max(l)) :- out(y,l),out(y,m),edge(y,x).\n",
        2u | (6u << 6) | (14u << 12) | (30u << 18));
    check_mixed(
        ".decl edge(x:int64,y:int64)\n"
        ".decl sym(x:int64,v:symbol)\n"
        ".decl num(x:int64,v:int64)\n"
        "sym(1,\"zz\"). sym(1,\"aa\"). num(1,5). num(1,9).\n"
        "edge(1,2).\n"
        "out(x,min(v)) :- sym(x,v).\n"
        "out(x,min(v)) :- num(x,v).\n"
        "out(x,min(v)) :- out(y,v),edge(y,x).\n",
        34u | (2u << 6));
    check_mixed(
        ".decl edge(x:int64,y:int64)\n"
        ".decl base(x:int64,v:symbol)\n"
        ".decl out(x:int64,v:symbol)\n"
        "edge(1,2). edge(2,3). base(1,\"zulu\"). base(1,\"alpha\").\n"
        "out(x,min(v)) :- base(x,v).\n"
        "out(x,max(v)) :- base(x,v).\n"
        "out(x,min(v)) :- out(y,v),edge(y,x).\n",
        3u | (2u << 6) | (2u << 12));
    return 0;
}
