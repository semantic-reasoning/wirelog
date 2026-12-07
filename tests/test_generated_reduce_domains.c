/* Literal rows for each grouping, operand, function and output position. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/intern.h"
#include "../wirelog/session.h"
#include "../wirelog/wirelog.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #x); abort(); } } while (0)

typedef struct {
    const char *function, *operand;
    wirelog_column_type_t input, output;
    /* Complete input, first group and second group. Strings use intern IDs. */
    double answers[3];
} aggregate_t;

static const aggregate_t cases[] = {
    {"count", "v", WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64, {4, 3, 1}},
    {"sum", "v", WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64, {11, 8, 3}},
    {"min", "v", WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64, {-4, -4, 3}},
    {"max", "v", WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64, {6, 6, 3}},
    {"count", "v", WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_INT64, {4, 3, 1}},
    {"sum", "v", WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_FLOAT, {11, 8, 3}},
    {"min", "v", WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_FLOAT, {-4, -4, 3}},
    {"max", "v", WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_FLOAT, {6, 6, 3}},
    {"average", "v", WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_FLOAT,
     {2.75, 8.0/3.0, 3}},
    {"count", "v", WIRELOG_TYPE_STRING, WIRELOG_TYPE_INT64, {4, 3, 1}},
    {"sum", "v", WIRELOG_TYPE_STRING, WIRELOG_TYPE_INT64, {4, 2, 2}},
    {"min", "v", WIRELOG_TYPE_STRING, WIRELOG_TYPE_INT64, {1, 1, 2}},
    {"max", "v", WIRELOG_TYPE_STRING, WIRELOG_TYPE_INT64, {0, 0, 2}},
    {"sum", "strlen(v)", WIRELOG_TYPE_STRING, WIRELOG_TYPE_INT64, {18, 14, 4}},
    {"sum", "v + 1", WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64, {15, 11, 4}}
};

static unsigned reduce_actions;

static void
count_reduce_action(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)control;
    (void)phase;
    (void)progress;
    ++reduce_actions;
}

static const char *
spelling(wirelog_column_type_t type)
{
    if (type == WIRELOG_TYPE_FLOAT) return "float";
    if (type == WIRELOG_TYPE_STRING) return "symbol";
    return "int64";
}

typedef struct {
    const aggregate_t *aggregate;
    unsigned width, value, seen;
    int64_t keys[2];
} result_t;

static void
collect(const char *name, const int64_t *row, uint32_t width, void *data)
{
    if (strcmp(name, "out")) return;
    result_t *result = data;
    CHECK(width == result->width);
    unsigned group = 0;
    if (width == 2) {
        int64_t key = row[1-result->value];
        CHECK(key == result->keys[0] || key == result->keys[1]);
        group = key == result->keys[0] ? 1 : 2;
    }
    unsigned bit = 1u << group;
    CHECK(!(result->seen & bit));
    result->seen |= bit;
    const aggregate_t *agg = result->aggregate;
    double answer = agg->answers[group];
    if (agg->output == WIRELOG_TYPE_FLOAT)
        CHECK(wl_columnar_float_from_bits(row[result->value]) == answer);
    else CHECK(row[result->value] == (int64_t)answer);
}

static void
exercise(const aggregate_t *agg, wirelog_column_type_t key_type,
    unsigned layout)
{
    char measure[64], head[80], declaration[80], source[512];
    snprintf(measure, sizeof(measure), "%s(%s)", agg->function, agg->operand);
    snprintf(head, sizeof(head), "%s%s%s", layout == 1 ? "g," : "",
        measure, layout == 2 ? ",g" : "");
    const char *result_type = agg->input == WIRELOG_TYPE_STRING &&
        (!strcmp(agg->function, "min") || !strcmp(agg->function, "max")) ?
        "symbol" : spelling(agg->output);
    if (layout == 1) snprintf(declaration, sizeof(declaration), "g:%s,v:%s",
            spelling(key_type), result_type);
    else if (layout == 2) snprintf(declaration, sizeof(declaration),
            "v:%s,g:%s", result_type, spelling(key_type));
    else snprintf(declaration, sizeof(declaration), "v:%s", result_type);
    snprintf(source, sizeof(source),
        ".decl seed(g:%s,v:%s,tag:int64)\n.decl out(%s)\nout(%s) :- seed(g,v,t).\n",
        spelling(key_type), spelling(agg->input), declaration, head);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    CHECK(wl_intern_put(plan->intern, "zulu") == 0);
    CHECK(wl_intern_put(plan->intern, "alpha") == 1);
    CHECK(wl_intern_put(plan->intern, "beta") == 2);
    result_t result = {agg, layout ? 2u : 1u, layout == 1 ? 1u : 0u, 0,
                       {7, 11}};
    if (key_type == WIRELOG_TYPE_FLOAT) {
        result.keys[0] = wl_columnar_float_to_bits(-0.5);
        result.keys[1] = wl_columnar_float_to_bits(2.25);
    } else if (key_type == WIRELOG_TYPE_STRING) {
        result.keys[0] = wl_intern_put(plan->intern, "left");
        result.keys[1] = wl_intern_put(plan->intern, "right");
    }
    for (unsigned first_step = 0; first_step < 2; ++first_step) {
        wl_session_options_t opts;
        wl_session_options_init(&opts);
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        opts.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &opts, &session));
        const int64_t integers[] = {-4, 6, 6, 3}, symbols[] = {0, 1, 1, 2};
        int64_t input[4][3];
        for (unsigned i = 0; i < 4; ++i) {
            input[i][0] = result.keys[i == 3];
            input[i][1] = agg->input == WIRELOG_TYPE_STRING ? symbols[i] :
                agg->input ==
                WIRELOG_TYPE_FLOAT ?
                wl_columnar_float_to_bits((double)integers[i]) : integers[i];
            input[i][2] = i;
        }
        CHECK(!wl_session_insert(session, "seed", &input[0][0], 4, 3));
        reduce_actions = 0;
        wl_columnar_ops_test_reduce_attempt_checkpoint = count_reduce_action;
        if (first_step) {
            int rc;
            do {
                rc = wl_session_step(session);
            } while (rc == EAGAIN);
            CHECK(!rc && reduce_actions);
        }
        result.seen = 0;
        CHECK(!wl_session_snapshot(session, collect, &result));
        wl_columnar_ops_test_reduce_attempt_checkpoint = NULL;
        CHECK(reduce_actions);
        CHECK(result.seen == (layout ? 6u : 1u));
        const col_rel_t *out = session_find_rel(COL_SESSION(session), "out");
        CHECK(out && out->ncols == result.width && out->column_types &&
            out->column_types[result.value] == agg->output);
        if (layout) CHECK(out->column_types[1-result.value] == key_type);
        CHECK(!wl_session_try_destroy(&session));
        wl_evaluation_control_release(control);
    }
    wl_plan_free(plan);
    wirelog_program_free(program);
}

int
main(void)
{
    wirelog_column_type_t keys[] = {WIRELOG_TYPE_INT64, WIRELOG_TYPE_FLOAT,
                                    WIRELOG_TYPE_STRING};
    for (unsigned i = 0; i < sizeof(cases)/sizeof(cases[0]); ++i) {
        exercise(&cases[i], WIRELOG_TYPE_INT64, 0);
        for (unsigned k = 0; k < 3; ++k)
            for (unsigned layout = 1; layout <= 2; ++layout)
                exercise(&cases[i], keys[k], layout);
    }
    return 0;
}
