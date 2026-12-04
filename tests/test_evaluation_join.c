/* #1821 ordinary JOIN: raw parity, original ownership and paid host turns. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/delta_pool.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

void
wl_columnar_memory_test_hook(wl_columnar_memory_reservation_t *token,
    unsigned phase)
{
    (void)token; (void)phase;
}

static unsigned right_filter_eval_first_instruction_count;

static void
right_filter_eval_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress, bool failed)
{
    (void)control; (void)failed;
    if (phase == 20 && progress == 1)
        ++right_filter_eval_first_instruction_count;
}

typedef struct {
    wl_col_session_t session;
    col_rel_t *registry[2], *left;
    wl_columnar_eval_stack_cleanup_frame_t *frame;
    wl_evaluation_control_t *operation, *funding;
    uint64_t operation_id, funding_id;
    int operation_owner, funding_owner;
    wl_plan_op_t op;
    wl_columnar_filter_status_t status;
    unsigned phase, turns, witnesses;
    int protocol;
    bool owns_left;
    wl_columnar_eval_plan_numeric_attempt_t *claimed;
} fixture_t;

typedef struct fixture_queue fixture_queue_t;
typedef struct fixture_job fixture_job_t;
struct fixture_job {
    void (*dispatch)(fixture_queue_t *, fixture_job_t *);
    void *data;
    bool queued;
};
struct fixture_queue {
    fixture_job_t *jobs[4];
    unsigned head, count;
};

static void
fixture_enqueue(fixture_queue_t *queue, fixture_job_t *job)
{
    CHECK(queue && job && !job->queued && queue->count < 4);
    queue->jobs[(queue->head + queue->count) % 4] = job;
    ++queue->count; job->queued = true;
}

static int
fixture_host_turn(fixture_queue_t *queue)
{
    if (!queue || !queue->count) return ENOENT;
    fixture_job_t *job = queue->jobs[queue->head];
    queue->head = (queue->head + 1) % 4; --queue->count;
    job->queued = false;
    job->dispatch(queue, job);
    return 0;
}

static wl_evaluation_control_t *
control_new(uint64_t limit, const void *owner)
{
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(limit, &control));
    CHECK(!wl_evaluation_control_attach(control, owner));
    CHECK(!wl_evaluation_control_begin(control, owner));
    return control;
}

static col_rel_t *
relation_new(const char *name, uint32_t width, uint32_t rows)
{
    col_rel_t *rel = NULL;
    CHECK(!col_rel_alloc(&rel, name));
    char **names = calloc(width ? width : 1, sizeof(*names));
    int64_t *values = calloc(width ? width : 1, sizeof(*values));
    CHECK(names && values);
    for (uint32_t c = 0; c < width; ++c) {
        names[c] = malloc(32); CHECK(names[c]);
        snprintf(names[c], 32, "col%u", c);
    }
    CHECK(!col_rel_set_schema(rel, width, (const char *const *)names));
    for (uint32_t r = 0; r < rows; ++r) {
        for (uint32_t c = 0; c < width; ++c) values[c] = (int64_t)r + c;
        CHECK(!col_rel_append_row(rel, values));
    }
    for (uint32_t c = 0; c < width; ++c) free(names[c]);
    free(names); free(values);
    return rel;
}

static void
fixture_init(fixture_t *f, uint32_t width, uint32_t left_rows,
    uint32_t right_rows, uint64_t limit)
{
    memset(f, 0, sizeof(*f));
    wl_mem_ledger_init(&f->session.mem_ledger, 0);
    f->left = relation_new("left", width, left_rows);
    f->registry[0] = relation_new("right", width, right_rows);
    f->session.rels = f->registry; f->session.nrels = 1;
    f->operation = control_new(limit, &f->operation_owner);
    f->funding = control_new(0, &f->funding_owner);
    f->operation_id = wl_evaluation_control_active_attempt_id(f->operation);
    f->funding_id = wl_evaluation_control_active_attempt_id(f->funding);
    CHECK(!wl_columnar_eval_stack_cleanup_begin(&f->session, &f->frame));
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(f->frame),
        f->left, false));
    f->op.op = WL_PLAN_OP_JOIN; f->op.right_relation = "right";
}

/* A host dispatch obtains its own live funding grant. The caller parks on
 * refusal and never enters a child without funding. ACK is a separate turn.
 * Setup, CHECK assertions, FIFO/witness bookkeeping are outside this body. */
static int
dispatch(fixture_t *f)
{
    if (wl_evaluation_control_active_attempt_id(f->funding) != f->funding_id)
        return EINVAL;
    int rc = wl_evaluation_control_charge(f->funding, 384);
    if (rc) return rc;
    if (!f->phase) {
        if (f->op.op == WL_PLAN_OP_SEMIJOIN || f->op.op == WL_PLAN_OP_ANTIJOIN)
            rc = wl_columnar_join_probe_op_attempt_start_owned(&f->op,
                    f->frame, &f->session, f->operation, f->operation_id,
                    &f->status, f->claimed);
        else
            rc = wl_columnar_join_op_attempt_start_owned(&f->op, f->frame,
                    &f->session, f->operation, f->operation_id, &f->status,
                    f->claimed);
    } else if (f->phase == 1) {
        rc = wl_columnar_filter_op_attempt_step_owned(f->frame, &f->status,
                f->claimed);
    } else {
        rc = wl_columnar_filter_op_attempt_ack_owned(f->frame, f->claimed);
        if (!rc) f->phase = 3;
        return rc;
    }
    if (!rc) f->phase =
            f->status.progress == WL_COLUMNAR_FILTER_PROGRESS_DONE ? 2 : 1;
    return rc;
}

static void
fixture_one_action_job(fixture_queue_t *queue, fixture_job_t *job)
{
    (void)queue;
    fixture_t *f = job->data;
    f->protocol = dispatch(f);
}

static int
fixture_one_action(fixture_t *f)
{
    fixture_queue_t queue = {0};
    fixture_job_t action = {.dispatch = fixture_one_action_job, .data = f};
    fixture_enqueue(&queue, &action);
    CHECK(!fixture_host_turn(&queue) && !queue.count && !action.queued);
    return f->protocol;
}

static void
fixture_engine_job(fixture_queue_t *queue, fixture_job_t *job)
{
    (void)queue;
    fixture_t *f = job->data;
    f->protocol = dispatch(f);
}

static void
fixture_witness_job(fixture_queue_t *queue, fixture_job_t *job)
{
    (void)queue;
    fixture_t *f = job->data;
    ++f->witnesses;
}

static void
run(fixture_t *f)
{
    /* One engine callback per host turn. Status/result observation, witness
     * work and the next FIFO pop happen only after fixture_host_turn returns. */
    fixture_queue_t queue = {0};
    fixture_job_t engine = {.dispatch = fixture_engine_job, .data = f};
    fixture_job_t witness = {.dispatch = fixture_witness_job, .data = f};
    fixture_enqueue(&queue, &engine);
    fixture_enqueue(&queue, &witness);
    while (queue.count) {
        fixture_job_t *job = queue.jobs[queue.head];
        CHECK(!fixture_host_turn(&queue));
        if (job == &engine) {
            CHECK(++f->turns < 10000);
            CHECK(!f->protocol);
        } else {
            CHECK(f->witnesses == f->turns);
            if (f->phase != 3) {
                CHECK(f->turns == f->witnesses);
                fixture_enqueue(&queue, &engine);
                fixture_enqueue(&queue, &witness);
            }
        }
    }
    CHECK(!engine.queued && !witness.queued);
    CHECK(f->witnesses == f->turns && f->turns > 1);
}

typedef struct {
    fixture_job_t job;
    wl_columnar_eval_plan_numeric_attempt_t *owner;
    wl_evaluation_control_t *funding;
    uint64_t funding_id;
    bool ack;
    int result;
} fixture_numeric_action_t;

static void
fixture_numeric_action_job(fixture_queue_t *queue, fixture_job_t *job)
{
    (void)queue;
    fixture_numeric_action_t *action = job->data;
    action->result = action->ack
        ? wl_columnar_eval_plan_numeric_attempt_ack(action->owner,
            action->funding, action->funding_id)
        : wl_columnar_eval_plan_numeric_attempt_step(action->owner,
            action->funding, action->funding_id);
}

static int
fixture_numeric_host_action(fixture_numeric_action_t *action)
{
    fixture_queue_t queue = {0};
    action->job.dispatch = fixture_numeric_action_job;
    action->job.data = action;
    fixture_enqueue(&queue, &action->job);
    CHECK(!fixture_host_turn(&queue) && !queue.count && !action->job.queued);
    return action->result;
}

static int
fixture_numeric_step_turn(fixture_numeric_action_t *action)
{
    action->ack = false;
    return fixture_numeric_host_action(action);
}

static int
fixture_numeric_ack_turn(fixture_numeric_action_t *action)
{
    action->ack = true;
    return fixture_numeric_host_action(action);
}

/* Test teardown is an external, unbounded session-owner action. Raw JOIN may
 * cache primary arrangements; those caches do not belong to its output. */
static void
raw_registry_clear(wl_col_session_t *session)
{
    for (uint32_t i = 0; i < session->arr_count; ++i) {
        CHECK(!session->arr_entries[i].pin_count);
        free(session->arr_entries[i].rel_name);
        free(session->arr_entries[i].key_cols);
        arr_free_contents(&session->arr_entries[i].arr);
        col_arr_detach_memory_governor(&session->arr_entries[i].arr);
    }
    free(session->arr_entries);
    session->arr_entries = NULL; session->arr_count = 0; session->arr_cap = 0;
    col_session_free_filt_arrangements(session);
    CHECK(session->filt_cache_active_pins == 0);
    for (uint32_t i = 0; i < session->filt_cache_count; ++i) {
        col_filt_cache_entry_t *entry = &session->filt_cache[i];
        free(entry->rel_name);
        free(entry->filter_data);
        if (entry->metadata_reservation) {
            (void)wl_columnar_memory_rollback(entry->metadata_reservation);
            free(entry->metadata_reservation);
        }
        if (entry->filtered) col_rel_destroy(entry->filtered);
    }
    free(session->filt_cache);
    session->filt_cache = NULL;
    session->filt_cache_count = session->filt_cache_cap = 0;
    if (session->filt_cache_array_reservation) {
        (void)wl_columnar_memory_rollback(
            session->filt_cache_array_reservation);
        free(session->filt_cache_array_reservation);
        session->filt_cache_array_reservation = NULL;
    }
    session_rel_free_hash(session);
}

static void
fixture_close(fixture_t *f)
{
    CHECK(f->phase == 3);
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&f->frame));
    CHECK(!f->session.cleanup_active_count &&
        !f->session.cleanup_reserved_bytes);
    int result = wl_evaluation_control_active_attempt_id(f->operation) ==
        f->operation_id ? f->status.semantic_result : 0;
    if (wl_evaluation_control_active_attempt_id(f->operation))
        CHECK(wl_evaluation_control_finish(f->operation, &f->operation_owner,
            result, 0) == result);
    CHECK(!wl_evaluation_control_finish(f->funding, &f->funding_owner, 0, 0));
    CHECK(!wl_evaluation_control_detach(f->operation, &f->operation_owner));
    CHECK(!wl_evaluation_control_detach(f->funding, &f->funding_owner));
    wl_evaluation_control_release(f->operation);
    wl_evaluation_control_release(f->funding);
    raw_registry_clear(&f->session);
    if (!f->owns_left) col_rel_destroy(f->left);
    for (unsigned i = 0; i < 2; ++i) col_rel_destroy(f->registry[i]);
}

static void
compare_raw(fixture_t *f)
{
    wl_col_session_t raw = {0};
    col_rel_t *left = NULL, *right[2] = {NULL, NULL};
    CHECK(!wl_columnar_relation_deep_copy_governed(f->left, &left, NULL));
    for (unsigned i = 0; i < 2; ++i)
        if (f->registry[i]) CHECK(!wl_columnar_relation_deep_copy_governed(
                    f->registry[i], &right[i], NULL));
    raw.rels = right; raw.nrels = f->session.nrels;
    raw.intern = f->session.intern;
    raw.delta_seeded = f->session.delta_seeded;
    wl_mem_ledger_init(&raw.mem_ledger, 0);
    eval_stack_t stack = {0};
    eval_stack_t *actual = wl_columnar_eval_stack_cleanup_stack(f->frame);
    CHECK(!eval_stack_push_delta(&stack, left, false,
        actual->items[0].is_delta));
    CHECK(!col_op_join(&f->op, &stack, &raw));
    run(f);
    CHECK(!f->status.semantic_result && f->status.committed);
    CHECK(actual->top == 1 && stack.top == 1);
    CHECK(actual->items[0].is_delta == stack.items[0].is_delta);
    col_rel_t *a = actual->items[0].rel, *b = stack.items[0].rel;
    CHECK(a->nrows == b->nrows && a->ncols == b->ncols);
    CHECK(!a->timestamps && !a->has_graph_column);
    for (uint32_t c = 0; c < a->ncols; ++c) {
        CHECK(a->column_types[c] == b->column_types[c]);
        CHECK(!strcmp(a->col_names[c], b->col_names[c]));
    }
    /* Raw JOIN may traverse hash chains in reverse physical order. Compare
     * complete tuples and duplicate multiplicities outside the action. */
    for (uint32_t r = 0; r < a->nrows; ++r) {
        uint32_t actual_count = 0, expected_count = 0;
        for (uint32_t other = 0; other < a->nrows; ++other) {
            bool actual_equal = true, expected_equal = true;
            for (uint32_t c = 0; c < a->ncols; ++c) {
                actual_equal &= a->columns[c][r] == a->columns[c][other];
                expected_equal &= a->columns[c][r] == b->columns[c][other];
            }
            actual_count += actual_equal; expected_count += expected_equal;
        }
        CHECK(actual_count == expected_count);
    }
    CHECK(stack.items[0].owned);
    raw_registry_clear(&raw);
    col_rel_destroy(b); col_rel_destroy(left);
    for (unsigned i = 0; i < 2; ++i) col_rel_destroy(right[i]);
}

static void
parity_cases(void)
{
    const uint32_t widths[] = {0, 1, 17, 129};
    for (unsigned i = 0; i < 4; ++i) {
        fixture_t f; fixture_init(&f, widths[i], 3, 5, 0);
        compare_raw(&f); fixture_close(&f);
    }
    fixture_t growth; fixture_init(&growth, 17, 65, 2, 0);
    compare_raw(&growth); fixture_close(&growth);
    fixture_t typed;
    fixture_init(&typed, 7, 0, 0, 0);
    wirelog_column_type_t types[7];
    for (unsigned c = 0; c < 7; ++c) types[c] = (wirelog_column_type_t)c;
    CHECK(!col_rel_set_column_types(typed.left, types, 7));
    CHECK(!col_rel_set_column_types(typed.registry[0], types, 7));
    for (unsigned i = 0; i < 2; ++i) {
        col_rel_t *rel = i ? typed.registry[0] : typed.left;
        for (uint32_t r = 0; r < (i ? 5u : 3u); ++r) {
            int64_t values[7];
            for (unsigned c = 0; c < 7; ++c) values[c] = (int64_t)r + c;
            double value = (double)r + 0.5;
            memcpy(&values[WIRELOG_TYPE_FLOAT], &value, sizeof(value));
            CHECK(!col_rel_append_row(rel, values));
        }
    }
    compare_raw(&typed); fixture_close(&typed);
    for (unsigned mode = 0; mode < 6; ++mode)
        for (unsigned flags = 0; flags < 16; ++flags) {
            fixture_t f; fixture_init(&f, 2, flags & 1 ? 0 : 3, 5, 0);
            f.op.delta_mode = mode;
            f.session.delta_seeded = (flags & 2) != 0;
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].is_delta =
                (flags & 4) != 0;
            f.registry[1] = relation_new("$d$right", 2, flags & 8 ? 2 : 0);
            f.session.nrels = 2;
            compare_raw(&f); fixture_close(&f);
        }
    for (unsigned mode = 0; mode < 2; ++mode) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0);
        uint32_t project[] = {3, 0, UINT32_MAX};
        f.op.project_count = 3; f.op.project_indices = project;
        if (mode) f.op.right_relation = "missing";
        compare_raw(&f); fixture_close(&f);
    }
}

/* Explicit supported ordinary primitive selectors; natural public immutable
 * append/refill source overrides are exercised by the cache cycle fixture. */
static fixture_t *selector_fixture;
static const col_rel_t *selector_right;
static unsigned selector_witnesses;
static void selector_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress) {
    (void)progress;
    if (phase != 24) return;
    fixture_t *f = selector_fixture;
    CHECK(f && control == f->operation);
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context(f->frame, &ctx) &&
        ctx->join_operation == &f->op && ctx->source.descriptor == f->left &&
        ctx->join_right.descriptor == selector_right &&
        ctx->join_right.identity == &ctx->join_right &&
        ctx->join_right.phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD &&
        ctx->join_right.owner_reader.owner ==
        &selector_right->storage_owner->source_access &&
        ctx->join_right.descriptor_reader.owner ==
        &selector_right->descriptor_access &&
        ctx->join_right.nrows == selector_right->nrows &&
        ctx->join_right.width == selector_right->ncols &&
        ctx->join_right.descriptor_identity ==
        selector_right->relation_identity &&
        ctx->join_right.descriptor_storage_generation ==
        selector_right->storage_generation);
    ++selector_witnesses;
}
static void ordinary_selector_sources(void) {
    const wl_delta_mode_t modes[] = {WL_DELTA_AUTO, WL_DELTA_FORCE_FULL,
                                     WL_DELTA_FORCE_DELTA};
    const int delta_rows[] = {-1, 0, 1, 3, 5};
    for (unsigned m = 0; m < 3; ++m)
        for (unsigned seed = 0; seed < 2; ++seed)
            for (unsigned ld = 0; ld < 2; ++ld)
                for (unsigned d = 0; d < 5; ++d) {
                    fixture_t f; fixture_init(&f, 2, 2, 3, 0);
                    f.op.delta_mode = modes[m];
                    f.session.delta_seeded = seed != 0;
                    wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].is_delta = ld != 0;
                    for (uint32_t r = 0; r < 3; ++r) {
                        f.registry[0]->columns[0][r] = 7+r;
                        f.registry[0]->columns[1][r] = 17+r;
                    }
                    if (delta_rows[d] >= 0) {
                        f.registry[1] = relation_new("$d$right", 2,
                                (uint32_t)delta_rows[d]);
                        f.session.nrels = 2;
                        for (uint32_t r = 0; r < f.registry[1]->nrows; ++r) {
                            f.registry[1]->columns[0][r] = 37+r;
                            f.registry[1]->columns[1][r] = 47+r;
                        }
                    }
                    bool chosen_delta = delta_rows[d] > 0 &&
                        (modes[m] == WL_DELTA_FORCE_DELTA ||
                        (modes[m] == WL_DELTA_AUTO && !ld &&
                        delta_rows[d] < 3));
                    bool empty = modes[m] == WL_DELTA_FORCE_DELTA &&
                        delta_rows[d] <= 0 && seed;
                    selector_fixture = &f;
                    selector_right =
                        chosen_delta ? f.registry[1] : f.registry[0];
                    col_relation_snapshot_t full =
                        wl_columnar_relation_snapshot(f.registry[0]);
                    col_relation_snapshot_t chosen =
                        wl_columnar_relation_snapshot(selector_right);
                    selector_witnesses = 0;
                    wl_columnar_join_test_attempt_checkpoint =
                        selector_checkpoint;
                    run(&f); wl_columnar_join_test_attempt_checkpoint = NULL;
                    CHECK(selector_witnesses == 1 &&
                        !f.status.semantic_result && f.status.committed);
                    const col_rel_t *out =
                        wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel;
                    CHECK(out->ncols == 4 && out->nrows ==
                        (empty ? 0u : 2u*selector_right->nrows));
                    for (uint32_t row = 0; row < out->nrows; ++row) {
                        int64_t left = col_rel_get(out, row, 0);
                        int64_t right = col_rel_get(out, row, 2);
                        int64_t base = chosen_delta ? 37 : 7;
                        CHECK(left >= 0 && left < 2 &&
                            col_rel_get(out, row,
                            1) == left+1 && right >= base &&
                            right < base+(int64_t)selector_right->nrows &&
                            col_rel_get(out, row, 3) == right+10);
                    }
                    CHECK(wl_columnar_relation_snapshot_equal(full,
                        wl_columnar_relation_snapshot(f.registry[0])) &&
                        wl_columnar_relation_snapshot_equal(chosen,
                        wl_columnar_relation_snapshot(selector_right)));
                    fixture_close(&f);
                }
    selector_fixture = NULL; selector_right = NULL;
}

static void
generated_case(bool keyed)
{
    wirelog_error_t error;
    const char *text = keyed
        ? ".decl left(x: int64, y: int64)\n.decl right(x: int64, z: int64)\n"
        ".decl output(x: int64, y: int64, z: int64)\n"
        "output(x, y, z) :- left(x, y), right(x, z).\n"
        : ".decl left(x: int64)\n.decl right(y: int64)\n"
        ".decl output(x: int64, y: int64)\n"
        "output(x, y) :- left(x), right(y).\n";
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    const wl_plan_op_t *join = NULL;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            if (strcmp(rel->name, "output")) continue;
            for (uint32_t o = 0; o < rel->op_count; ++o)
                if (rel->ops[o].op == WL_PLAN_OP_JOIN) join = &rel->ops[o];
        }
    CHECK(join && (join->key_count != 0) == keyed);
    fixture_t f; fixture_init(&f, keyed ? 2 : 1, 3, 5, 0);
    f.op = *join;
    if (strcmp(f.registry[0]->name, join->right_relation)) {
        col_rel_destroy(f.registry[0]);
        f.registry[0] = relation_new(join->right_relation, keyed ? 2 : 1, 5);
    }
    compare_raw(&f); fixture_close(&f);
    wl_plan_free(plan); wirelog_program_free(program);
}

static void
limit_cases(void)
{
    const uint64_t limits[] = {1, 191, 192, 383, 384, 575, 576};
    const uint64_t used[] = {0, 0, 192, 192, 384, 384, 576};
    for (unsigned i = 0; i < 7; ++i) {
        fixture_t f; fixture_init(&f, 2, 3, 5, limits[i]);
        run(&f);
        CHECK(f.status.semantic_result == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!f.status.committed);
        CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
            f.left);
        wl_evaluation_control_report_t report;
        CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
            f.status.semantic_result, 0) == f.status.semantic_result);
        CHECK(!wl_evaluation_control_report(f.operation, &report));
        CHECK(report.consumed == used[i]);
        fixture_close(&f);
    }
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    f.session.join_output_limit = 4;
    run(&f);
    CHECK(f.status.semantic_result == EOVERFLOW && !f.status.committed);
    CHECK(f.session.join_output_peak == 4);
    fixture_close(&f);
}

static void
funding_case(void)
{
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    CHECK(!wl_evaluation_control_finish(f.funding, &f.funding_owner, 0, 0));
    CHECK(!wl_evaluation_control_detach(f.funding, &f.funding_owner));
    wl_evaluation_control_release(f.funding);
    f.funding = control_new(383, &f.funding_owner);
    f.funding_id = wl_evaluation_control_active_attempt_id(f.funding);
    CHECK(fixture_one_action(&f) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!f.phase);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner, 0, 0));
    CHECK(!wl_evaluation_control_report(f.operation, &report));
    CHECK(!report.consumed);
    CHECK(!wl_evaluation_control_begin(f.operation, &f.operation_owner));
    f.operation_id = wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
        f.left);
    CHECK(wl_evaluation_control_finish(f.funding, &f.funding_owner,
        WL_EVALUATION_CONTROL_WORK_LIMIT,
        0) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_detach(f.funding, &f.funding_owner));
    wl_evaluation_control_release(f.funding);
    f.funding = control_new(0, &f.funding_owner);
    f.funding_id = wl_evaluation_control_active_attempt_id(f.funding);
    compare_raw(&f); fixture_close(&f);
}

static void
retained_case(void)
{
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f.frame);
    stack->items[0].owned = true; f.owns_left = true;
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(!col_rel_source_reader_acquire(f.left, &reader));
    unsigned turns = 0;
    do {
        CHECK(++turns < 1000);
        CHECK(!fixture_one_action(&f));
    } while (f.status.progress != WL_COLUMNAR_FILTER_PROGRESS_RETAINED);
    CHECK(f.status.committed && !f.status.execution_result);
    CHECK(f.status.cleanup_result == EBUSY &&
        f.status.semantic_result == EBUSY);
    col_rel_t *published = stack->items[0].rel;
    CHECK(published != f.left && published->nrows == 15);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f.frame) == EBUSY);
    for (unsigned retry = 0; retry < 2; ++retry) {
        CHECK(!fixture_one_action(&f));
        CHECK(f.status.progress == WL_COLUMNAR_FILTER_PROGRESS_RETAINED);
        CHECK(stack->items[0].rel == published && published->nrows == 15);
    }
    CHECK(!col_rel_source_reader_release(&reader));
    run(&f);
    CHECK(f.status.committed && !f.status.semantic_result);
    CHECK(stack->items[0].rel == published && published->nrows == 15);
    fixture_close(&f);
}

static void
governor_cases(void)
{
    const uint64_t budgets[] = {1, 1024u * 1024u};
    for (unsigned i = 0; i < 2; ++i) {
        fixture_t f; fixture_init(&f, 17, 65, 2, 0);
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = budgets[i], .usable_bytes = budgets[i],
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
        };
        f.session.memory_governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(f.session.memory_governor);
        wl_columnar_memory_governor_ref_t *governor = f.session.memory_governor;
        if (i) compare_raw(&f);
        else {
            run(&f);
            CHECK(f.status.semantic_result == ENOSPC && !f.status.committed);
            CHECK(f.session.memory_budget_denied);
        }
        fixture_close(&f);
        CHECK(!wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor)));
        wl_columnar_memory_governor_ref_release(governor);
    }
}

static void
publication_case(void)
{
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f.frame);
    stack->items[0].is_delta = true;
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context(f.frame, &ctx));
    unsigned turns = 0;
    do {
        CHECK(++turns < 1000); CHECK(!fixture_one_action(&f));
    } while (ctx->stage != WL_COLUMNAR_FILTER_STAGE_JOIN_DECIDE);
    CHECK(stack->items[0].rel == f.left && stack->items[0].is_delta);
    wl_columnar_filter_context_t copy = *ctx;
    bool committed = true;
    CHECK(wl_columnar_eval_stack_unary_commit_join_attempt_context_owned(
            f.frame, &copy, &committed, NULL) == EINVAL);
    CHECK(committed && stack->items[0].rel == f.left);
    CHECK(ctx->output && ctx->join_result_is_delta);
    ctx->busy = true;
    CHECK(wl_columnar_eval_stack_unary_commit_join_attempt_context_owned(
            f.frame, ctx, &committed, &f) == EBUSY);
    CHECK(committed && stack->items[0].rel == f.left);
    ctx->busy = false;
    run(&f);
    CHECK(f.status.committed && stack->items[0].is_delta);
    fixture_close(&f);

    fixture_t self; fixture_init(&self, 2, 3, 5, 0);
    col_rel_destroy(self.registry[0]);
    self.registry[0] = self.left; self.op.right_relation = "left";
    compare_raw(&self);
    self.registry[0] = NULL;
    fixture_close(&self);
}

static fixture_t *hook_fixture;
static unsigned hook_phase, hook_calls;
static bool hook_restart;

static void
checkpoint(wl_evaluation_control_t *control, unsigned phase, uint64_t progress)
{
    (void)progress;
    if (phase != hook_phase || hook_calls) return;
    ++hook_calls;
    CHECK(control == hook_fixture->operation);
    if (hook_restart) {
        CHECK(!wl_evaluation_control_finish(control,
            &hook_fixture->operation_owner, 0, 0));
        CHECK(!wl_evaluation_control_begin(control,
            &hook_fixture->operation_owner));
    } else wl_evaluation_control_request_cancel(control);
}

static void
interrupt_cases(void)
{
    const unsigned phases[] = {1, 2, 3, 5, 6, 7, 8, 9, 11, 13, 15, 17, 18, 20};
    for (unsigned restart = 0; restart < 2; ++restart)
        for (unsigned i = 0; i < sizeof(phases) / sizeof(phases[0]); ++i) {
            fixture_t f; fixture_init(&f, 2, 3, 5, 0);
            hook_fixture = &f; hook_phase = phases[i]; hook_calls = 0;
            hook_restart = restart != 0;
            wl_columnar_join_test_attempt_checkpoint = checkpoint;
            run(&f);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            CHECK(hook_calls == 1 && !f.status.committed);
            CHECK(f.status.semantic_result == (restart ? EINVAL :
                WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
                f.left);
            wl_evaluation_control_report_t report;
            int result = restart ? 0 : f.status.semantic_result;
            CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
                result, 0) == result);
            CHECK(!wl_evaluation_control_report(f.operation, &report));
            if (restart) CHECK(!report.consumed);
            fixture_close(&f);
        }
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    wl_columnar_join_test_attempt_fail_allocation = 0;
    run(&f);
    wl_columnar_join_test_attempt_fail_allocation = -1;
    CHECK(f.status.semantic_result == ENOMEM && !f.status.committed);
    fixture_close(&f);
}

static void
keyed_cases(void)
{
    /* Later keys must discriminate even when the complete hashes collide in
     * the same bucket. Swap key positions across the two input schemas. */
    fixture_t composite; fixture_init(&composite, 2, 3, 4, 0);
    const char *left_keys[] = {"col0", "col1"};
    const char *right_keys[] = {"col1", "col0"};
    uint32_t prefix = wl_columnar_hash_value(2166136261u, composite.left, 0, 1);
    uint32_t composite_bucket = wl_columnar_hash_value(prefix, composite.left,
            1, 0) & 7u;
    int64_t composite_collision = 1;
    while ((wl_columnar_hash_value(prefix, composite.left, 1,
        composite_collision) & 7u)
        != composite_bucket) ++composite_collision;
    for (uint32_t r = 0; r < 3; ++r) {
        composite.left->columns[0][r] = 1;
        composite.left->columns[1][r] = r ? composite_collision : 0;
    }
    for (uint32_t r = 0; r < 4; ++r) {
        composite.registry[0]->columns[0][r] = 0;
        composite.registry[0]->columns[1][r] = 1;
    }
    composite.op.key_count = 2; composite.op.left_keys = left_keys;
    composite.op.right_keys = right_keys;
    compare_raw(&composite);
    col_rel_t *matched = wl_columnar_eval_stack_cleanup_stack(
        composite.frame)->items[0].rel;
    CHECK(matched->nrows == 4);
    for (uint32_t r = 0; r < matched->nrows; ++r)
        CHECK(matched->columns[0][r] == 1 && matched->columns[1][r] == 0 &&
            matched->columns[2][r] == 0 && matched->columns[3][r] == 1);
    fixture_close(&composite);
    const unsigned counts[] = {1, 2, 17, 129};
    const char *keys[129];
    for (unsigned key = 0; key < 129;
        ++key) keys[key] = key & 1 ? "col16" : "col0";
    for (unsigned i = 0; i < 4; ++i) {
        fixture_t f; fixture_init(&f, 17, 3, 5, 0);
        f.op.key_count = counts[i]; f.op.left_keys = keys;
        f.op.right_keys = keys;
        compare_raw(&f); fixture_close(&f);
    }
    fixture_t duplicates; fixture_init(&duplicates, 2, 65, 2, 0);
    for (uint32_t r = 0; r < 65; ++r) duplicates.left->columns[0][r] = 1;
    for (uint32_t r = 0; r < 2; ++r) duplicates.registry[0]->columns[0][r] = 1;
    duplicates.op.key_count = 1;
    compare_raw(&duplicates);
    const col_rel_t *pairs =
        wl_columnar_eval_stack_cleanup_stack(duplicates.frame)->items[0].rel;
    CHECK(pairs->nrows == 130 && pairs->ncols == 4);
    bool emitted[65][2] = {{false}};
    for (uint32_t r = 0; r < pairs->nrows; ++r) {
        int64_t l = col_rel_get(pairs, r, 1), right = col_rel_get(pairs, r, 3);
        CHECK(col_rel_get(pairs, r, 0) == 1 && col_rel_get(pairs, r, 2) == 1 &&
            l >= 1 && l <= 65 && right >= 1 && right <= 2 &&
            !emitted[l-1][right-1]);
        emitted[l-1][right-1] = true;
    }
    fixture_close(&duplicates);
    fixture_t projection; fixture_init(&projection, 17, 3, 5, 0);
    uint32_t indices[] = {33, 0, UINT32_MAX};
    projection.op.key_count = 1;
    projection.op.project_count = 3; projection.op.project_indices = indices;
    compare_raw(&projection);
    const col_rel_t *projected =
        wl_columnar_eval_stack_cleanup_stack(projection.frame)->items[0].rel;
    CHECK(projected->nrows == 3 && projected->ncols == 3);
    unsigned projected_mask = 0;
    for (uint32_t r = 0; r < projected->nrows; ++r) {
        int64_t key = col_rel_get(projected, r, 1);
        CHECK(key >= 0 && key < 3 && col_rel_get(projected, r, 0) == key+16 &&
            !col_rel_get(projected, r,
            2) && !(projected_mask&(1u<<(unsigned)key)));
        projected_mask |= 1u<<(unsigned)key;
    }
    CHECK(projected_mask == 7); fixture_close(&projection);

    fixture_t no_match; fixture_init(&no_match, 2, 3, 5, 0);
    uint32_t bucket = wl_columnar_hash_value(2166136261u, no_match.left, 0,
            0) & 15u;
    int64_t collision = 1;
    while ((wl_columnar_hash_value(2166136261u, no_match.left, 0,
        collision) & 15u)
        != bucket) ++collision;
    for (uint32_t r = 0; r < 3; ++r) no_match.left->columns[0][r] = collision;
    for (uint32_t r = 0; r < 5; ++r) no_match.registry[0]->columns[0][r] = 0;
    no_match.op.key_count = 1;
    compare_raw(&no_match);
    CHECK(!wl_columnar_eval_stack_cleanup_stack(
            no_match.frame)->items[0].rel->nrows);
    fixture_close(&no_match);
}

static void
key_grammar_cases(void)
{
    const char *valid[] = {NULL, "unknown", "col", "col ", "col+", "col-7",
                           "col12x", "col12 ", "col0x10", "col0", "col+0",
                           "col-0",
                           "col  +12", "col\t12", "col00012",
                           "col999999999999999999999x",
                           "col-999999999999999999999", "col2147483647"};
    for (unsigned i = 0; i < sizeof(valid) / sizeof(valid[0]); ++i) {
        fixture_t f; fixture_init(&f, 17, 3, 5, 0);
        f.op.key_count = 1; f.op.left_keys = &valid[i];
        f.op.right_keys = &valid[i];
        compare_raw(&f); fixture_close(&f);
    }
    const char *unsupported[] = {"col2147483648", "col4294967297",
                                 "col999999999999999999999", "col\302\240"};
    for (unsigned i = 0; i < 4; ++i) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0);
        f.op.key_count = 1; f.op.left_keys = &unsupported[i];
        run(&f);
        CHECK(f.status.semantic_result == ENOTSUP && !f.status.committed);
        CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
            f.left);
        fixture_close(&f);
    }
    for (unsigned i = 1; i < 4; ++i) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0);
        const char *name = unsupported[i];
        for (unsigned side = 0; side < 2; ++side) {
            col_rel_t *rel = side ? f.registry[0] : f.left;
            free(rel->col_names[1]);
            rel->col_names[1] = malloc(strlen(name) + 1);
            CHECK(rel->col_names[1]);
            strcpy(rel->col_names[1], name);
        }
        f.op.key_count = 1; f.op.left_keys = &name; f.op.right_keys = &name;
        compare_raw(&f); fixture_close(&f);
    }
    fixture_t missing_names; fixture_init(&missing_names, 2, 3, 5, 0);
    const char *lk = "col1", *rk = "col0";
    for (unsigned side = 0; side < 2; ++side) {
        col_rel_t *rel = side ? missing_names.registry[0] : missing_names.left;
        for (uint32_t c = 0; c < rel->ncols; ++c) free(rel->col_names[c]);
        free(rel->col_names); rel->col_names = NULL;
    }
    missing_names.op.key_count = 1;
    missing_names.op.left_keys = &lk; missing_names.op.right_keys = &rk;
    run(&missing_names);
    CHECK(!missing_names.status.semantic_result &&
        missing_names.status.committed);
    col_rel_t *out =
        wl_columnar_eval_stack_cleanup_stack(missing_names.frame)->items[0].rel;
    CHECK(out->nrows == 3);
    for (uint32_t r = 0; r < out->nrows;
        ++r) CHECK(out->columns[0][r] == out->columns[2][r]);
    fixture_close(&missing_names);
}

static void
key_empty_and_type_cases(void)
{
    for (unsigned mode = 0; mode < 3; ++mode) {
        fixture_t f; fixture_init(&f, 0, 3, 0, 0);
        f.op.key_count = 1;
        if (mode == 1) f.op.right_relation = "missing";
        if (mode == 2) {
            f.op.delta_mode = WL_DELTA_FORCE_DELTA;
            f.session.delta_seeded = true;
        }
        if (mode) compare_raw(&f);
        else {
            run(&f);
            CHECK(f.status.semantic_result == EINVAL && !f.status.committed);
        }
        fixture_close(&f);
    }
    fixture_t mismatch; fixture_init(&mismatch, 1, 0, 0, 0);
    wirelog_column_type_t floating = WIRELOG_TYPE_FLOAT;
    CHECK(!col_rel_set_column_types(mismatch.left, &floating, 1));
    mismatch.op.key_count = 1;
    run(&mismatch);
    CHECK(mismatch.status.semantic_result == EINVAL &&
        !mismatch.status.committed);
    fixture_close(&mismatch);

    fixture_t integer; fixture_init(&integer, 1, 0, 0, 0);
    wirelog_column_type_t int32 = WIRELOG_TYPE_INT32;
    CHECK(!col_rel_set_column_types(integer.left, &int32, 1));
    int64_t value = 1;
    CHECK(!col_rel_append_row(integer.left, &value));
    CHECK(!col_rel_append_row(integer.registry[0], &value));
    integer.op.key_count = 1;
    compare_raw(&integer); fixture_close(&integer);

    fixture_t zero; fixture_init(&zero, 1, 0, 0, 0);
    CHECK(!col_rel_set_column_types(zero.left, &floating, 1));
    CHECK(!col_rel_set_column_types(zero.registry[0], &floating, 1));
    for (unsigned side = 0; side < 2; ++side) {
        col_rel_t *rel = side ? zero.registry[0] : zero.left;
        int64_t bits = 0;
        CHECK(!col_rel_append_row(rel, &bits));
        CHECK(!col_rel_append_row(rel, &bits));
        double minus_zero = -0.0;
        memcpy(&rel->columns[0][0], &minus_zero, sizeof(minus_zero));
    }
    zero.op.key_count = 1;
    compare_raw(&zero); fixture_close(&zero);
    for (unsigned side = 0; side < 2; ++side) {
        fixture_t invalid; fixture_init(&invalid, 1, 0, 0, 0);
        CHECK(!col_rel_set_column_types(invalid.left, &floating, 1));
        CHECK(!col_rel_set_column_types(invalid.registry[0], &floating, 1));
        int64_t bits = 0;
        CHECK(!col_rel_append_row(invalid.left, &bits));
        CHECK(!col_rel_append_row(invalid.registry[0], &bits));
        uint64_t infinity = UINT64_C(0x7ff0000000000000);
        col_rel_t *rel = side ? invalid.registry[0] : invalid.left;
        memcpy(&rel->columns[0][0], &infinity, sizeof(infinity));
        invalid.op.key_count = 1;
        run(&invalid);
        CHECK(invalid.status.semantic_result == EINVAL &&
            !invalid.status.committed);
        fixture_close(&invalid);
    }
}

static bool hash_image_sized;

static void
hash_init_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    /* Five right rows choose16 buckets and an84-byte image. Wait until size
     * calculation finishes, then stop after the second initialized slot. */
    if (phase != 26) return;
    if (progress == 84) {
        hash_image_sized = true; return;
    }
    if (hash_image_sized && progress == 1) checkpoint(control, phase, progress);
}

static void
key_governor_cases(void)
{
    const uint64_t budgets[] = {500, 1024u * 1024u};
    for (unsigned i = 0; i < 2; ++i) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0); f.op.key_count = 1;
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = budgets[i], .usable_bytes = budgets[i],
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor); f.session.memory_governor = governor;
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        CHECK(wl_columnar_memory_reserve_checked(
                wl_columnar_memory_governor_ref_get(governor), 128, &peer)
            == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        if (i) compare_raw(&f);
        else {
            run(&f);
            CHECK(f.status.semantic_result == ENOSPC && !f.status.committed);
        }
        fixture_close(&f);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) == 128);
        CHECK(wl_columnar_memory_rollback(&peer));
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        wl_columnar_memory_governor_ref_release(governor);
    }
}

static void
key_literal_prefixes(void)
{
#ifndef _MSC_VER
    /* Independent ungoverned width1/FORCE_FULL recipe, no CAS contention:
    * source =256 INIT+256 BEGIN+2*(96 entry+144 strong CAS)+224 resolve
    * +224 validate+192 snapshot+224 one column chunk =1856 per side.
    * Before key sizing:192 ENTRY+84*192 retirement+10*192 parents
    * +544 unary child+2*1856 source+7*128 lookup =23392.
    * Then192 sizing/parent/init/alloc/key-parent;128 slot/first byte.
    * MSVC's permitted weak-CAS spuriosity has no fixed success prefix. */
    const uint64_t limits[] = {23391, 23392, 23583, 23584, 23775, 23776,
                               23967, 23968, 24159, 24160, 24351, 24352, 24479,
                               24480, 24607, 24608};
    const uint64_t consumed[] = {23200, 23392, 23392, 23584, 23584, 23776,
                                 23776, 23968, 23968, 24160, 24160, 24352,
                                 24352, 24480, 24480, 24608};
    const char *key = "col0";
    for (unsigned i = 0; i < sizeof(limits) / sizeof(limits[0]); ++i) {
        fixture_t f; fixture_init(&f, 1, 3, 5, limits[i]);
        f.op.delta_mode = WL_DELTA_FORCE_FULL; f.op.key_count = 1;
        f.op.left_keys = &key; f.op.right_keys = &key;
        run(&f);
        CHECK(f.status.semantic_result == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!f.status.committed);
        CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
            f.left);
        CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
            f.status.semantic_result, 0) == f.status.semantic_result);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f.operation, &report));
        CHECK(report.consumed == consumed[i]);
        fixture_close(&f);
    }
#endif
}

/* Independent fixed-width2, ungoverned, typed noTS "$join" constructor
 * schedule. These literals describe the published admission table, without
 * reading production enums or measuring a run. Descriptor bytes use this ABI. */
static uint64_t
typed_constructor_two(void)
{
    return 512u + 2u * 128u /* external typed wrapper */
           + 192u + 6u * 96u /* builder header and relation-name scan */
           + 6u * 96u + 96u + 2u * 96u + 3u * 96u + 128u /* checked sizes */
           + 2u * (96u + 96u + 192u + 3u * 96u) /* generated-name sizes */
           + 96u + 160u + 112u + 224u * ((sizeof(col_rel_t) + 7u) / 8u)
           + 5u * 96u + 112u + 224u + 80u + 112u + 96u + 2u * 160u
           + 112u + 192u + 2u * 112u /* columns and two payload allocations */
           + 112u + 192u + 2u * (96u + 96u + 192u + 112u + 224u) /* names */
           + 112u + 2u * 96u /* type array and two type lanes */
           + 96u + 112u + 224u /* Arrow root */
           + 112u + 192u /* Arrow child-pointer table */
           + 2u * (128u + 112u + 96u + 224u + 96u + 96u + 192u + 112u + 224u)
           + 3u * 128u + 220u; /* unused ungoverned commit calls and install */
}

static void
hash_literal_prefixes(void)
{
#ifndef _MSC_VER
    /* First key's compatibility ends at26208. Width192, scratch1 three192,
     * two type lanes128, constructor parent192 gives27424 before constructor.
     * Two batch parents192 and child170+source-single853 give
     * H=28831+constructor, i.e. old28476 plus853-498. Five right rows:16 heads+5 next slots,
     * four doublings; each build row192+128 hash+128 link. All candidates
     * are deliberate collisions with unequal keys, so no output fees. */
    const uint64_t h = 28476u + (853u - 498u) + typed_constructor_two();
    const uint64_t boundaries[] = {192, 320, 704, 896, 1088, 1280, 1472, 1600,
                                   4160, 4352, 4480, 4608, 6400, 6592, 6720,
                                   6848, 6976, 7168, 7296};
    const uint64_t predecessors[] = {0, 192, 576, 704, 896, 1088, 1280, 1472,
                                     4032, 4160, 4352, 4480, 6272, 6400, 6592,
                                     6720, 6848, 6976, 7168};
    const char *key = "col0";
    for (unsigned b = 0; b < sizeof(boundaries) / sizeof(boundaries[0]); ++b)
        for (unsigned minus = 0; minus < 2; ++minus) {
            fixture_t f; fixture_init(&f, 1, 3, 5, h + boundaries[b] - minus);
            f.op.delta_mode = WL_DELTA_FORCE_FULL; f.op.key_count = 1;
            f.op.left_keys = &key; f.op.right_keys = &key;
            uint32_t bucket = wl_columnar_hash_value(2166136261u, f.left, 0,
                    0) & 15u;
            int64_t collision = 1;
            while ((wl_columnar_hash_value(2166136261u, f.left, 0,
                collision) & 15u)
                != bucket) ++collision;
            for (uint32_t r = 0; r < 3; ++r) f.left->columns[0][r] = collision;
            for (uint32_t r = 0; r < 5; ++r) f.registry[0]->columns[0][r] = 0;
            run(&f);
            CHECK(f.status.semantic_result == WL_EVALUATION_CONTROL_WORK_LIMIT);
            CHECK(!f.status.committed);
            CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
                f.left);
            CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
                f.status.semantic_result, 0) == f.status.semantic_result);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(f.operation, &report));
            CHECK(report.consumed ==
                h + (minus ? predecessors[b] : boundaries[b]));
            fixture_close(&f);
        }
#endif
}

static void
key_interrupt_cases(void)
{
    const char *key = "col  +0";
    for (unsigned restart = 0; restart < 2; ++restart)
        for (unsigned phase = 21; phase <= 30; ++phase) {
            fixture_t f; fixture_init(&f, 2, 3, 5, 0);
            f.op.key_count = 1; f.op.left_keys = &key; f.op.right_keys = &key;
            if (phase == 30) {
                uint32_t bucket = wl_columnar_hash_value(2166136261u, f.left, 0,
                        0) & 15u;
                int64_t collision = 1;
                while ((wl_columnar_hash_value(2166136261u, f.left, 0,
                    collision) & 15u)
                    != bucket) ++collision;
                for (uint32_t r = 0; r < 3;
                    ++r) f.left->columns[0][r] = collision;
                for (uint32_t r = 0; r < 5;
                    ++r) f.registry[0]->columns[0][r] = 0;
            }
            hook_fixture = &f; hook_phase = phase; hook_calls = 0;
            hook_restart = restart;
            wl_columnar_join_test_attempt_checkpoint = checkpoint;
            run(&f); wl_columnar_join_test_attempt_checkpoint = NULL;
            CHECK(hook_calls == 1 && !f.status.committed);
            CHECK(f.status.semantic_result ==
                (restart ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
                f.left);
            int result = restart ? 0 : f.status.semantic_result;
            CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
                result, 0) == result);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(f.operation, &report));
            if (restart) CHECK(!report.consumed);
            fixture_close(&f);
        }
    for (int ordinal = 0; ordinal < 3; ++ordinal) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0); f.op.key_count = 1;
        wl_columnar_join_test_attempt_fail_allocation = ordinal;
        run(&f); wl_columnar_join_test_attempt_fail_allocation = -1;
        CHECK(f.status.semantic_result == ENOMEM && !f.status.committed);
        fixture_close(&f);
    }
    fixture_t partial; fixture_init(&partial, 2, 3, 5, 0);
    partial.op.key_count = 1;
    hook_fixture = &partial; hook_phase = 26; hook_calls = 0;
    hook_restart = false;
    hash_image_sized = false;
    wl_columnar_join_test_attempt_checkpoint = hash_init_checkpoint;
    run(&partial); wl_columnar_join_test_attempt_checkpoint = NULL;
    CHECK(hash_image_sized && hook_calls == 1);
    CHECK(partial.status.semantic_result == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!partial.status.committed);
    fixture_close(&partial);
}

static void
standalone_raw_case(void)
{
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    CHECK(!wl_columnar_join_op_attempt_start(&f.op, f.frame, &f.session,
        NULL, 0, &f.status));
    CHECK(f.status.progress == WL_COLUMNAR_FILTER_PROGRESS_DONE);
    CHECK(!f.status.semantic_result && f.status.committed);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f.frame);
    CHECK(stack->top == 1 && stack->items[0].rel->nrows == 15
        && stack->items[0].rel->ncols == 4);
    f.phase = 3;
    fixture_close(&f);
}

/* Existence operators have distinct literal semantics and raw dispatch.
 * Relation identity/name and retained sort caches of raw keep-all are not
 * logical metadata; following operators still see the same names/types/rows. */
static int
probe_raw(const wl_plan_op_t *op, eval_stack_t *stack,
    wl_col_session_t *session)
{
    return op->op == WL_PLAN_OP_SEMIJOIN
        ? col_op_semijoin(op, stack, session)
        : col_op_antijoin(op, stack, session);
}

static void
probe_compare(fixture_t *f, uint32_t expected_rows)
{
    wl_col_session_t raw = {0};
    col_rel_t *left = NULL, *right[2] = {NULL, NULL};
    CHECK(!wl_columnar_relation_deep_copy_governed(f->left, &left, NULL));
    for (unsigned i = 0; i < 2; ++i)
        if (f->registry[i]) CHECK(!wl_columnar_relation_deep_copy_governed(
                    f->registry[i], &right[i], NULL));
    raw.rels = right; raw.nrels = f->session.nrels;
    raw.intern = f->session.intern;
    raw.join_output_limit = f->session.join_output_limit;
    raw.delta_seeded = f->session.delta_seeded;
    wl_mem_ledger_init(&raw.mem_ledger, 0);
    eval_stack_t stack = {0};
    eval_stack_t *actual = wl_columnar_eval_stack_cleanup_stack(f->frame);
    CHECK(!eval_stack_push_delta(&stack, left, false,
        actual->items[0].is_delta));
    CHECK(!probe_raw(&f->op, &stack, &raw));
    run(f);
    CHECK(!f->status.semantic_result && f->status.committed);
    CHECK(actual->top == 1 && stack.top == 1);
    CHECK(!actual->items[0].is_delta && !stack.items[0].is_delta);
    CHECK(!actual->items[0].seg_boundaries && !actual->items[0].seg_count);
    col_rel_t *a = actual->items[0].rel, *b = stack.items[0].rel;
    CHECK(a->nrows == expected_rows && b->nrows == expected_rows);
    CHECK(a->ncols == b->ncols && !a->timestamps && !b->timestamps);
    CHECK((a->column_types != NULL) == (b->column_types != NULL));
    CHECK(a->has_graph_column == b->has_graph_column &&
        a->graph_col_idx == b->graph_col_idx &&
        a->declared_ncols == b->declared_ncols);
    for (uint32_t c = 0; c < a->ncols; ++c) {
        if (a->column_types) CHECK(a->column_types[c] == b->column_types[c]);
        CHECK(!strcmp(a->col_names[c], b->col_names[c]));
        for (uint32_t r = 0; r < expected_rows; ++r)
            CHECK(a->columns[c][r] == b->columns[c][r]);
    }
    CHECK(!f->session.join_output_peak && !raw.join_output_peak);
    CHECK(!eval_stack_drain(&stack));
    col_rel_destroy(left);
    for (unsigned i = 0; i < 2; ++i) col_rel_destroy(right[i]);
    raw_registry_clear(&raw);
}

static void
probe_semantics(void)
{
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned typed = 0; typed < 2; ++typed)
            for (unsigned empty = 0; empty < 4; ++empty) {
                fixture_t f; fixture_init(&f, 2, empty & 1 ? 0 : 4,
                    empty & 2 ? 0 : 4, 0);
                f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                f.op.key_count = 1;
                if (anti) f.op.project_count = 99; /* ANTI ignores even absent projection indices. */
                if (typed) {
                    f.owns_left = true;
                    wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].owned = true;
                    wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64,
                                                     WIRELOG_TYPE_INT32};
                    CHECK(!col_rel_set_column_types(f.left, types, 2));
                }
                const int64_t keys[] = {0, 1, 1, 3};
                for (uint32_t r = 0; r < f.left->nrows; ++r) {
                    f.left->columns[0][r] = keys[r];
                    f.left->columns[1][r] = 10 + keys[r];
                }
                for (uint32_t r = 0; r < f.registry[0]->nrows; ++r)
                    f.registry[0]->columns[0][r] = 1;
                f.session.join_output_limit = 1;
                f.session.delta_seeded = true;
                f.op.delta_mode = WL_DELTA_FORCE_DELTA;
                f.registry[1] = relation_new("$d$right", 2, 1);
                f.registry[1]->columns[0][0] = 3;
                f.session.nrels = 2;
                eval_stack_t *stack =
                    wl_columnar_eval_stack_cleanup_stack(f.frame);
                stack->items[0].is_delta = true;
                stack->items[0].seg_count = 1;
                stack->items[0].seg_boundaries = malloc(2 * sizeof(uint32_t));
                CHECK(stack->items[0].seg_boundaries);
                stack->items[0].seg_boundaries[0] = 0;
                stack->items[0].seg_boundaries[1] = f.left->nrows;
                uint32_t rows = empty & 1 ? 0 : empty & 2 ? anti ? 4 : 0 : 2;
                probe_compare(&f, rows);
                col_rel_t *out = stack->items[0].rel;
                CHECK(out->ncols == 2 && (out->column_types != NULL) ==
                    (!anti || typed));
                for (uint32_t r = 0; r < rows; ++r) {
                    int64_t key = empty & 2 ? keys[r] : anti ? r ? 3 : 0 : 1;
                    CHECK(out->columns[0][r] == key &&
                        out->columns[1][r] == 10 + key);
                }
                fixture_close(&f);
            }
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned width_case = 0; width_case < 3; ++width_case)
            for (unsigned right_empty = 0; right_empty < 2; ++right_empty) {
                uint32_t width = width_case == 0 ? 0 : width_case ==
                    1 ? 1 : 129;
                fixture_t f; fixture_init(&f, width, 3, right_empty ? 0 : 5, 0);
                f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                probe_compare(&f, (anti == (right_empty != 0)) ? 3 : 0);
                col_rel_t *out =
                    wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
                CHECK(out->ncols == width &&
                    (out->column_types != NULL) == (!anti && width));
                fixture_close(&f);
            }
}

static void
probe_metadata(void)
{
    const wirelog_column_type_t types[] = {WIRELOG_TYPE_INT32,
                                           WIRELOG_TYPE_INT64,
                                           WIRELOG_TYPE_UINT32,
                                           WIRELOG_TYPE_UINT64,
                                           WIRELOG_TYPE_FLOAT,
                                           WIRELOG_TYPE_STRING,
                                           WIRELOG_TYPE_BOOL};
    for (unsigned anti = 0; anti < 2; ++anti) {
        fixture_t f; fixture_init(&f, 7, 0, 1, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.key_count = anti ? 1 : 0;
        CHECK(!col_rel_set_column_types(f.left, types, 7));
        for (uint32_t r = 0; r < 3; ++r) {
            int64_t values[] = {r + 1, r + 1, r + 2, r + 3,
                                wl_columnar_float_to_bits(-2.5 + r), r + 5,
                                r % 2};
            CHECK(!col_rel_append_row(f.left, values));
        }
        uint32_t projection[] = {4, 0, 6, 4, 99, 5, 2, 3, 1};
        f.op.project_count = 9; f.op.project_indices = projection;
        if (anti) {
            for (uint32_t c = 0; c < 7; ++c) {
                free(f.left->col_names[c]); f.left->col_names[c] = malloc(20);
                CHECK(f.left->col_names[c]);
                snprintf(f.left->col_names[c], 20, "field%u", c);
            }
            f.left->has_graph_column = true; f.left->graph_col_idx = 6;
            f.left->declared_ncols = 6;
        }
        probe_compare(&f, 3);
        col_rel_t *out =
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
        CHECK(out->ncols == (anti ? 7u : 9u));
        for (uint32_t c = 0; c < out->ncols; ++c) {
            uint32_t source = anti ? c : projection[c];
            CHECK(out->column_types[c] ==
                (source < 7 ? types[source] : WIRELOG_TYPE_INT64));
            char name[20];
            snprintf(name, sizeof(name), anti ? "field%u" : "col%u", c);
            CHECK(!strcmp(out->col_names[c], name));
            for (uint32_t r = 0; r < 3; ++r)
                CHECK(out->columns[c][r] ==
                    (source < 7 ? f.left->columns[source][r] : 0));
        }
        fixture_close(&f);
    }
    /* Canonical typed input reaches raw's keep-all shortcut; controlled
     * materialization must retain logical metadata and clear entry delta. */
    fixture_t f; fixture_init(&f, 2, 0, 1, 0);
    f.op.op = WL_PLAN_OP_SEMIJOIN;
    wirelog_column_type_t typed[] = {WIRELOG_TYPE_INT64, WIRELOG_TYPE_FLOAT};
    CHECK(!col_rel_set_column_types(f.left, typed, 2));
    for (uint32_t r = 0; r < 3; ++r) {
        int64_t values[] = {r, wl_columnar_float_to_bits(-3.0 + r)};
        CHECK(!col_rel_append_row(f.left, values));
    }
    probe_compare(&f, 3); fixture_close(&f);
}

static void
probe_float_keys(void)
{
    const int64_t integer[] = {1, 1, 2, 2};
    const double floating[] = {-0.0, 0.0, -2.5, 9.0};
    const char *keys[] = {"col0", "col1"};
    wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64, WIRELOG_TYPE_FLOAT,
                                     WIRELOG_TYPE_FLOAT};
    for (unsigned anti = 0; anti < 2; ++anti) {
        fixture_t f; fixture_init(&f, 3, 0, 0, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.key_count = 2; f.op.left_keys = keys; f.op.right_keys = keys;
        CHECK(!col_rel_set_column_types(f.left, types, 3));
        CHECK(!col_rel_set_column_types(f.registry[0], types, 3));
        for (uint32_t r = 0; r < 4; ++r) {
            int64_t values[] = {integer[r],
                                wl_columnar_float_to_bits(floating[r]),
                                wl_columnar_float_to_bits(-3.0 + r)};
            CHECK(!col_rel_append_row(f.left, values));
        }
        for (uint32_t r = 0; r < 3; ++r) {
            int64_t values[] = {integer[r],
                                wl_columnar_float_to_bits(r < 2 ? 0.0 : -2.5),
                                wl_columnar_float_to_bits(0.0)};
            CHECK(!col_rel_append_row(f.registry[0], values));
        }
        /* Append canonicalizes zero; restore a valid negative-zero key to
        * exercise mixed signed-zero hashing/equality against right +0. */
        f.left->columns[1][0] = wl_columnar_float_to_bits(-0.0);
        probe_compare(&f, anti ? 1 : 3);
        col_rel_t *out =
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
        for (uint32_t r = 0; r < out->nrows; ++r) {
            uint32_t source = anti ? 3 : r;
            CHECK(out->columns[0][r] == integer[source]);
            CHECK(out->columns[1][r] ==
                wl_columnar_float_to_bits(source < 2 ? 0.0 : floating[source]));
            CHECK(out->columns[2][r] ==
                wl_columnar_float_to_bits(-3.0 + source));
            CHECK(out->column_types[1] == WIRELOG_TYPE_FLOAT);
        }
        fixture_close(&f);
    }
}

static void
probe_rejections(void)
{
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned mode = 0; mode < 11; ++mode) {
            fixture_t f; fixture_init(&f, mode == 1 ? 0 : 2, 3, 5, 0);
            f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
            if (mode == 0) f.op.right_relation = "missing";
            if (mode == 1) f.op.key_count = 1;
            if (mode == 2) CHECK(!col_rel_enable_timestamps(f.left));
            if (mode == 3) CHECK(!col_rel_enable_timestamps(f.registry[0]));
            if (mode == 4) f.op.materialized = true;
            uint8_t expression[9] = {WL_PLAN_EXPR_CONST_INT};
            if (mode ==
                5) f.op.right_filter_expr = (wl_plan_expr_buffer_t){expression,
                                                                    sizeof(
                                                                        expression)};
            if (mode == 6) f.session.diff_operators_active = true;
            if (mode == 7) f.session.tdd_subpass_active = true;
            if (mode == 8) f.session.join_batch_bytes = 1;
            if (mode == 9) f.session.num_workers = 2;
            if (mode == 10) f.left->compound_kind = WIRELOG_COMPOUND_KIND_SIDE;
            if (mode == 2 || mode == 3) {
                col_rel_t *physical = mode == 2 ? f.left : f.registry[0];
                const int64_t weights[] = {0, 1, -1, 3, -4};
                col_delta_timestamp_t stamps[5];
                CHECK(physical->nrows <= 5 && physical->timestamps);
                wl_columnar_relation_touch_storage(physical);
                for (uint32_t r = 0; r < physical->nrows; ++r) {
                    stamps[r] = (col_delta_timestamp_t){.iteration = 100-r,
                                                        .stratum = r%3,
                                                        .worker = r%2,
                                                        ._reserved = 0,
                                                        .multiplicity =
                                                            weights[r]};
                    physical->timestamps[r] = stamps[r];
                }
                col_relation_snapshot_t image =
                    wl_columnar_relation_snapshot(physical);
                /* Empty key list is an existence probe: every left row has
                 * a match in this nonempty right input. Output is a value
                 * projection, independent of the incoming signed weights. */
                probe_compare(&f, anti ? 0 : 3);
                const col_rel_t *out = wl_columnar_eval_stack_cleanup_stack(
                    f.frame)->items[0].rel;
                CHECK(!out->timestamps);
                for (uint32_t r = 0; r < out->nrows; ++r)
                    for (uint32_t c = 0; c < 2; ++c)
                        CHECK(out->columns[c][r] == (int64_t)r+c);
                CHECK(wl_columnar_relation_snapshot_equal(image,
                    wl_columnar_relation_snapshot(physical)));
                for (uint32_t r = 0; r < physical->nrows; ++r) {
                    const col_delta_timestamp_t *a = &physical->timestamps[r];
                    const col_delta_timestamp_t *b = &stamps[r];
                    CHECK(a->iteration == b->iteration &&
                        a->stratum == b->stratum
                        && a->worker == b->worker && a->_reserved == 0
                        && a->multiplicity == b->multiplicity);
                }
                fixture_close(&f);
                continue;
            }
            if (mode == 5) {
                /* A bounded numeric right predicate is now supported. */
                probe_compare(&f, anti ? 3u : 0u);
                fixture_close(&f); continue;
            }
            eval_entry_t before =
                wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0];
            run(&f);
            if (mode == 0) {
                /* Missing FULL is an exact repush for either existence join. */
                const eval_entry_t *after =
                    &wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0];
                CHECK(!f.status.semantic_result && !f.status.committed);
                CHECK(after->rel == before.rel && after->owned == before.owned
                    && after->is_delta == before.is_delta
                    && after->seg_boundaries == before.seg_boundaries
                    && after->seg_count == before.seg_count);
                fixture_close(&f);
                continue;
            }
            CHECK(f.status.semantic_result == (mode == 1 ? EINVAL : ENOTSUP));
            CHECK(!f.status.committed && !f.session.memory_budget_denied);
            const eval_entry_t *after =
                &wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0];
            CHECK(after->rel == before.rel && after->owned == before.owned &&
                after->is_delta == before.is_delta &&
                after->kind == before.kind &&
                after->continuation == before.continuation &&
                after->seg_boundaries == before.seg_boundaries &&
                after->seg_count == before.seg_count);
            if (mode == 10) f.left->compound_kind = WIRELOG_COMPOUND_KIND_NONE;
            fixture_close(&f);
        }
    fixture_t malformed; fixture_init(&malformed, 2, 3, 5, 0);
    malformed.op.op = WL_PLAN_OP_SEMIJOIN; malformed.op.project_count = 1;
    run(&malformed);
    CHECK(malformed.status.semantic_result == ENOTSUP &&
        !malformed.status.committed);
    CHECK(wl_columnar_eval_stack_cleanup_stack(malformed.frame)->items[0].rel ==
        malformed.left);
    fixture_close(&malformed);
    for (unsigned anti = 0; anti < 2; ++anti) {
        fixture_t f; fixture_init(&f, 2, 0, 5, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.key_count = 1;
        wirelog_column_type_t types[] = {WIRELOG_TYPE_FLOAT,
                                         WIRELOG_TYPE_INT64};
        CHECK(!col_rel_set_column_types(f.left, types, 2));
        for (uint32_t r = 0; r < 3; ++r) {
            int64_t values[] = {wl_columnar_float_to_bits((double)r), r + 1};
            CHECK(!col_rel_append_row(f.left, values));
        }
        run(&f);
        CHECK(f.status.semantic_result == EINVAL && !f.status.committed);
        fixture_close(&f);
        fixture_init(&f, 2, 3, 5, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        CHECK(!wl_evaluation_control_charge(f.operation, UINT64_MAX - 64));
        run(&f);
        CHECK(f.status.semantic_result == EOVERFLOW && !f.status.committed);
        fixture_close(&f);
        fixture_init(&f, 2, 3, 5, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.right_relation = "missing";
        CHECK(!wl_columnar_join_probe_op_attempt_start(&f.op, f.frame,
            &f.session, NULL, 0, &f.status));
        CHECK(f.status.committed && !f.status.semantic_result &&
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
            f.left);
        f.phase = 3; fixture_close(&f);
    }
}

static void
probe_interrupts(void)
{
    const unsigned phases[] = {1, 2, 3, 5, 6, 7, 8, 9, 11, 13, 15, 17, 18, 20,
                               21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31};
    const char *key = "col  +0";
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned restart = 0; restart < 2; ++restart)
            for (unsigned p = 0; p < sizeof(phases) / sizeof(phases[0]); ++p) {
                if (anti && phases[p] == 13) continue;
                fixture_t f; fixture_init(&f, 2, 3, 5, 0);
                f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                f.op.key_count = 1; f.op.left_keys = &key;
                f.op.right_keys = &key;
                for (uint32_t r = 0; r < 5;
                    ++r) f.registry[0]->columns[0][r] += 2;
                hook_fixture = &f; hook_phase = phases[p]; hook_calls = 0;
                hook_restart = restart != 0;
                wl_columnar_join_test_attempt_checkpoint = checkpoint;
                run(&f); wl_columnar_join_test_attempt_checkpoint = NULL;
                CHECK(hook_calls == 1 && !f.status.committed);
                CHECK(f.status.semantic_result ==
                    (restart ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED));
                CHECK(wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel == f.left);
                wl_evaluation_control_report_t report;
                int result = restart ? 0 : f.status.semantic_result;
                CHECK(wl_evaluation_control_finish(f.operation,
                    &f.operation_owner, result, 0) == result);
                CHECK(!wl_evaluation_control_report(f.operation, &report));
                if (restart) CHECK(!report.consumed);
                fixture_close(&f);
            }
}

static void
probe_allocations_and_quota(void)
{
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned family = 0; family < 2; ++family) {
            unsigned reached = 0;
            for (unsigned ordinal = 0; !ordinal || ordinal <= reached;
                ++ordinal){
                fixture_t f; fixture_init(&f, 2, 3, 5, 0);
                f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                f.op.key_count = 1;
                if (!family) wl_columnar_join_test_attempt_fail_allocation =
                        ordinal ? (int)ordinal - 1 : 10000;
                else wl_columnar_relation_test_constructor_fail_allocation =
                        ordinal ? ordinal : UINT32_MAX;
                run(&f);
                if (!ordinal) {
                    reached = family ? UINT32_MAX -
                        wl_columnar_relation_test_constructor_fail_allocation
                        : (unsigned)(10000 -
                        wl_columnar_join_test_attempt_fail_allocation);
                    CHECK(reached && !f.status.semantic_result);
                } else CHECK(f.status.semantic_result == ENOMEM &&
                        !f.status.committed);
                wl_columnar_join_test_attempt_fail_allocation = -1;
                wl_columnar_relation_test_constructor_fail_allocation = 0;
                fixture_close(&f);
            }
        }
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned poor = 0; poor < 2; ++poor) {
            fixture_t f; fixture_init(&f, 17, 65, 3, 0);
            f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
            f.op.key_count = 1;
            wl_columnar_memory_resolution_t resolution =
            {.budget_bytes = poor ? 1 : 1u << 20,
                    .usable_bytes =
                    poor ? 1 : 1u << 20,
                    .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
                    .source =
                    WL_COLUMNAR_MEMORY_SOURCE_ENV,
                    .status = WL_COLUMNAR_MEMORY_OK};
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor); f.session.memory_governor = governor;
            if (!poor) probe_compare(&f, anti ? 62 : 3);
            else {
                run(&f);
                CHECK(f.status.semantic_result == ENOSPC &&
                    !f.status.committed && f.session.memory_budget_denied);
            }
            fixture_close(&f);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
        }
}

/* Written prefix schedule: original entry192 +84 lifecycle payments. These
 * boundaries do not obtain a limit from a measured operation total. */
static void
probe_literal_prefixes(void)
{
    const uint64_t limits[] = {191, 192, 383, 384, 16127, 16128, 16319, 16320};
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned i = 0; i < sizeof(limits) / sizeof(limits[0]); ++i) {
            fixture_t f; fixture_init(&f, 2, 3, 5, limits[i]);
            f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
            run(&f);
            CHECK(f.status.semantic_result ==
                WL_EVALUATION_CONTROL_WORK_LIMIT && !f.status.committed);
            CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
                f.status.semantic_result, 0) == f.status.semantic_result);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(f.operation, &report));
            CHECK(report.consumed == limits[i] / 192u * 192u);
            fixture_close(&f);
        }
#ifndef _MSC_VER
    /* Two-lane probe output: SEMI's ten-byte name adds4*96 scan+224 copy.
     * ANTI additionally substitutes512 for typed wrapper768, selects supplied
     * five-byte names3times/lane (+6*192), and skips2type-fill128s.
     * Pre-hash H otherwise follows the written source/key/scratch/B2 prefix. */
    const uint64_t boundaries[] = {192, 320, 704, 896, 1088, 1280, 1472, 1600,
                                   4160, 4352, 4480, 4608, 6400, 6592, 6720,
                                   6848, 6976, 7168, 7296};
    const uint64_t predecessors[] = {0, 192, 576, 704, 896, 1088, 1280, 1472,
                                     4032, 4160, 4352, 4480, 6272, 6400, 6592,
                                     6720, 6848, 6976, 7168};
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned b = 0; b < sizeof(boundaries) / sizeof(boundaries[0]);
            ++b)
            for (unsigned minus = 0; minus < 2; ++minus) {
                uint64_t h = 28476u + (853u - 498u) + typed_constructor_two() +
                    /* ANTI uses scalar-source newlike: its new physical graph
                     * guard adds256. SEMI still uses typed auto construction. */
                    (anti ? 1248u + 256u : 608u);
                fixture_t f;
                fixture_init(&f, 2, 3, 5, h + boundaries[b] - minus);
                f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                f.op.key_count = 1;
                const char *key = "col0"; f.op.left_keys = &key;
                f.op.right_keys = &key;
                wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64,
                                                 WIRELOG_TYPE_INT64};
                CHECK(!col_rel_set_column_types(f.left, types, 2));
                uint32_t bucket = wl_columnar_hash_value(2166136261u, f.left, 0,
                        0) & 15u;
                int64_t collision = 1;
                while ((wl_columnar_hash_value(2166136261u, f.left, 0,
                    collision) & 15u) != bucket) ++collision;
                for (uint32_t r = 0; r < 3;
                    ++r) f.left->columns[0][r] = collision;
                for (uint32_t r = 0; r < 5;
                    ++r) f.registry[0]->columns[0][r] = 0;
                if (anti) f.registry[0]->columns[0][0] = collision; /* last chain candidate matches */
                run(&f);
                CHECK(f.status.semantic_result ==
                    WL_EVALUATION_CONTROL_WORK_LIMIT && !f.status.committed);
                CHECK(wl_evaluation_control_finish(f.operation,
                    &f.operation_owner, f.status.semantic_result,
                    0) == f.status.semantic_result);
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(f.operation, &report));
                CHECK(report.consumed ==
                    h + (minus ? predecessors[b] : boundaries[b]));
                fixture_close(&f);
            }
#endif
}

static unsigned probe_candidate_visits;
static bool probe_cancel_last;

static void
probe_no_output_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    if (phase != 17) return;
    ++probe_candidate_visits;
    if (probe_cancel_last && progress == 0) {
        wl_columnar_filter_context_t *ctx = NULL;
        CHECK(control == hook_fixture->operation);
        CHECK(!wl_columnar_eval_stack_filter_context(hook_fixture->frame,
            &ctx));
        CHECK(ctx->output && !ctx->output->nrows &&
            probe_candidate_visits == 257);
        wl_evaluation_control_request_cancel(control);
    }
}

static void
probe_no_output_work(void)
{
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned early = 0; early < 2; ++early) {
            fixture_t f; fixture_init(&f, 2, 3, 257, 0);
            f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
            f.op.key_count = 1;
            uint32_t bucket = wl_columnar_hash_value(2166136261u, f.left, 0,
                    0) & 1023u;
            int64_t collision = 1;
            while ((wl_columnar_hash_value(2166136261u, f.left, 0,
                collision) & 1023u) != bucket) ++collision;
            for (uint32_t r = 0; r < 3; ++r) f.left->columns[0][r] = collision;
            for (uint32_t r = 0; r < 257; ++r) f.registry[0]->columns[0][r] = 0;
            if (early) f.registry[0]->columns[0][256] = collision;
            else if (anti) f.registry[0]->columns[0][0] = collision;
            hook_fixture = &f; probe_candidate_visits = 0;
            probe_cancel_last = !early;
            wl_columnar_join_test_attempt_checkpoint =
                probe_no_output_checkpoint;
            run(&f);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            if (!early) {
                CHECK(probe_candidate_visits == 257 && !f.status.committed &&
                    f.status.semantic_result ==
                    WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel == f.left);
                CHECK(wl_evaluation_control_finish(f.operation,
                    &f.operation_owner,
                    WL_EVALUATION_CONTROL_CANCELLED,
                    0) == WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(!wl_evaluation_control_reset(f.operation));
                CHECK(!wl_evaluation_control_begin(f.operation,
                    &f.operation_owner));
                f.operation_id =
                    wl_evaluation_control_active_attempt_id(f.operation);
                f.phase = 0; probe_cancel_last = false;
                probe_candidate_visits = 0;
                wl_columnar_join_test_attempt_checkpoint =
                    probe_no_output_checkpoint;
                probe_compare(&f, 0);
                wl_columnar_join_test_attempt_checkpoint = NULL;
                CHECK(probe_candidate_visits == 3u * 257u);
            } else {
                CHECK(f.status.committed && !f.status.semantic_result &&
                    probe_candidate_visits == 3);
                col_rel_t *out =
                    wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
                CHECK(out->nrows == (anti ? 0u : 3u));
                for (uint32_t r = 0; r < out->nrows; ++r)
                    CHECK(out->columns[0][r] == collision &&
                        out->columns[1][r] == (int64_t)r + 1);
            }
            fixture_close(&f);
        }
}

static void
probe_owned_authority(void)
{
    for (unsigned anti = 0; anti < 2; ++anti) {
        fixture_t f; fixture_init(&f, 2, 3, 1, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.key_count = 1;
        wl_plan_relation_t plan = {.ops = &f.op, .op_count = 1};
        wl_columnar_eval_plan_numeric_attempt_t owner;
        wl_columnar_eval_plan_numeric_attempt_init(&owner);
        CHECK(!wl_columnar_eval_plan_numeric_attempt_begin(&owner, &plan, 0, 1,
            f.frame, &f.session, f.operation, f.operation_id, f.funding,
            f.funding_id));
        f.claimed = &owner;
        fixture_numeric_action_t numeric_action = {.owner = &owner,
                                                   .funding = f.funding,
                                                   .funding_id = f.funding_id};
        wl_columnar_filter_status_t sentinel;
        memset(&sentinel, 0x5a, sizeof(sentinel));
        wl_columnar_filter_status_t unchanged;
        memcpy(&unchanged, &sentinel, sizeof(unchanged));
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&f.op, f.frame,
            &f.session,
            NULL, 0, &sentinel, &owner) == EINVAL);
        CHECK(!memcmp(&sentinel, &unchanged, sizeof(sentinel)));
        wl_columnar_eval_plan_numeric_attempt_t copy = owner;
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&f.op, f.frame,
            &f.session,
            f.operation, f.operation_id, &sentinel, &copy) == EBUSY);
        CHECK(!memcmp(&sentinel, &unchanged, sizeof(sentinel)));
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&f.op, f.frame,
            &f.session,
            f.operation, f.operation_id + 1, &sentinel, &owner) == EINVAL);
        CHECK(!memcmp(&sentinel, &unchanged, sizeof(sentinel)));
        wl_col_session_t other_session = {0};
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&f.op, f.frame,
            &other_session, f.operation, f.operation_id, &sentinel,
            &owner) == EINVAL);
        CHECK(!memcmp(&sentinel, &unchanged, sizeof(sentinel)));
        run(&f); CHECK(f.status.committed && !f.status.semantic_result);
        CHECK(wl_columnar_eval_stack_cleanup_stack(
                f.frame)->items[0].rel->nrows == (anti ? 2u : 1u));
        /* Actual claim release through a real stopped numeric preflight, not
         * record mutation or an assertion that P1 admits complete plans. */
        wl_evaluation_control_request_cancel(f.operation);
        for (unsigned turns = 0;
            owner.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_DONE; ++turns) {
            CHECK(turns < 10);
            CHECK(!fixture_numeric_step_turn(&numeric_action));
        }
        CHECK(owner.semantic_result == WL_EVALUATION_CONTROL_CANCELLED &&
            !owner.completed);
        CHECK(!fixture_numeric_ack_turn(&numeric_action));
        f.claimed = NULL;
        CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
            WL_EVALUATION_CONTROL_CANCELLED,
            0) == WL_EVALUATION_CONTROL_CANCELLED);
        fixture_close(&f);
    }
}

static void
probe_retained_credit(void)
{
    for (unsigned anti = 0; anti < 2; ++anti) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.key_count = 1;
        wl_columnar_memory_resolution_t resolution = {.budget_bytes = 1u << 20,
                                                      .usable_bytes = 1u << 20,
                                                      .mode =
                                                          WL_COLUMNAR_MEMORY_MODE_ENFORCING,
                                                      .source =
                                                          WL_COLUMNAR_MEMORY_SOURCE_ENV,
                                                      .status =
                                                          WL_COLUMNAR_MEMORY_OK};
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor); f.session.memory_governor = governor;
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
                governor), 128, &peer));
        wl_columnar_filter_context_t *ctx = NULL;
        CHECK(!wl_columnar_eval_stack_filter_context(f.frame, &ctx));
        for (unsigned turns = 0;
            ctx->stage != WL_COLUMNAR_FILTER_STAGE_JOIN_CREDIT ||
            ctx->join_retirement_cursor; ++turns) {
            CHECK(turns < 1000); CHECK(!fixture_one_action(&f));
        }
        wl_columnar_join_scratch_t *scratch = &ctx->join_scratch[0];
        CHECK(scratch->admitted && scratch->committed && scratch->ref_held &&
            !scratch->physical && !scratch->allocated);
        uint64_t reserved =
            wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    governor));
        uint64_t bytes = scratch->credit.bytes;
        wl_columnar_memory_governor_test_refuse_next_release();
        CHECK(!fixture_one_action(&f));
        CHECK(f.status.progress == WL_COLUMNAR_FILTER_PROGRESS_RETAINED);
        CHECK(scratch->admitted && scratch->ref_held &&
            scratch->credit.bytes == bytes);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) == reserved);
        int host_owner; wl_evaluation_control_t *saved = f.funding;
        uint64_t saved_id = f.funding_id;
        for (unsigned allowance = 383; allowance <= 384; ++allowance) {
            wl_evaluation_control_t *host = control_new(allowance, &host_owner);
            f.funding = host;
            f.funding_id = wl_evaluation_control_active_attempt_id(host);
            int rc = fixture_one_action(&f);
            CHECK(rc ==
                (allowance == 383 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0));
            if (allowance == 383) CHECK(scratch->admitted &&
                    scratch->credit.bytes == bytes &&
                    ctx->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_CREDIT);
            CHECK(wl_evaluation_control_finish(host, &host_owner, 0,
                0) ==
                (allowance == 383 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0));
            CHECK(!wl_evaluation_control_detach(host, &host_owner));
            wl_evaluation_control_release(host);
        }
        f.funding = saved; f.funding_id = saved_id;
        CHECK(!scratch->admitted && scratch->ref_held &&
            ctx->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_REFERENCE);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) == reserved - bytes);
        CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner, 0,
            0));
        CHECK(!wl_evaluation_control_begin(f.operation, &f.operation_owner));
        run(&f);
        CHECK(f.status.semantic_result == EINVAL && !f.status.committed);
        CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
            f.left);
        CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner, 0,
            0));
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f.operation,
            &report) && !report.consumed);
        CHECK(!wl_evaluation_control_begin(f.operation, &f.operation_owner));
        f.operation_id = wl_evaluation_control_active_attempt_id(f.operation);
        f.phase = 0;
        run(&f); CHECK(f.status.committed && !f.status.semantic_result);
        CHECK(wl_columnar_eval_stack_cleanup_stack(
                f.frame)->items[0].rel->nrows == (anti ? 0u : 3u));
        fixture_close(&f);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) == peer.bytes);
        CHECK(wl_columnar_memory_rollback(&peer));
        wl_columnar_memory_governor_ref_release(governor);
    }
}

/* #1382: the controlled route is not a bounded JOIN, so while
 * WIRELOG_JOIN_BATCH_BYTES is set (join_batch_bytes != 0) it finishes with
 * ENOTSUP, commits nothing and leaves the left input on the stack.  It
 * records no fallback reason; recording one belongs to #1821. */
static void
batch_knob_refused_case(void)
{
    fixture_t f; fixture_init(&f, 2, 3, 5, 0);
    f.session.join_batch_bytes = 224;
    run(&f);
    CHECK(f.status.semantic_result == ENOTSUP && !f.status.committed);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f.frame);
    CHECK(stack->top == 1 && stack->items[0].rel == f.left);
    CHECK(!f.session.join_batch_fallback_count);
    f.session.join_batch_bytes = 0;
    fixture_close(&f);
}

static wl_plan_expr_buffer_t
right_filter(uint8_t *bytes, uint8_t mode)
{
    if (mode == 0) {
        /* col0 % 2 == 0 */
        const uint8_t expression[] = {WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l',
                                      '0', WL_PLAN_EXPR_CONST_INT, 2, 0, 0, 0,
                                      0, 0, 0, 0,
                                      WL_PLAN_EXPR_ARITH_MOD,
                                      WL_PLAN_EXPR_CONST_INT, 0, 0, 0, 0, 0,
                                      0, 0, 0, WL_PLAN_EXPR_CMP_EQ};
        memcpy(bytes, expression, sizeof(expression));
        return (wl_plan_expr_buffer_t){bytes, sizeof(expression)};
    }
    if (mode == 1) {
        const uint8_t expression[] = {WL_PLAN_EXPR_CONST_INT,
                                      1, 0, 0, 0, 0, 0, 0, 0};
        memcpy(bytes, expression, sizeof(expression));
        return (wl_plan_expr_buffer_t){bytes, sizeof(expression)};
    }
    if (mode == 2) {
        const uint8_t expression[] = {WL_PLAN_EXPR_CONST_INT,
                                      0, 0, 0, 0, 0, 0, 0, 0};
        memcpy(bytes, expression, sizeof(expression));
        return (wl_plan_expr_buffer_t){bytes, sizeof(expression)};
    }
    if (mode == 4) {
        const uint8_t expression[] = {WL_PLAN_EXPR_CONST_INT,
                                      1, 0, 0, 0, 0, 0, 0, 0,
                                      WL_PLAN_EXPR_CONST_INT,
                                      0, 0, 0, 0, 0, 0, 0, 0,
                                      WL_PLAN_EXPR_ARITH_DIV};
        memcpy(bytes, expression, sizeof(expression));
        return (wl_plan_expr_buffer_t){bytes, sizeof(expression)};
    }
    if (mode == 5) {
        const uint8_t expression[] = {WL_PLAN_EXPR_VAR_FLOAT, 4, 0,
                                      'c', 'o', 'l', '1'};
        memcpy(bytes, expression, sizeof(expression));
        return (wl_plan_expr_buffer_t){bytes, sizeof(expression)};
    }
    if (mode == 6) {
        const uint8_t expression[] = {WL_PLAN_EXPR_CONST_INT,
                                      10, 0, 0, 0, 0, 0, 0, 0, WL_PLAN_EXPR_VAR,
                                      4, 0,
                                      'c', 'o', 'l', '0',
                                      WL_PLAN_EXPR_CONST_INT,
                                      2, 0, 0, 0, 0, 0, 0, 0,
                                      WL_PLAN_EXPR_ARITH_SUB,
                                      WL_PLAN_EXPR_ARITH_DIV};
        memcpy(bytes, expression, sizeof(expression));
        return (wl_plan_expr_buffer_t){bytes, sizeof(expression)};
    }
    const uint8_t unsupported[] = {WL_PLAN_EXPR_CONST_STR, 0, 0};
    memcpy(bytes, unsupported, sizeof(unsupported));
    return (wl_plan_expr_buffer_t){bytes, sizeof(unsupported)};
}

/* Internal-plan probe edge contracts complement actual compiler hosts. */
static void
probe_right_filter_edges(void)
{
    for (unsigned anti = 0; anti < 2; ++anti) {
        for (unsigned keyed = 0; keyed < 2; ++keyed)
            for (unsigned mode = 0; mode < 3; ++mode) {
                fixture_t f; fixture_init(&f, 2, 3, 9, 0);
                f.op.op = anti?WL_PLAN_OP_ANTIJOIN:WL_PLAN_OP_SEMIJOIN;
                f.op.key_count = keyed; uint8_t bytes[32];
                f.op.right_filter_expr = right_filter(bytes, (uint8_t)mode);
                unsigned matches = mode == 2?0u:keyed?(mode == 1?3u:2u):3u;
                probe_compare(&f, anti?3u-matches:matches); fixture_close(&f);
            }
        fixture_t missing; fixture_init(&missing, 2, 3, 5, 0);
        missing.op.op = anti?WL_PLAN_OP_ANTIJOIN:WL_PLAN_OP_SEMIJOIN;
        missing.op.right_relation = "absent";
        missing.op.project_count = 1; uint32_t project = 1;
        missing.op.project_indices = &project;
        missing.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
        eval_entry_t before =
            wl_columnar_eval_stack_cleanup_stack(missing.frame)->items[0];
        eval_stack_t raw = {0};
        CHECK(!eval_stack_push(&raw, missing.left, false));
        CHECK(!probe_raw(&missing.op, &raw,
            &missing.session) && raw.top == 1 &&
            raw.items[0].rel == missing.left);
        CHECK(!eval_stack_drain(&raw)); run(&missing);
        const eval_entry_t *after =
            &wl_columnar_eval_stack_cleanup_stack(missing.frame)->items[0];
        CHECK(!missing.status.semantic_result && !missing.status.committed &&
            after->rel == before.rel && after->owned == before.owned &&
            after->is_delta == before.is_delta &&
            after->seg_boundaries == before.seg_boundaries &&
            after->seg_count == before.seg_count);
        fixture_close(&missing);
        for (unsigned mode = 0; mode < 2; ++mode) {
            fixture_t f; fixture_init(&f, 2, 3, 5, 0);
            f.op.op = anti?WL_PLAN_OP_ANTIJOIN:WL_PLAN_OP_SEMIJOIN;
            f.op.key_count = 1; uint8_t bytes[32];
            f.op.right_filter_expr = right_filter(bytes, mode?1:2);
            wirelog_column_type_t types[] = {WIRELOG_TYPE_FLOAT,
                                             WIRELOG_TYPE_INT64};
            col_rel_destroy(f.registry[0]);
            f.registry[0] = relation_new("right", 2, 0);
            CHECK(!col_rel_set_column_types(f.registry[0], types, 2));
            for (unsigned r = 0; r < 5; ++r) {
                int64_t row[] = {wl_columnar_float_to_bits((double)r), r+1};
                CHECK(!col_rel_append_row(f.registry[0], row));
            }
            eval_stack_t raw = {0};
            CHECK(!eval_stack_push(&raw, f.left, false));
            CHECK(probe_raw(&f.op, &raw, &f.session) == EINVAL);
            CHECK(!eval_stack_drain(&raw));
            run(&f);
            CHECK(f.status.semantic_result == EINVAL && !f.status.committed);
            CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
                f.left);
            fixture_close(&f);
            fixture_t nullary; fixture_init(&nullary, 0, 3, 5, 0);
            nullary.op.op = anti?WL_PLAN_OP_ANTIJOIN:WL_PLAN_OP_SEMIJOIN;
            nullary.op.key_count = 1;
            nullary.op.right_filter_expr = right_filter(bytes, mode?1:2);
            raw = (eval_stack_t){0};
            CHECK(!eval_stack_push(&raw, nullary.left, false));
            CHECK(probe_raw(&nullary.op, &raw, &nullary.session) == EINVAL);
            CHECK(!eval_stack_drain(&raw));
            run(&nullary);
            CHECK(nullary.status.semantic_result == EINVAL &&
                !nullary.status.committed);
            fixture_close(&nullary);
        }
    }
}

static void
right_filter_cases(void)
{
    /* Decoder-accepted BOOL is an explicit internal bytecode control, not a
     * claim that a rule-body bool literal is naturally emitted on the RHS. */
    for (unsigned truth = 0; truth < 2; ++truth) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0);
        uint8_t boolean[] = {WL_PLAN_EXPR_BOOL, (uint8_t)truth};
        f.op.right_filter_expr = (wl_plan_expr_buffer_t){boolean,
                                                         sizeof(boolean)};
        run(&f);
        CHECK(!f.status.semantic_result && f.status.committed &&
            wl_columnar_eval_stack_cleanup_stack(
                f.frame)->items[0].rel->nrows == (truth?15u:0u));
        fixture_close(&f);
    }

    for (unsigned keyed = 0; keyed < 2; ++keyed) {
        for (unsigned mode = 0; mode < 3; ++mode) {
            fixture_t f; fixture_init(&f, 2, 3, 9, 0);
            uint8_t bytes[32];
            f.op.right_filter_expr = right_filter(bytes, (uint8_t)mode);
            if (keyed) f.op.key_count = 1;
            compare_raw(&f);
            col_rel_t *out = wl_columnar_eval_stack_cleanup_stack(
                f.frame)->items[0].rel;
            CHECK(out->nrows == (mode == 1 ? (keyed ? 3u : 27u)
                : mode == 2 ? 0u : (keyed ? 2u : 15u)));
            fixture_close(&f);
        }
    }
    fixture_t nullary; fixture_init(&nullary, 0, 3, 9, 0);
    uint8_t bytes[32]; nullary.op.right_filter_expr = right_filter(bytes, 1);
    compare_raw(&nullary);
    CHECK(wl_columnar_eval_stack_cleanup_stack(nullary.frame)->items[0].rel
        ->nrows == 27);
    fixture_close(&nullary);
    fixture_t failed_expr; fixture_init(&failed_expr, 2, 3, 5, 0);
    failed_expr.op.right_filter_expr = right_filter(bytes, 4);
    compare_raw(&failed_expr);
    CHECK(wl_columnar_eval_stack_cleanup_stack(failed_expr.frame)->items[0]
        .rel->nrows == 0);
    fixture_close(&failed_expr);
    for (uint32_t rows = 13; rows <= 15; ++rows) {
        fixture_t boundary; fixture_init(&boundary, 2, 3, rows, 0);
        boundary.op.right_filter_expr = right_filter(bytes, 0);
        compare_raw(&boundary);
        CHECK(wl_columnar_eval_stack_cleanup_stack(boundary.frame)->items[0]
            .rel->nrows == 3 * ((rows + 1) / 2));
        fixture_close(&boundary);
    }

    fixture_t scalar; fixture_init(&scalar, 2, 3, 5, 0);
    scalar.op.right_filter_expr = right_filter(bytes, 3);
    /* The scalar actor now accepts a string constant. With no intern table
     * the raw and controlled semantic failure both reject every row. */
    compare_raw(&scalar);
    CHECK(!wl_columnar_eval_stack_cleanup_stack(
            scalar.frame)->items[0].rel->nrows);
    fixture_close(&scalar);

    fixture_t truncated; fixture_init(&truncated, 2, 3, 5, 0);
    truncated.op.right_filter_expr = (wl_plan_expr_buffer_t){bytes, 1};
    bytes[0] = WL_PLAN_EXPR_CONST_INT;
    run(&truncated);
    CHECK(truncated.status.semantic_result == ENOTSUP &&
        !truncated.status.committed);
    fixture_close(&truncated);

    fixture_t null_data; fixture_init(&null_data, 2, 3, 5, 0);
    null_data.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
    run(&null_data);
    CHECK(null_data.status.semantic_result == EINVAL &&
        !null_data.status.committed);
    fixture_close(&null_data);

    fixture_t empty; fixture_init(&empty, 2, 3, 0, 0);
    empty.op.right_filter_expr = right_filter(bytes, 1);
    compare_raw(&empty);
    CHECK(wl_columnar_eval_stack_cleanup_stack(empty.frame)->items[0]
        .rel->nrows == 0);
    fixture_close(&empty);

    fixture_t precedence; fixture_init(&precedence, 2, 3, 5, 0);
    precedence.op.right_filter_expr = right_filter(bytes, 6);
    wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64, WIRELOG_TYPE_FLOAT};
    col_rel_destroy(precedence.registry[0]);
    precedence.registry[0] = relation_new("right", 2, 0);
    CHECK(!col_rel_set_column_types(precedence.registry[0], types, 2));
    for (uint32_t r = 0; r < 5; ++r) {
        int64_t values[] = {r, wl_columnar_float_to_bits((double)r + 0.5)};
        CHECK(!col_rel_append_row(precedence.registry[0], values));
    }
    precedence.registry[0]->columns[1][1] = INT64_C(0x7ff8000000000000);
    right_filter_eval_first_instruction_count = 0;
    wl_columnar_expr_test_checkpoint = right_filter_eval_checkpoint;
    run(&precedence);
    wl_columnar_expr_test_checkpoint = NULL;
    CHECK(precedence.status.semantic_result == EINVAL &&
        !precedence.status.committed &&
        right_filter_eval_first_instruction_count == 2);
    fixture_close(&precedence);
}

static void
right_filter_owned_storage_case(void)
{
    fixture_t f; fixture_init(&f, 17, 3, 5, 0);
    uint8_t bytes[32]; f.op.right_filter_expr = right_filter(bytes, 0);
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = 1u << 20, .usable_bytes = 1u << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); f.session.memory_governor = governor;
    wl_plan_relation_t plan = {.ops = &f.op, .op_count = 1};
    wl_columnar_eval_plan_numeric_attempt_t owner;
    wl_columnar_eval_plan_numeric_attempt_init(&owner);
    CHECK(!wl_columnar_eval_plan_numeric_attempt_begin(&owner, &plan, 0, 1,
        f.frame, &f.session, f.operation, f.operation_id, f.funding,
        f.funding_id));
    f.claimed = &owner;
    fixture_numeric_action_t numeric_action = {.owner = &owner,
                                               .funding = f.funding,
                                               .funding_id = f.funding_id};
    CHECK(!fixture_one_action(&f));
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(f.frame, &ctx,
        &owner));
    CHECK(ctx->program && ctx->heap && ctx->admitted &&
        ctx->credit_committed && ctx->ref_held &&
        ctx->values != ctx->inline_values && ctx->values[0] == 0 &&
        ctx->values[1] == 2 && ctx->values[2] == 4);
    run(&f);
    CHECK(f.status.committed && !f.status.semantic_result);
    CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel->nrows
        == 9);
    wl_evaluation_control_request_cancel(f.operation);
    for (unsigned turns = 0;
        owner.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_DONE; ++turns) {
        CHECK(turns < 10);
        CHECK(!fixture_numeric_step_turn(&numeric_action));
    }
    CHECK(owner.semantic_result == WL_EVALUATION_CONTROL_CANCELLED &&
        !owner.completed);
    CHECK(!fixture_numeric_ack_turn(&numeric_action));
    f.claimed = NULL;
    CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
        WL_EVALUATION_CONTROL_CANCELLED, 0) ==
        WL_EVALUATION_CONTROL_CANCELLED);
    fixture_close(&f);
    CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == 0);
    wl_columnar_memory_governor_ref_release(governor);
}

static void
right_filter_owned_refusal_retry_case(void)
{
    fixture_t f; fixture_init(&f, 17, 3, 5, 0);
    uint8_t bytes[32]; f.op.right_filter_expr = right_filter(bytes, 0);
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = 1u << 20, .usable_bytes = 1u << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); f.session.memory_governor = governor;
    wl_columnar_join_test_attempt_fail_allocation = 0;
    run(&f);
    wl_columnar_join_test_attempt_fail_allocation = -1;
    CHECK(f.status.semantic_result == ENOMEM && !f.status.committed &&
        !f.session.memory_budget_denied);
    CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->top == 1 &&
        wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel == f.left);
    wl_evaluation_control_report_t report;
    CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
        ENOMEM, 0) == ENOMEM);
    CHECK(!wl_evaluation_control_report(f.operation, &report) &&
        report.result == ENOMEM && report.consumed > 0);
    CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == 0);

    /* A fresh control attempt retries after the original refusal is reported. */
    CHECK(!wl_evaluation_control_begin(f.operation, &f.operation_owner));
    uint64_t successor_id =
        wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner,
        0, 0));
    CHECK(!wl_evaluation_control_report(f.operation, &report) &&
        report.attempt_id == successor_id && !report.consumed &&
        report.result == 0);
    CHECK(!wl_evaluation_control_begin(f.operation, &f.operation_owner));
    f.operation_id = wl_evaluation_control_active_attempt_id(f.operation);
    memset(&f.status, 0, sizeof(f.status));
    f.phase = 0;
    run(&f);
    CHECK(f.status.committed && !f.status.semantic_result &&
        wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel->nrows ==
        9);
    CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner,
        0, 0));
    fixture_close(&f);
    CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == 0);
    wl_columnar_memory_governor_ref_release(governor);
}

static void
right_filter_typed_and_empty_cases(void)
{
    uint8_t bytes[32];
    wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64, WIRELOG_TYPE_FLOAT};
    fixture_t rejected; fixture_init(&rejected, 2, 3, 5, 0);
    rejected.op.right_filter_expr = right_filter(bytes, 0);
    col_rel_destroy(rejected.registry[0]);
    rejected.registry[0] = relation_new("right", 2, 0);
    CHECK(!col_rel_set_column_types(rejected.registry[0], types, 2));
    for (uint32_t r = 0; r < 5; ++r) {
        int64_t values[] = {r, wl_columnar_float_to_bits((double)r + 0.5)};
        CHECK(!col_rel_append_row(rejected.registry[0], values));
    }
    /* Physical row 1 is rejected, so its invalid unused FLOAT lane is ignored. */
    rejected.registry[0]->columns[1][1] = INT64_C(0x7ff8000000000000);
    run(&rejected);
    CHECK(rejected.status.committed && !rejected.status.semantic_result);
    CHECK(wl_columnar_eval_stack_cleanup_stack(rejected.frame)->items[0].rel
        ->nrows == 9);
    fixture_close(&rejected);

    fixture_t selected; fixture_init(&selected, 2, 3, 5, 0);
    selected.op.right_filter_expr = right_filter(bytes, 0);
    col_rel_destroy(selected.registry[0]);
    selected.registry[0] = relation_new("right", 2, 0);
    CHECK(!col_rel_set_column_types(selected.registry[0], types, 2));
    for (uint32_t r = 0; r < 5; ++r) {
        int64_t values[] = {r, wl_columnar_float_to_bits((double)r + 0.5)};
        CHECK(!col_rel_append_row(selected.registry[0], values));
    }
    selected.registry[0]->columns[1][2] = INT64_C(0x7ff0000000000000);
    run(&selected);
    CHECK(selected.status.semantic_result == EINVAL &&
        !selected.status.committed);
    CHECK(wl_columnar_eval_stack_cleanup_stack(selected.frame)->top == 1 &&
        wl_columnar_eval_stack_cleanup_stack(selected.frame)->items[0].rel ==
        selected.left);
    fixture_close(&selected);

    fixture_t left_empty; fixture_init(&left_empty, 2, 0, 5, 0);
    left_empty.op.right_filter_expr = right_filter(bytes, 0);
    col_rel_destroy(left_empty.registry[0]);
    left_empty.registry[0] = relation_new("right", 2, 0);
    CHECK(!col_rel_set_column_types(left_empty.registry[0], types, 2));
    for (uint32_t r = 0; r < 5; ++r) {
        int64_t values[] = {r, wl_columnar_float_to_bits((double)r + 0.5)};
        CHECK(!col_rel_append_row(left_empty.registry[0], values));
    }
    left_empty.registry[0]->columns[1][0] =
        INT64_C(0x7ff8000000000000);
    run(&left_empty);
    CHECK(left_empty.status.semantic_result == EINVAL &&
        !left_empty.status.committed);
    fixture_close(&left_empty);

    /* An invalid expression is skipped when no right relation is selected. */
    fixture_t missing; fixture_init(&missing, 2, 3, 5, 0);
    missing.op.right_relation = "absent";
    missing.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
    run(&missing);
    CHECK(missing.status.committed && !missing.status.semantic_result);
    fixture_close(&missing);

    fixture_t forced; fixture_init(&forced, 2, 3, 5, 0);
    forced.op.delta_mode = WL_DELTA_FORCE_DELTA;
    forced.session.delta_seeded = true;
    forced.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
    run(&forced);
    CHECK(forced.status.committed && !forced.status.semantic_result);
    fixture_close(&forced);

    fixture_t signed_zero; fixture_init(&signed_zero, 2, 3, 3, 0);
    signed_zero.op.right_filter_expr = right_filter(bytes, 5);
    col_rel_destroy(signed_zero.registry[0]);
    signed_zero.registry[0] = relation_new("right", 2, 0);
    CHECK(!col_rel_set_column_types(signed_zero.registry[0], types, 2));
    for (uint32_t r = 0; r < 3; ++r) {
        int64_t values[] = {r, wl_columnar_float_to_bits(0.0)};
        CHECK(!col_rel_append_row(signed_zero.registry[0], values));
    }
    signed_zero.registry[0]->columns[1][0] =
        wl_columnar_float_to_bits(-0.0);
    run(&signed_zero);
    CHECK(signed_zero.status.committed && !signed_zero.status.semantic_result);
    CHECK(signed_zero.registry[0]->columns[1][0] ==
        wl_columnar_float_to_bits(-0.0));
    col_rel_t *zero_output = wl_columnar_eval_stack_cleanup_stack(
        signed_zero.frame)->items[0].rel;
    CHECK(zero_output->nrows == 3 && zero_output->column_types[3] ==
        WIRELOG_TYPE_FLOAT);
    for (uint32_t r = 0; r < zero_output->nrows; ++r)
        CHECK(zero_output->columns[3][r] ==
            wl_columnar_float_to_bits(0.0));
    fixture_close(&signed_zero);
}

static void
right_filter_cancel_owned_case(void)
{
    fixture_t f; fixture_init(&f, 17, 3, 5, 0);
    uint8_t bytes[32]; f.op.right_filter_expr = right_filter(bytes, 0);
    wl_plan_relation_t plan = {.ops = &f.op, .op_count = 1};
    wl_columnar_eval_plan_numeric_attempt_t owner;
    wl_columnar_eval_plan_numeric_attempt_init(&owner);
    CHECK(!wl_columnar_eval_plan_numeric_attempt_begin(&owner, &plan, 0, 1,
        f.frame, &f.session, f.operation, f.operation_id, f.funding,
        f.funding_id));
    f.claimed = &owner;
    fixture_numeric_action_t numeric_action = {.owner = &owner,
                                               .funding = f.funding,
                                               .funding_id = f.funding_id};
    hook_fixture = &f; hook_phase = 44; hook_calls = 0;
    hook_restart = false;
    wl_columnar_join_test_attempt_checkpoint = checkpoint;
    run(&f);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    CHECK(hook_calls == 1 && !f.status.committed &&
        f.status.semantic_result == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(wl_columnar_eval_stack_cleanup_stack(f.frame)->top == 1 &&
        wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel == f.left);
    for (unsigned turns = 0;
        owner.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_DONE; ++turns) {
        CHECK(turns < 10);
        CHECK(!fixture_numeric_step_turn(&numeric_action));
    }
    CHECK(owner.semantic_result == WL_EVALUATION_CONTROL_CANCELLED &&
        !owner.completed);
    CHECK(!fixture_numeric_ack_turn(&numeric_action));
    f.claimed = NULL;
    wl_evaluation_control_report_t report;
    CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
        WL_EVALUATION_CONTROL_CANCELLED, 0) ==
        WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!wl_evaluation_control_report(f.operation, &report) &&
        report.result == WL_EVALUATION_CONTROL_CANCELLED && report.consumed);
    fixture_close(&f);
}

static void
right_filter_credit_retained_case(void)
{
    fixture_t f; fixture_init(&f, 17, 3, 5, 0);
    uint8_t bytes[32]; f.op.right_filter_expr = right_filter(bytes, 0);
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = 1u << 20, .usable_bytes = 1u << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); f.session.memory_governor = governor;
    wl_plan_relation_t plan = {.ops = &f.op, .op_count = 1};
    wl_columnar_eval_plan_numeric_attempt_t owner;
    wl_columnar_eval_plan_numeric_attempt_init(&owner);
    CHECK(!wl_columnar_eval_plan_numeric_attempt_begin(&owner, &plan, 0, 1,
        f.frame, &f.session, f.operation, f.operation_id, f.funding,
        f.funding_id));
    f.claimed = &owner;
    fixture_numeric_action_t numeric_action = {.owner = &owner,
                                               .funding = f.funding,
                                               .funding_id = f.funding_id};
    CHECK(!fixture_one_action(&f));
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(f.frame, &ctx,
        &owner));
    for (unsigned turns = 0;
        ctx->stage != WL_COLUMNAR_FILTER_STAGE_CREDIT; ++turns) {
        CHECK(turns < 1000);
        CHECK(!fixture_one_action(&f));
    }
    CHECK(!ctx->heap && ctx->values == ctx->inline_values && !ctx->program &&
        ctx->admitted && ctx->credit_committed && ctx->ref_held);
    uint64_t bytes_reserved = ctx->credit.bytes;
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    wl_columnar_memory_governor_test_refuse_next_release();
    CHECK(!fixture_one_action(&f));
    CHECK(f.status.progress == WL_COLUMNAR_FILTER_PROGRESS_RETAINED &&
        ctx->stage == WL_COLUMNAR_FILTER_STAGE_CREDIT && ctx->admitted &&
        ctx->ref_held && ctx->credit.bytes == bytes_reserved);
    CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == reserved);
    run(&f);
    CHECK(f.status.committed && !f.status.semantic_result);
    CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner, 0,
        0));
    for (unsigned turns = 0;
        owner.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_DONE; ++turns) {
        CHECK(turns < 10);
        CHECK(!fixture_numeric_step_turn(&numeric_action));
    }
    CHECK(!fixture_numeric_ack_turn(&numeric_action));
    f.claimed = NULL;
    fixture_close(&f);
    CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == 0);
    wl_columnar_memory_governor_ref_release(governor);
}

static col_rel_t *
probe_future_graph_source(fixture_t *f, bool timestamped)
{
    col_rel_t *bare = NULL, *out = NULL;
    CHECK(!col_rel_alloc(&bare, "missing graph"));
    bare->declared_ncols = 2; bare->has_graph_column = true;
    bare->graph_col_idx = 1;
    CHECK(!wl_columnar_relation_new_empty_input_operator_attempt_controlled(
            "future graph", bare, NULL, NULL, &out, f->operation,
            f->operation_id) && out);
    CHECK(!col_rel_destroy_checked(bare));
    if (timestamped) {
        CHECK(!col_rel_enable_timestamps(out));
    }
    return out;
}
static void
probe_future_graph_order(void)
{
    for (unsigned semi = 0; semi < 2; ++semi)for (unsigned timestamped = 0;
            timestamped < 2; ++timestamped)
            for (unsigned owned = 0; owned < 2; ++owned) {
                fixture_t f; fixture_init(&f, 0, 0, 0, 0);
                col_rel_destroy(f.left);
                f.left = probe_future_graph_source(&f, timestamped != 0);
                eval_stack_t *actual =
                    wl_columnar_eval_stack_cleanup_stack(f.frame);
                actual->items[0].rel = f.left;
                actual->items[0].owned = owned != 0; f.owns_left = owned != 0;
                f.op.op = semi?WL_PLAN_OP_SEMIJOIN:WL_PLAN_OP_ANTIJOIN;
                f.op.right_relation = "missing";
                const char *key = "col99"; f.op.key_count = 1;
                f.op.left_keys = &key; f.op.right_keys = &key;
                uint32_t projection = 99; f.op.project_count = 1;
                f.op.project_indices = &projection;
                f.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
                col_rel_t *reference = probe_future_graph_source(&f,
                        timestamped != 0);
                wl_col_session_t raw_session = {0};
                raw_session.rels = f.registry; raw_session.nrels = 1;
                wl_mem_ledger_init(&raw_session.mem_ledger, 0);
                eval_stack_t raw = {0};
                CHECK(!eval_stack_push(&raw, reference, owned != 0));
                CHECK(!(semi?col_op_semijoin(&f.op, &raw,
                    &raw_session):col_op_antijoin(&f.op, &raw, &raw_session)));
                CHECK(raw.top == 1 && raw.items[0].rel == reference);
                col_relation_snapshot_t before =
                    wl_columnar_relation_snapshot(f.left);
                run(&f);
                CHECK(!f.status.semantic_result && !f.status.committed &&
                    !f.status.cleanup_result &&
                    actual->top == 1 && actual->items[0].rel == f.left &&
                    actual->items[0].owned == (owned != 0) &&
                    wl_columnar_relation_snapshot_equal(before,
                    wl_columnar_relation_snapshot(f.left)) &&
                    f.left->has_graph_column && f.left->graph_col_idx == 1 &&
                    f.left->declared_ncols == 2 &&
                    (f.left->timestamps != NULL) == (timestamped != 0));
                CHECK(!eval_stack_drain(&raw));
                if (!owned) CHECK(!col_rel_destroy_checked(reference));
                raw_registry_clear(&raw_session); fixture_close(&f);
            }
    /* Actual governor precedence, pool fallback and original ownership. */
    for (unsigned placement = 0; placement < 4; ++placement)
        for (unsigned pooled = 0; pooled < 2; ++pooled)
            for (unsigned timestamped = 0; timestamped < 2; ++timestamped)
                for (unsigned owned = 0; owned < 2; ++owned) {
                    fixture_t f; fixture_init(&f, 0, 0, 0, 0);
                    col_rel_destroy(f.left);
                    f.left = probe_future_graph_source(&f, timestamped != 0);
                    eval_stack_t *actual =
                        wl_columnar_eval_stack_cleanup_stack(f.frame);
                    actual->items[0].rel = f.left;
                    actual->items[0].owned = owned != 0;
                    f.owns_left = owned != 0;
                    f.op.op = WL_PLAN_OP_ANTIJOIN;
                    col_rel_t *reference = probe_future_graph_source(&f,
                            timestamped != 0);
                    wl_columnar_memory_resolution_t resolution =
                    {.budget_bytes = UINT64_C(128)<<20,
                            .usable_bytes
                         = UINT64_C(128)<<20,
                            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING};
                    wl_columnar_memory_governor_ref_t *g =
                        wl_columnar_memory_governor_ref_create(&resolution);
                    CHECK(g);
                    if (placement == 1) f.session.memory_governor = g;
                    if (placement == 2) {
                        CHECK(!col_rel_attach_memory_governor(f.left, g));
                        CHECK(!col_rel_attach_memory_governor(reference, g));
                    }
                    if (placement ==
                        3) CHECK(!col_rel_attach_memory_governor(f.registry[0],
                            g));
                    delta_pool_t *pool = pooled?delta_pool_create(8,
                            sizeof(col_rel_t), 4096):NULL;
                    CHECK(!pooled || pool); f.session.delta_pool = pool;
                    eval_stack_t raw = {0};
                    CHECK(!eval_stack_push(&raw, reference, owned != 0));
                    wl_col_session_t raw_session = {0};
                    raw_session.rels = f.registry; raw_session.nrels = 1;
                    raw_session.memory_governor = placement == 1?g:NULL;
                    raw_session.delta_pool = pool;
                    wl_mem_ledger_init(&raw_session.mem_ledger, 0);
                    int expected = placement?EINVAL:ENOMEM;
                    CHECK(col_op_antijoin(&f.op, &raw,
                        &raw_session) == expected);
                    col_relation_snapshot_t before =
                        wl_columnar_relation_snapshot(f.left);
                    run(&f);
                    CHECK(f.status.semantic_result == expected &&
                        !f.status.committed && !f.status.cleanup_result &&
                        actual->items[0].rel == f.left &&
                        actual->items[0].owned == (owned != 0) &&
                        wl_columnar_relation_snapshot_equal(before,
                        wl_columnar_relation_snapshot(f.left)));
                    CHECK(!eval_stack_drain(&raw));
                    if (!owned) CHECK(!col_rel_destroy_checked(reference));
                    raw_registry_clear(&raw_session); fixture_close(&f);
                    delta_pool_destroy(pool);
                    CHECK(!wl_columnar_memory_reserved(
                            wl_columnar_memory_governor_ref_get(g)));
                    wl_columnar_memory_governor_ref_release(g);
                }
}

static void
filtered_probe_cases(void)
{
    const uint32_t widths[] = {0, 1, 17, 65, 257};
    for (unsigned anti = 0; anti < 2; ++anti)
        for (unsigned keyed = 0; keyed < 2; ++keyed)
            for (size_t w = 0; w < sizeof(widths) / sizeof(widths[0]); ++w)
                for (unsigned filter = 0; filter < 3; ++filter) {
                    if ((!widths[w] && keyed) || (!widths[w] && !filter))
                        continue;
                    fixture_t f;
                    fixture_init(&f, widths[w], 9, 65, 0);
                    f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                    f.op.key_count = keyed;
                    uint8_t bytes[32];
                    f.op.right_filter_expr = right_filter(bytes,
                            (uint8_t)filter);
                    /* Independently specified fixture keys are the row index.
                     * col0-even filter admits noncontiguous original rows,
                     * including64, while only9 original left rows exist. */
                    uint32_t expected = filter == 2 ? (anti ? 9 : 0)
                        : !keyed ? (anti ? 0 : 9)
                        : !filter ? (anti ? 4 : 5) : (anti ? 0 : 9);
                    probe_compare(&f, expected);
                    col_rel_t *out =
                        wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel;
                    if (keyed && !filter)
                        for (uint32_t row = 0; row < out->nrows; ++row)
                            CHECK(out->columns[0][row] ==
                                (int64_t)(row * 2 + anti));
                    fixture_close(&f);
                }
    /* A high original row must be reached in the actual collision chain,
    * not just inserted. Rejected duplicates cannot create membership. */
    for (unsigned anti = 0; anti < 2; ++anti) {
        fixture_t f; fixture_init(&f, 2, 3, 65, 0);
        f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        f.op.key_count = 1;
        uint8_t predicate[] = {WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '1'};
        f.op.right_filter_expr = (wl_plan_expr_buffer_t){predicate,
                                                         sizeof(predicate)};
        wl_columnar_relation_touch_storage(f.left);
        wl_columnar_relation_touch_storage(f.registry[0]);
        f.left->columns[0][0] = 64; f.left->columns[0][1] = 17;
        f.left->columns[0][2] = 99;
        for (uint32_t r = 0; r < 65; ++r) {
            f.registry[0]->columns[0][r] = 1000 + r;
            f.registry[0]->columns[1][r] = 0;
        }
        f.registry[0]->columns[0][1] = 64; /* Rejected duplicate. */
        f.registry[0]->columns[0][3] = 64;
        f.registry[0]->columns[1][3] = 1;
        f.registry[0]->columns[0][16] = 17; /* Rejected duplicate. */
        f.registry[0]->columns[0][64] = 17;
        f.registry[0]->columns[1][64] = 1;
        f.registry[0]->columns[0][63] = 99; /* Only rejected witness. */
        probe_compare(&f, anti ? 1 : 2);
        const col_rel_t *out =
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
        CHECK(out->columns[0][0] == (anti ? 99 : 64));
        if (!anti) CHECK(out->columns[0][1] == 17);
        fixture_close(&f);
    }

}

static void
filtered_probe_error_and_stop_cases(void)
{
    const unsigned phases[] = {43, 44, 45, 46, 26, 28, 29, 30, 31, 18};
    for (unsigned anti = 0; anti < 2; ++anti) {
        for (size_t phase = 0; phase < sizeof(phases) / sizeof(phases[0]);
            ++phase)
            for (unsigned turnover = 0; turnover < 2; ++turnover) {
                fixture_t f; fixture_init(&f, 17, 3, 65, 0);
                f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
                f.op.key_count = 1;
                uint8_t bytes[32];
                f.op.right_filter_expr = right_filter(bytes, 0);
                hook_fixture = &f; hook_phase = phases[phase]; hook_calls = 0;
                hook_restart = turnover != 0;
                wl_columnar_join_test_attempt_checkpoint = checkpoint;
                run(&f);
                wl_columnar_join_test_attempt_checkpoint = NULL;
                CHECK(hook_calls == 1 && !f.status.committed
                    && f.status.semantic_result ==
                    (turnover ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED)
                    && wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel == f.left);
                fixture_close(&f);
            }
        for (unsigned expression = 0; expression < 3; ++expression) {
            fixture_t f; fixture_init(&f, 2, expression == 0 ? 0 : 3, 5, 0);
            f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
            f.op.key_count = 1;
            uint8_t bytes[32];
            f.op.right_filter_expr = right_filter(bytes,
                    expression == 2 ? 4 : 2);
            /* All false, failed division, and empty left all finish the full
            * required filter before producing zero/semi or all/anti rows. */
            probe_compare(&f, expression == 0 || !anti ? 0 : 3);
            fixture_close(&f);
        }
        fixture_t nullary; fixture_init(&nullary, 2, 3, 0, 0);
        col_rel_destroy(nullary.registry[0]);
        nullary.registry[0] = relation_new("right", 0, 5);
        nullary.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        nullary.op.key_count = 1;
        uint8_t bytes[32];
        nullary.op.right_filter_expr = right_filter(bytes, 2);
        probe_compare(&nullary, anti ? 3 : 0);
        fixture_close(&nullary);
        fixture_t missing; fixture_init(&missing, 2, 3, 5, 0);
        missing.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
        missing.op.right_relation = "missing";
        missing.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
        run(&missing);
        CHECK(!missing.status.semantic_result && !missing.status.committed
            && wl_columnar_eval_stack_cleanup_stack(
                missing.frame)->items[0].rel == missing.left);
        fixture_close(&missing);
        for (unsigned selected = 0; selected < 2; ++selected) {
            fixture_t f; fixture_init(&f, 2, 3, 0, 0);
            f.op.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN;
            f.op.key_count = 1;
            f.op.right_filter_expr = right_filter(bytes, 0);
            col_rel_destroy(f.registry[0]);
            f.registry[0] = relation_new("right", 2, 0);
            wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64,
                                             WIRELOG_TYPE_FLOAT};
            CHECK(!col_rel_set_column_types(f.registry[0], types, 2));
            for (uint32_t r = 0; r < 5; ++r) {
                int64_t row[] = {r, wl_columnar_float_to_bits((double)r)};
                CHECK(!col_rel_append_row(f.registry[0], row));
            }
            f.registry[0]->columns[1][selected ? 2 : 1] =
                INT64_C(0x7ff8000000000000);
            if (selected) {
                /* Invalid accepted row wins before malformed projection guard;
                 * never call raw with its inconsistent pointer/count contract. */
                if (!anti) f.op.project_count = 1;
                run(&f);
                CHECK(f.status.semantic_result == EINVAL && !f.status.committed
                    && wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel == f.left);
            } else probe_compare(&f, anti ? 1 : 2);
            fixture_close(&f);
        }
    }
}

static void
right_scalar_function_cases(void)
{
    const uint8_t predicate[] = {
        WL_PLAN_EXPR_VAR_STRING, 4, 0, 'c', 'o', 'l', '1',
        WL_PLAN_EXPR_CONST_STR, 3, 0, 'c', 'h', 'o',
        WL_PLAN_EXPR_STR_FN_CONTAINS
    };
    for (unsigned kind = 0; kind < 3; ++kind)
        for (unsigned fault = 0; fault < 3; ++fault) {
            fixture_t f; fixture_init(&f, 2, 3, 5, 0);
            wl_intern_t *intern = wl_intern_create(); CHECK(intern);
            f.session.intern = intern;
            f.op.op = kind == 0 ? WL_PLAN_OP_JOIN
            : kind == 1 ? WL_PLAN_OP_SEMIJOIN : WL_PLAN_OP_ANTIJOIN;
            f.op.key_count = 1;
            f.op.right_filter_expr = (wl_plan_expr_buffer_t){predicate,
                                                             sizeof(predicate)};
            char long_text[2050]; memset(long_text, 'x', sizeof(long_text));
            memcpy(long_text + sizeof(long_text) - 4, "cho", 4);
            int64_t yes = wl_intern_put(intern, long_text);
            int64_t no = wl_intern_put(intern, "absent");
            CHECK(yes >= 0 && no >= 0);
            wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64,
                                             WIRELOG_TYPE_STRING};
            CHECK(!col_rel_set_column_types(f.registry[0], types, 2));
            for (uint32_t r = 0; r < 5; ++r)
                f.registry[0]->columns[1][r] = r % 2 ? no : yes;
            if (fault) {
                hook_fixture = &f; hook_phase = 44; hook_calls = 0;
                hook_restart = fault == 2;
                wl_columnar_join_test_attempt_checkpoint = checkpoint;
                run(&f);
                wl_columnar_join_test_attempt_checkpoint = NULL;
                CHECK(hook_calls == 1 && !f.status.committed
                    && f.status.semantic_result == (fault == 2 ? EINVAL
                    : WL_EVALUATION_CONTROL_CANCELLED)
                    && wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel == f.left);
                fixture_close(&f); wl_intern_free(intern);
                continue;
            }
            if (!kind) compare_raw(&f);
            else probe_compare(&f, kind == 1 ? 2 : 1);
            const col_rel_t *out =
                wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
            CHECK(out->nrows == (kind == 2 ? 1u : 2u));
            CHECK(out->columns[0][0] == (kind == 2 ? 1 : 0));
            if (kind != 2) CHECK(out->columns[0][1] == 2);
            fixture_close(&f); wl_intern_free(intern);
        }
}

/* EQ/NEQ compile to canonical-id comparisons naturally; these two STRING
 * opcodes are decoder compatibility controls, with genuine RHS intern context. */
static void right_string_comparator_compatibility(void) {
    for (unsigned neq = 0; neq < 2; ++neq) {
        fixture_t f; fixture_init(&f, 2, 3, 5, 0); f.op.key_count = 1;
        wl_intern_t *intern = wl_intern_create(); CHECK(intern);
        f.session.intern = intern;
        int64_t yes = wl_intern_put(intern, "echo"),
            no = wl_intern_put(intern, "absent");
        CHECK(yes >= 0 && no >= 0);
        wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64,
                                         WIRELOG_TYPE_STRING};
        CHECK(!col_rel_set_column_types(f.registry[0], types, 2));
        for (uint32_t r = 0; r < 5;
            ++r) f.registry[0]->columns[1][r] = r%2?no:yes;
        uint8_t expression[] = {WL_PLAN_EXPR_VAR_STRING, 4, 0, 'c', 'o', 'l',
                                '1',
                                WL_PLAN_EXPR_CONST_STR, 6, 0, 'a', 'b', 's',
                                'e', 'n', 't', 0};
        expression[sizeof(expression)-
            1] =
            (uint8_t)(neq?WL_PLAN_EXPR_CMP_STR_NEQ:WL_PLAN_EXPR_CMP_STR_EQ);
        f.op.right_filter_expr = (wl_plan_expr_buffer_t){expression,
                                                         sizeof(expression)};
        run(&f); CHECK(!f.status.semantic_result && f.status.committed);
        const col_rel_t *out =
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
        CHECK(out->nrows == (neq?2u:1u)); unsigned mask = 0;
        for (uint32_t r = 0; r < out->nrows; ++r) {
            int64_t key = col_rel_get(out, r, 0); CHECK(key >= 0 && key <= 2);
            unsigned bit = 1u<<(unsigned)key; CHECK(!(mask&bit)); mask |= bit;
        }
        CHECK(mask == (neq?5u:2u)); fixture_close(&f); wl_intern_free(intern);
    }
}

static fixture_t *shared_fixture;
static col_rel_t *shared_owner;
static unsigned shared_reads;
static bool shared_cancel;
static void shared_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress) {
    if (phase != 44)return;
    fixture_t *f = shared_fixture; wl_columnar_filter_context_t *ctx = NULL;
    CHECK(f && control == f->operation && progress < 5 &&
        !wl_columnar_eval_stack_filter_context(f->frame, &ctx));
    const col_rel_t *alias = f->registry[0];
    CHECK(alias != shared_owner && alias->storage_owner == shared_owner &&
        ctx->join_operation == &f->op &&
        ctx->join_right.identity == &ctx->join_right &&
        ctx->join_right.phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD &&
        ctx->join_right.descriptor == alias &&
        ctx->join_right.owner == shared_owner &&
        ctx->join_right.owner_reader.owner == &shared_owner->source_access &&
        ctx->join_right.descriptor_reader.owner == &alias->descriptor_access &&
        ctx->join_right.timestamps == alias->timestamps &&
        ctx->source.timestamps == f->left->timestamps &&
        col_rel_get(alias, (uint32_t)progress, 0) == (int64_t)progress);
    ++shared_reads;
    if (shared_cancel) wl_evaluation_control_request_cancel(control);
}
static void ordinary_shared_stamped_source(void) {
    fixture_t f; fixture_init(&f, 2, 3, 5, 0); f.op.key_count = 1;
    uint8_t bytes[32]; f.op.right_filter_expr = right_filter(bytes, 0);
    CHECK(!col_rel_enable_timestamps(f.left) &&
        !col_rel_enable_timestamps(f.registry[0]));
    const int64_t weights[] = {0, -1, 1, 3, -4};
    for (uint32_t r = 0; r < 5;
        ++r) f.registry[0]->timestamps[r] = (col_delta_timestamp_t){
            .iteration = 10+r, .stratum = 20+r, .worker = 30+r,
            .multiplicity = weights[r]
        };
    for (uint32_t r = 0; r < 3;
        ++r) f.left->timestamps[r] = (col_delta_timestamp_t){
            .iteration = 110+r, .stratum = 120+r, .worker = 130+r,
            .multiplicity = weights[r]
        };
    col_rel_t *root = f.registry[0];
    f.registry[0] = relation_new("right", 2, 0);
    CHECK(!col_rel_install_shared_view(f.registry[0], root) &&
        col_rel_storage_alias_borrow_count(root) == 1 &&
        f.registry[0]->timestamps != root->timestamps);
    for (uint32_t r = 0; r < 5;
        ++r) f.registry[0]->timestamps[r].iteration += 1000;
    col_delta_timestamp_t lhs[3], rhs[5], backing[5];
    memcpy(lhs, f.left->timestamps, sizeof(lhs));
    memcpy(rhs, f.registry[0]->timestamps, sizeof(rhs));
    memcpy(backing, root->timestamps, sizeof(backing));
    col_relation_snapshot_t left_snapshot =
        wl_columnar_relation_snapshot(f.left),
        right_snapshot = wl_columnar_relation_snapshot(f.registry[0]),
        root_snapshot = wl_columnar_relation_snapshot(root);
    shared_fixture = &f; shared_owner = root; shared_cancel = true;
    shared_reads = 0;
    wl_columnar_join_test_attempt_checkpoint = shared_checkpoint; run(&f);
    CHECK(shared_reads == 1 &&
        f.status.semantic_result == WL_EVALUATION_CONTROL_CANCELLED &&
        !f.status.committed &&
        wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel == f.left);
    CHECK(!memcmp(lhs, f.left->timestamps, sizeof(lhs)) &&
        !memcmp(rhs, f.registry[0]->timestamps, sizeof(rhs)) && !memcmp(backing,
        root->timestamps, sizeof(backing)) &&
        wl_columnar_relation_snapshot_equal(left_snapshot,
        wl_columnar_relation_snapshot(f.left)) &&
        wl_columnar_relation_snapshot_equal(right_snapshot,
        wl_columnar_relation_snapshot(f.registry[0])) &&
        wl_columnar_relation_snapshot_equal(root_snapshot,
        wl_columnar_relation_snapshot(root)) &&
        !atomic_load_explicit(&root->source_access.state,
        memory_order_seq_cst) &&
        !atomic_load_explicit(&f.registry[0]->descriptor_access.state,
        memory_order_seq_cst));
    CHECK(wl_evaluation_control_finish(f.operation, &f.operation_owner,
        WL_EVALUATION_CONTROL_CANCELLED, 0) == WL_EVALUATION_CONTROL_CANCELLED);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report) &&
        report.result == WL_EVALUATION_CONTROL_CANCELLED &&
        !report.cleanup_status && report.consumed);
    CHECK(!wl_evaluation_control_reset(f.operation) &&
        !wl_evaluation_control_begin(f.operation, &f.operation_owner));
    f.operation_id = wl_evaluation_control_active_attempt_id(f.operation);
    f.phase = 0;
    memset(&f.status, 0, sizeof(f.status)); shared_cancel = false;
    shared_reads = 0; run(&f);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    CHECK(shared_reads == 5 && f.status.committed && !f.status.semantic_result);
    const col_rel_t *out =
        wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
    CHECK(out->nrows == 2 && out->ncols == 4 && !out->timestamps);
    unsigned mask = 0;
    for (uint32_t r = 0; r < out->nrows; ++r) {
        int64_t key = col_rel_get(out, r, 0); CHECK((key == 0 || key == 2) &&
            col_rel_get(out, r, 1) == key+1 && col_rel_get(out, r, 2) == key &&
            col_rel_get(out, r, 3) == key+1 && !(mask&(1u<<(unsigned)key)));
        mask |= 1u<<(unsigned)key;
    }
    CHECK(mask == 5 && !memcmp(lhs, f.left->timestamps, sizeof(lhs)) &&
        !memcmp(rhs, f.registry[0]->timestamps, sizeof(rhs)) && !memcmp(backing,
        root->timestamps, sizeof(backing)) &&
        wl_columnar_relation_snapshot_equal(left_snapshot,
        wl_columnar_relation_snapshot(f.left)) &&
        wl_columnar_relation_snapshot_equal(right_snapshot,
        wl_columnar_relation_snapshot(f.registry[0])) &&
        wl_columnar_relation_snapshot_equal(root_snapshot,
        wl_columnar_relation_snapshot(root)) &&
        !atomic_load_explicit(&root->source_access.state,
        memory_order_seq_cst) &&
        !atomic_load_explicit(&f.registry[0]->descriptor_access.state,
        memory_order_seq_cst));
    fixture_close(&f); CHECK(!col_rel_storage_alias_borrow_count(root));
    col_rel_destroy(root);
    shared_fixture = NULL; shared_owner = NULL;
}
static unsigned integer_key_private_rows;
static void integer_key_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress) {
    (void)control; if (phase == 28) {
        CHECK(progress < 2); ++integer_key_private_rows;
    }
}
static void ordinary_integer_enum_keys(void) {
    const wirelog_column_type_t integers[] = {WIRELOG_TYPE_INT32,
                                              WIRELOG_TYPE_UINT32,
                                              WIRELOG_TYPE_INT64,
                                              WIRELOG_TYPE_UINT64,
                                              WIRELOG_TYPE_BOOL};
    for (unsigned i = 0; i < sizeof(integers)/sizeof(*integers); ++i) {
        fixture_t f; fixture_init(&f, 2, 2, 2, 0); f.op.key_count = 1;
        wirelog_column_type_t types[] = {integers[i], WIRELOG_TYPE_INT64};
        CHECK(!col_rel_set_column_types(f.left, types,
            2) && !col_rel_set_column_types(f.registry[0], types, 2));
        integer_key_private_rows = 0;
        wl_columnar_join_test_attempt_checkpoint = integer_key_checkpoint;
        run(&f); wl_columnar_join_test_attempt_checkpoint = NULL;
        CHECK(!f.status.semantic_result && f.status.committed &&
            integer_key_private_rows == 2);
        const col_rel_t *out =
            wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
        CHECK(out->nrows == 2 && out->ncols == 4 &&
            out->column_types[0] == integers[i] &&
            out->column_types[2] == integers[i]);
        unsigned mask = 0;
        for (uint32_t r = 0; r < out->nrows; ++r) {
            int64_t k = col_rel_get(out, r, 0);
            CHECK(k >= 0 && k <= 1 && col_rel_get(out, r, 2) == k &&
                col_rel_get(out, r, 1) == k+1 && col_rel_get(out, r,
                3) == k+1 && !(mask&(1u<<(unsigned)k)));
            mask |= 1u<<(unsigned)k;
        }
        CHECK(mask == 3); fixture_close(&f);
    }
}
static void ordinary_cap_priorities(void) {
    for (unsigned kind = 0; kind < 3; ++kind)
        for (unsigned boundary = 0; boundary < 4; ++boundary) {
            fixture_t f; fixture_init(&f, 2, 2, 2, 0);
            unsigned pairs = kind?2u:4u;
            if (kind) f.op.key_count = 1;
            uint32_t projected[] = {0};
            if (kind == 2) {
                f.op.project_count = 1; f.op.project_indices = projected;
            }
            f.session.join_output_limit = !boundary?0u:pairs+boundary-2u;
            run(&f); bool overflow = boundary == 1 || boundary == 2;
            CHECK(f.status.semantic_result == (overflow?EOVERFLOW:0) &&
                f.status.committed == !overflow);
            if (!overflow) {
                const col_rel_t *out =
                    wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel;
                CHECK(out->nrows == pairs && out->ncols == (kind == 2?1u:4u));
            } else CHECK(wl_columnar_eval_stack_cleanup_stack(
                        f.frame)->items[0].rel == f.left);
            fixture_close(&f);
        }
    for (unsigned missing = 0; missing < 3; ++missing) {
        fixture_t f; fixture_init(&f, 2, 2, missing == 2?0u:2u, 0);
        f.op.key_count = 1; f.session.join_output_limit = 1;
        f.op.right_filter_expr = (wl_plan_expr_buffer_t){NULL, 1};
        if (missing == 1)f.op.right_relation = "absent";
        run(&f); CHECK(f.status.semantic_result == (missing == 1?0:EINVAL));
        if (missing == 1)CHECK(f.status.committed &&
                !wl_columnar_eval_stack_cleanup_stack(
                    f.frame)->items[0].rel->nrows);
        else CHECK(!f.status.committed &&
                wl_columnar_eval_stack_cleanup_stack(f.frame)->items[0].rel ==
                f.left);
        fixture_close(&f);
    }
}

/* Constructed internal descriptors verify the admission/error boundary;
 * public compiler-selected representation histories live in join_inline.
 * Unkeyed existence probes (#2372) read INLINE operands on either side: a
 * nonempty right keeps every left row for SEMIJOIN and none for ANTIJOIN. */
static void
inline_admission_boundaries(void)
{
    for (unsigned side = 0; side < 2; ++side)
        for (unsigned kind = 0; kind < 4; ++kind) {
            fixture_t f; fixture_init(&f, 2, 3, 5, 0);
            col_rel_t *input = side ? f.registry[0] : f.left;
            const col_rel_logical_col_t schema[] = {
                {WIRELOG_COMPOUND_KIND_INLINE, 2, 1}
            };
            CHECK(!col_rel_apply_compound_schema(input, schema, 1));
            CHECK(input->compound_kind == WIRELOG_COMPOUND_KIND_INLINE
                && input->ncols == 2 && input->compound_arity_map[0] == 2);
            if (kind == 1) input->compound_arity_map[0] = 3;
            if (kind == 2) f.op.op = WL_PLAN_OP_SEMIJOIN;
            if (kind == 3) f.op.op = WL_PLAN_OP_ANTIJOIN;
            run(&f);
            int expected = kind == 1 ? EINVAL : 0;
            CHECK(f.status.semantic_result == expected
                && f.status.execution_result == expected
                && !f.status.cleanup_result && f.status.committed == !expected);
            eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f.frame);
            CHECK(stack && stack->top == 1);
            if (expected) CHECK(stack->items[0].rel == f.left);
            else if (kind == 2) CHECK(stack->items[0].rel->nrows == 3
                    && stack->items[0].rel->ncols == 2);
            else if (kind == 3) CHECK(!stack->items[0].rel->nrows
                    && stack->items[0].rel->ncols == 2);
            else CHECK(stack->items[0].rel->nrows == 15
                    && stack->items[0].rel->ncols == 4);
            if (kind == 1) input->compound_arity_map[0] = 2;
            fixture_close(&f);
        }
}

/* Actual paid JOIN registry consumption; these are admitted direct consumers,
 * not natural immutable append producers or a controlled materialized cache. */
static unsigned long_lookup_slot, long_lookup_late;
static uint64_t long_lookup_spent;
static bool long_lookup_cancel, long_lookup_expected_delta;

static void
long_lookup_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    if (phase == 5) long_lookup_slot = (unsigned)progress;
    if (phase == 6 && long_lookup_slot == 1 && progress == 257) {
        ++long_lookup_late;
        CHECK(!wl_evaluation_control_test_active_consumed(control,
            wl_evaluation_control_active_attempt_id(control),
            &long_lookup_spent));
        if (long_lookup_cancel) wl_evaluation_control_request_cancel(control);
    }
    if (phase == 24) {
        selector_checkpoint(control, phase, progress);
        wl_columnar_filter_context_t *ctx = NULL;
        CHECK(!wl_columnar_eval_stack_filter_context(selector_fixture->frame,
            &ctx));
        CHECK(ctx->join_right.descriptor_view_generation ==
            selector_right->view_generation
            && ctx->join_result_is_delta == long_lookup_expected_delta);
    }
}

static void
long_join_setup(fixture_t *f, char *name, char *delta_name, unsigned length,
    bool decoy_only, bool empty_delta, bool full)
{
    memset(name, 'a', length); name[length] = '\0';
    snprintf(delta_name, 516, "$d$%s", name);
    fixture_init(f, 2, 1, 0, 0);
    col_rel_destroy(f->registry[0]);
    f->registry[0] = relation_new(name, 2, 0);
    const int64_t rows[][2] = {{7, 17}, {8, 18}, {9, 19}};
    for (unsigned i = 0; i < 3;
        ++i) CHECK(!col_rel_append_row(f->registry[0], rows[i]));
    char decoy[256]; memcpy(decoy, delta_name, 255); decoy[255] = '\0';
    f->registry[1] = relation_new(decoy_only ? decoy : delta_name, 2, 0);
    const int64_t value[] = {decoy_only ? 777 : 37, decoy_only ? 778 : 47};
    if (!empty_delta) CHECK(!col_rel_append_row(f->registry[1], value));
    f->session.nrels = 2; f->session.delta_seeded = true;
    f->op.right_relation = name;
    f->op.delta_mode = full ? WL_DELTA_FORCE_FULL : WL_DELTA_FORCE_DELTA;
}

static void
long_join_literal(fixture_t *f, unsigned rows, int64_t first, bool delta)
{
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f->frame);
    CHECK(stack && stack->top == 1 && stack->items[0].owned
        && stack->items[0].is_delta == delta);
    const col_rel_t *r = stack->items[0].rel;
    CHECK(r && r->ncols == 4 && r->nrows == rows);
    for (uint32_t i = 0; i < rows; ++i) {
        CHECK(r->columns[0][i] == 0 && r->columns[1][i] == 1);
        CHECK(r->columns[2][i] == first + i &&
            r->columns[3][i] == first + i + 10);
    }
}

static void
long_join_retry_frame(fixture_t *f)
{
    int cause = f->status.semantic_result;
    CHECK(f->phase == 3 && !wl_columnar_eval_stack_cleanup_finish(&f->frame));
    CHECK(wl_evaluation_control_finish(f->operation, &f->operation_owner, cause,
        0) == cause);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f->operation, &report));
    CHECK(!wl_evaluation_control_report(f->operation, &report)
        && report.result == cause && !report.execution_status
        && report.stop_reason == cause && !report.cleanup_status);
    CHECK(!wl_evaluation_control_reset(f->operation)
        && !wl_evaluation_control_configure(f->operation, 0)
        && !wl_evaluation_control_begin(f->operation, &f->operation_owner));
    f->operation_id = wl_evaluation_control_active_attempt_id(f->operation);
    CHECK(!wl_evaluation_control_finish(f->funding, &f->funding_owner, 0, 0)
        && !wl_evaluation_control_reset(f->funding)
        && !wl_evaluation_control_begin(f->funding, &f->funding_owner));
    f->funding_id = wl_evaluation_control_active_attempt_id(f->funding);
    CHECK(!wl_columnar_eval_stack_cleanup_begin(&f->session, &f->frame));
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(f->frame),
        f->left, false));
    memset(&f->status, 0, sizeof(f->status));
    f->phase = f->turns = f->witnesses = 0; f->protocol = 0;
}

static void
long_delta_join_sources(void)
{
    const unsigned lengths[] = {252, 253, 300, 300, 300, 300};
    uint64_t late_budget = 0;
    for (unsigned c = 0; c < 6; ++c) {
        char name[513], delta_name[516]; fixture_t f;
        bool decoy = c == 3, empty = c == 4, full = c == 5;
        long_join_setup(&f, name, delta_name, lengths[c], decoy, empty, full);
        bool chosen = !decoy && !empty && !full;
        selector_fixture = &f;
        selector_right = chosen ? f.registry[1] : f.registry[0];
        selector_witnesses = long_lookup_late = 0; long_lookup_cancel = false;
        long_lookup_expected_delta = chosen;
        col_relation_snapshot_t before[] =
        {wl_columnar_relation_snapshot(f.registry[0]),
         wl_columnar_relation_snapshot(
             f.registry[1])};
        wl_columnar_join_test_attempt_checkpoint = long_lookup_checkpoint;
        run(&f); wl_columnar_join_test_attempt_checkpoint = NULL;
        CHECK(selector_witnesses == 1 && !f.status.semantic_result &&
            f.status.committed);
        long_join_literal(&f, full ? 3u : chosen ? 1u : 0u, full ? 7 : 37,
            chosen);
        for (unsigned i = 0; i < 2; ++i)
            CHECK(wl_columnar_relation_snapshot_equal(before[i],
                wl_columnar_relation_snapshot(f.registry[i])));
        if (c == 2) {
            CHECK(long_lookup_late == 1 && long_lookup_spent > 0);
            late_budget = long_lookup_spent;
        }
        fixture_close(&f);
    }
    CHECK(late_budget);
    for (unsigned work = 0; work < 2; ++work) {
        char name[513], delta_name[516]; fixture_t f;
        long_join_setup(&f, name, delta_name, 300, false, false, false);
        if (work) {
            CHECK(!wl_evaluation_control_finish(f.operation, &f.operation_owner,
                0, 0)
                && !wl_evaluation_control_reset(f.operation)
                && !wl_evaluation_control_configure(f.operation, late_budget)
                && !wl_evaluation_control_begin(f.operation,
                &f.operation_owner));
            f.operation_id =
                wl_evaluation_control_active_attempt_id(f.operation);
        }
        selector_fixture = &f; selector_right = f.registry[1];
        selector_witnesses = long_lookup_late = 0; long_lookup_cancel = !work;
        long_lookup_expected_delta = true;
        col_relation_snapshot_t input =
            wl_columnar_relation_snapshot(f.registry[1]);
        wl_columnar_join_test_attempt_checkpoint = long_lookup_checkpoint;
        run(&f); wl_columnar_join_test_attempt_checkpoint = NULL;
        long_lookup_cancel = false;
        int cause =
            work ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED;
        CHECK(long_lookup_late == 1 && f.status.semantic_result == cause
            && f.status.execution_result == cause && !f.status.cleanup_result &&
            !f.status.committed);
        eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f.frame);
        CHECK(stack && stack->top == 1 && stack->items[0].rel == f.left
            && !stack->items[0].owned
            && wl_columnar_relation_snapshot_equal(input,
            wl_columnar_relation_snapshot(f.registry[1])));
        long_join_retry_frame(&f);
        run(&f); CHECK(!f.status.semantic_result);
        long_join_literal(&f, 1, 37, true);
        long_join_retry_frame(&f);
        const int64_t future[] = {38, 48};
        CHECK(!col_rel_append_row(f.registry[1], future));
        run(&f); CHECK(!f.status.semantic_result);
        long_join_literal(&f, 2, 37, true);
        long_join_retry_frame(&f); run(&f); long_join_literal(&f, 2, 37, true);
        fixture_close(&f);
    }
    selector_fixture = NULL; selector_right = NULL;
    puts(
        "paid JOIN exact long delta identity/leases/late CANCEL+WORK/reset/future passed");
}

int
main(void)
{
    long_delta_join_sources();
    inline_admission_boundaries();
    filtered_probe_cases(); filtered_probe_error_and_stop_cases();
    probe_semantics(); probe_metadata(); probe_float_keys(); probe_rejections();
    probe_interrupts();
    probe_allocations_and_quota(); probe_literal_prefixes();
    probe_future_graph_order();
    probe_no_output_work(); probe_owned_authority(); probe_retained_credit();
    standalone_raw_case();
    parity_cases(); generated_case(false); generated_case(true); limit_cases();
    funding_case();
    retained_case(); governor_cases(); publication_case(); interrupt_cases();
    keyed_cases(); key_grammar_cases(); key_empty_and_type_cases();
    key_interrupt_cases(); key_governor_cases(); key_literal_prefixes();
    hash_literal_prefixes(); batch_knob_refused_case();
    ordinary_selector_sources();
    probe_right_filter_edges();
    right_scalar_function_cases();
    right_string_comparator_compatibility();
    ordinary_shared_stamped_source();
    ordinary_integer_enum_keys();
    ordinary_cap_priorities();
    right_filter_cases();
    right_filter_owned_storage_case();
    right_filter_owned_refusal_retry_case();
    right_filter_typed_and_empty_cases();
    right_filter_cancel_owned_case();
    right_filter_credit_retained_case();
    puts("ordinary cross/keyed JOIN raw parity and work-limit cleanup passed");
    return 0;
}
