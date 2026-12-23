/* Actual controlled session prefix schemas, FULL probes and truncation. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/ir/ir.h"
#include "../wirelog/ir/program.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/thread.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/wirelog-optimizer.h"
#include "../wirelog/wirelog-internal.h"
#include "join_probe_matrix_cases.h"
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

#include "join_batch_funding.h"

static wl_evaluation_control_t *active;
static wl_session_t *active_session;
static bool funding_test, short_grant, ordinary_decline, bare_gate_case;
static unsigned bare_gate_starts;
static uint64_t selected_limit, selected_id;
static uint64_t retirement_work, retry_limit, normal_capacity;
static bool selected_probe;
static uint64_t selected_original;
static unsigned probe_refusals, funded_probes;
static bool finishing;
static unsigned selected_consumers, refused_grants, paid_grants, probe_starts;
static unsigned prepared, consumers, indexes, schemas, stop_schema, stop_event;
static bool stopped, work_stop;
static int allocation_failure = -1;
static bool deny_schema;
static wl_columnar_memory_reservation_t peer;
static unsigned first_probe_op, first_probe_mode, first_probe_followups,
    first_probe_acks;
static uint64_t first_probe_limit, first_probe_prefix, first_probe_paid;
static bool first_probe_found, first_probe_inert_start;
static bool reset_enabled, reset_fault, reset_after, reset_fired,
    reset_recovery_pending;
static unsigned reset_target;
static size_t reset_bytes;
static wl_session_t *reset_session;
static col_rel_t *reset_head;
static col_relation_snapshot_t reset_head_snapshot;
static unsigned *reset_event_calls;
static void reset_recover(wl_session_t *, int);
extern void (*wl_columnar_session_test_step_reset_phase)(wl_col_session_t *,
    unsigned, size_t, bool);

static void
first_probe_checkpoint(wl_evaluation_control_t *control,
    wl_columnar_eval_plan_numeric_attempt_t *record)
{
    if (!first_probe_mode) return;
    if (first_probe_found) {
        if (first_probe_mode >= 2) {
            wl_columnar_filter_context_t *ctx = NULL;
            CHECK(!wl_columnar_eval_stack_filter_context_owned(record->frame,
                &ctx, record));
            CHECK(ctx->stage != WL_COLUMNAR_FILTER_STAGE_INERT
                && !ctx->program && !ctx->output && !ctx->private_output
                && !ctx->unary_started && !ctx->source_initialized
                && !ctx->batch_initialized && !ctx->join_right_initialized);
            ++first_probe_followups;
            if (ctx->stage == WL_COLUMNAR_FILTER_STAGE_DONE)
                ++first_probe_acks;
        }
        return;
    }
    const col_rel_t *input;
    const wl_plan_op_t *op;
    uint64_t generation;
    bool schema;
    if (wl_columnar_join_pipeline_test_stream_view(record, &input, &generation,
        &schema, &op) || op->op != first_probe_op || schema || !input->nrows)
        return;
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(record->frame, &ctx,
        record));
    CHECK(ctx->stage == WL_COLUMNAR_FILTER_STAGE_INERT && !ctx->control
        && !ctx->pin_owned && !ctx->program && !ctx->output);
    first_probe_found = first_probe_inert_start = true;
    CHECK(!wl_evaluation_control_test_active_consumed(control,
        wl_evaluation_control_active_attempt_id(control), &first_probe_prefix));
    if (first_probe_mode == 3) wl_evaluation_control_request_cancel(control);
}

static void
stop(void)
{
    if (stopped) return;
    stopped = true;
    if (work_stop) CHECK(wl_evaluation_control_charge(active, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(active);
}

static void
schema_checkpoint(const wl_columnar_join_schema_attempt_t *a)
{
    CHECK(a->control == active && !prepared && !indexes);
    ++schemas;
    if (deny_schema && schemas == 1) {
        wl_columnar_memory_governor_t *governor =
            wl_columnar_memory_governor_ref_get(a->governor);
        uint64_t available = (UINT64_C(512) <<
            20) - wl_columnar_memory_reserved(governor);
        CHECK(available > 1 && wl_columnar_memory_reserve(governor,
            available - 1, &peer));
    }
    if (stop_schema == schemas) stop();
}

static void
host_checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t producer_work)
{
    (void)generation; (void)extent; (void)producer_work;
    CHECK(control == active);
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_PREPARED) ++prepared;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER) {
        ++consumers;
        wl_col_session_t *session = (wl_col_session_t *)active_session;
        wl_columnar_eval_serial_framed_attempt_t *root = NULL;
        CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
            session, &root));
        if (funding_test && selected_limit) {
            wl_columnar_filter_context_t *ctx = NULL;
            CHECK(!wl_columnar_eval_stack_filter_context_owned(
                    session->cleanup_active, &ctx, &root->child));
            finishing = ctx->stage == WL_COLUMNAR_FILTER_STAGE_FINISH;
            if (ctx->stage == WL_COLUMNAR_FILTER_STAGE_BATCH
                || ctx->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_BATCH)
                retirement_work = 192;
            else if ((ctx->stage == WL_COLUMNAR_FILTER_STAGE_SOURCE
                && ctx->source_initialized) || (ctx->stage ==
                WL_COLUMNAR_FILTER_STAGE_JOIN_RIGHT_SOURCE
                && ctx->join_right_initialized))
                retirement_work = 128;
        }
        const col_rel_t *batch = NULL; const wl_plan_op_t *op = NULL;
        uint64_t gen = 0; bool schema = false;
        if (!wl_columnar_join_pipeline_test_stream_view(&root->child, &batch,
            &gen, &schema, &op)
            && (op->op == WL_PLAN_OP_SEMIJOIN ||
            op->op == WL_PLAN_OP_ANTIJOIN)){
            eval_stack_t *stack = NULL;
            CHECK(!wl_columnar_eval_stack_consumer_stack_owned(
                    session->cleanup_active,
                    session, &stack, &root->child, op) && stack->top);
            const col_rel_t *input = stack->items[stack->top - 1].rel;
            col_rel_t *right = session_find_rel(session, op->right_relation);
            CHECK(right &&
                !wl_columnar_join_pipeline_probe_source_owned(&root->child,
                session->cleanup_active, op, input, right));
            col_rel_t *delta = session_find_rel(session, "$d$gate");
            CHECK(delta &&
                wl_columnar_join_pipeline_probe_source_owned(&root->child,
                session->cleanup_active, op, input, delta) == EINVAL);
            int64_t value = 123;
            CHECK(col_rel_append_row(right, &value) == EBUSY);
            ++probe_starts;
        }
        /* Include the existing real source-validation debit in calibration. */
        first_probe_checkpoint(control, &root->child);
    }
    if (event == stop_event) stop();
}

static void
join_checkpoint(wl_evaluation_control_t *control, unsigned phase, uint64_t row)
{
    (void)row;
    CHECK(control == active);
    if (bare_gate_case && phase == 1) {
        wl_col_session_t *session = (wl_col_session_t *)active_session;
        wl_columnar_eval_serial_framed_attempt_t *root = NULL;
        CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
            session, &root));
        const wl_plan_op_t *op = &root->child.plan->ops[root->child.cursor];
        if (op->op == WL_PLAN_OP_SEMIJOIN) {
            eval_stack_t *stack = NULL;
            CHECK(!root->child.join_host && !strcmp(op->right_relation,
                "gate"));
            stack =
                wl_columnar_eval_stack_cleanup_stack(session->cleanup_active);
            CHECK(stack);
            CHECK(stack->top == 1 && stack->items[0].owned
                && stack->items[0].rel->nrows == 28 &&
                stack->items[0].rel->ncols == 4);
            ++bare_gate_starts;
        }
    }
    if (phase == 28) {
        CHECK(prepared || ordinary_decline); ++indexes;
    }
}

static uint64_t
funding_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t proposed)
{
    selected_limit = 0;
    retirement_work = 0;
    finishing = false;
    normal_capacity = proposed;
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE ||
        !session->cleanup_active)
        return proposed;
    if (test_batch_maintenance(session)) return proposed;
    wl_columnar_eval_serial_framed_attempt_t *root = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &root));
    if (root->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD ||
        root->child.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH)
        return proposed;
    uint64_t work = 0;
    CHECK(!wl_columnar_join_pipeline_numeric_funding_work(&root->child, &work));
    if (work != 384) return proposed;
    CHECK(wl_columnar_session_controlled_batch_authorized(session, active,
        root->attempt_id, root->operation_identity, root->plan,
        root->private_bindings));
    selected_id = root->attempt_id; selected_consumers = consumers;
    const wl_plan_op_t *op = NULL;
    const col_rel_t *input = NULL;
    uint64_t generation = 0;
    bool schema = false;
    selected_probe = !wl_columnar_join_pipeline_test_stream_view(&root->child,
            &input, &generation, &schema, &op)
        && (op->op == WL_PLAN_OP_SEMIJOIN || op->op == WL_PLAN_OP_ANTIJOIN);
    CHECK(!wl_evaluation_control_test_active_consumed(active, selected_id,
        &selected_original));
    selected_limit = retry_limit ? retry_limit : short_grant ? 1791 : 1792;
    return selected_limit;
}

static void
funding_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    (void)session;
    if (!selected_limit) return;
    CHECK(action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_active_attempt_id(funding)
        && !wl_evaluation_control_report(funding, &report)
        && report.limit == selected_limit && !report.execution_status
        && wl_evaluation_control_active_attempt_id(active) == selected_id);
    if (selected_probe && !short_grant) {
        /* Isolate each additional START admission before the first consumer
         * hook. Exact entry, one short, exact stack, one short, exact tail. */
        CHECK(normal_capacity >= 2176);
        if (selected_limit != 2176) {
            uint64_t consumed = 0;
            CHECK(protocol == WL_EVALUATION_CONTROL_WORK_LIMIT
                && report.result == protocol && consumers == selected_consumers
                && report.consumed == (selected_limit < 2048 ? 1792 : 2048)
                && !wl_evaluation_control_test_active_consumed(active,
                selected_id, &consumed) && consumed == selected_original);
            ++probe_refusals;
            switch (selected_limit) {
            case 1792: retry_limit = 2047; break;
            case 2047: retry_limit = 2048; break;
            case 2048: retry_limit = 2175; break;
            case 2175: retry_limit = 2176; break;
            default: CHECK(false);
            }
            return;
        }
        ++funded_probes;
    }
    if (short_grant) {
        CHECK(protocol == WL_EVALUATION_CONTROL_WORK_LIMIT &&
            report.result == protocol
            && report.consumed == 1408 && consumers == selected_consumers);
        ++refused_grants;
    } else if (protocol == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(report.result == protocol && report.consumed == 1792
            && consumers == selected_consumers + 1);
        if (finishing) {
            CHECK(selected_limit == 1792 && normal_capacity > selected_limit);
            retry_limit = normal_capacity;
        } else {
            CHECK(retirement_work == 128 || retirement_work == 192);
            const uint64_t exact = 1792 + retirement_work;
            CHECK(selected_limit == 1792 || selected_limit == exact - 1);
            retry_limit = selected_limit == 1792 ? exact - 1 : exact;
        }
        return;
    } else {
        CHECK(!protocol && !report.result && consumers == selected_consumers + 1
            && (finishing ? report.consumed >= 1792
            && report.consumed <= selected_limit :
            report.consumed == selected_limit));
        retry_limit = 0;
        ++paid_grants;
    }
    short_grant = !short_grant;
}

static int
finish(wl_session_t *session)
{
    for (unsigned turn = 0; turn < 1000000; ++turn) {
        int rc = wl_session_step(session);
        if (reset_recovery_pending && session == reset_session) {
            reset_recover(session, rc);
            continue;
        }
        if (rc != EAGAIN) return rc;
    }
    CHECK(false); return EIO;
}

static bool
expected_tuple(unsigned kind, unsigned a, unsigned b)
{
    if (kind != 1 && kind != 2 && kind != 4 && a >= b) return false;
    switch (kind) {
    case 3: case 4: case 9: return true;
    case 5: case 8: case 11: case 17: return false;
    case 7: return b != 1 && b != 4;
    case 12: case 14: case 15: return a != 4;
    case 13: return a != 4 && (LONG_MAX > INT_MAX ? a == 1 : true);
    case 16: return a != 4 && (LONG_MAX > INT_MAX ? b == 1 : true);
    default: return (b == 2 || b == 3 || b == 5) && a != 1 && a != 4;
    }
}

static uint64_t
run(unsigned kind, unsigned schema_stop, unsigned event_stop, bool work)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
        ".decl gate(x:int64)\n.decl blocked(x:int64)\n"
        ".decl output(x:int64,y:int64)\n"
        "output(x,y):-a(k,x),b(k,y),x<y.\n", &error);
    if (kind == 7) {
        wirelog_program_free(program);
        program = wirelog_parse_string(
            ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
            ".decl gate(x:int64)\n.decl blocked(y:int64)\n"
            ".decl output(x:int64,y:int64)\n"
            "output(x,y):-a(k,x),b(k,y),!blocked(y),x<y.\n", &error);
    }
    if (kind == 9) {
        wirelog_program_free(program);
        program = wirelog_parse_string(
            ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
            ".decl gate(x:int64)\n.decl blocked(y:int64)\n"
            ".decl first(x:int64,y:int64)\n.decl output(x:int64,y:int64)\n"
            "first(x,y):-a(k,x),b(k,y),x<y.\n"
            "output(x,y):-first(x,y).\n", &error);
    }
    wl_plan_t *original = NULL;
    CHECK(program && !wl_plan_from_program(program, &original));
    const wl_plan_relation_t *old = &original->strata[0].relations[0];
    CHECK(old->ops[1].op == WL_PLAN_OP_JOIN &&
        (kind == 7 || old->op_count == 5));
    static const char *left[] = {"col3"}, *right[] = {"col0"};
    static const char *anti_left[] = {"col0"}, *null_left[] = {NULL};
    static const char *unknown_left[] = {"unresolved"};
    static const char *suffix_left[][1] = {{"col2147483648"}, {"col4294967297"},
                                           {"col\xc3\xa9"}, {"col4"},
                                           {"col4294967299"}};
    static uint32_t project[] = {1, 3}, identity[] = {0, 1};
    wl_plan_op_t ops[8]; unsigned n = 0;
    ops[n++] = old->ops[0]; ops[n++] = old->ops[1];
    bool filtered = kind != 1 && kind != 2 && kind != 4;
    if (filtered) ops[n++] = old->ops[2];
    bool missing = kind == 3 || kind == 4;
    ops[n++] = (wl_plan_op_t){.op = WL_PLAN_OP_SEMIJOIN,
                              .right_relation = missing ? "missing" : "gate",
                              .key_count = 1,
                              .left_keys = kind == 5 ? null_left : kind ==
                                  8 ? unknown_left : kind >=
                                  12 &&
                                  kind <= 16 ? suffix_left[kind - 12] : left,
                              .right_keys = right,
                              .project_count = 2, .project_indices = project};
    if (!missing && kind != 5 && kind != 8) ops[n++] = (wl_plan_op_t){
            .op = WL_PLAN_OP_ANTIJOIN, .right_relation = "blocked",
            .key_count = 1,
            .left_keys = anti_left, .right_keys = right
        };
    if (kind != 2) ops[n++] = missing ? old->ops[3] : (wl_plan_op_t){
            .op = WL_PLAN_OP_MAP, .project_count = 2,
            .project_indices = identity
        };
    ops[n++] = old->ops[4];
    wl_plan_relation_t relation = *old;
    if (kind != 7 && kind != 9) {
        relation.ops = ops; relation.op_count = n;
    }else if (kind ==
        7){
        bool probe = false;
        for (unsigned i = 2; i < relation.op_count; ++i)
            if (relation.ops[i].op == WL_PLAN_OP_ANTIJOIN) probe = true;
        CHECK(probe);
    }
    wl_plan_stratum_t stratum = original->strata[0];
    stratum.relations = &relation;
    wl_plan_t plan = *original;
    if (kind != 9) plan.strata = &stratum;
    else CHECK(plan.stratum_count > 1 || stratum.relation_count > 1);
    CHECK(!wl_evaluation_control_create(first_probe_mode == 2
        ? first_probe_limit : work ? UINT64_C(1000000000) : 0, &active));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = active; options.memory_governor = governor;
    wl_session_t *controlled = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), &plan, 1,
        &options, &controlled));
    CHECK(!wl_session_create(wl_backend_columnar(), &plan, 1, &raw));
    int64_t data[16];
    for (unsigned i = 0; i < 8; ++i) {
        data[2*i] = 1; data[2*i+1] = i;
    }
    int64_t gate[4096] = {2, 3, 5}, blocked[] = {1, 4}, delta[] = {7};
    if (kind >= 12) {
        gate[0] = 1; blocked[0] = 4;
    }
    for (unsigned i = 3; i < 4096; ++i) gate[i] = 100 + i;
    wl_session_t *sessions[] = {controlled, raw};
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(!wl_session_insert(sessions[i], "a", data, 8, 2));
        CHECK(!wl_session_insert(sessions[i], "b", data, 8, 2));
        if (kind != 17) CHECK(!wl_session_insert(sessions[i], "gate", gate,
                kind == 6 ? 4096 : kind >= 12 ? 1 : 3, 1));
        else {
            const col_rel_t *full =
                session_find_rel((wl_col_session_t *)sessions[i], "gate");
            CHECK(full && !full->schema_ok && !full->ncols && !full->nrows);
        }
        if (kind == 11) CHECK(!wl_session_remove(sessions[i], "gate", gate, 3,
                1));
        CHECK(!wl_session_insert(sessions[i], "blocked", blocked,
            kind >= 12 ? 1 : 2, 1));
        col_rel_t *d = col_rel_new_auto("$d$gate", 1);
        CHECK(d && !col_rel_append_row(d, delta));
        CHECK(!session_add_rel((wl_col_session_t *)sessions[i], d));
        ((wl_col_session_t *)sessions[i])->join_batch_bytes = kind ==
            10 ? 1 : 64;
    }
    active_session = controlled; ordinary_decline = kind == 10;
    bare_gate_case = kind == 17; bare_gate_starts = 0;
    probe_refusals = funded_probes = 0;
    probe_starts = refused_grants = paid_grants = 0; short_grant = true;
    selected_limit = retry_limit = 0;
    first_probe_found = first_probe_inert_start = false;
    first_probe_followups = first_probe_acks = 0;
    if (funding_test) {
        wl_columnar_session_test_framed_grant_limit = funding_limit;
        wl_columnar_session_test_framed_grant_finished = funding_finished;
    }
    prepared = consumers = indexes = schemas = 0;
    stopped = false; work_stop = work; stop_schema = schema_stop;
    stop_event = event_stop;
    wl_columnar_join_test_schema_checkpoint = schema_checkpoint;
    wl_columnar_join_pipeline_test_numeric_checkpoint = host_checkpoint;
    wl_columnar_join_test_attempt_checkpoint = join_checkpoint;
    wl_columnar_join_test_attempt_fail_allocation = allocation_failure;
    int rc = finish(controlled);
    wl_columnar_join_test_attempt_fail_allocation = -1;
    if (first_probe_mode >= 2) {
        CHECK(first_probe_found && first_probe_inert_start
            && (first_probe_paid ? first_probe_followups > 0 &&
            first_probe_acks == 1
                : !first_probe_followups && !first_probe_acks)
            && rc == (first_probe_mode == 2 ? WL_EVALUATION_CONTROL_WORK_LIMIT
                : WL_EVALUATION_CONTROL_CANCELLED));
        wl_evaluation_control_report_t first_report;
        CHECK(!wl_evaluation_control_report(active, &first_report)
            && first_report.consumed == first_probe_prefix + first_probe_paid
            && !session_find_rel((wl_col_session_t *)controlled, "output")
            && !((wl_col_session_t *)controlled)->cleanup_active
            && !((wl_col_session_t *)controlled)->cleanup_pending);
        first_probe_mode = 0;
        wl_columnar_session_test_framed_grant_finished = NULL;
        CHECK(!wl_evaluation_control_reset(active));
        CHECK(!wl_evaluation_control_configure(active, 0));
        prepared = consumers = indexes = schemas = 0;
        rc = finish(controlled);
    }
    if (schema_stop || event_stop || allocation_failure >= 0 || deny_schema) {
        if ((schema_stop || event_stop) &&
            (!stopped ||
            rc !=
            (work ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED)))
            fprintf(stderr,
                "stop kind=%u schema=%u event=%u work=%u stopped=%u rc=%d schemas=%u\n",
                kind, schema_stop, event_stop, work, stopped, rc, schemas);
        if (schema_stop ||
            event_stop) CHECK(stopped &&
                rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : WL_EVALUATION_CONTROL_CANCELLED));
        else CHECK(rc == (deny_schema ? ENOSPC : ENOMEM));
        if (deny_schema) {
            CHECK(wl_columnar_memory_rollback(&peer)); deny_schema = false;
        }
        CHECK(!session_find_rel((wl_col_session_t *)controlled, "output"));
        stop_schema = stop_event = 0;
        CHECK(!wl_evaluation_control_reset(active));
        prepared = consumers = indexes = schemas = 0;
        rc = finish(controlled);
    }
    if (rc) fprintf(stderr,
            "probe kind=%u rc=%d prepared=%u consumers=%u schemas=%u indexes=%u\n",
            kind, rc, prepared, consumers, schemas, indexes);
    CHECK(!rc && prepared == (kind == 10 ? 0u : 1u));
    if (!missing && kind != 5 && kind != 9 && kind != 10 &&
        kind != 11 && kind != 17) CHECK(probe_starts);
    if (kind == 17) CHECK(bare_gate_starts == 1);
    if (funding_test) {
        CHECK(refused_grants && refused_grants == paid_grants);
        CHECK(funded_probes && probe_refusals == 4u * funded_probes);
    }
    wl_columnar_session_test_framed_grant_limit = NULL;
    wl_columnar_session_test_framed_grant_finished = NULL;
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(active, &report) && !report.result);
    CHECK((kind == 9 || schemas) && (kind == 4 || kind == 10 || consumers));
    if (!missing && kind != 5 && kind != 9 && kind != 11 &&
        kind != 17) CHECK(indexes);
    wl_columnar_join_test_schema_checkpoint = NULL;
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    wl_columnar_join_test_attempt_checkpoint = NULL;
    CHECK(!finish(raw));
    col_rel_t *out = session_find_rel((wl_col_session_t *)controlled, "output");
    col_rel_t *reference = session_find_rel((wl_col_session_t *)raw, "output");
    CHECK(out && reference && out->ncols == 2 && reference->ncols == 2);
    bool seen[8][8] = {{false}}; unsigned count = 0;
    for (unsigned a = 0; a < 8; ++a) for (unsigned b = 0; b < 8; ++b) {
            bool expected = expected_tuple(kind, a, b);
            if (expected) ++count;
        }
    if (out->nrows != count || reference->nrows != count)
        fprintf(stderr, "kind=%u expected=%u controlled=%u raw=%u\n", kind,
            count, out->nrows, reference->nrows);
    CHECK(out->nrows == count && reference->nrows == count);
    for (unsigned i = 0; i < 2; ++i) {
        col_rel_t *r = i ? reference : out;
        memset(seen, 0, sizeof(seen));
        for (unsigned row = 0; row < r->nrows; ++row) {
            int64_t a = r->columns[0][row], b = r->columns[1][row];
            CHECK(a >= 0 && a < 8 && b >= 0 && b < 8 && !seen[a][b]);
            CHECK(expected_tuple(kind, (unsigned)a, (unsigned)b));
            seen[a][b] = true;
        }
    }
    CHECK(!wl_session_try_destroy(&controlled));
    CHECK(!wl_session_try_destroy(&raw));
    wl_plan_free(original); wirelog_program_free(program);
    uint64_t remaining =
        wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor));
    if (remaining) fprintf(stderr, "kind=%u stop=%u event=%u remaining=%llu\n",
            kind, schema_stop, event_stop, (unsigned long long)remaining);
    CHECK(!remaining);
    wl_columnar_memory_governor_ref_release(governor);
    wl_evaluation_control_release(active); active = NULL; active_session = NULL;
    return report.consumed;
}

static void
bound_probe_turn(wl_columnar_eval_plan_numeric_attempt_t *record,
    wl_evaluation_control_t *funding, uint64_t id)
{
    CHECK(!(record->phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
        ? wl_columnar_eval_plan_numeric_composed_consume_result(record, 0,
        funding, id)
        : wl_columnar_eval_plan_numeric_composed_attempt_step(record,
        funding, id)));
}

static void *
bound_probe_foreign_thread(void *argument)
{
    wl_columnar_eval_plan_numeric_attempt_t *record = argument;
    wl_columnar_filter_status_t status = {0};
    CHECK(wl_columnar_join_probe_op_attempt_start_owned(
            &record->plan->ops[record->cursor], record->frame, record->session,
            record->control, record->attempt_id, &status, record) == EINVAL);
    return NULL;
}

static void
bound_probe_compatibility(void)
{
    for (unsigned anti = 0; anti < 2; ++anti) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(
            ".decl left(x:int64)\n.decl right(x:int64)\n"
            ".decl output(x:int64)\noutput(x):-left(x),right(x).\n", &error);
        wl_plan_t *plan = NULL;
        CHECK(program && !wl_plan_from_program(program, &plan));
        const char *key = "col0";
        wl_plan_op_t ops[] = {
            {.op = WL_PLAN_OP_VARIABLE, .relation_name = "left",
             .delta_mode = WL_DELTA_FORCE_FULL},
            {.op = anti ? WL_PLAN_OP_ANTIJOIN : WL_PLAN_OP_SEMIJOIN,
             .right_relation = "right", .key_count = 1,
             .left_keys = &key, .right_keys = &key},
            {.op = WL_PLAN_OP_CONSOLIDATE}
        };
        wl_plan_relation_t body = plan->strata[0].relations[0];
        body.ops = ops; body.op_count = 3;
        wl_evaluation_control_t *original = NULL, *funding = NULL;
        CHECK(!wl_evaluation_control_create(0, &original));
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = original;
        wl_session_t *base = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &base));
        wl_col_session_t *session = (wl_col_session_t *)base;
        session->join_batch_bytes = 0; session->join_batch_strict = false;
        int64_t shadow = 99, left[] = {1, 2}, right = 2;
        const char *names[] = {"left", "right"};
        col_rel_t *private_relations[2], *public_relations[2];
        col_relation_snapshot_t snapshots[2];
        for (unsigned i = 0; i < 2; ++i) {
            CHECK(!wl_session_insert(base, names[i], &shadow, 1, 1));
            public_relations[i] = session_find_rel(session, names[i]);
            private_relations[i] = col_rel_new_like(names[i],
                    public_relations[i]);
            CHECK(private_relations[i]);
            CHECK(!col_rel_append_rows_atomic(private_relations[i],
                i ? &right : left, i ? 1 : 2, 1, NULL));
            snapshots[i] = wl_columnar_relation_snapshot(private_relations[i]);
        }
        CHECK(!wl_evaluation_control_begin(original,
            base->operation_admission));
        uint64_t id = wl_evaluation_control_active_attempt_id(original);
        wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
        CHECK(!wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
            &frame, original, id));
        int funding_owner;
        CHECK(!wl_evaluation_control_create(0, &funding)
            && !wl_evaluation_control_attach(funding, &funding_owner)
            && !wl_evaluation_control_begin(funding, &funding_owner));
        uint64_t fid = wl_evaluation_control_active_attempt_id(funding);
        wl_columnar_eval_private_bindings_t bindings = {0};
        CHECK(!wl_columnar_eval_private_bindings_begin(&bindings, session,
            &body, original, id, names, private_relations, 2));
        wl_columnar_eval_plan_numeric_attempt_t record;
        wl_columnar_eval_plan_numeric_attempt_init(&record);
        CHECK(!wl_columnar_eval_plan_numeric_composed_attempt_begin_bound(
                &record, &body, 0, 3, frame, session, 0, original, id,
                funding, fid, &bindings));
        for (unsigned turn = 0; record.phase !=
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY || record.cursor != 1;
            ++turn) {
            CHECK(turn < 10000);
            bound_probe_turn(&record, funding, fid);
        }
        CHECK(record.private_bindings == &bindings);
        wl_columnar_filter_status_t status;
        memset(&status, 0, sizeof(status));
        unsigned char status_before[sizeof(status)];
        memcpy(status_before, &status, sizeof(status));
        uint64_t original_before, original_after;
        CHECK(!wl_evaluation_control_test_active_consumed(original, id,
            &original_before));
        wl_session_t *other = NULL;
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &other));
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&ops[1], frame,
            (wl_col_session_t *)other, original, id, &status,
            &record) == EINVAL);
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&ops[1], frame,
            session, funding, fid, &status, &record) == EINVAL);
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&ops[1], frame,
            session, original, id + 1, &status, &record) == EINVAL);
        wl_columnar_eval_plan_numeric_attempt_t copy = record;
        CHECK(wl_columnar_join_probe_op_attempt_start_owned(&ops[1], frame,
            session, original, id, &status, &copy) == EBUSY);
        wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, bound_probe_foreign_thread, &record)
            && !wl_thread_join(&thread));
        CHECK(!memcmp(status_before, &status, sizeof(status))
            && !wl_evaluation_control_test_active_consumed(original, id,
            &original_after) && original_after == original_before);
        wl_session_destroy(other);
        /* The normal funded parent bypasses this legacy wrapper. Exercise
         * its real nonNULL branch directly at the genuine READY boundary. */
        CHECK(!wl_columnar_join_probe_op_attempt_start_owned(&ops[1], frame,
            session, original, id, &status, &record));
        for (unsigned turn = 0; status.progress !=
            WL_COLUMNAR_FILTER_PROGRESS_DONE; ++turn) {
            CHECK(turn < 10000);
            CHECK(!wl_columnar_filter_op_attempt_step_owned(frame, &status,
                &record));
        }
        CHECK(!status.semantic_result);
        CHECK(!wl_columnar_filter_op_attempt_ack_owned(frame, &record));
        eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(frame);
        CHECK(stack && stack->top == 1 && stack->items[0].rel->nrows == 1
            && col_rel_get(stack->items[0].rel, 0, 0) == (anti ? 1 : 2));
        /* SEMI/ANTI with the same RHS is idempotent; resume the actual parent
         * without modifying its cursor, phase or completed counters. */
        for (unsigned turn = 0; record.phase !=
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE; ++turn) {
            CHECK(turn < 10000);
            bound_probe_turn(&record, funding, fid);
        }
        CHECK(!record.semantic_result && stack->top == 1
            && stack->items[0].rel->nrows == 1
            && col_rel_get(stack->items[0].rel, 0, 0) == (anti ? 1 : 2));
        CHECK(!wl_columnar_eval_plan_numeric_composed_attempt_ack(&record,
            funding, fid));
        CHECK(!wl_columnar_eval_stack_cleanup_finish(&frame));
        CHECK(!wl_evaluation_control_finish(original, base->operation_admission,
            0, 0));
        CHECK(!wl_evaluation_control_reset(original)
            && !wl_evaluation_control_begin(original,
            base->operation_admission));
        uint64_t successor = wl_evaluation_control_active_attempt_id(original);
        CHECK(successor != id);
        CHECK(!wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
            &frame, original, successor));
        uint64_t before, after;
        CHECK(!wl_evaluation_control_test_active_consumed(original, successor,
            &before));
        wl_columnar_eval_plan_numeric_attempt_init(&record);
        CHECK(wl_columnar_eval_plan_numeric_composed_attempt_begin_bound(
                &record, &body, 0, 3, frame, session, 0, original, successor,
                funding, fid, &bindings) == EINVAL);
        CHECK(!wl_evaluation_control_test_active_consumed(original, successor,
            &after) && after == before);
        CHECK(!wl_columnar_eval_stack_cleanup_finish(&frame));
        CHECK(!wl_evaluation_control_finish(original, base->operation_admission,
            0, 0));
        CHECK(!wl_evaluation_control_finish(funding, &funding_owner, 0, 0)
            && !wl_evaluation_control_detach(funding, &funding_owner));
        wl_evaluation_control_release(funding);
        for (unsigned i = 0; i < 2; ++i) {
            CHECK(wl_columnar_relation_snapshot_equal(snapshots[i],
                wl_columnar_relation_snapshot(private_relations[i]))
                && session_find_rel(session, names[i]) == public_relations[i]
                && public_relations[i]->nrows == 1
                && col_rel_get(public_relations[i], 0, 0) == shadow);
            col_rel_destroy(private_relations[i]);
        }
        wl_session_destroy(base);
        wl_evaluation_control_release(original);
        wl_plan_free(plan); wirelog_program_free(program);
    }
}

static wl_evaluation_control_t *
key_control(uint64_t limit, const void *owner)
{
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(limit, &control)
        && !wl_evaluation_control_attach(control, owner)
        && !wl_evaluation_control_begin(control, owner));
    return control;
}

static uint64_t
key_source_open(wl_columnar_relation_scalar_source_t *source, col_rel_t *rel,
    wl_evaluation_control_t *control)
{
    bool initialized = false;
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(!wl_columnar_relation_scalar_source_init_attempt_controlled(source,
        &initialized, control, id) && initialized
        && !wl_columnar_relation_scalar_source_begin_attempt_controlled(
            source, rel, false));
    /* Independent existing scalar-source constructor schedule. */
    uint64_t expected = 1632 + 224 * ((rel->ncols + 7u) / 8u), actual = 0;
    CHECK(!wl_evaluation_control_test_active_consumed(control, id, &actual)
        && actual == expected
        && source->phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD);
    return expected;
}

static void
key_control_release(wl_evaluation_control_t *control, const void *owner)
{
    CHECK(!wl_evaluation_control_detach(control, owner));
    wl_evaluation_control_release(control);
}

static void
key_literal(col_rel_t *rel, const char *name, uint64_t allowance,
    int expected_rc, uint64_t key_paid, uint32_t expected_out)
{
    int owner = 0;
    uint64_t setup = 1632 + 224 * ((rel->ncols + 7u) / 8u);
    wl_evaluation_control_t *control = key_control(setup + allowance, &owner);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    wl_columnar_relation_scalar_source_t source;
    CHECK(key_source_open(&source, rel, control) == setup);
    uint32_t out = UINT32_MAX;
    int rc = wl_columnar_join_pipeline_key_attempt(&source, name, &out,
            control, id);
    CHECK(rc == expected_rc && out == expected_out);
    if (rc == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        /* Sticky refusal cannot restart a free scan or normalize output. */
        uint32_t again = UINT32_MAX;
        CHECK(wl_columnar_join_pipeline_key_attempt(&source, name, &again,
            control, id) == rc && again == UINT32_MAX);
    }
    CHECK(wl_columnar_relation_scalar_source_end(&source, rc) == rc);
    CHECK(wl_evaluation_control_finish(control, &owner, rc > 0 ? rc : 0,
        0) == rc);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.attempt_id == id && report.result == rc
        && report.consumed == setup + key_paid && !report.cleanup_status);
    key_control_release(control, &owner);
}

static void
test_key_literal_boundaries(void)
{
    col_rel_t *rel = col_rel_new_auto("wide keys", 257);
    CHECK(rel);
    key_literal(rel, "col256", 95, WL_EVALUATION_CONTROL_WORK_LIMIT, 0,
        UINT32_MAX);
    key_literal(rel, "col256", 96, WL_EVALUATION_CONTROL_WORK_LIMIT, 96, 0);
    /* Canonical comparisons through col0/col128/col256 have respectively
    * 0/560/1098 preceding bytes, including the first differing byte.
    * Each visited column and each compared byte owns32; entry owns96. */
    const struct {
        const char *name;
        uint32_t column;
        uint64_t before_column, exact;
    } cases[] = {{"col0", 0, 96, 288}, {"col128", 128, 22112, 22368},
                 {"col256", 256, 43424, 43680}};
    for (unsigned i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        uint64_t prefix = cases[i].before_column;
        key_literal(rel, cases[i].name, prefix + 31,
            WL_EVALUATION_CONTROL_WORK_LIMIT, prefix, 0);
        key_literal(rel, cases[i].name, prefix + 32,
            WL_EVALUATION_CONTROL_WORK_LIMIT, prefix + 32, 0);
        key_literal(rel, cases[i].name, prefix + 63,
            WL_EVALUATION_CONTROL_WORK_LIMIT, prefix + 32, 0);
        key_literal(rel, cases[i].name, prefix + 64,
            WL_EVALUATION_CONTROL_WORK_LIMIT, prefix + 64, 0);
        key_literal(rel, cases[i].name, cases[i].exact - 1,
            WL_EVALUATION_CONTROL_WORK_LIMIT, cases[i].exact - 32, 0);
        key_literal(rel, cases[i].name, cases[i].exact, 0, cases[i].exact,
            cases[i].column);
    }
    key_literal(rel, NULL, 96, EINVAL, 96, 0);
    CHECK(!col_rel_destroy_checked(rel));
    rel = col_rel_new_auto("parser keys", 4);
    CHECK(rel);
    /* Four column misses consume16 compared bytes: entry96+20*32=736.
     * Three prefix bytes bring832. Decimal units, including NUL, own64. */
    for (unsigned prefix = 0; prefix < 3; ++prefix) {
        uint64_t paid = 736 + prefix * 32;
        key_literal(rel, "col+1", paid + 31,
            WL_EVALUATION_CONTROL_WORK_LIMIT, paid, 0);
        key_literal(rel, "col+1", paid + 32,
            WL_EVALUATION_CONTROL_WORK_LIMIT, paid + 32, 0);
    }
    for (unsigned digit = 0; digit < 3; ++digit) {
        uint64_t paid = 832 + digit * 64;
        key_literal(rel, "col+1", paid + 63,
            WL_EVALUATION_CONTROL_WORK_LIMIT, paid, 0);
        key_literal(rel, "col+1", paid + 64,
            digit == 2 ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT,
            paid + 64, digit == 2 ? 1 : 0);
    }
    key_literal(rel, "col4294967297", 1535,
        WL_EVALUATION_CONTROL_WORK_LIMIT, 1472, 0);
    key_literal(rel, "col4294967297", 1536, 0, 1536,
        LONG_MAX > INT_MAX ? 1 : 0);
    CHECK(!col_rel_destroy_checked(rel));
}

static void
key_raw_parity(col_rel_t *rel, const char *name)
{
    int owner = 0;
    wl_evaluation_control_t *control = key_control(0, &owner);
    wl_columnar_relation_scalar_source_t source;
    key_source_open(&source, rel, control);
    int raw = col_rel_col_idx(rel, name);
    uint32_t out = UINT32_MAX;
    CHECK(!wl_columnar_join_pipeline_key_attempt(&source, name, &out,
        control, wl_evaluation_control_active_attempt_id(control))
        && out == (raw >= 0 ? (uint32_t)raw : 0));
    CHECK(!wl_columnar_relation_scalar_source_end(&source, 0)
        && !wl_evaluation_control_finish(control, &owner, 0, 0));
    key_control_release(control, &owner);
}

static void
test_key_name_semantics(void)
{
    const char *names[] = {"col2", "col2", "custom", ""};
    col_rel_t *rel = NULL;
    CHECK(!col_rel_alloc(&rel, "named keys")
        && !col_rel_set_schema(rel, 4, names));
    const char *queries[] = {"col2", "custom", "", "missing", "c", "co",
                             "col", "col+", "col-", "col+1", "col-0", "col-1",
                             "col \t\n\r\f\v+1", "col1junk", "col2147483648",
                             "col4294967297", "col4294967299",
                             "col9223372036854775807",
                             "col9999999999999999999999999999999999999999",
                             "col\xc3\xa9"};
    for (unsigned i = 0; i < sizeof(queries) / sizeof(queries[0]); ++i)
        key_raw_parity(rel, queries[i]);
    /* Partial name metadata is assembled privately before any source lease,
     * as in the existing scalar-source tests. Arrow names stay consistent. */
    free(rel->col_names[0]); rel->col_names[0] = NULL;
    CHECK(!ArrowSchemaSetName(rel->schema.children[0], ""));
    key_raw_parity(rel, "col2");
    for (unsigned c = 1; c < 4; ++c) {
        free(rel->col_names[c]); rel->col_names[c] = NULL;
        CHECK(!ArrowSchemaSetName(rel->schema.children[c], ""));
    }
    free(rel->col_names); rel->col_names = NULL;
    key_literal(rel, "col2", 96, 0, 96, 0);
    key_raw_parity(rel, "col2");
    CHECK(!col_rel_destroy_checked(rel));
}

static void
test_key_saved_attempt(void)
{
    for (unsigned mode = 0; mode < 5; ++mode) {
        col_rel_t *rel = col_rel_new_auto("old key source", 4);
        CHECK(rel);
        int owner = 0;
        wl_evaluation_control_t *control = key_control(mode ==
                1 ? UINT64_MAX - 1 : 0, &owner);
        uint64_t old = wl_evaluation_control_active_attempt_id(control);
        wl_columnar_relation_scalar_source_t source;
        uint64_t setup = key_source_open(&source, rel, control);
        int expected = EINVAL;
        if (!mode) {
            wl_evaluation_control_request_cancel(control);
            expected = WL_EVALUATION_CONTROL_CANCELLED;
        } else if (mode == 1) {
            CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
            expected = WL_EVALUATION_CONTROL_WORK_LIMIT;
        } else {
            CHECK(!wl_evaluation_control_finish(control, &owner, 0, 0));
            if (mode >= 3) CHECK(!wl_evaluation_control_reset(control));
            if (mode == 4) CHECK(!wl_evaluation_control_begin(control, &owner));
        }
        uint32_t out = UINT32_MAX;
        CHECK(wl_columnar_join_pipeline_key_attempt(&source, "col3", &out,
            control, old) == expected && out == UINT32_MAX);
        CHECK(wl_columnar_relation_scalar_source_end(&source, expected)
            == expected);
        if (mode < 2)
            CHECK(wl_evaluation_control_finish(control, &owner, 0,
                0) == expected);
        if (mode == 4) {
            uint64_t successor =
                wl_evaluation_control_active_attempt_id(control);
            uint64_t consumed = UINT64_MAX;
            CHECK(successor && successor != old
                && !wl_evaluation_control_test_active_consumed(control,
                successor, &consumed) && !consumed
                && !wl_evaluation_control_finish(control, &owner, 0, 0));
        }
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report));
        if (mode == 4) CHECK(report.attempt_id != old && !report.consumed
                && !report.result);
        else CHECK(report.attempt_id == old && report.consumed == setup
                && report.result == (mode < 2 ? expected : 0));
        key_control_release(control, &owner);
        CHECK(!col_rel_destroy_checked(rel));
    }
}

static void
key_program_append(char **next, size_t *remaining, const char *format, ...)
{
    va_list args;
    va_start(args, format);
    int n = vsnprintf(*next, *remaining, format, args);
    va_end(args);
    CHECK(n >= 0 && (size_t)n < *remaining);
    *next += n; *remaining -= (size_t)n;
}

enum { KEY_WIDE = 257, KEY_RESULT = 258 };
static wl_session_t *key_wide_session;
static unsigned key_wide_events, key_wide_stop_mode;

static void
key_wide_checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t work)
{
    (void)generation; (void)extent; (void)work;
    if (event != WL_COLUMNAR_JOIN_PIPELINE_TEST_PROBE_KEYS) return;
    CHECK(key_wide_session && control == key_wide_session->evaluation_control);
    ++key_wide_events;
    if (key_wide_events == 129 && key_wide_stop_mode) {
        if (key_wide_stop_mode ==
            1) wl_evaluation_control_request_cancel(control);
        else CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

static void
key_environment(const char *name, const char *value)
{
#ifdef _WIN32
    CHECK(!_putenv_s(name, value ? value : ""));
#else
    CHECK(!(value ? setenv(name, value, 1) : unsetenv(name)));
#endif
}

static void
test_key_generated_wide(unsigned stop_mode)
{
    char text[65536], *next = text;
    size_t remaining = sizeof(text);
    const char *decls[] = {"a", "p", "output"};
    for (unsigned d = 0; d < 3; ++d) {
        key_program_append(&next, &remaining, ".decl %s(", decls[d]);
        for (unsigned c = 0; c < KEY_WIDE; ++c)
            key_program_append(&next, &remaining, "%sx%u:int64", c ? "," : "",
                c);
        key_program_append(&next, &remaining, d == 2 ? ",t:int64)\n" : ")\n");
    }
    key_program_append(&next, &remaining, ".decl b(x0:int64,t:int64)\noutput(");
    for (unsigned c = 0; c < KEY_WIDE; ++c)
        key_program_append(&next, &remaining, "%sx%u", c ? "," : "", c);
    key_program_append(&next, &remaining, ",t) :- a(");
    for (unsigned c = 0; c < KEY_WIDE; ++c)
        key_program_append(&next, &remaining, "%sx%u", c ? "," : "", c);
    key_program_append(&next, &remaining, "),b(x0,t),!p(");
    for (unsigned c = 0; c < KEY_WIDE; ++c)
        key_program_append(&next, &remaining, "%sx%u", c ? "," : "", c);
    key_program_append(&next, &remaining, ").\n");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    unsigned anti = 0, joins = 0;
    for (unsigned st = 0; st < plan->stratum_count; ++st)
        for (unsigned r = 0; r < plan->strata[st].relation_count; ++r) {
            const wl_plan_relation_t *relation = &plan->strata[st].relations[r];
            for (unsigned i = 0; i < relation->op_count; ++i) {
                const wl_plan_op_t *op = &relation->ops[i];
                if (op->op == WL_PLAN_OP_JOIN) ++joins;
                if (op->op == WL_PLAN_OP_ANTIJOIN) {
                    CHECK(op->key_count == KEY_WIDE && op->right_keys
                        && !strcmp(op->right_keys[KEY_WIDE - 1], "col256"));
                    ++anti;
                }
            }
        }
    CHECK(anti == 1 && joins == 1);
    const char *old_bytes = getenv("WIRELOG_JOIN_BATCH_BYTES");
    const char *old_strict = getenv("WIRELOG_JOIN_BATCH_STRICT");
    char *saved_bytes = old_bytes ? wl_strdup(old_bytes) : NULL;
    char *saved_strict = old_strict ? wl_strdup(old_strict) : NULL;
    CHECK((!old_bytes || saved_bytes) && (!old_strict || saved_strict));
    key_environment("WIRELOG_JOIN_BATCH_BYTES", "1048576");
    key_environment("WIRELOG_JOIN_BATCH_STRICT", "0");
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(stop_mode == 2 ? UINT64_MAX - 1 : 0,
        &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control; options.memory_governor = governor;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session)
        && !wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    CHECK(((wl_col_session_t *)session)->join_batch_bytes == 1048576
        && !((wl_col_session_t *)session)->join_batch_strict);
    int64_t a[2 * KEY_WIDE], b[] = {1, 99};
    for (unsigned c = 0; c < KEY_WIDE; ++c)
        a[c] = a[KEY_WIDE + c] = c ? c : 1;
    a[KEY_WIDE - 1] = 42; a[2 * KEY_WIDE - 1] = 43;
    wl_session_t *sessions[] = {session, raw};
    for (unsigned i = 0; i < 2; ++i)
        CHECK(!wl_session_insert(sessions[i], "a", a, 2, KEY_WIDE)
            && !wl_session_insert(sessions[i], "b", b, 1, 2)
            && !wl_session_insert(sessions[i], "p", a, 1, KEY_WIDE));
    key_wide_session = session; key_wide_stop_mode = stop_mode;
    key_wide_events = 0;
    wl_columnar_join_pipeline_test_numeric_checkpoint = key_wide_checkpoint;
    int rc = EAGAIN;
    for (unsigned turn = 0; rc == EAGAIN && turn < 1000000; ++turn)
        rc = wl_session_step(session);
    if (stop_mode) {
        CHECK(rc == (stop_mode == 1 ? WL_EVALUATION_CONTROL_CANCELLED
                : WL_EVALUATION_CONTROL_WORK_LIMIT)
            && key_wide_events == 129
            && !session_find_rel((wl_col_session_t *)session, "output"));
        CHECK(!wl_evaluation_control_reset(control)
            && !wl_evaluation_control_configure(control, 0));
        key_wide_stop_mode = 0; key_wide_events = 0;
        rc = EAGAIN;
        for (unsigned turn = 0; rc == EAGAIN && turn < 1000000; ++turn)
            rc = wl_session_step(session);
    }
    CHECK(!rc && key_wide_events == KEY_WIDE + 1);
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    key_wide_session = NULL;
    CHECK(!finish(raw));
    const col_rel_t *actual = session_find_rel((wl_col_session_t *)session,
            "output");
    const col_rel_t *reference = session_find_rel((wl_col_session_t *)raw,
            "output");
    CHECK(actual && reference && actual->nrows == 1 && reference->nrows == 1
        && actual->ncols == KEY_RESULT && reference->ncols == KEY_RESULT);
    for (unsigned c = 0; c < KEY_WIDE; ++c)
        CHECK(actual->columns[c][0] == a[KEY_WIDE + c]
            && reference->columns[c][0] == a[KEY_WIDE + c]);
    CHECK(actual->columns[KEY_WIDE][0] == 99
        && reference->columns[KEY_WIDE][0] == 99);
    CHECK(!wl_session_try_destroy(&session) && !wl_session_try_destroy(&raw));
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)));
    wl_columnar_memory_governor_ref_release(governor);
    key_environment("WIRELOG_JOIN_BATCH_BYTES", saved_bytes);
    key_environment("WIRELOG_JOIN_BATCH_STRICT", saved_strict);
    free(saved_bytes); free(saved_strict);
}

enum probe_family {
    PROBE_KEYS, PROBE_WIDE, PROBE_BINDINGS, PROBE_DOMAINS, PROBE_SCHEMA,
    PROBE_EVENTS, PROBE_ALLOCATIONS, PROBE_FINAL_DENIAL, PROBE_FIRST,
    PROBE_FUNDING
};

typedef struct {
    const char *name;
    enum probe_family family;
    unsigned group;
} probe_case_t;

static void
first_probe_history(unsigned probe_op)
{
    first_probe_op = probe_op;
    first_probe_mode = 1;
    run(0, 0, 0, false);
    CHECK(first_probe_found && first_probe_prefix);
    uint64_t prefix = first_probe_prefix;
    for (unsigned exact = 0; exact < 2; ++exact) {
        first_probe_mode = 2;
        first_probe_limit = prefix + (exact ? 192 : 191);
        first_probe_paid = exact ? 192 : 0;
        run(0, 0, 0, false);
        CHECK(first_probe_prefix == prefix);
    }
    first_probe_mode = 3;
    first_probe_paid = 0;
    run(0, 0, 0, false);
    CHECK(first_probe_prefix == prefix);
    first_probe_op = first_probe_mode = 0;
    first_probe_limit = first_probe_prefix = first_probe_paid = 0;
}

static void
run_case(const probe_case_t *test)
{
    switch (test->family) {
    case PROBE_KEYS:
        test_key_literal_boundaries();
        test_key_name_semantics();
        test_key_saved_attempt();
        break;
    case PROBE_WIDE:
        test_key_generated_wide(test->group);
        break;
    case PROBE_BINDINGS:
        bound_probe_compatibility();
        break;
    case PROBE_DOMAINS:
        for (unsigned kind = test->group * 3; kind < (test->group + 1) * 3;
            ++kind) run(kind, 0, 0, false);
        break;
    case PROBE_SCHEMA: {
        unsigned first = test->group ? 5 : 1;
        unsigned end = test->group ? 8 : 5;
        for (unsigned point = first; point < end; ++point)
            for (unsigned work = 0; work < 2; ++work) run(0, point, 0, work);
        break;
    }
    case PROBE_EVENTS:
        for (unsigned event = 1 + test->group * 4;
            event < 5 + test->group * 4; ++event)
            for (unsigned work = 0; work < 2; ++work) run(0, 0, event, work);
        break;
    case PROBE_ALLOCATIONS: {
        unsigned end = test->group == 2 ? 13 : (test->group + 1) * 4;
        for (unsigned fault = test->group * 4; fault < end; ++fault) {
            allocation_failure = (int)fault; run(0, 0, 0, false);
        }
        allocation_failure = -1;
        break;
    }
    case PROBE_FINAL_DENIAL:
        for (unsigned work = 0; work < 2; ++work)
            run(3, 0, WL_COLUMNAR_JOIN_PIPELINE_TEST_SCHEMA_FINAL, work);
        wl_columnar_memory_reservation_init(&peer);
        deny_schema = true; run(0, 0, 0, false);
        CHECK(!deny_schema);
        break;
    case PROBE_FIRST:
        first_probe_history(test->group ? WL_PLAN_OP_ANTIJOIN
            : WL_PLAN_OP_SEMIJOIN);
        break;
    case PROBE_FUNDING: {
        uint64_t measured = run(0, 0, 0, false);
        funding_test = true;
        CHECK(run(0, 0, 0, false) == measured);
        funding_test = false;
        break;
    }
    }
}

/* Numeric right-filter probe qualification. SEMI is explicitly IR generated. */
static wirelog_ir_node_t *
filtered_probe_anti(wirelog_ir_node_t *node)
{
    if (!node || node->type == WIRELOG_IR_ANTIJOIN) return node;
    for (uint32_t i = 0; i < node->child_count; ++i) {
        wirelog_ir_node_t *found = filtered_probe_anti(node->children[i]);
        if (found) return found;
    }
    return NULL;
}

static unsigned filtered_phase, filtered_fault, filtered_rows,
    filtered_build_rows, filtered_probe_rows;
static bool filtered_fired, filtered_scalar_mode, filtered_inline_mode;
static unsigned filtered_scalar_owners;
static bool filtered_sparse, filtered_hash, filtered_hash_capped;
static uint64_t filtered_hash_bytes;
enum {
    FILTERED_HASH_EXACT = 9,
    FILTERED_HASH_SHORT,
    FILTERED_COMPACT_HASH_BYTES = 24,
};
static wl_columnar_memory_governor_ref_t *filtered_governor;
static wl_columnar_memory_reservation_t filtered_peer;

static void
filtered_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    CHECK(control == active);
    if (phase == 44) {
        ++filtered_rows;
        if (filtered_scalar_mode) {
            wl_col_session_t *col = (wl_col_session_t *)active_session;
            wl_columnar_eval_serial_framed_attempt_t *framed = NULL;
            wl_columnar_filter_context_t *context = NULL;
            CHECK(col && col->cleanup_active &&
                !wl_columnar_eval_stack_framed_context(col->cleanup_active, col,
                &framed)
                && !wl_columnar_eval_stack_filter_context_owned(
                    framed->child.frame,
                    &context, &framed->child)
                && context->scalar_program && !context->program);
            if (filtered_inline_mode) {
                const col_rel_t *right = session_find_rel(col, "right");
                CHECK(context->join_right.descriptor == right
                    && context->join_right.phase ==
                    WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD
                    && context->join_right.width == 3
                    && context->join_right.types[1] == WIRELOG_TYPE_FLOAT);
            }
            ++filtered_scalar_owners;
        }
    }
    if (filtered_sparse && phase == 26) filtered_hash = true;
    if (filtered_sparse && filtered_hash && phase == 10) {
        wl_columnar_memory_governor_t *governor =
            wl_columnar_memory_governor_ref_get(filtered_governor);
        uint64_t available = (UINT64_C(128) << 20)
            - wl_columnar_memory_reserved(governor);
        filtered_hash = false;
        filtered_hash_bytes = progress;
        if (filtered_fault) {
            uint64_t allowance = FILTERED_COMPACT_HASH_BYTES
                - (filtered_fault == FILTERED_HASH_SHORT);
            CHECK(available > allowance && !filtered_hash_capped);
            CHECK(wl_columnar_memory_reserve(governor, available - allowance,
                &filtered_peer));
            filtered_hash_capped = true;
        }
    }
    if (phase == 28) {
        ++filtered_build_rows;
        if (filtered_sparse) CHECK(progress == 3 || progress == 64);
        if (filtered_hash_capped) {
            CHECK(wl_columnar_memory_rollback(&filtered_peer));
            filtered_hash_capped = false;
        }
    }
    if (phase == 17) {
        ++filtered_probe_rows;
        if (filtered_sparse) CHECK(progress % 65 == 3 || progress % 65 == 64);
    }
    if (filtered_sparse || !filtered_fault || filtered_fired
        || phase != filtered_phase) return;
    filtered_fired = true;
    if (filtered_fault == 7) {
        wl_columnar_memory_governor_t *governor =
            wl_columnar_memory_governor_ref_get(filtered_governor);
        uint64_t available = (UINT64_C(128) << 20)
            - wl_columnar_memory_reserved(governor);
        CHECK(available > 1 && wl_columnar_memory_reserve(governor,
            available - 1, &filtered_peer));
    } else if (filtered_fault == 8)
        wl_columnar_join_test_attempt_fail_allocation = 0;
    else if (filtered_fault & 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
}

typedef struct {
    unsigned events, mask;
    int32_t sign;
    bool sparse;
} filtered_events_t;

static unsigned
filtered_bit(int64_t key, bool sparse)
{
    if (key == 64) return 1;
    if (key == (sparse ? 16 : 17)) return 2;
    if (key == (sparse ? 96 : 99)) return 4;
    return 0;
}

static void
filtered_capture(const char *name, const int64_t *row, uint32_t columns,
    int32_t diff, void *payload)
{
    if (strcmp(name, "output")) return;
    filtered_events_t *events = payload;
    CHECK(columns == 1 && diff == events->sign);
    unsigned bit = filtered_bit(row[0], events->sparse);
    CHECK(bit && !(events->mask & bit));
    events->mask |= bit;
    ++events->events;
}

static void
filtered_generated_probes(unsigned domain, bool sparse)
{
    for (unsigned semi = 0; semi < 2; ++semi)
        for (unsigned batched = 0; batched < 2; ++batched)
            for (unsigned fault = sparse ? FILTERED_HASH_EXACT : 0;
                fault <= (sparse ? FILTERED_HASH_SHORT : domain == 3 ? 0 : 8);
                ++fault){
                wirelog_error_t error;
                bool compound = domain >= 2;
                bool predicate = domain != 3;
                const char *source = !predicate ?
                    ".decl left(k:int64)\n"
                    ".decl right(p:pair(symbol,float) inline,k:int64)\n"
                    ".decl output(k:int64)\n"
                    "output(k):-left(k),!right(pair(_,_),k).\n" : compound ?
                    ".decl left(k:int64)\n"
                    ".decl right(p:pair(symbol,float) inline,k:int64)\n"
                    ".decl output(k:int64)\n"
                    "output(k):-left(k),!right(pair(\"chosen\",_),k).\n" :
                    domain ?
                    ".decl left(k:int64)\n.decl right(k:int64,v:symbol)\n"
                    ".decl output(k:int64)\n"
                    "output(k):-left(k),!right(k,\"chosen\").\n" :
                    ".decl left(k:int64)\n.decl right(k:int64,v:int64)\n"
                    ".decl output(k:int64)\n"
                    "output(k):-left(k),!right(k,7).\n";
                wirelog_program_t *program = wirelog_parse_string(source,
                        &error);
                CHECK(program);
                if (semi) {
                    wirelog_ir_node_t *anti = NULL;
                    for (uint32_t r = 0; r < program->rule_count && !anti; ++r)
                        anti = filtered_probe_anti(program->rules[r].ir_root);
                    CHECK(anti);
                    /* Explicit IR membership variant of the natural ANTI plan. */
                    anti->type = WIRELOG_IR_SEMIJOIN;
                    CHECK(!wl_ir_program_rebuild_relation_irs(program));
                }
                wl_plan_t *plan = NULL;
                CHECK(!wl_plan_from_program(program, &plan));
                unsigned emitted = 0;
                for (uint32_t st = 0; st < plan->stratum_count; ++st)
                    for (uint32_t r = 0; r < plan->strata[st].relation_count;
                        ++r){
                        const wl_plan_relation_t *rel =
                            &plan->strata[st].relations[r];
                        for (uint32_t o = 0; o < rel->op_count; ++o) {
                            const wl_plan_op_t *op = &rel->ops[o];
                            if (op->op !=
                                (semi ? WL_PLAN_OP_SEMIJOIN :
                                WL_PLAN_OP_ANTIJOIN)) continue;
                            CHECK((op->right_filter_expr.size != 0) == predicate
                                && (op->right_filter_expr.data != NULL) ==
                                predicate
                                && !op->materialized && op->key_count == 1
                                && !strcmp(op->right_relation, "right"));
                            if (compound) CHECK(!strcmp(op->right_keys[0],
                                    "col2"));
                            ++emitted;
                        }
                    }
                CHECK(emitted == 1);
                wl_evaluation_control_t *control = NULL;
                CHECK(!wl_evaluation_control_create(UINT64_C(10000000),
                    &control));
                wl_columnar_memory_resolution_t resolution = {
                    .budget_bytes = UINT64_C(128) << 20,
                        .usable_bytes = UINT64_C(128) << 20,
                        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
                };
                filtered_governor =
                    wl_columnar_memory_governor_ref_create(&resolution);
                CHECK(filtered_governor);
                wl_session_options_t options; wl_session_options_init(&options);
                options.evaluation_control = control;
                options.memory_governor = filtered_governor;
                wl_session_t *sessions[2] = {NULL, NULL};
                CHECK(!wl_session_create_with_options(wl_backend_columnar(),
                    plan, 1,
                    &options, &sessions[0]));
                CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                    &sessions[1]));
                /* For the sparse case, keys 64, 16 and 96 collide in the
                 * four-bucket table. Only the first two have matching rows. */
                const int64_t left[] = {64, sparse ? 16 : 17, sparse ? 96 : 99};
                uint32_t width = compound ? 3 : 2;
                uint32_t key = compound ? 2 : 0;
                uint32_t value = compound ? 0 : 1;
                int64_t right[65 * 3];
                for (unsigned r = 0; r < 65; ++r) {
                    right[width*r+key] = 1000 + r;
                    right[width*r+value] = 8;
                    if (compound) right[width*r+
                            1] = wl_columnar_float_to_bits(1.5);
                }
                /* A rejected duplicate cannot create membership. */
                right[key] = 64;
                right[width*3+key] = 64; right[width*3+value] = 7;
                right[width*64+key] = left[1]; right[width*64+value] = 7;
                if (domain) {
                    /* Real strings inserted after plan construction. */
                    int64_t yes = wl_intern_put(plan->intern, "chosen");
                    int64_t no = wl_intern_put(plan->intern, "rejected");
                    CHECK(yes >= 0 && no >= 0);
                    for (unsigned r = 0; r < 65; ++r)
                        right[width*r+value] = r == 3 || r == 64 ? yes : no;
                }
                for (unsigned i = 0; i < 2; ++i) {
                    filtered_events_t events = {.sign = 1, .sparse = sparse};
                    CHECK(!wl_session_insert(sessions[i], "left", left, 3, 1)
                        && !wl_session_insert(sessions[i], "right", right, 65,
                        width));
                    wl_session_set_delta_cb(sessions[i], filtered_capture,
                        &events);
                    wl_col_session_t *col = (wl_col_session_t *)sessions[i];
                    if (compound) {
                        const col_rel_t *input = session_find_rel(col, "right");
                        CHECK(input &&
                            input->compound_kind == WIRELOG_COMPOUND_KIND_INLINE
                            && input->ncols == width);
                    }
                    col->join_batch_bytes = batched ? 256 : 0;
                    if (!i) {
                        active = control; active_session = sessions[i];
                        filtered_scalar_mode = domain != 0 && predicate;
                        filtered_inline_mode = compound;
                        filtered_scalar_owners = 0;
                        filtered_fault = fault; filtered_fired = false;
                        filtered_sparse = sparse; filtered_hash = false;
                        filtered_hash_capped = false; filtered_hash_bytes = 0;
                        wl_columnar_memory_reservation_init(&filtered_peer);
                        filtered_rows = filtered_build_rows =
                            filtered_probe_rows = 0;
                        filtered_phase = fault >= 7 ? 43 : fault >=
                            5 ? 17 : fault >= 3 ? 28 : 44;
                        wl_columnar_join_test_attempt_checkpoint =
                            filtered_checkpoint;
                    }
                    int rc = finish(sessions[i]);
                    if (!i && sparse && fault == FILTERED_HASH_EXACT && rc)
                        fprintf(stderr,
                            "sparse hash requested %llu bytes, rc=%d\n",
                            (unsigned long long)filtered_hash_bytes, rc);
                    if (!i && sparse && fault == FILTERED_HASH_SHORT) {
                        CHECK(filtered_hash_capped && filtered_hash_bytes ==
                            FILTERED_COMPACT_HASH_BYTES && rc == ENOSPC
                            && wl_session_budget_denied(sessions[i]) &&
                            !events.events
                            && !session_find_rel(col, "output"));
                        wl_evaluation_control_report_t report;
                        CHECK(!wl_evaluation_control_report(control, &report)
                            && report.result == ENOSPC && report.consumed
                            && !wl_evaluation_control_active_attempt_id(
                                control));
                        CHECK(wl_columnar_memory_rollback(&filtered_peer));
                        CHECK(!wl_evaluation_control_reset(control));
                        filtered_fault = 0;
                        filtered_hash_capped = filtered_hash = false;
                        filtered_scalar_owners = filtered_rows = 0;
                        filtered_build_rows = filtered_probe_rows = 0;
                        rc = finish(sessions[i]);
                    }
                    if (!i && !sparse && fault) {
                        CHECK(filtered_fired && !events.events && !events.mask
                            && !session_find_rel(col, "output"));
                        CHECK(rc == (fault == 8 ? ENOMEM : fault == 7 ? ENOSPC
                            : fault &
                            1 ? WL_EVALUATION_CONTROL_CANCELLED :
                            WL_EVALUATION_CONTROL_WORK_LIMIT));
                        CHECK(wl_session_budget_denied(sessions[i]) ==
                            (fault == 7));
                        if (fault ==
                            7) CHECK(wl_columnar_memory_rollback(
                                    &filtered_peer));
                        wl_columnar_join_test_attempt_fail_allocation = -1;
                        wl_evaluation_control_report_t report;
                        CHECK(!wl_evaluation_control_report(control, &report)
                            && report.result == rc && report.consumed
                            && !wl_evaluation_control_active_attempt_id(
                                control));
                        CHECK(!wl_evaluation_control_reset(control)
                            && !wl_evaluation_control_configure(control, 0));
                        filtered_fault = 0;
                        filtered_scalar_owners = 0;
                        filtered_rows = filtered_build_rows =
                            filtered_probe_rows = 0;
                        rc = finish(sessions[i]);
                    }
                    CHECK(!rc && events.events == (semi ? 2u : 1u)
                        && events.mask == (semi ? 3u : 4u));
                    if (!i) {
                        CHECK(filtered_rows == (predicate ? 65u : 0u)
                            && filtered_build_rows == (predicate ? 2u : 65u)
                            && filtered_probe_rows >= 2
                            && filtered_scalar_owners ==
                            (filtered_scalar_mode ? 65u : 0u));
                        if (sparse) CHECK(filtered_hash_bytes ==
                                FILTERED_COMPACT_HASH_BYTES
                                && !filtered_hash_capped &&
                                filtered_probe_rows == 5);
                        wl_columnar_join_test_attempt_checkpoint = NULL;
                        active = NULL; active_session = NULL;
                    }
                    const col_rel_t *out = session_find_rel(col, "output");
                    CHECK(out && out->ncols == 1 &&
                        out->nrows == events.events);
                    unsigned mask = 0;
                    for (uint32_t r = 0; r < out->nrows; ++r)
                        mask |= filtered_bit(out->columns[0][r], sparse);
                    CHECK(mask == events.mask && !col->cleanup_active
                        && !col->cleanup_pending &&
                        !col->cleanup_reserved_bytes);
                    wl_mem_ledger_snapshot_t before, after;
                    wl_mem_ledger_snapshot(&col->mem_ledger, &before);
                    CHECK(!finish(sessions[i]) &&
                        events.events == (semi ? 2u : 1u));
                    wl_mem_ledger_snapshot(&col->mem_ledger, &after);
                    CHECK(before.current_bytes == after.current_bytes);
                    if (compound && !fault) {
                        int64_t added[] = {right[width*3], right[width*3+1],
                                           99};
                        events = (filtered_events_t){.sign = semi ? 1 : -1};
                        CHECK(!wl_session_insert(sessions[i], "right", added, 1,
                            width)
                            && !finish(sessions[i]));
                        CHECK(events.events == 1 && events.mask == 4);
                        events = (filtered_events_t){.sign = semi ? -1 : 1};
                        CHECK(!wl_session_remove(sessions[i], "right",
                            right+64*width,
                            1, width) && !finish(sessions[i]));
                        CHECK(events.events == 1 && events.mask == 2);
                        out = session_find_rel(col, "output");
                        CHECK(out && out->nrows == (semi ? 2u : 1u));
                        mask = 0;
                        for (uint32_t r = 0; r < out->nrows; r++)
                            mask |= filtered_bit(out->columns[0][r], false);
                        CHECK(mask == (semi ? 5u : 2u));
                    }
                    CHECK(!wl_session_try_destroy(&sessions[i]) &&
                        !sessions[i]);
                }
                wl_evaluation_control_release(control); wl_plan_free(plan);
                wirelog_program_free(program);
                CHECK(!wl_columnar_memory_reserved(
                        wl_columnar_memory_governor_ref_get(
                            filtered_governor)));
                wl_columnar_memory_governor_ref_release(filtered_governor);
                filtered_governor = NULL;
            }
}

/* The public optimizer produces this SEMI; no compiled IR is rewritten. */
static wl_session_t *natural_session;
static wl_evaluation_control_t *natural_control;
static unsigned natural_fault, natural_starts, natural_builds,
    natural_rejected, natural_emits, natural_variant, natural_key_column;
static bool natural_fired, natural_resumed;
static uint64_t natural_stopped_id;
static uint32_t natural_row_baseline, natural_row;
static const wl_plan_op_t *natural_emitted, *natural_body;

typedef struct {
    unsigned positive, negative, calls;
} natural_events_t;

static unsigned
natural_bit(int64_t x, int64_t z)
{
    return x == 1 && z == 9 ? 1u : x == 3 && z == 7 ? 2u
        : x == 3 && z == 8 ? 4u : x == 2 && z == 6 ? 8u
        : x == 4 && z == 5 ? 16u : 0;
}

static void
natural_capture(const char *name, const int64_t *row, uint32_t width,
    int32_t diff, void *data)
{
    if (strcmp(name, "output")) return;
    natural_events_t *events = data;
    CHECK(width == 2 && (diff == 1 || diff == -1));
    unsigned bit = natural_bit(row[0], row[1]);
    unsigned *mask = diff == 1 ? &events->positive : &events->negative;
    CHECK(bit && !(*mask & bit));
    *mask |= bit; ++events->calls;
}

static void
natural_snapshot_callback(const char *name, const int64_t *row, uint32_t width,
    void *data)
{
    (void)name; (void)row; (void)width;
    ++*(unsigned *)data;
}

static void
natural_content(wl_session_t *session, unsigned expected)
{
    const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
            "output");
    CHECK(out && out->ncols == 2);
    unsigned mask = 0;
    for (uint32_t r = 0; r < out->nrows; ++r) {
        unsigned bit = natural_bit(out->columns[0][r], out->columns[1][r]);
        CHECK(bit && !(mask & bit)); mask |= bit;
    }
    CHECK(mask == expected);
}

static void
natural_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    wl_col_session_t *col = (wl_col_session_t *)natural_session;
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    if (!col || !col->cleanup_active
        || wl_columnar_eval_stack_framed_context(col->cleanup_active, col,
        &frame))
        return;
    wl_columnar_filter_context_t *ctx = NULL;
    if (wl_columnar_eval_stack_filter_context_owned(frame->child.frame,
        &ctx, &frame->child) || !ctx->join_operation
        || ctx->join_operation->op != WL_PLAN_OP_SEMIJOIN) return;
    const wl_plan_op_t *op = ctx->join_operation;
    CHECK(control == natural_control && ctx->control == control
        && ctx->attempt_id == wl_evaluation_control_active_attempt_id(control)
        && ctx->session == col && ctx->identity == ctx && ctx->thread_valid
        && op->key_count == 1 && !op->project_count && !op->materialized
        && !strcmp(op->right_relation, "c")
        && (op == natural_emitted || op == natural_body
        || (!strcmp(op->left_keys[0], natural_body->left_keys[0])
        && !strcmp(op->right_keys[0], natural_body->right_keys[0]))));
    if (phase == 1) {
        ++natural_starts;
        if (natural_stopped_id) {
            CHECK(ctx->attempt_id != natural_stopped_id);
            natural_resumed = true;
        }
    }
    if (phase == 28) ++natural_builds;
    if (phase == 29) {
        CHECK(ctx->output && progress < ctx->source.nrows);
        natural_row = (uint32_t)progress;
        natural_row_baseline = ctx->output->nrows;
    }
    bool rejected = false;
    if (phase == 31) {
        CHECK(progress < ctx->source.nrows && op->left_keys[0]);
        uint32_t key_column = UINT32_MAX;
        for (uint32_t c = 0; c < ctx->source.width; ++c)
            if (ctx->source.names && ctx->source.names[c]
                && !strcmp(op->left_keys[0],
                ctx->source.names[c])) key_column = c;
        if (key_column == UINT32_MAX) {
            unsigned encoded = UINT_MAX; char extra;
            CHECK(sscanf(op->left_keys[0], "col%u%c", &encoded, &extra) == 1);
            key_column = encoded;
        }
        CHECK(key_column < ctx->source.width);
        int64_t w = ctx->source.columns[key_column][progress];
        natural_key_column = key_column;
        bool selected = natural_variant == 3
            || ((natural_variant == 0 || natural_variant == 4)
            && (w == 100 || w == 300));
        rejected = !selected;
        if (rejected) {
            CHECK(natural_row == progress && ctx->output
                && ctx->output->nrows == natural_row_baseline);
            ++natural_rejected;
        }
    }
    if (phase == 20) {
        CHECK(ctx->output && ctx->output->nrows &&
            progress == ctx->output->nrows
            && natural_key_column < ctx->output->ncols);
        int64_t w =
            ctx->output->columns[natural_key_column][ctx->output->nrows - 1];
        CHECK(w == 100 || w == 300 ||
            (natural_variant == 3 && (w == 200 || w == 400)));
        ++natural_emits;
    }
    if (!natural_fault || natural_fired
        || (natural_fault <= 2 ? !rejected ||
        phase != 31 : phase != 20)) return;
    natural_fired = true;
    if (natural_fault & 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
}

static void
reset_checkpoint(wl_col_session_t *session, unsigned phase, size_t cursor,
    bool after)
{
    if (&session->base != reset_session) return;
    wl_columnar_session_step_reset_t *r = &session->controlled_step_reset;
    if (phase == WL_COLUMNAR_SESSION_STEP_RESET_CLEAR && after
        && r->phase == WL_COLUMNAR_SESSION_STEP_RESET_RESTORE) {
        if (!reset_bytes) reset_bytes = cursor;
        CHECK(cursor == reset_bytes);
    }
    if (!reset_fault || reset_fired || after != reset_after) return;
    bool selected = false;
    if (reset_target < 3 && phase == WL_COLUMNAR_SESSION_STEP_RESET_CLEAR) {
        CHECK(reset_target == 0 || reset_bytes);
        size_t byte = after ? cursor >= 64 ? cursor - 64 : 0 : cursor;
        selected = reset_target == 0 ? !byte : reset_target == 1
            ? byte == (reset_bytes / 128) * 64
            : after ? r->phase == WL_COLUMNAR_SESSION_STEP_RESET_RESTORE
            : byte + 64 >= reset_bytes;
    } else if (reset_target < 6
        && phase == WL_COLUMNAR_SESSION_STEP_RESET_RESTORE) {
        selected = cursor == reset_target - 3 + (after ? 1u : 0u);
    } else if (reset_target == 6
        && phase == WL_COLUMNAR_SESSION_STEP_RESET_READY) selected = true;
    if (!selected) return;
    reset_fired = reset_recovery_pending = true;
    CHECK(!*reset_event_calls);
    /* This seam arms the real observation's cancel RMW, not a simulated
     * action result. Before/after is relative to actual metadata progress. */
    wl_evaluation_control_test_source_observation_cancel_at = 4;
}

static void
reset_blocked_tuple(const char *relation, const int64_t *row, uint32_t width,
    void *payload)
{
    (void)relation; (void)row; (void)width; (void)payload;
    CHECK(false);
}

typedef struct {
    wl_session_t *session;
    int result;
} reset_migration_t;

static void *
reset_migrate(void *payload)
{
    reset_migration_t *call = payload;
    call->result = wl_session_step(call->session);
    CHECK(!wl_session_source_operation_scope_owned(call->session));
    return NULL;
}

static void
reset_recover(wl_session_t *session, int rc)
{
    CHECK(rc == EAGAIN && reset_fired && !*reset_event_calls);
    wl_col_session_t *col = COL_SESSION(session);
    wl_columnar_session_step_reset_t *r = &col->controlled_step_reset;
    CHECK((r->identity == r && r->target == col->controlled_step)
        || (reset_target == 6 && reset_after && !r->identity
        && r->phase == WL_COLUMNAR_SESSION_STEP_RESET_NONE));
    size_t byte = r->byte; unsigned restore = r->restore;
    wl_evaluation_control_report_t original, after, source;
    CHECK(!wl_evaluation_control_report(session->evaluation_control,
        &original));
    uint64_t id =
        wl_evaluation_control_active_attempt_id(session->evaluation_control);
    uint64_t used = 0;
    if (id) CHECK(!wl_evaluation_control_test_active_consumed(
                session->evaluation_control, id, &used));
    const int64_t blocked[] = {999, 999};
    CHECK(wl_session_insert(session, "c", blocked, 1, 2) == EBUSY
        && wl_session_remove(session, "c", blocked, 1, 2) == EBUSY
        && wl_session_snapshot(session, reset_blocked_tuple, NULL) == EBUSY);
    if (r->identity) {
        CHECK(session->backend->session_insert(session, "c", blocked, 1,
            2) == EBUSY
            && session->backend->session_insert(session, "c", blocked, 0,
            2) == EBUSY
            && session->backend->session_remove(session, "c", blocked, 1,
            2) == EBUSY
            && session->backend->session_remove(session, "c", blocked, 0,
            2) == EBUSY
            && col_session_insert_incremental(session, "c", blocked, 1,
            2) == EBUSY);
        wirelog_on_delta_fn callback = col->delta_cb;
        void *data = col->delta_data;
        session->backend->session_set_delta_cb(session, NULL, NULL);
        CHECK(col->delta_cb == callback && col->delta_data == data);
        wirelog_compound_arg_t argument = {WIRELOG_TYPE_INT64, 999};
        uint64_t handle = UINT64_MAX;
        CHECK(session->backend->session_make_compound(session, "blocked", 1,
            &argument, &handle) == EBUSY
            && handle == WIRELOG_COMPOUND_HANDLE_NULL);
        wl_col_session_t *copy = malloc(sizeof(*copy)); CHECK(copy);
        wl_columnar_session_copy_without_ledger(copy, col);
        CHECK(!copy->controlled_step && !copy->controlled_step_reset.identity
            && copy->controlled_step_reset.phase ==
            WL_COLUMNAR_SESSION_STEP_RESET_NONE
            && !copy->controlled_step_reset.busy
            && !copy->controlled_step_reset.thread_valid
            && !copy->destroy_prepared && !copy->destroy_controlled_prepared
            && !wl_columnar_session_controlled_batch_authorized(copy,
            session->evaluation_control, id, r->operation_identity, NULL,
            NULL));
        free(copy);
    }
    wl_session_t *slot = session;
    CHECK(wl_session_try_destroy(&slot) == EBUSY && slot == session);
    CHECK(session_find_rel(col, "output") == reset_head
        && wl_columnar_relation_snapshot_equal(reset_head_snapshot,
        wl_columnar_relation_snapshot(reset_head))
        && r->byte == byte && r->restore == restore && !*reset_event_calls);
    CHECK(!wl_session_test_source_unstarted_reset_cancel(session, &source)
        && source.result == WL_EVALUATION_CONTROL_CANCELLED
        && source.consumed == 10);
    CHECK(!wl_evaluation_control_report(session->evaluation_control, &after)
        && after.attempt_id == original.attempt_id
        && after.limit == original.limit && after.consumed == original.consumed
        && after.stop_reason == original.stop_reason
        && after.execution_status == original.execution_status
        && after.cleanup_status == original.cleanup_status
        && after.result == original.result
        && wl_evaluation_control_active_attempt_id(
            session->evaluation_control) == id);
    if (id) {
        uint64_t current = 0;
        CHECK(!wl_evaluation_control_test_active_consumed(
                session->evaluation_control, id, &current) && current == used);
    }
    reset_recovery_pending = false;
    if (r->identity && r->phase < WL_COLUMNAR_SESSION_STEP_RESET_READY) {
        /* No Native actor lease survives the arm proof. A different actual
         * thread may perform one metadata-only packet, retaining Original. */
        reset_migration_t call = {session, EIO};
        wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, reset_migrate, &call)
            && !wl_thread_join(&thread) && call.result == EAGAIN
            && !*reset_event_calls
            && wl_evaluation_control_active_attempt_id(
                session->evaluation_control) == id);
        if (id) {
            uint64_t current = 0;
            CHECK(!wl_evaluation_control_test_active_consumed(
                    session->evaluation_control, id,
                    &current) && current == used);
        }
    }
}

static bool probe_c1_selected;
static wl_session_t *probe_c1_session;
static unsigned probe_c1_observations;

static void
probe_c1_observe(wl_session_t *session, bool snapshot)
{
    if (session != probe_c1_session) return;
    CHECK(!snapshot && session->source_c1_admission);
    probe_c1_observations++;
}

static void
probe_c1_begin(wl_session_t *session, bool controlled)
{
    if (!probe_c1_selected) return;
    CHECK(COL_SESSION(session)->join_batch_bytes == 256 &&
        session->source_c1_admission == controlled);
    if (controlled) {
        probe_c1_session = session;
        probe_c1_observations = 0;
        wl_session_test_before_source_observation = probe_c1_observe;
    }
}

static void
probe_c1_end(wl_session_t *session)
{
    if (session != probe_c1_session) return;
    CHECK(probe_c1_observations);
    wl_session_test_before_source_observation = NULL;
    probe_c1_session = NULL;
}

static void
natural_generated_semi(bool batched)
{
    for (unsigned variant = 0; variant < (reset_enabled ? 1u : 5u); ++variant)
        for (unsigned fault = 0;
            fault < (reset_enabled ? 1u : variant ? 1u : 5u); ++fault) {
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(
                ".decl a(x:int64,y:int64)\n.decl b(y:int64,w:int64)\n"
                ".decl c(w:int64,z:int64)\n.decl output(x:int64,z:int64)\n"
                "output(x,z):-a(x,y),b(y,w),c(w,z).\n", &error);
            CHECK(program);
            wirelog_opt_config_t config = {0};
            config.enable_semijoin = true; config.max_join_search_space = 1024;
            CHECK(wirelog_optimize_with_config(program, &config, &error));
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            natural_emitted = natural_body = NULL;
            for (uint32_t st = 0; st < plan->stratum_count; ++st)
                for (uint32_t r = 0; r < plan->strata[st].relation_count; ++r) {
                    const wl_plan_relation_t *rel =
                        &plan->strata[st].relations[r];
                    for (uint32_t o = 0; o < rel->op_count; ++o)
                        if (rel->ops[o].op == WL_PLAN_OP_SEMIJOIN) {
                            CHECK(!natural_emitted);
                            natural_emitted = &rel->ops[o];
                        }
                    if (plan->strata[st].bodies) {
                        const wl_plan_body_t *body =
                            &plan->strata[st].bodies[r];
                        for (uint32_t o = 0; o < body->op_count; ++o)
                            if (body->ops[o].op == WL_PLAN_OP_SEMIJOIN) {
                                CHECK(!natural_body);
                                natural_body = &body->ops[o];
                            }
                    }
                }
            CHECK(natural_emitted && natural_body
                && natural_emitted->key_count == 1 &&
                !natural_emitted->project_count
                && !natural_emitted->materialized
                && !strcmp(natural_emitted->right_relation, "c"));
            wl_evaluation_control_t *control = NULL;
            /* Generous host allowance; independent primitive exact/one-short
             * tariffs are tested separately and are not inferred from this. */
            CHECK(!wl_evaluation_control_create(UINT64_C(10000000), &control));
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = UINT64_C(128) << 20,
                    .usable_bytes = UINT64_C(128) << 20,
                    .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor);
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = control;
            options.memory_governor = governor;
            wl_session_t *sessions[2] = {NULL, NULL};
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1,
                &options, &sessions[0])
                && !wl_session_create(wl_backend_columnar(), plan, 1,
                &sessions[1]));
            const int64_t a[] = {1, 10, 2, 20, 3, 30, 4, 40};
            const int64_t b[] = {10, 100, 20, 200, 30, 300, 40, 400};
            const int64_t seed[] = {100, 9, 300, 7, 300, 8, 300, 7};
            const int64_t absent[] = {500, 1};
            const int64_t all[] = {100, 9, 200, 6, 300, 7, 400, 5};
            const int64_t *right = variant == 2 ? absent : variant ==
                3 ? all : seed;
            uint32_t count = variant == 1 ? 0 : variant == 2 ? 1
                : variant == 3 || variant == 4 ? 4 : 3;
            unsigned expected = variant == 1 || variant == 2 ? 0
                : variant == 3 ? 27 : 7;
            for (unsigned i = 0; i < 2; ++i) {
                wl_session_t *session = sessions[i];
                wl_col_session_t *col = (wl_col_session_t *)session;
                if (!probe_c1_selected)
                    col->join_batch_bytes = batched ? 256 : 0;
                if (reset_enabled && !i) CHECK(session->source_c1_admission);
                probe_c1_begin(session, !i);
                CHECK(!wl_session_insert(session, "a", a, 4, 2)
                    && !wl_session_insert(session, "b", b, 4, 2)
                    && !wl_session_insert(session, "c", right, count, 2));
                natural_events_t events = {0};
                wl_session_set_delta_cb(session, natural_capture, &events);
                if (!i) {
                    natural_session = session; natural_control = control;
                    natural_fault = fault; natural_fired = false;
                    natural_variant = variant;
                    natural_stopped_id = 0; natural_resumed = false;
                    natural_starts = natural_builds = natural_rejected =
                        natural_emits = 0;
                    wl_columnar_join_test_attempt_checkpoint =
                        natural_checkpoint;
                }
                const char *inputs[] = {"a", "b", "c"};
                col_relation_snapshot_t input_before[3];
                for (unsigned input = 0; input < 3; ++input)
                    input_before[input] = wl_columnar_relation_snapshot(
                        session_find_rel(col, inputs[input]));
                uint64_t reserved_before = wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor));
                int rc = finish(session);
                if (!i && fault) {
                    wl_evaluation_control_report_t stopped_report;
                    CHECK(!wl_evaluation_control_report(control,
                        &stopped_report));
                    for (unsigned input = 0; input < 3; ++input)
                        CHECK(wl_columnar_relation_snapshot_equal(
                                input_before[input],
                                wl_columnar_relation_snapshot(session_find_rel(
                                    col,
                                    inputs[input]))));
                    CHECK(col->pending_input_change);
                    bool retained_work = batched && !(fault & 1);
                    if (retained_work) {
                        uint64_t owner[8], producer[6];
                        CHECK(!wl_columnar_session_test_retained_work_owner(col,
                            owner)
                            && owner[0] && owner[1] && owner[2] && owner[3] == 8
                            && owner[6] && owner[7]);
                        CHECK(!wl_columnar_session_test_producer_view(col,
                            producer)
                            && producer[2] && producer[0] == producer[1]);
                        CHECK(session->backend->session_controlled_step_state(
                                session)
                            == WL_CONTROLLED_STEP_PENDING);
                        const int64_t denied[] = {5, 50};
                        CHECK(wl_session_insert(session, "a", denied, 1,
                            2) == EBUSY
                            && wl_session_remove(session, "a", a, 1,
                            2) == EBUSY);
                        unsigned snapshot_calls = 0;
                        CHECK(wl_session_snapshot(session,
                            natural_snapshot_callback,
                            &snapshot_calls) == EBUSY && !snapshot_calls);
                        wl_session_t *same = session;
                        CHECK(wl_session_try_destroy(&same) == EBUSY &&
                            same == session);
                        /* The genuine parent owns its private image/metadata.
                         * No byte tolerance or refund is inferred from WORK. */
                    } else CHECK(wl_columnar_memory_reserved(
                                wl_columnar_memory_governor_ref_get(
                                    governor)) == reserved_before);
                    CHECK(natural_fired && !events.calls &&
                        !session_find_rel(col, "output")
                        && rc == (fault & 1 ? WL_EVALUATION_CONTROL_CANCELLED
                        : WL_EVALUATION_CONTROL_WORK_LIMIT));
                    wl_evaluation_control_report_t report;
                    CHECK(!wl_evaluation_control_report(control, &report)
                        && report.result == rc && report.consumed
                        && !wl_evaluation_control_active_attempt_id(control)
                        && !col->cleanup_active && !col->cleanup_pending
                        && !col->cleanup_reserved_bytes);
                    CHECK(report.attempt_id == stopped_report.attempt_id
                        && report.limit == stopped_report.limit
                        && report.consumed == stopped_report.consumed
                        && report.stop_reason == stopped_report.stop_reason
                        && report.execution_status ==
                        stopped_report.execution_status
                        && report.cleanup_status ==
                        stopped_report.cleanup_status
                        && report.result == stopped_report.result);
                    natural_stopped_id = report.attempt_id;
                    CHECK(!wl_evaluation_control_reset(control));
                    natural_fault = 0;
                    natural_starts = natural_builds = natural_rejected =
                        natural_emits = 0;
                    rc = finish(session);
                    CHECK(natural_resumed);
                }
                CHECK(!rc && events.positive == expected && !events.negative);
                if (!i) {
                    CHECK(natural_starts && (!count || natural_builds)
                        && (!expected || natural_emits));
                    if (!variant || variant == 4) CHECK(natural_rejected);
                    wl_columnar_join_test_attempt_checkpoint = NULL;
                    natural_session = NULL; natural_control = NULL;
                }
                natural_content(session, expected);
                wl_mem_ledger_snapshot_t before, after;
                wl_mem_ledger_snapshot(&col->mem_ledger, &before);
                unsigned old_calls = events.calls;
                uint64_t complete_reserved = wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor));
                CHECK(!finish(session) && events.calls == old_calls
                    && complete_reserved == wl_columnar_memory_reserved(
                        wl_columnar_memory_governor_ref_get(governor)));
                wl_mem_ledger_snapshot(&col->mem_ledger, &after);
                CHECK(before.current_bytes == after.current_bytes);
                if (!variant) {
                    events = (natural_events_t){0};
                    const int64_t added[] = {200, 6}, removed[] = {300, 7};
                    if (reset_enabled && !i) {
                        reset_session = session;
                        reset_head = session_find_rel(col, "output");
                        CHECK(reset_head);
                        reset_head_snapshot =
                            wl_columnar_relation_snapshot(reset_head);
                        reset_event_calls = &events.calls;
                        reset_fired = reset_recovery_pending = false;
                        wl_columnar_session_test_step_reset_phase =
                            reset_checkpoint;
                    }
                    CHECK(!wl_session_insert(session, "c", added, 1, 2)
                        && !finish(session));
                    CHECK(events.positive == 8 && !events.negative &&
                        events.calls == 1);
                    natural_content(session, 15);
                    if (reset_enabled && !i) {
                        CHECK(!reset_recovery_pending &&
                            (reset_fired == reset_fault));
                        wl_columnar_session_test_step_reset_phase = NULL;
                        reset_session = NULL;
                    }
                    events = (natural_events_t){0};
                    CHECK(!wl_session_remove(session, "c", removed, 1, 2)
                        && !finish(session));
                    CHECK(!events.positive && events.negative == 2 &&
                        events.calls == 1);
                    natural_content(session, 13);
                }
                probe_c1_end(session);
                CHECK(!wl_session_try_destroy(&sessions[i]) && !sessions[i]);
            }
            wl_evaluation_control_release(control); wl_plan_free(plan);
            wirelog_program_free(program);
            natural_emitted = natural_body = NULL;
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
        }
}

static unsigned inline_stage_visits, inline_stage_fault;
static void
inline_stage_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)progress;
    if (phase != 17) return;
    wl_col_session_t *session = COL_SESSION(active_session);
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    wl_columnar_filter_context_t *ctx = NULL;
    if (!session->cleanup_active
        || wl_columnar_eval_stack_framed_context(session->cleanup_active,
        session, &frame)
        || wl_columnar_eval_stack_filter_context_owned(frame->child.frame,
        &ctx, &frame->child)
        || !ctx->join_operation ||
        ctx->join_operation->op != WL_PLAN_OP_ANTIJOIN)
        return;
    const col_rel_t *input = NULL;
    const wl_plan_op_t *op = NULL;
    uint64_t generation = 0;
    bool schema = false;
    CHECK(ctx->control == control &&
        !wl_columnar_join_pipeline_test_stream_view(&frame->child, &input,
        &generation, &schema, &op));
    CHECK(input && generation && !schema && ctx->join_operation == op
        && !strcmp(op->right_keys[0], "col2") && ctx->join_right.width == 3
        && ctx->join_right.phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD
        && ctx->join_right.descriptor == session_find_rel(session, "c"));
    if (!inline_stage_visits++) {
        if (inline_stage_fault == 1)
            wl_evaluation_control_request_cancel(control);
        else if (inline_stage_fault == 2)
            CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
                WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

static void
generated_inline_pipeline(unsigned fault)
{
    const char *source = ".decl a(x:int64,y:int64)\n.decl b(y:int64,z:int64)\n"
        ".decl c(p:pair(symbol,float) inline,z:int64)\n"
        ".decl output(x:int64,z:int64)\n"
        "output(x,z):-a(x,y),b(y,z),!c(pair(_,_),z).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(UINT64_C(10000000), &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(128) << 20,
            .usable_bytes = UINT64_C(128) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    const int64_t a[] = {1, 10, 3, 30};
    const int64_t b[] = {10, 9, 30, 7};
    int64_t c[] = {wl_intern_put(plan->intern, "tag"),
                   wl_columnar_float_to_bits(1.5), 7};
    CHECK(c[0] >= 0);
    for (unsigned controlled = 0; controlled < 2; controlled++) {
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = controlled ? control : NULL;
        options.memory_governor = governor;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        if (!probe_c1_selected) COL_SESSION(session)->join_batch_bytes = 256;
        probe_c1_begin(session, controlled != 0);
        CHECK(!wl_session_insert(session, "a", a, 2, 2)
            && !wl_session_insert(session, "b", b, 2, 2)
            && !wl_session_insert(session, "c", c, 1, 3));
        natural_events_t events = {0};
        wl_session_set_delta_cb(session, natural_capture, &events);
        if (controlled) {
            active_session = session; inline_stage_visits = 0;
            inline_stage_fault = fault;
            wl_columnar_join_test_attempt_checkpoint = inline_stage_checkpoint;
        }
        int rc = finish(session);
        if (controlled && fault) {
            CHECK(inline_stage_visits == 1 && rc == (fault == 1
                ? WL_EVALUATION_CONTROL_CANCELLED :
                WL_EVALUATION_CONTROL_WORK_LIMIT)
                && !events.calls && !session_find_rel(COL_SESSION(session),
                "output"));
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report)
                && report.result == rc && report.consumed);
            CHECK(!wl_evaluation_control_reset(control));
            inline_stage_fault = 0; inline_stage_visits = 0;
            rc = finish(session);
        }
        CHECK(!rc);
        if (controlled) {
            CHECK(inline_stage_visits);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            active_session = NULL;
        }
        CHECK(events.positive == 1 && !events.negative && events.calls == 1);
        natural_content(session, 1);
        events = (natural_events_t){0};
        CHECK(!wl_session_remove(session, "c", c, 1, 3) && !finish(session));
        CHECK(events.positive == 2 && !events.negative && events.calls == 1);
        natural_content(session, 3);
        probe_c1_end(session);
        CHECK(!wl_session_try_destroy(&session));
    }
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)));
    wl_columnar_memory_governor_ref_release(governor);
}
typedef struct {
    unsigned rows, positive, negative, tuples;
} recursive_prefilter_results_t;

static unsigned recursive_prefilter_visits;
static bool recursive_prefilter_stop, recursive_prefilter_stopped;
extern void (*wl_columnar_session_test_request_cut)(
    const wl_session_source_finance_t *, bool);
static bool prefilter_preserved, prefilter_freed, prefilter_acked;
static uint32_t prefilter_slot;
static wl_columnar_eval_cleanup_receipt_key_t prefilter_receipt;

static void
prefilter_join_source(const wl_session_source_finance_t *source, bool rebound)
{
    if (rebound || prefilter_receipt.receipt_id) return;
    const wl_col_session_t *session = COL_SESSION(active_session);
    wl_columnar_eval_serial_framed_view_t view;
    if (!session->cleanup_active || wl_columnar_eval_stack_framed_inspect(
            session->cleanup_active, session, &view) ||
        !view.cleanup_receipt_key.receipt_id) return;
    const wl_plan_relation_t *plan = view.plan;
    for (uint32_t i = 1; i < plan->op_count; i++) {
        if (plan->ops[i-1].op != WL_PLAN_OP_SEMIJOIN ||
            plan->ops[i].op != WL_PLAN_OP_JOIN) continue;
        CHECK(source->active && source->observed_host &&
            source->preserved_body == prefilter_preserved &&
            source->ordinary_join == !prefilter_preserved &&
            source->control != view.control &&
            wl_evaluation_control_active_attempt_id(source->control) ==
            source->id && view.control == active_session->evaluation_control);
        prefilter_receipt = view.cleanup_receipt_key;
        CHECK(prefilter_receipt.operation_attempt_id == view.attempt_id);
        for (prefilter_slot = 0; prefilter_slot <
            WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; prefilter_slot++) {
            const wl_columnar_eval_cleanup_receipt_t *slot =
                &session->cleanup_receipts[prefilter_slot];
            if (slot->state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_RESERVED &&
                !memcmp(&slot->key, &prefilter_receipt, sizeof(slot->key)))
                break;
        }
        CHECK(prefilter_slot < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES);
        return;
    }
}

static void
prefilter_join_receipt(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    if (!prefilter_receipt.receipt_id || prefilter_acked) return;
    const wl_columnar_eval_cleanup_receipt_t *slot =
        &session->cleanup_receipts[prefilter_slot];
    if (slot->state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED) {
        CHECK(!memcmp(&slot->key, &prefilter_receipt, sizeof(slot->key)));
        prefilter_freed = true;
    }
    if (action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK && !protocol) {
        CHECK(prefilter_freed && slot->state ==
            WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE &&
            funding != session->base.evaluation_control);
        prefilter_acked = true;
    }
}

static void
recursive_prefilter_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)progress;
    if (phase != 17) return;
    wl_col_session_t *session = COL_SESSION(active_session);
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    wl_columnar_filter_context_t *ctx = NULL;
    if (!session->cleanup_active
        || wl_columnar_eval_stack_framed_context(session->cleanup_active,
        session, &frame)
        || wl_columnar_eval_stack_filter_context_owned(frame->child.frame,
        &ctx, &frame->child)
        || !ctx->join_operation ||
        ctx->join_operation->op != WL_PLAN_OP_SEMIJOIN)
        return;
    CHECK(ctx->control == control
        && (!strcmp(ctx->join_operation->right_relation, "edge")
        || !strcmp(ctx->join_operation->right_relation, "link")
        || !strcmp(ctx->join_operation->right_relation, "a"))
        && ctx->join_operation->delta_mode != WL_DELTA_FORCE_DELTA
        && ctx->join_right.phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD);
    if (strcmp(ctx->join_operation->right_relation, "a"))
        CHECK(ctx->join_right.descriptor == session_find_rel(session,
            ctx->join_operation->right_relation));
    ++recursive_prefilter_visits;
    if (recursive_prefilter_stop && !recursive_prefilter_stopped) {
        recursive_prefilter_stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static unsigned
recursive_prefilter_row(const char *name, const int64_t *row, uint32_t width)
{
    CHECK(!strcmp(name, "a") && width == 1 && row[0] > 0 && row[0] <= 5);
    return 1u << (unsigned)row[0];
}

static void
recursive_prefilter_delta(const char *name, const int64_t *row, uint32_t width,
    int32_t delta, void *context)
{
    recursive_prefilter_results_t *result = context;
    unsigned bit = recursive_prefilter_row(name, row, width);
    CHECK(delta == 1 || delta == -1);
    unsigned *parts = delta == 1 ? &result->positive : &result->negative;
    CHECK(!(*parts & bit));
    *parts |= bit;
}

static void
recursive_prefilter_tuple(const char *name, const int64_t *row, uint32_t width,
    void *context)
{
    recursive_prefilter_results_t *result = context;
    unsigned bit = recursive_prefilter_row(name, row, width);
    CHECK(!(result->tuples & bit));
    result->tuples |= bit;
}

static wl_plan_op_t *
recursive_prefilter_first(const wl_plan_op_t *ops, uint32_t count)
{
    for (uint32_t i = 0; i < count; i++)
        if (ops[i].op == WL_PLAN_OP_SEMIJOIN) return (wl_plan_op_t *)&ops[i];
    return NULL;
}

static void
recursive_prefilter_unmatched(wl_plan_relation_t *tape, wl_session_t *session,
    wl_evaluation_control_t *control, bool snapshot,
    recursive_prefilter_results_t *result)
{
    wl_plan_op_k_fusion_t *fusion = NULL;
    const wl_plan_op_t *original = tape->ops;
    uint32_t *count = &tape->op_count;
    if (tape->ops[0].op == WL_PLAN_OP_K_FUSION) {
        fusion = tape->ops[0].opaque_data;
        CHECK(fusion && fusion->k >= 2);
        original = fusion->k_ops[0];
        count = &fusion->k_op_counts[0];
    }
    uint32_t original_count = *count;
    uint32_t at = 0;
    while (at < original_count && original[at].op != WL_PLAN_OP_CONSOLIDATE)
        at++;
    CHECK(at < original_count);
    wl_plan_op_t *modified = malloc((original_count + 1) * sizeof(*modified));
    CHECK(modified);
    const char *const keys[] = {"col0"};
    memcpy(modified, original, at * sizeof(*modified));
    modified[at] = (wl_plan_op_t){
        .op = WL_PLAN_OP_SEMIJOIN, .delta_mode = WL_DELTA_FORCE_FULL,
        .right_relation = "seed", .left_keys = keys, .right_keys = keys,
        .key_count = 1,
    };
    memcpy(modified + at + 1, original + at,
        (original_count - at) * sizeof(*modified));
    if (fusion) fusion->k_ops[0] = modified;
    else tape->ops = modified;
    *count = original_count + 1;
    CHECK((snapshot ? wl_session_snapshot(session, recursive_prefilter_tuple,
        result) : finish(session)) == ENOTSUP && !result->tuples &&
        !result->positive && !result->negative && !recursive_prefilter_visits &&
        !session_find_rel(COL_SESSION(session), "a"));
    if (fusion) fusion->k_ops[0] = (wl_plan_op_t *)original;
    else tape->ops = original;
    *count = original_count;
    free(modified);
    CHECK(!wl_evaluation_control_reset(control));
}

static void
recursive_prefilter_history(bool computed, bool snapshot, bool nonlinear)
{
    char source[1100];
    snprintf(source, sizeof(source),
        ".decl seed(x:int64)\n.decl edge(x:int64,y:int64)\n"
        ".decl link(x:int64,y:int64)\n.decl a(x:int64)\n"
        "a(x):-seed(x). a(%s):-%s.",
        computed ? "z+0" : "z", nonlinear ?
        "a(x),edge(x,y),a(y),link(y,z)" : "a(x),edge(x,y),edge(y,z)");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && wirelog_optimize(program, &error)
        && !wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].is_recursive);
    wl_plan_relation_t *tape =
        (wl_plan_relation_t *)&plan->strata[0].relations[0];
    const wl_plan_body_t *body = &plan->strata[0].bodies[0];
    wl_plan_op_t *preserved = recursive_prefilter_first(body->ops,
            body->op_count);
    wl_plan_op_t *emitted = recursive_prefilter_first(tape->ops,
            tape->op_count);
    CHECK(preserved && (nonlinear || emitted) &&
        preserved[1].op == WL_PLAN_OP_JOIN);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    unsigned rows[] = {nonlinear ? 30 : 10, nonlinear ? 62 : 42,
                       nonlinear ? 62 : 42, nonlinear ? 30 : 10};
    const int64_t seed[] = {1, 2};
    const int64_t edge[] = {1, 2, 2, 3, 3, 4};
    const int64_t link[] = {2, 3, 3, 4, 4, 4};
    const int64_t added[] = {4, 5};
    const int64_t unchanged[] = {7, 8};
    for (unsigned controlled = 0; controlled < 2; controlled++) {
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = controlled ? control : NULL;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session)
            && !wl_session_insert(session, "seed", seed, nonlinear ? 2 : 1, 1)
            && !wl_session_insert(session, "edge", edge, 3, 2));
        if (nonlinear) CHECK(!wl_session_insert(session, "link", link, 3, 2));
        recursive_prefilter_results_t result = {0};
        wl_session_set_delta_cb(session, recursive_prefilter_delta, &result);
        if (controlled) {
            active_session = session; recursive_prefilter_visits = 0;
            recursive_prefilter_stop = recursive_prefilter_stopped = false;
            wl_columnar_join_test_attempt_checkpoint =
                recursive_prefilter_checkpoint;
            recursive_prefilter_unmatched(tape, session, control, snapshot,
                &result);
            if (!nonlinear) {
                const char *invalid[] = {"col99"};
                wl_plan_op_t *bad[] = {emitted, preserved};
                for (unsigned i = 0; i < 2; i++) {
                    const char *const *keys = bad[i]->left_keys;
                    bad[i]->left_keys = invalid;
                    CHECK((snapshot ? wl_session_snapshot(session,
                        recursive_prefilter_tuple,
                        &result) : finish(session)) == ENOTSUP
                        && !result.tuples && !result.positive &&
                        !result.negative
                        && !session_find_rel(COL_SESSION(session), "a"));
                    bad[i]->left_keys = keys;
                    CHECK(!wl_evaluation_control_reset(control));
                }
                /* Both declarations in one tape still agree with each
                 * other. They must disagree with the other compiled tape. */
                const char *const *left = preserved->left_keys;
                const char *const *following = preserved[1].left_keys;
                preserved->left_keys = preserved[1].left_keys = invalid;
                CHECK((snapshot ? wl_session_snapshot(session,
                    recursive_prefilter_tuple,
                    &result) : finish(session)) == ENOTSUP
                    && !result.tuples && !result.positive && !result.negative
                    && !session_find_rel(COL_SESSION(session), "a"));
                preserved->left_keys = left; preserved[1].left_keys = following;
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!recursive_prefilter_visits);
            }
        }
        for (unsigned phase = 0, prior = 0; phase < 4; phase++) {
            result = (recursive_prefilter_results_t){0};
            if (controlled && !phase) {
                prefilter_preserved = body->lineage ==
                    WL_PLAN_BODY_LINEAGE_K_FUSION_EQUIVALENT;
                prefilter_receipt = (wl_columnar_eval_cleanup_receipt_key_t){0};
                prefilter_freed = prefilter_acked = false;
                wl_columnar_session_test_request_cut = prefilter_join_source;
                wl_columnar_session_test_framed_grant_finished =
                    prefilter_join_receipt;
            }
            if (phase == 1) CHECK(!wl_session_insert(session,
                    nonlinear ? "link" : "edge", added, 1, 2));
            if (phase == 2) CHECK(!wl_session_insert(session,
                    nonlinear ? "link" : "edge", unchanged, 1, 2));
            if (phase == 3) CHECK(!wl_session_remove(session, "edge", edge+4, 1,
                    2));
            if (controlled && phase == 1 && !computed && !nonlinear &&
                !snapshot) {
                const col_rel_t *published =
                    session_find_rel(COL_SESSION(session), "a");
                CHECK(published);
                col_relation_snapshot_t before =
                    wl_columnar_relation_snapshot(published);
                recursive_prefilter_stop = true;
                CHECK(finish(session) == WL_EVALUATION_CONTROL_CANCELLED
                    && recursive_prefilter_stopped && !result.positive &&
                    !result.negative
                    && published == session_find_rel(COL_SESSION(session), "a")
                    && wl_columnar_relation_snapshot_equal(before,
                    wl_columnar_relation_snapshot(published)));
                CHECK(!wl_evaluation_control_reset(control));
                recursive_prefilter_stop = false;
            }
            CHECK(!(snapshot ? wl_session_snapshot(session,
                recursive_prefilter_tuple, &result) : finish(session)));
            const col_rel_t *head = session_find_rel(COL_SESSION(session), "a");
            CHECK(head);
            for (uint32_t row = 0; row < head->nrows; row++) {
                unsigned bit = 1u << (unsigned)head->columns[0][row];
                CHECK(!(result.rows & bit)); result.rows |= bit;
            }
            CHECK(result.rows == rows[phase] && result.tuples ==
                (snapshot ? rows[phase] : 0));
            if (controlled && !phase) {
                wl_columnar_session_test_request_cut = NULL;
                wl_columnar_session_test_framed_grant_finished = NULL;
                CHECK(prefilter_acked);
            }
            bool notify = !snapshot || (controlled && !computed);
            CHECK(result.positive == (notify ? rows[phase] & ~prior : 0)
                && result.negative == (notify ? prior & ~rows[phase] : 0));
            prior = rows[phase];
        }
        if (controlled) {
            CHECK(recursive_prefilter_visits);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            active_session = NULL;
        }
        CHECK(!wl_session_try_destroy(&session));
    }
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
}

static bool inline_left_semi, inline_left_missing, inline_left_stop;
static unsigned inline_left_maps;

typedef struct {
    unsigned added, removed, calls;
} inline_left_events_t;

static void
inline_left_capture(const char *name, const int64_t *row, uint32_t width,
    int32_t weight, void *data)
{
    inline_left_events_t *events = data;
    CHECK(!strcmp(name,
        "output") && width == 1 && (weight == 1 || weight == -1));
    CHECK(row[0] == 4 || row[0] == 7);
    unsigned bit = row[0] == 4 ? 1 : 2;
    unsigned *mask = weight == 1 ? &events->added : &events->removed;
    CHECK(!(*mask & bit));
    *mask |= bit;
    events->calls++;
}

static void
inline_left_map_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t width)
{
    if (phase != 4 || width != 3) return;
    wl_col_session_t *session = COL_SESSION(active_session);
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(session->cleanup_active &&
        !wl_columnar_eval_stack_framed_context(session->cleanup_active,
        session, &frame));
    const wl_columnar_eval_plan_numeric_attempt_t *owner = &frame->child;
    if (owner->plan->ops[owner->cursor].op != WL_PLAN_OP_MAP) return;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(owner->frame, &ctx,
        owner)
        && ctx->control == control);
    const col_rel_t *input = ctx->source.descriptor;
    const col_rel_t *left = session_find_rel(session, "left");
    CHECK(input && left);
    if (inline_left_missing) {
        CHECK(input == left);
    } else if (!inline_left_semi) {
        CHECK(input != left &&
            input->compound_kind == WIRELOG_COMPOUND_KIND_INLINE
            && input->compound_arity_len == 2 && input->compound_count == 1
            && input->inline_physical_offset == left->inline_physical_offset
            && input->compound_arity_map != left->compound_arity_map
            && input->compound_arity_map[0] == 2 &&
            input->compound_arity_map[1] == 1);
    } else CHECK(input->compound_kind == WIRELOG_COMPOUND_KIND_NONE);
    if (!inline_left_maps++ && inline_left_stop)
        wl_evaluation_control_request_cancel(control);
}

static struct {
    wl_plan_op_type_t op;
    wl_evaluation_control_t *original;
    bool published, refused;
    unsigned cleanup;
} inline_probe_row;

static void
inline_probe_row_checkpoint(wl_columnar_relation_row_debt_t *debt,
    wl_evaluation_control_t *funding, unsigned action)
{
    if (!debt->context->join_operation
        || debt->context->join_operation->op != inline_probe_row.op) return;
    if (action == WL_COLUMNAR_FILTER_ROW_DEBT_TEST_RETIRE &&
        !inline_probe_row.published && debt->growth_published &&
        debt->row_published) {
        CHECK(debt->image_columns && funding == inline_probe_row.original
            && debt->context->batch_initialized);
        inline_probe_row.published = true;
        wl_evaluation_control_request_cancel(funding);
    }
    if (action == WL_COLUMNAR_FILTER_ROW_DEBT_TEST_CLEANUP) {
        CHECK(inline_probe_row.published && funding != inline_probe_row.original
            && debt->context->batch_initialized);
        ++inline_probe_row.cleanup;
        if (!inline_probe_row.refused) {
            inline_probe_row.refused = true;
            wl_evaluation_control_request_cancel(funding);
        }
    }
}

static void
inline_left_probe(bool semi, bool both, unsigned presence)
{
    const char *source = both ?
        ".decl left(p:pair(symbol,float) inline,k:int64)\n"
        ".decl right(p:pair(symbol,float) inline,k:int64)\n"
        ".decl output(k:int64)\n"
        "output(k):-left(pair(_,_),k),!right(pair(_,_),k)." :
        ".decl left(p:pair(symbol,float) inline,k:int64)\n"
        ".decl right(k:int64)\n.decl output(k:int64)\n"
        "output(k):-left(pair(_,_),k),!right(k).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    if (semi) {
        wirelog_ir_node_t *probe =
            filtered_probe_anti(program->rules[0].ir_root);
        CHECK(probe);
        probe->type = WIRELOG_IR_SEMIJOIN;
        CHECK(!wl_ir_program_rebuild_relation_irs(program));
    }
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(128) << 20,
            .usable_bytes = UINT64_C(128) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    int64_t tag = wl_intern_put(plan->intern, "tag");
    int64_t scalar = wl_columnar_float_to_bits(1.5);
    CHECK(tag >= 0);
    const int64_t left[] = {tag, scalar, 4, tag, scalar, 7};
    const int64_t right[] = {tag, scalar, 4};
    unsigned expected = presence == 0 || presence == 3 ? 3 :
        semi ? (presence == 2 ? 1 : 0) : (presence == 2 ? 2 : 3);
    bool growth = both && (semi ? presence == 3 : presence == 1);
    int64_t extra[(COL_REL_INIT_CAP + 1) * 3];
    for (uint32_t r = 0; r <= COL_REL_INIT_CAP; r++) {
        extra[3*r] = tag;
        extra[3*r+1] = scalar;
        extra[3*r+2] = 100 + r;
    }
    for (unsigned controlled = 0; controlled < 2; ++controlled) {
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = controlled ? control : NULL;
        options.memory_governor = governor;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) && !wl_session_insert(session, "left", left, 2,
            3));
        inline_left_events_t events = {0};
        if (growth)
            CHECK(!wl_session_insert(session, "left", extra,
                COL_REL_INIT_CAP + 1, 3));
        else if (presence != 0)
            wl_session_set_delta_cb(session, inline_left_capture, &events);
        if (presence == 0)
            CHECK(!session_remove_rel(COL_SESSION(session), "right"));
        else if (presence == 2)
            CHECK(!wl_session_insert(session, "right", both ? right : right+2,
                1, both ? 3 : 1));
        else if (presence == 3)
            CHECK(semi && both && !wl_session_insert(session, "right", left, 2,
                3)
                && !wl_session_insert(session, "right", extra,
                COL_REL_INIT_CAP + 1, 3));
        if (controlled) {
            active_session = session;
            inline_left_semi = semi; inline_left_missing = presence == 0;
            inline_left_maps = 0;
            inline_left_stop = presence == 2;
            wl_columnar_filter_test_attempt_checkpoint =
                inline_left_map_checkpoint;
            if (growth) {
                memset(&inline_probe_row, 0, sizeof(inline_probe_row));
                inline_probe_row.original = control;
                inline_probe_row.op =
                    semi ? WL_PLAN_OP_SEMIJOIN : WL_PLAN_OP_ANTIJOIN;
                wl_columnar_filter_row_debt_test_checkpoint =
                    inline_probe_row_checkpoint;
                CHECK(finish(session) == WL_EVALUATION_CONTROL_CANCELLED
                    && inline_probe_row.published && inline_probe_row.refused
                    && inline_probe_row.cleanup > 1
                    && !session_find_rel(COL_SESSION(session), "output"));
                wl_columnar_filter_row_debt_test_checkpoint = NULL;
                CHECK(!wl_evaluation_control_reset(control));
                inline_left_maps = 0;
            } else if (inline_left_stop) {
                CHECK(finish(session) == WL_EVALUATION_CONTROL_CANCELLED
                    && inline_left_maps == 1
                    && !session_find_rel(COL_SESSION(session), "output")
                    && !events.calls);
                CHECK(!wl_evaluation_control_reset(control));
                inline_left_stop = false; inline_left_maps = 0;
            }
        }
        CHECK(!finish(session));
        if (controlled) {
            CHECK(inline_left_maps == 1);
            wl_columnar_filter_test_attempt_checkpoint = NULL;
            active_session = NULL;
        }
        const col_rel_t *output = session_find_rel(COL_SESSION(session),
                "output");
        CHECK(output && output->ncols == 1);
        bool extra_seen[COL_REL_INIT_CAP + 1] = {0};
        unsigned extra_count = 0;
        unsigned mask = 0;
        for (uint32_t row = 0; row < output->nrows; row++) {
            int64_t key = output->columns[0][row];
            if (growth && key >= 100 && key <= 100 + COL_REL_INIT_CAP) {
                CHECK(!extra_seen[key - 100]);
                extra_seen[key - 100] = true;
                extra_count++;
                continue;
            }
            CHECK(key == 4 || key == 7);
            unsigned bit = key == 4 ? 1 : 2;
            CHECK(!(mask & bit));
            mask |= bit;
        }
        CHECK(mask == expected &&
            extra_count == (growth ? COL_REL_INIT_CAP + 1 : 0));
        if (!growth && presence != 0) {
            CHECK(events.added == expected && !events.removed);
            if (presence == 2) {
                unsigned bit = semi ? 1 : 2;
                unsigned offset = semi ? 0 : 3;
                events = (inline_left_events_t){0};
                CHECK(!wl_session_remove(session, "left", left + offset, 1, 3)
                    && !finish(session));
                CHECK(!events.added && events.removed == bit &&
                    events.calls == 1);
                events = (inline_left_events_t){0};
                CHECK(!wl_session_insert(session, "left", left + offset, 1, 3)
                    && !finish(session));
                CHECK(events.added == bit && !events.removed &&
                    events.calls == 1);
            }
        }
        CHECK(!wl_session_try_destroy(&session));
    }
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)));
    wl_columnar_memory_governor_ref_release(governor);
}

static const char *recursive_anti_rhs;
static unsigned recursive_anti_visits;
static bool recursive_anti_cancel;

static void
recursive_anti_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)progress;
    if (phase != 17) return;
    wl_col_session_t *session = COL_SESSION(active_session);
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    wl_columnar_filter_context_t *ctx = NULL;
    if (!session->cleanup_active ||
        wl_columnar_eval_stack_framed_context(session->cleanup_active, session,
        &frame) ||
        wl_columnar_eval_stack_filter_context_owned(frame->child.frame, &ctx,
        &frame->child) || !ctx->join_operation ||
        ctx->join_operation->op != WL_PLAN_OP_ANTIJOIN) return;
    CHECK(ctx->control == control &&
        !strcmp(ctx->join_operation->right_relation, recursive_anti_rhs) &&
        ctx->join_operation->delta_mode == WL_DELTA_FORCE_FULL &&
        ctx->join_right.phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD);
    recursive_anti_visits++;
    if (recursive_anti_cancel) {
        recursive_anti_cancel = false;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
recursive_anti_delta(const char *name, const int64_t *row, uint32_t width,
    int32_t delta, void *data)
{
    if (!strcmp(name, "a")) recursive_prefilter_delta(name, row, width, delta,
            data);
}

static void
recursive_anti_tuple(const char *name, const int64_t *row, uint32_t width,
    void *data)
{
    if (!strcmp(name, "a")) recursive_prefilter_tuple(name, row, width, data);
}

static int
recursive_anti_evaluate(wl_session_t *session, bool snapshot,
    recursive_prefilter_results_t *result)
{
    return snapshot ? wl_session_snapshot(session, recursive_anti_tuple, result)
                    : finish(session);
}

static wl_plan_op_t *
recursive_anti_first(const wl_plan_op_t *ops, uint32_t count)
{
    for (uint32_t i = 0; i < count; ++i)
        if (ops[i].op == WL_PLAN_OP_ANTIJOIN) return (wl_plan_op_t *)&ops[i];
    return NULL;
}

static void
recursive_anti_history(bool prior_head, bool snapshot, bool computed)
{
    char source[850];
    recursive_anti_rhs = prior_head ? "b" : "ban";
    snprintf(source, sizeof(source),
        ".decl seed(x:int64)\n.decl edge(x:int64,y:int64)\n"
        ".decl ban(x:int64)\n.decl a(x:int64)\n%s\n"
        "a(x):-seed(x). a(%s):-a(x),edge(x,y),!%s(y).",
        prior_head ? ".decl b(x:int64)\nb(x):-ban(x)." : "",
        computed ? "y+0" : "y",
        recursive_anti_rhs);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && wirelog_optimize(program, &error) &&
        !wl_plan_from_program(program, &plan));
    const wl_plan_stratum_t *stratum = &plan->strata[prior_head ? 1 : 0];
    CHECK(stratum->is_recursive && !stratum->is_monotone &&
        stratum->relation_count == 1);
    const wl_plan_relation_t *relation = &stratum->relations[0];
    const wl_plan_body_t *body = &stratum->bodies[0];
    wl_plan_op_t *emitted = recursive_anti_first(relation->ops,
            relation->op_count);
    wl_plan_op_t *preserved = recursive_anti_first(body->ops, body->op_count);
    CHECK(emitted && preserved && !strcmp(emitted->right_relation,
        recursive_anti_rhs)
        && !strcmp(preserved->right_relation, recursive_anti_rhs));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    const int64_t seed = 1, three = 3, two = 2;
    const int64_t edges[] = {1, 2, 2, 3, 3, 4};
    const unsigned expected[] = {6, 2, 2, 30};
    for (unsigned controlled = 0; controlled < 2; ++controlled) {
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = controlled ? control : NULL;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) &&
            !wl_session_insert(session, "seed", &seed, 1, 1) &&
            !wl_session_insert(session, "edge", edges, 3, 2) &&
            !wl_session_insert(session, "ban", &three, 1, 1));
        recursive_prefilter_results_t result = {0};
        wl_session_set_delta_cb(session, recursive_anti_delta, &result);
        if (controlled) {
            active_session = session; recursive_anti_visits = 0;
            wl_columnar_join_test_attempt_checkpoint =
                recursive_anti_checkpoint;
            const char *emitted_rhs = emitted->right_relation;
            const char *preserved_rhs = preserved->right_relation;
            const char *const invalid[] = {"a", "unknown"};
            for (unsigned i = 0; i < sizeof(invalid) / sizeof(invalid[0]);
                i++){
                emitted->right_relation = preserved->right_relation =
                    invalid[i];
                CHECK(recursive_anti_evaluate(session, snapshot,
                    &result) == ENOTSUP &&
                    !result.positive && !result.negative && !result.tuples &&
                    !recursive_anti_visits &&
                    !session_find_rel(COL_SESSION(session), "a"));
                CHECK(!wl_evaluation_control_reset(control));
            }
            emitted->right_relation = emitted_rhs;
            preserved->right_relation = preserved_rhs;
        }
        for (unsigned phase = 0, prior = 0; phase < 4; phase++) {
            result = (recursive_prefilter_results_t){0};
            if (phase == 1) CHECK(!wl_session_insert(session, "ban", &two, 1,
                    1));
            if (phase == 2) CHECK(!wl_session_remove(session, "ban", &three, 1,
                    1));
            if (phase == 3) CHECK(!wl_session_remove(session, "ban", &two, 1,
                    1));
            if (controlled && phase == 1) {
                const col_rel_t *published =
                    session_find_rel(COL_SESSION(session), "a");
                CHECK(published);
                col_relation_snapshot_t before =
                    wl_columnar_relation_snapshot(published);
                recursive_anti_cancel = true;
                CHECK(recursive_anti_evaluate(session, snapshot, &result) ==
                    WL_EVALUATION_CONTROL_CANCELLED && !recursive_anti_cancel &&
                    !result.positive && !result.negative && !result.tuples &&
                    published == session_find_rel(COL_SESSION(session), "a") &&
                    wl_columnar_relation_snapshot_equal(before,
                    wl_columnar_relation_snapshot(published)));
                CHECK(!wl_evaluation_control_reset(control));
            }
            CHECK(!recursive_anti_evaluate(session, snapshot, &result));
            const col_rel_t *head = session_find_rel(COL_SESSION(session), "a");
            CHECK(head);
            for (uint32_t r = 0; r < head->nrows; r++) {
                unsigned bit = recursive_prefilter_row("a",
                        &head->columns[0][r], 1);
                CHECK(!(result.rows & bit)); result.rows |= bit;
            }
            CHECK(result.rows == expected[phase] &&
                result.tuples == (snapshot ? expected[phase] : 0));
            bool events = !snapshot || (controlled && !computed);
            CHECK(result.positive == (events ? expected[phase] & ~prior : 0) &&
                result.negative == (events ? prior & ~expected[phase] : 0));
            prior = expected[phase];
        }
        if (controlled) {
            CHECK(recursive_anti_visits);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            active_session = NULL;
        }
        CHECK(!wl_session_try_destroy(&session));
    }
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
}

/* Collect the ANTIJOINs of every emitted delta copy: the K_FUSION group of
 * the default planner or the unrolled copies of the flat planner. */
static unsigned
recursive_anti_copies(wl_plan_relation_t *tape, wl_plan_op_t **out,
    unsigned capacity)
{
    unsigned found = 0;
    if (tape->ops[0].op == WL_PLAN_OP_K_FUSION) {
        wl_plan_op_k_fusion_t *fusion = tape->ops[0].opaque_data;
        CHECK(fusion && fusion->k >= 2);
        for (uint32_t k = 0; k < fusion->k; k++)
            for (uint32_t i = 0; i < fusion->k_op_counts[k]; i++)
                if (fusion->k_ops[k][i].op == WL_PLAN_OP_ANTIJOIN) {
                    CHECK(found < capacity);
                    out[found++] = &fusion->k_ops[k][i];
                }
        return found;
    }
    for (uint32_t i = 0; i < tape->op_count; i++)
        if (tape->ops[i].op == WL_PLAN_OP_ANTIJOIN) {
            CHECK(found < capacity);
            out[found++] = (wl_plan_op_t *)&tape->ops[i];
        }
    return found;
}

static void
recursive_anti_refused(wl_session_t *session, wl_evaluation_control_t *control,
    bool snapshot)
{
    recursive_prefilter_results_t result = {0};
    CHECK(recursive_anti_evaluate(session, snapshot, &result) == ENOTSUP &&
        !result.positive && !result.negative && !result.tuples &&
        !recursive_anti_visits &&
        !session_find_rel(COL_SESSION(session), "a"));
    CHECK(!wl_evaluation_control_reset(control));
}

/* Nonlinear recursion: every delta copy carries the same fixed-RHS
 * ANTIJOIN. The controlled host executes the authenticated copies. */
static void
recursive_anti_fused(bool snapshot, bool computed)
{
    char source[600];
    recursive_anti_rhs = "ban";
    snprintf(source, sizeof(source),
        ".decl seed(x:int64)\n.decl edge(x:int64,y:int64)\n"
        ".decl link(x:int64,y:int64)\n.decl ban(x:int64)\n"
        ".decl a(x:int64)\n"
        "a(x):-seed(x). a(%s):-a(x),edge(x,y),a(y),link(y,z),!ban(z).",
        computed ? "z+0" : "z");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && wirelog_optimize(program, &error) &&
        !wl_plan_from_program(program, &plan));
    const wl_plan_stratum_t *stratum = &plan->strata[0];
    CHECK(plan->stratum_count == 1 && stratum->is_recursive &&
        !stratum->is_monotone && stratum->relation_count == 1);
    wl_plan_relation_t *tape = (wl_plan_relation_t *)&stratum->relations[0];
    const wl_plan_body_t *body = &stratum->bodies[0];
    wl_plan_op_t *preserved = recursive_anti_first(body->ops, body->op_count);
    wl_plan_op_t *copies[8];
    unsigned copy_count = recursive_anti_copies(tape, copies, 8);
    CHECK(preserved && !strcmp(preserved->right_relation, "ban") &&
        body->equivalent_k >= 2 && copy_count == body->equivalent_k);
    for (unsigned i = 0; i < copy_count; i++)
        CHECK(!strcmp(copies[i]->right_relation, "ban"));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    const int64_t seed[] = {1, 2}, three = 3, four = 4;
    const int64_t edge[] = {1, 2, 2, 3, 3, 4};
    const int64_t link[] = {2, 3, 3, 4, 4, 4};
    const unsigned expected[] = {6, 14, 30, 6};
    for (unsigned controlled = 0; controlled < 2; ++controlled) {
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = controlled ? control : NULL;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) &&
            !wl_session_insert(session, "seed", seed, 2, 1) &&
            !wl_session_insert(session, "edge", edge, 3, 2) &&
            !wl_session_insert(session, "link", link, 3, 2) &&
            !wl_session_insert(session, "ban", &three, 1, 1));
        recursive_prefilter_results_t result = {0};
        wl_session_set_delta_cb(session, recursive_anti_delta, &result);
        if (controlled) {
            active_session = session; recursive_anti_visits = 0;
            wl_columnar_join_test_attempt_checkpoint =
                recursive_anti_checkpoint;
            /* Same-SCC and unknown right inputs, consistent in every tape.
             * The plan owns the original names; restore those pointers. */
            const char *owned = preserved->right_relation;
            const char *owned_copies[8];
            for (unsigned c = 0; c < copy_count; c++)
                owned_copies[c] = copies[c]->right_relation;
            const char *const invalid[] = {"a", "unknown"};
            for (unsigned i = 0; i < 2; i++) {
                preserved->right_relation = invalid[i];
                for (unsigned c = 0; c < copy_count; c++)
                    copies[c]->right_relation = invalid[i];
                recursive_anti_refused(session, control, snapshot);
            }
            preserved->right_relation = owned;
            for (unsigned c = 0; c < copy_count; c++)
                copies[c]->right_relation = owned_copies[c];
            /* One later copy disagrees with the preserved body. */
            wl_plan_op_t *last = copies[copy_count - 1];
            last->right_relation = "seed";
            recursive_anti_refused(session, control, snapshot);
            last->right_relation = owned_copies[copy_count - 1];
            const char *const *keys = last->right_keys;
            const char *const wrong[] = {"col99"};
            last->right_keys = wrong;
            recursive_anti_refused(session, control, snapshot);
            last->right_keys = keys;
            /* A copy that lost its negative changes the pairing count. */
            last->op = WL_PLAN_OP_SEMIJOIN;
            recursive_anti_refused(session, control, snapshot);
            last->op = WL_PLAN_OP_ANTIJOIN;
        }
        for (unsigned phase = 0, prior = 0; phase < 4; phase++) {
            result = (recursive_prefilter_results_t){0};
            if (phase == 1)
                CHECK(!wl_session_remove(session, "ban", &three, 1, 1) &&
                    !wl_session_insert(session, "ban", &four, 1, 1));
            if (phase == 2)
                CHECK(!wl_session_remove(session, "ban", &four, 1, 1));
            if (phase == 3)
                CHECK(!wl_session_insert(session, "ban", &three, 1, 1));
            if (controlled && phase == 1) {
                const col_rel_t *published =
                    session_find_rel(COL_SESSION(session), "a");
                CHECK(published);
                col_relation_snapshot_t before =
                    wl_columnar_relation_snapshot(published);
                recursive_anti_cancel = true;
                CHECK(recursive_anti_evaluate(session, snapshot, &result) ==
                    WL_EVALUATION_CONTROL_CANCELLED && !recursive_anti_cancel &&
                    !result.positive && !result.negative && !result.tuples &&
                    published == session_find_rel(COL_SESSION(session), "a") &&
                    wl_columnar_relation_snapshot_equal(before,
                    wl_columnar_relation_snapshot(published)));
                CHECK(!wl_evaluation_control_reset(control));
            }
            CHECK(!recursive_anti_evaluate(session, snapshot, &result));
            const col_rel_t *head = session_find_rel(COL_SESSION(session), "a");
            CHECK(head);
            for (uint32_t r = 0; r < head->nrows; r++) {
                unsigned bit = recursive_prefilter_row("a",
                        &head->columns[0][r], 1);
                CHECK(!(result.rows & bit)); result.rows |= bit;
            }
            CHECK(result.rows == expected[phase] &&
                result.tuples == (snapshot ? expected[phase] : 0));
            bool events = !snapshot || (controlled && !computed);
            CHECK(result.positive == (events ? expected[phase] & ~prior : 0) &&
                result.negative == (events ? prior & ~expected[phase] : 0));
            prior = expected[phase];
        }
        if (controlled) {
            CHECK(recursive_anti_visits);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            active_session = NULL;
        }
        CHECK(!wl_session_try_destroy(&session));
    }
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
}

static void
recursive_anti_many_strata(void)
{
    char source[8192] =
        ".decl seed(x:int64)\n.decl edge(x:int64,y:int64)\n"
        ".decl ban(x:int64)\n.decl a(x:int64)\n"
        "a(x):-seed(x). a(y):-a(x),edge(x,y),!ban(y).\n"
        ".decl tail0(x:int64)\ntail0(x):-a(x).\n";
    size_t length = strlen(source);
    for (unsigned i = 1; i < 65; i++) {
        int n = snprintf(source + length, sizeof(source) - length,
                ".decl tail%u(x:int64)\ntail%u(x):-tail%u(x).\n",
                i, i, i - 1);
        CHECK(n > 0 && (size_t)n < sizeof(source) - length);
        length += (size_t)n;
    }
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan) &&
        plan->stratum_count > 64 && plan->strata[0].is_recursive &&
        !plan->strata[64].is_recursive);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    const int64_t seed = 1, ban = 3, edges[] = {1, 2, 2, 3};
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session) &&
        !wl_session_insert(session, "seed", &seed, 1, 1) &&
        !wl_session_insert(session, "edge", edges, 2, 2) &&
        !wl_session_insert(session, "ban", &ban, 1, 1));
    recursive_prefilter_results_t result = {0};
    CHECK(!recursive_anti_evaluate(session, true,
        &result) && result.tuples == 6);
    const col_rel_t *terminal = session_find_rel(COL_SESSION(session),
            "tail64");
    CHECK(terminal && terminal->nrows == 2 && terminal->ncols == 1);
    unsigned bits = 0;
    for (uint32_t r = 0; r < terminal->nrows; r++)
        bits |= recursive_prefilter_row("a", &terminal->columns[0][r], 1);
    CHECK(bits == 6 && !wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
}

static const wl_columnar_filter_context_t *batch_probe_context;
static wl_evaluation_control_t *batch_probe_funding;
static uint64_t batch_probe_refused_identity;
static unsigned batch_probe_fault, batch_probe_owners, batch_probe_descriptors;
static unsigned batch_probe_refusals;
static const wl_columnar_filter_context_t *batch_probe_selected;
static uint64_t batch_probe_limit;
enum { PROBE_BATCH_NATIVE_OWNER_EXACT = 961 };

static uint64_t
batch_probe_grant_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t proposed)
{
    batch_probe_selected = NULL;
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE ||
        !session->cleanup_active) return proposed;
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    wl_columnar_filter_context_t *ctx = NULL;
    if (wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &frame) ||
        frame->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD ||
        frame->child.phase !=
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD ||
        wl_columnar_eval_stack_filter_context_owned(frame->child.frame, &ctx,
        &frame->child) || ctx->stage != WL_COLUMNAR_FILTER_STAGE_JOIN_BATCH ||
        ctx->batch_drain.phase != WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER ||
        !ctx->join_operation ||
        (ctx->join_operation->op != WL_PLAN_OP_SEMIJOIN &&
        ctx->join_operation->op != WL_PLAN_OP_ANTIJOIN)) return proposed;
    batch_probe_selected = ctx;
    batch_probe_limit = PROBE_BATCH_NATIVE_OWNER_EXACT -
        (batch_probe_fault == 3 && !batch_probe_refusals);
    return batch_probe_limit;
}

static void
batch_probe_paid(const wl_columnar_filter_context_t *ctx,
    wl_evaluation_control_t *funding, uint64_t attempt_id)
{
    if (ctx->batch_drain.phase != WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER &&
        ctx->batch_drain.phase != WL_COLUMNAR_RELATION_PRIVATE_BATCH_DESCRIPTOR)
        return;
    CHECK(ctx->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_BATCH &&
        ctx->join_operation && ctx->join_decision_pending &&
        (ctx->join_operation->op == WL_PLAN_OP_SEMIJOIN ||
        ctx->join_operation->op == WL_PLAN_OP_ANTIJOIN) &&
        wl_evaluation_control_active_attempt_id(funding) == attempt_id &&
        wl_evaluation_control_identity(funding) !=
        wl_evaluation_control_identity(ctx->control));
    if (batch_probe_refused_identity)
        CHECK(wl_evaluation_control_identity(funding) !=
            batch_probe_refused_identity);
    batch_probe_context = ctx;
    batch_probe_funding = funding;
}

static int
batch_probe_release(wl_columnar_relation_mutation_single_t *single,
    unsigned slot)
{
    if (!batch_probe_context ||
        single != &batch_probe_context->batch.raw.single)
        return 0;
    CHECK(batch_probe_funding && single->set.descriptors_acquired == 1);
    if (!slot) {
        CHECK(!single->set.owners_acquired);
        batch_probe_descriptors++;
        return 0;
    }
    CHECK(single->set.owners_acquired == 1);
    batch_probe_owners++;
    if (batch_probe_owners != 1 || !batch_probe_fault ||
        batch_probe_fault == 3) return 0;
    batch_probe_refused_identity =
        wl_evaluation_control_identity(batch_probe_funding);
    if (batch_probe_fault == 1) return EAGAIN;
    wl_evaluation_control_request_cancel(batch_probe_funding);
    return 0;
}

static void
batch_probe_grant_receipt(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    (void)session;
    wl_evaluation_control_report_t report;
    if (batch_probe_selected) {
        CHECK(action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE &&
            !wl_evaluation_control_report(funding, &report) &&
            report.limit == batch_probe_limit);
        if (batch_probe_limit < PROBE_BATCH_NATIVE_OWNER_EXACT) {
            CHECK(!batch_probe_funding &&
                protocol == WL_EVALUATION_CONTROL_WORK_LIMIT &&
                report.consumed == PROBE_BATCH_NATIVE_OWNER_EXACT - 192 &&
                batch_probe_selected->batch_drain.phase ==
                WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER &&
                batch_probe_selected->batch.raw.single.set.owners_acquired ==
                1);
            batch_probe_refused_identity =
                wl_evaluation_control_identity(funding);
            batch_probe_refusals++;
        } else CHECK(report.consumed == PROBE_BATCH_NATIVE_OWNER_EXACT);
        batch_probe_selected = NULL;
    }
    if (funding != batch_probe_funding) return;
    CHECK(action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE ||
        action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_NATIVE_CLEANUP);
    CHECK(!wl_evaluation_control_report(funding, &report) &&
        !wl_evaluation_control_active_attempt_id(funding) &&
        report.consumed >= 192);
    if (wl_evaluation_control_identity(funding) ==
        batch_probe_refused_identity) {
        const wl_columnar_relation_mutation_set_t *set =
            &batch_probe_context->batch.raw.single.set;
        CHECK(batch_probe_context->batch_initialized &&
            set->descriptors_acquired == 1);
        if (batch_probe_fault == 1)
            CHECK(!protocol && set->owners_acquired == 1 &&
                batch_probe_context->batch_drain.phase ==
                WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER);
        else
            CHECK(protocol == WL_EVALUATION_CONTROL_CANCELLED &&
                !set->owners_acquired &&
                batch_probe_context->batch_drain.phase ==
                WL_COLUMNAR_RELATION_PRIVATE_BATCH_DESCRIPTOR);
        batch_probe_refusals++;
    }
    batch_probe_context = NULL; batch_probe_funding = NULL;
}

static void
probe_only_source(const wl_session_source_finance_t *source, bool rebound)
{
    (void)rebound;
    CHECK(!source->ordinary_join);
}

static void
funded_probe_history(bool semi, unsigned fault)
{
    const char *source = ".decl left(k:int64)\n.decl ban(k:int64)\n"
        ".decl a(k:int64)\na(k):-left(k),!ban(k).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    if (semi) {
        wirelog_ir_node_t *probe =
            filtered_probe_anti(program->rules[0].ir_root);
        CHECK(probe);
        probe->type = WIRELOG_IR_SEMIJOIN;
        CHECK(!wl_ir_program_rebuild_relation_irs(program));
    }
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!session->source_c1_admission);
    const int64_t rows[] = {1, 2};
    CHECK(!wl_session_insert(session, "left", rows, 2, 1) &&
        !wl_session_insert(session, "ban", rows, 1, 1));
    recursive_prefilter_results_t result = {0};
    wl_session_set_delta_cb(session, recursive_prefilter_delta, &result);
    batch_probe_fault = fault;
    batch_probe_owners = batch_probe_descriptors = batch_probe_refusals = 0;
    batch_probe_refused_identity = 0;
    wl_columnar_filter_test_batch_end_funding = batch_probe_paid;
    wl_columnar_relation_test_single_release = batch_probe_release;
    wl_columnar_session_test_framed_grant_limit = batch_probe_grant_limit;
    wl_columnar_session_test_framed_grant_finished = batch_probe_grant_receipt;
    wl_columnar_session_test_request_cut = probe_only_source;
    CHECK(!finish(session));
    CHECK(batch_probe_owners == (fault == 1 ? 2 : 1) &&
        batch_probe_descriptors == 1 &&
        batch_probe_refusals == (fault ? 1 : 0) &&
        result.positive == (semi ? 2 : 4) && !result.negative);
    wl_columnar_session_test_framed_grant_finished = NULL;
    wl_columnar_session_test_request_cut = NULL;
    wl_columnar_session_test_framed_grant_limit = NULL;
    wl_columnar_relation_test_single_release = NULL;
    wl_columnar_filter_test_batch_end_funding = NULL;
    result = (recursive_prefilter_results_t){0};
    CHECK(!wl_session_remove(session, "ban", rows, 1, 1) && !finish(session));
    CHECK(result.positive == (semi ? 0 : 2) &&
        result.negative == (semi ? 2 : 0));
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
}

/* Select the real configured constructor route. Setting the batch field
 * after construction does not activate its Source owner. */
static char *
join_batch_env_select(void)
{
    const char *old_value = getenv("WIRELOG_JOIN_BATCH_BYTES");
    char *saved = NULL;
    if (old_value) {
        saved = malloc(strlen(old_value) + 1); CHECK(saved);
        memcpy(saved, old_value, strlen(old_value) + 1);
    }
#if defined(_WIN32)
    CHECK(!_putenv_s("WIRELOG_JOIN_BATCH_BYTES", "256"));
#else
    CHECK(!setenv("WIRELOG_JOIN_BATCH_BYTES", "256", 1));
#endif
    return saved;
}

static void
join_batch_env_restore(char *saved)
{
#if defined(_WIN32)
    CHECK(!_putenv_s("WIRELOG_JOIN_BATCH_BYTES", saved ? saved : ""));
#else
    CHECK(saved ? !setenv("WIRELOG_JOIN_BATCH_BYTES", saved, 1)
        : !unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
#endif
    free(saved);
}

/* Differential SEMIJOIN/ANTIJOIN matrix (#2372). The expected head contents
 * come from the reference evaluator in tests/gen_join_probe_matrix.py. Both
 * sessions must reproduce them after every evaluation, and a controlled run
 * whose plan contains an existence probe must reach a probe checkpoint. */
#define MATRIX_MAX_ROWS 64
#define MATRIX_MAX_EVENTS 256

typedef struct {
    int64_t rows[MATRIX_MAX_ROWS][3];
    unsigned count;
} matrix_set_t;

typedef struct {
    const char *head;
    unsigned width;
    matrix_set_t tuples;
    int64_t events[MATRIX_MAX_EVENTS][4];
    unsigned event_count;
} matrix_observer_t;

static unsigned matrix_probe_visits, matrix_cancel_at;
static bool matrix_cancel_fired, matrix_cancel_work;
enum { MATRIX_WORK_LIMIT = 1u << 30 };

static void
matrix_probe_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)phase; (void)progress;
    wl_col_session_t *session = COL_SESSION(active_session);
    wl_columnar_eval_serial_framed_attempt_t *frame = NULL;
    wl_columnar_filter_context_t *ctx = NULL;
    if (!session->cleanup_active ||
        wl_columnar_eval_stack_framed_context(session->cleanup_active, session,
        &frame) ||
        wl_columnar_eval_stack_filter_context_owned(frame->child.frame, &ctx,
        &frame->child) || !ctx->join_operation || ctx->control != control ||
        (ctx->join_operation->op != WL_PLAN_OP_SEMIJOIN &&
        ctx->join_operation->op != WL_PLAN_OP_ANTIJOIN)) return;
    if (++matrix_probe_visits == matrix_cancel_at) {
        matrix_cancel_at = 0; matrix_cancel_fired = true;
        if (matrix_cancel_work)
            CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
                WL_EVALUATION_CONTROL_WORK_LIMIT);
        else wl_evaluation_control_request_cancel(control);
    }
}

static bool
matrix_plan_has_probe(const wl_plan_t *plan)
{
    for (uint32_t s = 0; s < plan->stratum_count; s++)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            for (uint32_t i = 0; i < rel->op_count; i++) {
                const wl_plan_op_t *op = &rel->ops[i];
                if (op->op == WL_PLAN_OP_SEMIJOIN ||
                    op->op == WL_PLAN_OP_ANTIJOIN) return true;
                if (op->op != WL_PLAN_OP_K_FUSION) continue;
                const wl_plan_op_k_fusion_t *fusion = op->opaque_data;
                for (uint32_t k = 0; fusion && k < fusion->k; k++)
                    for (uint32_t j = 0; j < fusion->k_op_counts[k]; j++)
                        if (fusion->k_ops[k][j].op == WL_PLAN_OP_SEMIJOIN ||
                            fusion->k_ops[k][j].op == WL_PLAN_OP_ANTIJOIN)
                            return true;
            }
        }
    return false;
}

static int64_t
matrix_physical(const wl_plan_t *plan, const char *type, int64_t value)
{
    if (!strcmp(type, "string")) {
        char text[32];
        snprintf(text, sizeof(text), "s%lld", (long long)value);
        int64_t id = wl_intern_put(plan->intern, text);
        CHECK(id >= 0);
        return id;
    }
    if (!strcmp(type, "float")) {
        double real = (double)value;
        int64_t bits;
        memcpy(&bits, &real, sizeof(bits));
        return bits;
    }
    return value;
}

static int
matrix_row_compare(const void *a, const void *b)
{
    const int64_t *x = a, *y = b;
    for (unsigned i = 0; i < 3; i++)
        if (x[i] != y[i]) return x[i] < y[i] ? -1 : 1;
    return 0;
}

static void
matrix_set_add(matrix_set_t *set, const int64_t *row, unsigned width)
{
    CHECK(set->count < MATRIX_MAX_ROWS && width <= 3);
    int64_t *slot = set->rows[set->count++];
    slot[0] = slot[1] = slot[2] = 0;
    memcpy(slot, row, width * sizeof(*row));
}

static void
matrix_set_sort(matrix_set_t *set)
{
    qsort(set->rows, set->count, sizeof(set->rows[0]), matrix_row_compare);
    for (unsigned i = 1; i < set->count; i++)
        CHECK(matrix_row_compare(set->rows[i - 1], set->rows[i]) != 0);
}

static bool
matrix_set_contains(const matrix_set_t *set, const int64_t *row)
{
    return bsearch(row, set->rows, set->count, sizeof(set->rows[0]),
               matrix_row_compare) != NULL;
}

static bool
matrix_set_equal(const matrix_set_t *a, const matrix_set_t *b)
{
    if (a->count != b->count) return false;
    for (unsigned i = 0; i < a->count; i++)
        if (matrix_row_compare(a->rows[i], b->rows[i])) return false;
    return true;
}

/* Parse one '|'-separated step of "v,v;v,v" into physical rows. */
static const char *
matrix_parse_step(const char *text, const wl_plan_t *plan, const char *type,
    unsigned width, matrix_set_t *set)
{
    set->count = 0;
    while (*text && *text != '|') {
        int64_t row[3] = {0};
        for (unsigned c = 0; c < width; c++) {
            char *end = NULL;
            row[c] = matrix_physical(plan, type, strtoll(text, &end, 10));
            CHECK(end != text);
            text = end;
            if (*text == ',') text++;
        }
        matrix_set_add(set, row, width);
        if (*text == ';') text++;
    }
    matrix_set_sort(set);
    return *text == '|' ? text + 1 : text;
}

static void
matrix_delta(const char *name, const int64_t *row, uint32_t width,
    int32_t delta, void *context)
{
    matrix_observer_t *observer = context;
    if (strcmp(name, observer->head)) return;
    CHECK(width == observer->width && (delta == 1 || delta == -1) &&
        observer->event_count < MATRIX_MAX_EVENTS);
    int64_t *slot = observer->events[observer->event_count++];
    slot[0] = slot[1] = slot[2] = 0;
    memcpy(slot, row, width * sizeof(*row));
    slot[3] = delta;
}

static void
matrix_tuple(const char *name, const int64_t *row, uint32_t width,
    void *context)
{
    matrix_observer_t *observer = context;
    if (strcmp(name, observer->head)) return;
    CHECK(width == observer->width);
    matrix_set_add(&observer->tuples, row, width);
}

/* Each added row once with +1, each removed row once with -1. */
static bool
matrix_events_exact(const matrix_observer_t *observer,
    const matrix_set_t *prior, const matrix_set_t *now)
{
    unsigned expected = 0;
    for (unsigned i = 0; i < now->count; i++)
        expected += !matrix_set_contains(prior, now->rows[i]);
    for (unsigned i = 0; i < prior->count; i++)
        expected += !matrix_set_contains(now, prior->rows[i]);
    if (observer->event_count != expected) return false;
    for (unsigned i = 0; i < observer->event_count; i++) {
        const int64_t *event = observer->events[i];
        const matrix_set_t *member = event[3] > 0 ? now : prior;
        const matrix_set_t *other = event[3] > 0 ? prior : now;
        if (!matrix_set_contains(member, event) ||
            matrix_set_contains(other, event)) return false;
        for (unsigned j = 0; j < i; j++)
            if (!matrix_row_compare(observer->events[j], event) &&
                observer->events[j][3] == event[3]) return false;
    }
    return true;
}

static void
matrix_apply(wl_session_t *session, const wl_plan_t *plan, const char *type,
    const char *token, size_t length)
{
    char name[16];
    unsigned width = 0;
    const char *colon = memchr(token + 1, ':', length - 1);
    CHECK(colon && (size_t)(colon - token - 1) < sizeof(name));
    memcpy(name, token + 1, (size_t)(colon - token - 1));
    name[colon - token - 1] = '\0';
    const char *cursor = colon + 1;
    char *end = NULL;
    width = (unsigned)strtoul(cursor, &end, 10);
    CHECK(width && width <= 3 && *end == ':');
    cursor = end + 1;
    int64_t values[48];
    unsigned count = 0;
    while (cursor < token + length) {
        CHECK(count < 48);
        values[count++] = matrix_physical(plan, type,
                strtoll(cursor, &end, 10));
        CHECK(end != cursor);
        cursor = *end == ',' ? end + 1 : end;
    }
    CHECK(count && count % width == 0);
    CHECK(token[0] == '+'
        ? !wl_session_insert(session, name, values, count / width, width)
        : !wl_session_remove(session, name, values, count / width, width));
}

/* A controlled history stops once at the given probe checkpoint of the
 * first evaluation that reaches it, by cancellation or by exhausting the work
 * limit. The published head and the callbacks must be unaffected, and the
 * evaluation must succeed after the limit is configured again and reset. */
static int
matrix_evaluate(wl_session_t *session, const join_probe_matrix_case_t *c,
    wl_evaluation_control_t *control, bool snapshot,
    matrix_observer_t *observer, unsigned *cancel_after)
{
    if (!*cancel_after) {
        observer->event_count = 0; observer->tuples.count = 0;
        return snapshot ? wl_session_snapshot(session, matrix_tuple,
                   observer) : finish(session);
    }
    const col_rel_t *published = session_find_rel(COL_SESSION(session),
            c->head);
    col_relation_snapshot_t before = {0};
    if (published) before = wl_columnar_relation_snapshot(published);
    matrix_cancel_fired = false;
    matrix_cancel_at = matrix_probe_visits + *cancel_after;
    observer->event_count = 0; observer->tuples.count = 0;
    int rc = snapshot ? wl_session_snapshot(session, matrix_tuple, observer)
        : finish(session);
    matrix_cancel_at = 0;
    if (!matrix_cancel_fired) return rc;
    int stop = matrix_cancel_work ? WL_EVALUATION_CONTROL_WORK_LIMIT
        : WL_EVALUATION_CONTROL_CANCELLED;
    if (rc != stop)
        fprintf(stderr, "%s: stopped evaluation rc %d\n", c->id, rc);
    CHECK(rc == stop && !observer->event_count &&
        !observer->tuples.count &&
        published == session_find_rel(COL_SESSION(session), c->head) &&
        (!published || wl_columnar_relation_snapshot_equal(before,
        wl_columnar_relation_snapshot(published))));
    CHECK(!wl_evaluation_control_configure(control, MATRIX_WORK_LIMIT) &&
        !wl_evaluation_control_reset(control));
    *cancel_after = 0;
    observer->event_count = 0; observer->tuples.count = 0;
    return snapshot ? wl_session_snapshot(session, matrix_tuple, observer)
        : finish(session);
}

static void
matrix_history(const join_probe_matrix_case_t *c, const wl_plan_t *plan,
    wl_evaluation_control_t *control,
    wl_columnar_memory_governor_ref_t *governor, bool controlled,
    bool snapshot, bool batch, bool probe, unsigned cancel_after)
{
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = controlled ? control : NULL;
    options.memory_governor = governor;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    /* The batch leg must have taken the constructor's configured route. */
    CHECK(!batch || COL_SESSION(session)->join_batch_bytes == 256);
    uint64_t reserved_peak = 0;
    matrix_observer_t *observer = calloc(1, sizeof(*observer));
    CHECK(observer);
    observer->head = c->head; observer->width = c->width;
    wl_session_set_delta_cb(session, matrix_delta, observer);
    matrix_set_t prior = {0}, expected, actual;
    const char *steps = c->expected;
    if (controlled) {
        active_session = session; matrix_probe_visits = 0;
        wl_columnar_join_test_attempt_checkpoint = matrix_probe_checkpoint;
    }
    for (const char *op = c->ops; *op;) {
        size_t length = strcspn(op, " ");
        if (op[0] != '!') {
            matrix_apply(session, plan, c->type, op, length);
        } else {
            int rc = matrix_evaluate(session, c, control, snapshot, observer,
                    &cancel_after);
            if (rc)
                fprintf(stderr, "%s: %s %s rc %d\n", c->id,
                    controlled ? "controlled" : "plain",
                    snapshot ? "SNAPSHOT" : "STEP", rc);
            CHECK(!rc);
            CHECK(*steps);
            steps = matrix_parse_step(steps, plan, c->type, c->width,
                    &expected);
            actual.count = 0;
            const col_rel_t *head = session_find_rel(COL_SESSION(session),
                    c->head);
            for (uint32_t r = 0; head && r < head->nrows; r++) {
                int64_t row[3] = {0};
                CHECK(head->ncols == c->width);
                for (unsigned k = 0; k < c->width; k++)
                    row[k] = head->columns[k][r];
                matrix_set_add(&actual, row, c->width);
            }
            matrix_set_sort(&actual);
            bool same = matrix_set_equal(&actual, &expected);
            if (snapshot) {
                matrix_set_sort(&observer->tuples);
                same = same && matrix_set_equal(&observer->tuples, &expected);
            }
            /* STEP delivers the exact signed difference. SNAPSHOT returns
             * the tuples and may also deliver that same difference. */
            bool events = (snapshot && !observer->event_count) ||
                matrix_events_exact(observer, &prior, &expected);
            if (!same || !events)
                fprintf(stderr, "%s: %s %s contents %d events %d\n", c->id,
                    controlled ? "controlled" : "plain",
                    snapshot ? "SNAPSHOT" : "STEP", same, events);
            CHECK(same && events);
            uint64_t reserved = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor));
            if (reserved > reserved_peak) reserved_peak = reserved;
            prior = expected;
        }
        op += length;
        while (*op == ' ') op++;
    }
    CHECK(!*steps && reserved_peak);
    if (controlled) {
        if (probe && (!matrix_probe_visits || cancel_after))
            fprintf(stderr, "%s: probe visits %u, cancellation %s\n", c->id,
                matrix_probe_visits, cancel_after ? "not reached" : "done");
        CHECK(!probe || (matrix_probe_visits && !cancel_after));
        wl_columnar_join_test_attempt_checkpoint = NULL;
        active_session = NULL;
    }
    free(observer);
    CHECK(!wl_session_try_destroy(&session));
}

/* Output, memory and work denials of a controlled existence probe that
 * consumes a JOIN stay distinct (#2372). The JOIN yields six rows and the
 * probe fewer. Under the configured batch route the probe is a streamed
 * consumer, so the local output cap counts its committed rows; otherwise the
 * probe runs after the JOIN and the cap counts the JOIN's rows, as
 * docs/SEMANTICS.md states for a separately executed consumer.
 *
 * A cap the counted rows reach returns EOVERFLOW. A failed attempt
 * allocation and an exhausted work limit, both requested from the first
 * probe checkpoint, return ENOMEM and WORK_LIMIT. Each result is also the
 * control's report, publishes nothing and returns the governor to its
 * reservation before the attempt. After a reset with the cap one above the
 * counted rows, STEP succeeds and the head matches the plain session. */
enum { PROBE_DENIAL_JOIN_ROWS = 6 };
static bool probe_denial_allocation;

static void
probe_denial_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    unsigned visits = matrix_probe_visits;
    matrix_probe_checkpoint(control, phase, progress);
    if (probe_denial_allocation && matrix_probe_visits != visits) {
        probe_denial_allocation = false;
        wl_columnar_join_test_attempt_fail_allocation = 0;
    }
}

static struct {
    const wl_columnar_filter_context_t *context;
    wl_evaluation_control_t *original, *funding;
    wl_plan_op_type_t operation;
    unsigned owners, descriptors;
} streamed_probe_end;

static void
streamed_probe_funding(const wl_columnar_filter_context_t *ctx,
    wl_evaluation_control_t *funding, uint64_t id)
{
    if (streamed_probe_end.descriptors) return;
    if (!streamed_probe_end.context) {
        if (ctx->stage != WL_COLUMNAR_FILTER_STAGE_JOIN_BATCH
            || !ctx->batch_initialized || !ctx->join_operation
            || ctx->join_operation->op != streamed_probe_end.operation)
            return;
        wl_columnar_eval_serial_framed_attempt_t *host = NULL;
        CHECK(!wl_columnar_eval_stack_framed_context(ctx->frame, ctx->session,
            &host) && host->child.phase ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
            && host->child.pending_action ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH);
        CHECK(ctx->source_initialized && ctx->join_right_initialized
            && ctx->source.nrows && ctx->join_right.nrows);
        streamed_probe_end.context = ctx;
    }
    if (streamed_probe_end.context != ctx) return;
    CHECK(funding != streamed_probe_end.original
        && wl_evaluation_control_active_attempt_id(funding) == id);
    streamed_probe_end.funding = funding;
}

static int
streamed_probe_release(wl_columnar_relation_mutation_single_t *single,
    unsigned slot)
{
    const wl_columnar_filter_context_t *ctx = streamed_probe_end.context;
    if (!ctx || single != &ctx->batch.raw.single ||
        streamed_probe_end.descriptors) return 0;
    CHECK(ctx->batch_initialized && single->set.descriptors_acquired == 1);
    if (slot == 1) {
        CHECK(!streamed_probe_end.owners++ && single->set.owners_acquired == 1);
        wl_evaluation_control_request_cancel(streamed_probe_end.funding);
    } else {
        CHECK(!slot && !single->set.owners_acquired &&
            streamed_probe_end.owners == 1);
        ++streamed_probe_end.descriptors;
    }
    return 0;
}

static void
probe_denials(bool semi, bool batch)
{
    static const char source[] =
        ".decl l(x:int64,y:int64)\n.decl m(y:int64,z:int64)\n"
        ".decl r(a:int64)\n.decl o(x:int64,z:int64)\n"
        "o(x,z):-l(x,y),m(y,z),!r(z).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program && wirelog_optimize(program, &error));
    if (semi) {
        wirelog_ir_node_t *node =
            filtered_probe_anti(program->rules[0].ir_root);
        CHECK(node);
        node->type = WIRELOG_IR_SEMIJOIN;
        CHECK(!wl_ir_program_rebuild_relation_irs(program));
    }
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan) &&
        matrix_plan_has_probe(plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(MATRIX_WORK_LIMIT, &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    options.memory_governor = governor;
    wl_session_t *controlled = NULL, *raw = NULL;
    char *saved = batch ? join_batch_env_select() : NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &controlled));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    if (batch) join_batch_env_restore(saved);
    wl_col_session_t *col = COL_SESSION(controlled);
    CHECK(!batch || col->join_batch_bytes == 256);
    const int64_t left[] = {1, 1, 2, 2, 3, 3, 4, 4};
    const int64_t middle[] = {1, 10, 1, 11, 2, 20, 3, 30, 4, 40, 4, 41};
    const int64_t right[] = {11, 30};
    wl_session_t *sessions[] = {controlled, raw};
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(!wl_session_insert(sessions[i], "l", left, 4, 2));
        CHECK(!wl_session_insert(sessions[i], "m", middle, 6, 2));
        CHECK(!wl_session_insert(sessions[i], "r", right, 2, 1));
    }
    matrix_observer_t *expected = calloc(2, sizeof(*expected));
    CHECK(expected);
    matrix_observer_t *actual = expected + 1;
    expected->head = actual->head = "o";
    expected->width = actual->width = 2;
    CHECK(!finish(raw) && !wl_session_snapshot(raw, matrix_tuple, expected));
    unsigned rows = expected->tuples.count;
    CHECK(rows == (semi ? 2u : 4u) && rows + 1 < PROBE_DENIAL_JOIN_ROWS);
    unsigned counted = batch ? rows : PROBE_DENIAL_JOIN_ROWS;

    active_session = controlled;
    matrix_cancel_at = 0;
    matrix_cancel_work = true;
    wl_columnar_join_test_attempt_checkpoint = probe_denial_checkpoint;
    const wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(governor);
    uint64_t baseline = wl_columnar_memory_reserved(g);
    const col_rel_t *published = session_find_rel(col, "o");
    col_relation_snapshot_t before = {0};
    if (published) before = wl_columnar_relation_snapshot(published);
    static const int denied[] = {
        EOVERFLOW, ENOMEM, WL_EVALUATION_CONTROL_WORK_LIMIT
    };
    for (unsigned denial = 0; denial < 3; ++denial) {
        unsigned visits = matrix_probe_visits;
        col->join_output_limit = denial ? counted + 1 : counted;
        probe_denial_allocation = denial == 1;
        matrix_cancel_fired = false;
        if (denial == 2) matrix_cancel_at = visits + 1;
        int rc = finish(controlled);
        bool allocation_failed = !probe_denial_allocation &&
            wl_columnar_join_test_attempt_fail_allocation == 0;
        probe_denial_allocation = false;
        wl_columnar_join_test_attempt_fail_allocation = -1;
        matrix_cancel_at = 0;
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report));
        uint64_t reserved = wl_columnar_memory_reserved(g);
        if (rc != denied[denial] || report.result != denied[denial] ||
            reserved != baseline)
            fprintf(stderr, "%s/%s denial %u: rc %d report %d reserved %llu "
                "baseline %llu visits %u\n", semi ? "semi" : "anti",
                batch ? "batch" : "plain", denial, rc, report.result,
                (unsigned long long)reserved, (unsigned long long)baseline,
                matrix_probe_visits - visits);
        CHECK(rc == denied[denial] && report.result == denied[denial]);
        CHECK(reserved == baseline);
        CHECK(published == session_find_rel(col, "o") &&
            (!published || wl_columnar_relation_snapshot_equal(before,
            wl_columnar_relation_snapshot(published))));
        /* The streamed probe ran before the cap stopped it; a separately
         * executed probe never started because the JOIN reached the cap. */
        if (!denial) CHECK(batch ? matrix_probe_visits > visits
                : matrix_probe_visits == visits);
        if (denial == 1) CHECK(allocation_failed);
        if (denial == 2) CHECK(matrix_cancel_fired);
        CHECK(!wl_evaluation_control_configure(control, MATRIX_WORK_LIMIT) &&
            !wl_evaluation_control_reset(control));
    }
    unsigned visits = matrix_probe_visits;
    if (batch) {
        memset(&streamed_probe_end, 0, sizeof(streamed_probe_end));
        streamed_probe_end.original = control;
        streamed_probe_end.operation = semi ? WL_PLAN_OP_SEMIJOIN
            : WL_PLAN_OP_ANTIJOIN;
        wl_columnar_filter_test_batch_end_funding = streamed_probe_funding;
        wl_columnar_relation_test_single_release = streamed_probe_release;
    }
    CHECK(!finish(controlled) && matrix_probe_visits > visits);
    if (batch) {
        wl_columnar_filter_test_batch_end_funding = NULL;
        wl_columnar_relation_test_single_release = NULL;
        CHECK(streamed_probe_end.owners == 1 &&
            streamed_probe_end.descriptors == 1);
    }
    CHECK(!wl_session_snapshot(controlled, matrix_tuple, actual));
    matrix_set_sort(&expected->tuples);
    matrix_set_sort(&actual->tuples);
    CHECK(col->join_output_limit == counted + 1 &&
        matrix_set_equal(&expected->tuples, &actual->tuples));
    wl_columnar_join_test_attempt_checkpoint = NULL;
    matrix_cancel_work = false;
    active_session = NULL;
    free(expected);
    CHECK(!wl_session_try_destroy(&controlled));
    CHECK(!wl_session_try_destroy(&raw));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(g));
    wl_columnar_memory_governor_ref_release(governor);
}

static void
matrix_shard(unsigned shard, unsigned shards)
{
    unsigned count = sizeof(join_probe_matrix_cases) /
        sizeof(join_probe_matrix_cases[0]);
    unsigned ran = 0, witnessed = 0;
    for (unsigned i = shard; i < count; i += shards) {
        const join_probe_matrix_case_t *c = &join_probe_matrix_cases[i];
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(c->source, &error);
        wl_plan_t *plan = NULL;
        CHECK(program && wirelog_optimize(program, &error));
        if (c->ir_semi) {
            CHECK(program->rule_count == 1);
            wirelog_ir_node_t *node =
                filtered_probe_anti(program->rules[0].ir_root);
            CHECK(node);
            node->type = WIRELOG_IR_SEMIJOIN;
            CHECK(!wl_ir_program_rebuild_relation_irs(program));
        }
        CHECK(!wl_plan_from_program(program, &plan));
        bool probe = matrix_plan_has_probe(plan);
        /* Negations and the families named for SEMIJOIN must compile to an
         * existence probe; positive nonrecursive atoms may be JOINs. */
        CHECK(probe || (!strstr(c->id, "/anti") && strncmp(c->id, "xsemi/", 6)
            && strncmp(c->id, "natsemi/", 8)));
        witnessed += probe;
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(MATRIX_WORK_LIMIT, &control));
        /* One enforcing governor for the case. Once its sessions, including
         * stopped attempts, and the plan are gone, nothing stays reserved. */
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = UINT64_C(512) << 20,
                .usable_bytes = UINT64_C(512) << 20,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor);
        for (unsigned batch = 0; batch < (c->batch ? 2u : 1u); batch++) {
            char *saved = batch ? join_batch_env_select() : NULL;
            for (unsigned snapshot = 0; snapshot < 2; snapshot++)
                for (unsigned controlled = 0; controlled < 2; controlled++) {
                    matrix_cancel_work = ((i + batch + snapshot) & 1) != 0;
                    matrix_history(c, plan, control, governor, controlled != 0,
                        snapshot != 0, batch != 0, probe,
                        controlled && probe ? 1 + (i + snapshot) % 3 : 0);
                }
            if (batch) join_batch_env_restore(saved);
        }
        wl_evaluation_control_release(control);
        wl_plan_free(plan); wirelog_program_free(program);
        uint64_t remaining = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor));
        if (remaining)
            fprintf(stderr, "%s: %llu bytes still reserved\n", c->id,
                (unsigned long long)remaining);
        CHECK(!remaining);
        wl_columnar_memory_governor_ref_release(governor);
        ran++;
    }
    CHECK(ran && witnessed);
}

int
main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "reset-envelope")) {
        reset_enabled = true;
        char *saved = join_batch_env_select();
        {
            reset_fault = false;
            natural_generated_semi(true);
            CHECK(reset_bytes >= 128);
            reset_fault = true;
            for (reset_target = 0; reset_target != 7; ++reset_target)
                for (unsigned after = 0; after != 2; ++after) {
                    reset_after = after != 0;
                    natural_generated_semi(true);
                }
        }
        join_batch_env_restore(saved);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "natural-semi")) {
        natural_generated_semi(false); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "natural-semi-batch")) {
        natural_generated_semi(true); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "inline-left")) {
        for (unsigned semi = 0; semi < 2; semi++)
            for (unsigned both = 0; both < 2; both++)
                for (unsigned presence = 0; presence < 3; presence++)
                    inline_left_probe(semi != 0, both != 0, presence);
        inline_left_probe(true, true, 3);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "probe-denials")) {
        for (unsigned batch = 0; batch < 2; ++batch) {
            probe_denials(false, batch != 0);
            probe_denials(true, batch != 0);
        }
        puts("existence-probe output, memory and work denials passed");
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "funded-probe")) {
        for (unsigned semi = 0; semi < 2; semi++)
            for (unsigned fault = 0; fault < 4;
                fault++) funded_probe_history(semi != 0, fault);
        return 0;
    }
    if (argc == 2 && !strncmp(argv[1], "matrix", 6) && argv[1][6]) {
        char *end = NULL;
        unsigned long shard = strtoul(argv[1] + 6, &end, 10);
        CHECK(!*end && shard < 16);
        matrix_shard((unsigned)shard, 16); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "natural-semi-c1")) {
        char *saved = join_batch_env_select();
        probe_c1_selected = true;
        natural_generated_semi(true);
        join_batch_env_restore(saved);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "inline-anti-c1")) {
        char *saved = join_batch_env_select();
        probe_c1_selected = true;
        for (unsigned fault = 0; fault < 3; fault++)
            generated_inline_pipeline(fault);
        join_batch_env_restore(saved);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "inline-anti-pipeline")) {
        for (unsigned fault = 0; fault < 3;
            fault++) generated_inline_pipeline(fault);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "recursive-prefilter")) {
        for (unsigned snapshot = 0; snapshot < 2; snapshot++) {
            recursive_prefilter_history(false, snapshot != 0, false);
            recursive_prefilter_history(true, snapshot != 0, false);
            recursive_prefilter_history(false, snapshot != 0, true);
            recursive_prefilter_history(true, snapshot != 0, true);
        }
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "recursive-anti")) {
        for (unsigned prior = 0; prior < 2; prior++)
            for (unsigned snapshot = 0; snapshot < 2; snapshot++)
                for (unsigned computed = 0; computed < 2; computed++)
                    recursive_anti_history(prior != 0, snapshot != 0,
                        computed != 0);
        for (unsigned snapshot = 0; snapshot < 2; snapshot++)
            for (unsigned computed = 0; computed < 2; computed++)
                recursive_anti_fused(snapshot != 0, computed != 0);
        recursive_anti_many_strata();
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "filtered-numeric")) {
        filtered_generated_probes(0, false); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "filtered-scalar")) {
        filtered_generated_probes(1, false); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "filtered-inline-right")) {
        filtered_generated_probes(2, false);
        filtered_generated_probes(3, false); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "filtered-sparse")) {
        filtered_generated_probes(1, true); return 0;
    }
    static const probe_case_t cases[] = {
        {"keys", PROBE_KEYS, 0},
        {"keys-wide0", PROBE_WIDE, 0}, {"keys-wide1", PROBE_WIDE, 1},
        {"keys-wide2", PROBE_WIDE, 2}, {"bindings", PROBE_BINDINGS, 0},
        {"domains0", PROBE_DOMAINS, 0}, {"domains1", PROBE_DOMAINS, 1},
        {"domains2", PROBE_DOMAINS, 2}, {"domains3", PROBE_DOMAINS, 3},
        {"domains4", PROBE_DOMAINS, 4}, {"domains5", PROBE_DOMAINS, 5},
        {"schema0", PROBE_SCHEMA, 0}, {"schema1", PROBE_SCHEMA, 1},
        {"events0", PROBE_EVENTS, 0}, {"events1", PROBE_EVENTS, 1},
        {"events2", PROBE_EVENTS, 2}, {"events3", PROBE_EVENTS, 3},
        {"events4", PROBE_EVENTS, 4},
        {"allocations0", PROBE_ALLOCATIONS, 0},
        {"allocations1", PROBE_ALLOCATIONS, 1},
        {"allocations2", PROBE_ALLOCATIONS, 2},
        {"schema-final-denial", PROBE_FINAL_DENIAL, 0},
        {"first-semi", PROBE_FIRST, 0}, {"first-anti", PROBE_FIRST, 1},
        {"funding", PROBE_FUNDING, 0}
    };
    if (argc > 2) return 2;
    for (unsigned i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        if (argc == 1) run_case(&cases[i]);
        else if (!strcmp(argv[1], cases[i].name)) {
            run_case(&cases[i]); return 0;
        }
    }
    return argc == 1 ? 0 : 2;
}
