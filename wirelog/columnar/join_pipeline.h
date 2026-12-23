/* Internal JOIN pipeline: a JOIN followed by its longest consumable prefix
 * of row-local FILTERs and SEMIJOIN/ANTIJOIN probe stages, optionally ended
 * by one row-local MAP (Issues #1475, #1370). */
#ifndef WL_COLUMNAR_JOIN_PIPELINE_H
#define WL_COLUMNAR_JOIN_PIPELINE_H

#include "columnar/internal.h"
#include "columnar/join_batch.h"

/* First same-frame controlled producer-to-relation destination. Only the
 * authenticated materializing fallback owner may enter these private APIs. */
/* Size observation only: never a mutable host loan or setup permission. */
size_t wl_columnar_join_pipeline_numeric_host_size(void);
int wl_columnar_join_pipeline_numeric_setup_step(
    wl_columnar_eval_plan_numeric_attempt_t *, wl_evaluation_control_t *,
    uint64_t);
int wl_columnar_join_pipeline_numeric_step(
    wl_columnar_eval_plan_numeric_attempt_t *, wl_evaluation_control_t *,
    uint64_t);
/* Actual initialized parent activation: module256 then the existing child fee.
 * No validated state or host loan is accepted or returned. */
int wl_columnar_join_pipeline_numeric_step_funded(
    wl_columnar_eval_plan_numeric_attempt_t *, wl_evaluation_control_t *,
    uint64_t);
enum {
    WL_COLUMNAR_JOIN_PIPELINE_ACK_PROOF_WORK = 242,
    WL_COLUMNAR_JOIN_PIPELINE_ACK_PRECOMMIT_WORK = 227,
    WL_COLUMNAR_JOIN_PIPELINE_ACK_COMMIT_WORK = 115
};
/* Only the sealed receipt's no-fail commit may transfer this ownership. */
void wl_columnar_join_pipeline_commit_prepared_nofail(
    const wl_columnar_eval_stack_unary_prepared_t *);
bool wl_columnar_eval_stack_batch_output_matches(
    const wl_columnar_eval_stack_cleanup_frame_t *, col_rel_t *const *,
    const col_rel_t *);
#ifdef WL_SESSION_TEST_HOOKS
void wl_columnar_join_pipeline_test_swap_batch_output(
    const wl_columnar_eval_plan_numeric_attempt_t *, col_rel_t **,
    col_rel_t ***);
#endif
/* Admit the exact pending batch COMMIT before registering its receipt. */
bool wl_columnar_join_pipeline_commit_ready(
    const wl_columnar_eval_plan_numeric_attempt_t *);
int wl_columnar_join_pipeline_commit_admit(
    const wl_columnar_eval_plan_numeric_attempt_t *,
    const wl_columnar_eval_stack_cleanup_frame_t *, wl_evaluation_control_t *,
    uint64_t);
int wl_columnar_join_pipeline_numeric_delta_owned(const void *,
    const wl_columnar_eval_stack_cleanup_frame_t *, bool *);
enum {
    WL_COLUMNAR_JOIN_STREAM_ENTER = 1,
    WL_COLUMNAR_JOIN_STREAM_START,
    WL_COLUMNAR_JOIN_STREAM_STEP,
    WL_COLUMNAR_JOIN_STREAM_ACK,
    WL_COLUMNAR_JOIN_STREAM_RESTORE
};
bool wl_columnar_join_pipeline_stream_authorized(const void *,
    const wl_columnar_eval_stack_cleanup_frame_t *, const void *, unsigned,
    const wl_plan_op_t *, const col_rel_t *, uint64_t, bool);
/* INLINE parked original must be the exact prepared left source, still
 * protected by its original dual reader. No new reader or map permission. */
int wl_columnar_join_pipeline_stream_original_admit(const void *,
    const wl_columnar_eval_stack_cleanup_frame_t *, const void *,
    const col_rel_t *);
/* Raw pipeline's exact-name / strtol(col<N>) / column-zero fallback,
 * with original-attempt polling on each name byte and suffix digit. */
int wl_columnar_join_pipeline_key_attempt(
    const wl_columnar_relation_scalar_source_t *, const char *, uint32_t *,
    wl_evaluation_control_t *, uint64_t);
/* Stream probe must read the exact prequalified FULL source, never an old
 * public image or a delta. The stage reader remains live through ACK. */
int wl_columnar_join_pipeline_probe_source_owned(const void *,
    const wl_columnar_eval_stack_cleanup_frame_t *, const wl_plan_op_t *,
    const col_rel_t *, const col_rel_t *);
int wl_columnar_join_probe_stream_start(
    const wl_columnar_eval_plan_numeric_attempt_t *, const wl_plan_op_t *,
    wl_columnar_filter_status_t *, wl_evaluation_control_t *, uint64_t, int *);
#ifdef WL_SESSION_TEST_HOOKS
void wl_columnar_join_pipeline_test_probe_start(
    const wl_columnar_eval_plan_numeric_attempt_t *);
#endif
/* Legacy child quote: consumer384 includes dispatch. Stream probe START
 * additionally charges 256 after dispatch and 128 after the stack proof.
 * The funded initialized parent separately pays384+module256 before this
 * child quote. Root and facade each retain384. Other ready children admit1
 * plus their actual independently funded cleanup actions.
 * Bootstrap/unready setup uses numeric_setup_step after separate parent384,
 * followed by independently paid setup actions; this quote is bypassed. */
int wl_columnar_join_pipeline_numeric_funding_work(
    const wl_columnar_eval_plan_numeric_attempt_t *, uint64_t *);
bool wl_columnar_join_pipeline_sink_authorized(const void *,
    const wl_columnar_join_batch_prepare_t *, const col_rel_t *, uint32_t,
    uint64_t, const wl_columnar_relation_append_batch_t *,
    const wl_columnar_relation_scalar_source_t *, uint32_t *);
#ifdef WL_SESSION_TEST_HOOKS
enum {
    WL_COLUMNAR_JOIN_PIPELINE_TEST_PREPARED = 1,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCE,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_COMMIT,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_COMMIT,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCER_DONE,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_BOOTSTRAP,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_KEYS,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_EXCHANGED,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_RESTORED,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK_SCHEMA,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_SCHEMA_END,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_SCHEMA_RETIRE,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_PROBE_KEYS,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_PROBE_FULL,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_SCHEMA_FINAL,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_STAGE_INIT,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_STRICT_SUCCESSOR,
    WL_COLUMNAR_JOIN_PIPELINE_TEST_STRICT_CACHE
};
extern void (*wl_columnar_join_pipeline_test_before_exchange)(const void *,
    wl_columnar_eval_stack_cleanup_frame_t *, const void *, const col_rel_t *,
    uint64_t, bool);
extern void (*wl_columnar_join_pipeline_test_after_restore)(const void *,
    wl_columnar_eval_stack_cleanup_frame_t *, const void *);
extern void (*wl_columnar_join_pipeline_test_dispatch_observe)(
    wl_evaluation_control_t *, uint64_t);
void wl_columnar_join_pipeline_test_before_prepared_commit(
    const wl_columnar_eval_stack_unary_prepared_t *);
extern void (*wl_columnar_join_pipeline_test_numeric_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint64_t, uint32_t, uint64_t);
extern void (*wl_columnar_join_pipeline_test_first_error)(
    wl_evaluation_control_t *, int);
int wl_columnar_join_pipeline_test_stream_view(const void *,
    const col_rel_t **, uint64_t *, bool *, const wl_plan_op_t **);
extern void (*wl_columnar_join_pipeline_test_capacity_checkpoint)(
    wl_evaluation_control_t *, const col_rel_t *, uint32_t,
    const wl_columnar_relation_capacity_retirement_t *);
void wl_columnar_join_pipeline_test_end_view(
    const wl_columnar_eval_plan_numeric_attempt_t *,
    const wl_columnar_relation_scalar_source_t **,
    const wl_columnar_relation_private_batch_drain_t **);
int wl_columnar_join_pipeline_test_retirement_view(const void *, bool *,
    unsigned *, void *, size_t);
int wl_columnar_join_pipeline_test_retirement_clear(void *,
    wl_evaluation_control_t *, uint64_t, bool *);
#endif

typedef enum {
    WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE = 0,
    WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_OFF,
    WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SESSION,
    WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_JOIN,
    WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
    WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
    WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
} wl_columnar_join_pipeline_eligibility_t;

/* Conservative preflight for the continuation consumer.  Projection MAPs
 * and numeric expression MAPs (Issue #1777) are row-local without
 * consulting intern or extension/session state; string, digest, UUID,
 * aggregate and extension expressions remain excluded until their ownership
 * and retry contracts are defined.  A SEMIJOIN or ANTIJOIN stage passes
 * this static check when it is keyed, unfiltered, not materialized and
 * reads a relation whose name does not start with '$'; the run-time checks
 * follow in wl_columnar_join_pipeline_try_eval.  Returns ELIGIBLE and
 * *@tail_end (the last consumed operator) when at least one operator after
 * the JOIN is consumable; a MAP ends the prefix.  Otherwise it returns why
 * the first operator after the JOIN is not consumed and sets *@tail_end to
 * UINT32_MAX. */
wl_columnar_join_pipeline_eligibility_t
wl_columnar_join_pipeline_preflight(const wl_plan_relation_t *plan,
    uint32_t join_index, const wl_col_session_t *sess, uint32_t *tail_end);

const char *
wl_columnar_join_pipeline_eligibility_name(
    wl_columnar_join_pipeline_eligibility_t reason);

/* Why wl_columnar_join_pipeline_try_eval returned 0. */
typedef enum {
    /* An errno or 1 was returned. */
    WL_COLUMNAR_JOIN_PIPELINE_DECLINE_NONE = 0,
    /* The session, the JOIN or the shape of its tail is not consumable;
     * what consumes the JOIN's output decides what that costs. */
    WL_COLUMNAR_JOIN_PIPELINE_DECLINE_NOT_ELIGIBLE,
    /* A missing right relation, a forced-empty right operand or a key
     * outside a zero-column input: the ordinary JOIN's result stands. */
    WL_COLUMNAR_JOIN_PIPELINE_DECLINE_ORDINARY,
    /* The JOIN reads a $d$ or $r$ right operand. */
    WL_COLUMNAR_JOIN_PIPELINE_DECLINE_DELTA_RIGHT,
} wl_columnar_join_pipeline_decline_t;

/* What consumes the stack entry a JOIN (or its consumed tail) publishes. */
typedef enum {
    /* The entry reaches the end of the plan through CONCAT, CONSOLIDATE or
     * an EXCHANGE that partitions across more than one worker. */
    WL_COLUMNAR_JOIN_SUCCESSOR_RELATION_SINK = 0,
    /* Another operator reads it, or an operator the classifier does not
     * model is reached. */
    WL_COLUMNAR_JOIN_SUCCESSOR_MATERIALIZING,
} wl_columnar_join_successor_t;

/* Follow the entry published just before @first_unconsumed through the
 * rest of @plan.  Pure: reads only the plan, including the worker count of
 * an EXCHANGE, which is a no-op for one worker and consumes the entry for
 * more than one. */
wl_columnar_join_successor_t
wl_columnar_join_pipeline_successor(const wl_plan_relation_t *plan,
    uint32_t first_unconsumed);

/* Consume an eligible JOIN and the tail wl_columnar_join_pipeline_preflight
 * accepts, directly from a bounded join continuation.  Returns 0 when the
 * shape is not eligible, 1 when the pipeline was evaluated and pushed, or an
 * errno value when an eligible pipeline could not be completed.  The caller
 * may then restore the original stack entry and use the ordinary join path.
 * The JOIN is consumed only when its right-operand selection resolves to the
 * persistent relation and its key columns resolve in range on both sides;
 * otherwise 0 is returned with the stack unchanged.  Incompatible key types
 * return EINVAL before the left input is popped.  When 0 is returned and
 * @decline is non-NULL, *@decline says why; it is NONE whenever an errno or
 * 1 is returned. */
int
wl_columnar_join_pipeline_try_eval(const wl_plan_relation_t *plan,
    uint32_t join_index, eval_stack_t *stack, wl_col_session_t *sess,
    uint32_t *next_index, wl_columnar_join_pipeline_decline_t *decline);

#endif /* WL_COLUMNAR_JOIN_PIPELINE_H */
