#ifndef TEST_JOIN_BATCH_FUNDING_H
#define TEST_JOIN_BATCH_FUNDING_H

/* Batch COMMIT parks CHILD during initializer and receipt maintenance.
 * Only the copied observation is available while that owner holds the frame. */
static bool
test_batch_maintenance(const wl_col_session_t *session)
{
    wl_columnar_eval_stack_test_auto_observation_t view;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &view));
    if (!view.launch) return false;
    CHECK(view.launch_id && view.operation && !view.finish &&
        view.parent_phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING &&
        view.numeric_phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING);
    return true;
}

#endif
