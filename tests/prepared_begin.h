/* A constructor gets its own live observer, separate from Original and INIT. */
#ifndef WL_TEST_PREPARED_BEGIN_H
#define WL_TEST_PREPARED_BEGIN_H

static int
test_unary_begin(wl_columnar_eval_stack_unary_prepared_t *target,
    wl_columnar_eval_stack_cleanup_frame_t *frame,
    const wl_columnar_eval_plan_numeric_attempt_t *owner, bool *selected)
{
    int token = 0;
    wl_evaluation_control_t *grant = NULL;
    CHECK(!wl_evaluation_control_create(1, &grant) &&
        !wl_evaluation_control_attach(grant, &token) &&
        !wl_evaluation_control_begin(grant, &token));
    uint64_t id = wl_evaluation_control_active_attempt_id(grant);
    int rc = wl_columnar_eval_stack_unary_prepared_begin(target, frame, owner,
            grant, id, selected);
    (void)wl_evaluation_control_finish(grant, &token, 0, 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant, &report) &&
        report.attempt_id == id && report.consumed == 0);
    CHECK(!wl_evaluation_control_detach(grant, &token));
    wl_evaluation_control_release(grant);
    return rc;
}

#endif
