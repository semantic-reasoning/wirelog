/* Session-level observer-resource snapshots shared by the observer tests. */
#ifndef WL_TEST_OBSERVER_RESOURCE_BASELINE_H
#define WL_TEST_OBSERVER_RESOURCE_BASELINE_H

#include "../wirelog/columnar/internal.h" /* also supplies the atomics */
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

/* Session-level observer resources, read directly from the session rather
 * than through its controlled step, which is gone once the step completes.
 * Zero-initialized so whole snapshots compare with memcmp. */
typedef struct {
    uint64_t view[16];
    uint64_t reserved_bytes, metadata_state;
    unsigned retirement;
    bool observer, build, prepare, retirement_governor, retirement_gc;
} observer_resource_baseline_t;

/* Returns the resource view's result: 0 when the snapshot is complete. */
static inline int
observer_resource_baseline(const wl_col_session_t *cs,
    observer_resource_baseline_t *out)
{
    memset(out, 0, sizeof(*out));
    int rc = wl_columnar_eval_delta_test_observer_resource_view(cs, out->view);
    out->reserved_bytes = cs->delta_observer_reserved_bytes;
    out->metadata_state = atomic_load_explicit(
        &cs->delta_observer_retirement_metadata.state, memory_order_acquire);
    out->retirement = (unsigned)cs->delta_observer_retirement;
    out->observer = cs->delta_observer != NULL;
    out->build = cs->delta_observer_build != NULL;
    out->prepare = cs->delta_observer_prepare != NULL;
    out->retirement_governor = cs->delta_observer_retirement_governor != NULL;
    out->retirement_gc = cs->delta_observer_retirement_gc;
    return rc;
}

#endif /* WL_TEST_OBSERVER_RESOURCE_BASELINE_H */
