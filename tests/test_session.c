/*
 * test_session.c - Persistent session delta tests via wl_session_* API
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * Tests the persistent columnar session: create, insert, step, delta callback.
 * Uses the wl_session_* wrapper API (not raw FFI), exercising the full
 * backend vtable dispatch.
 */

#ifndef _WIN32
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#endif

#include "../wirelog/backend.h"
#include "../wirelog/columnar/eval_tdd_channel.h"
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/passes/fusion.h"
#include "../wirelog/passes/jpp.h"
#include "../wirelog/passes/sip.h"
#include "../wirelog/session.h"
#include "../wirelog/thread.h"
#include "../wirelog/columnar/memory_governor.h"
#include "../wirelog/arena/compound_arena.h"
#include "../wirelog/intern.h"
#include "../wirelog/wirelog-parser.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog-internal.h"
#include "plan_fixture.h"

#include <stdio.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#ifdef _MSC_VER
#include <intrin.h>
#endif

#if defined(WL_HAVE_C11_THREADS) || !defined(_WIN32)
#include <time.h>
#endif

#ifdef WL_TEST_ALLOC_WRAP
void *__real_malloc(size_t size);
void *__real_calloc(size_t count, size_t size);
void *__real_realloc(void *ptr, size_t size);
static bool fail_next_alloc;
static size_t fail_malloc_size;
static unsigned fail_malloc_matches_to_skip;
static unsigned fail_malloc_match_count;
static size_t fail_calloc_size;
static size_t fail_realloc_size;
static wl_columnar_source_access_reader_t *release_on_calloc_failure;
static int calloc_reader_release_rc;

void *
__wrap_malloc(size_t size)
{
    if (fail_malloc_size != 0 && size == fail_malloc_size) {
        fail_malloc_match_count++;
        if (fail_malloc_matches_to_skip != 0) {
            fail_malloc_matches_to_skip--;
        } else {
            fail_malloc_size = 0;
            return NULL;
        }
    }
    if (fail_next_alloc) {
        fail_next_alloc = false;
        return NULL;
    }
    return __real_malloc(size);
}

void *
__wrap_calloc(size_t count, size_t size)
{
    if (fail_calloc_size != 0 && size != 0
        && count <= SIZE_MAX / size
        && count * size == fail_calloc_size) {
        fail_calloc_size = 0;
        if (release_on_calloc_failure) {
            calloc_reader_release_rc = col_rel_source_reader_release(
                release_on_calloc_failure);
            release_on_calloc_failure = NULL;
        }
        return NULL;
    }
    if (fail_next_alloc) {
        fail_next_alloc = false;
        return NULL;
    }
    return __real_calloc(count, size);
}

void *
__wrap_realloc(void *ptr, size_t size)
{
    if (fail_realloc_size != 0 && size == fail_realloc_size) {
        fail_realloc_size = 0;
        return NULL;
    }
    if (fail_next_alloc) {
        fail_next_alloc = false;
        return NULL;
    }
    return __real_realloc(ptr, size);
}
#endif

#ifdef _WIN32
#include <windows.h>
#endif

/* ======================================================================== */
/* Portability Macros                                                       */
/* ======================================================================== */

/* MSVC does not support __attribute__((unused)); use a portable macro */
#ifdef _MSC_VER
#define UNUSED
#else
#define UNUSED __attribute__((unused))
#endif

/* ======================================================================== */
/* Test Helpers                                                             */
/* ======================================================================== */

static int tests_run = 0;
static int tests_passed = 0;
static int tests_failed = 0;

#define TEST(name)                            \
        do {                                      \
            tests_run++;                          \
            printf("  [%d] %s", tests_run, name); \
        } while (0)

#define PASS()                 \
        do {                       \
            tests_passed++;        \
            printf(" ... PASS\n"); \
        } while (0)

#define FAIL(msg)                         \
        do {                                  \
            tests_failed++;                   \
            printf(" ... FAIL: %s\n", (msg)); \
        } while (0)

static wl_plan_t *build_plan(const char *src);

#ifdef WL_SESSION_TEST_HOOKS
typedef struct {
    wl_mutex_t mutex;
    wl_cond_t changed;
    wl_mutex_t task_mutex;
    wl_cond_t task_changed;
    wl_session_t *session;
    col_rel_t *owner;
    col_rel_t *alias;
    bool admission_closed;
    bool release_admission;
    bool before_drain;
    bool task_started;
    bool release_task;
    bool task_finished;
    bool callback_entered;
    bool release_callback;
    bool snapshot_finished;
    int snapshot_rc;
    bool after_worker_lease_release;
    bool destroy_finished;
    uint64_t borrow_count_after_release;
} session_destroy_probe_t;

static session_destroy_probe_t *session_destroy_probe;

static void
probe_admission_closed(wl_session_t *session)
{
    session_destroy_probe_t *probe = session_destroy_probe;
    wl_mutex_lock(&probe->mutex);
    probe->session = session;
    probe->admission_closed = true;
    wl_cond_broadcast(&probe->changed);
    while (!probe->release_admission)
        wl_cond_wait(&probe->changed, &probe->mutex);
    wl_mutex_unlock(&probe->mutex);
}

static void
probe_before_drain(wl_session_t *session)
{
    session_destroy_probe_t *probe = session_destroy_probe;
    (void)session;
    wl_mutex_lock(&probe->mutex);
    probe->before_drain = true;
    wl_cond_broadcast(&probe->changed);
    wl_mutex_unlock(&probe->mutex);
}

static void
probe_after_worker_lease_release(wl_session_t *session)
{
    session_destroy_probe_t *probe = session_destroy_probe;
    (void)session;
    wl_mutex_lock(&probe->mutex);
    probe->borrow_count_after_release = probe->owner
        ? col_rel_storage_alias_borrow_count(probe->owner) : UINT64_MAX;
    probe->after_worker_lease_release = true;
    wl_cond_broadcast(&probe->changed);
    wl_mutex_unlock(&probe->mutex);
}

static void
probe_work_item(void *opaque)
{
    session_destroy_probe_t *probe = (session_destroy_probe_t *)opaque;
    wl_mutex_lock(&probe->task_mutex);
    probe->task_started = true;
    wl_cond_broadcast(&probe->task_changed);
    while (!probe->release_task)
        wl_cond_wait(&probe->task_changed, &probe->task_mutex);
    /* The worker alias remains valid until the workqueue has drained. */
    if (probe->alias && probe->alias->name)
        probe->task_finished = strcmp(probe->alias->name, "edge_alias") == 0;
    wl_cond_broadcast(&probe->task_changed);
    wl_mutex_unlock(&probe->task_mutex);
}

static void
probe_snapshot_callback(const char *relation, const int64_t *row,
    uint32_t ncols, void *opaque)
{
    session_destroy_probe_t *probe = (session_destroy_probe_t *)opaque;
    (void)relation;
    (void)row;
    (void)ncols;
    wl_mutex_lock(&probe->mutex);
    probe->callback_entered = true;
    wl_cond_broadcast(&probe->changed);
    while (!probe->release_callback)
        wl_cond_wait(&probe->changed, &probe->mutex);
    wl_mutex_unlock(&probe->mutex);
}

static void
probe_snapshot_noop(const char *relation, const int64_t *row,
    uint32_t ncols, void *opaque)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (void)opaque;
}

static void *
probe_snapshot_thread(void *opaque)
{
    session_destroy_probe_t *probe = (session_destroy_probe_t *)opaque;
    int rc = wl_session_snapshot(probe->session, probe_snapshot_callback,
            probe);
    wl_mutex_lock(&probe->mutex);
    probe->snapshot_rc = rc;
    probe->snapshot_finished = true;
    wl_cond_broadcast(&probe->changed);
    wl_mutex_unlock(&probe->mutex);
    return NULL;
}

static void *
probe_destroy_thread(void *opaque)
{
    session_destroy_probe_t *probe = (session_destroy_probe_t *)opaque;
    wl_session_destroy(probe->session);
    wl_mutex_lock(&probe->mutex);
    probe->destroy_finished = true;
    wl_cond_broadcast(&probe->changed);
    wl_mutex_unlock(&probe->mutex);
    return NULL;
}

static int
probe_cond_wait_for(wl_cond_t *cond, wl_mutex_t *mutex, unsigned timeout_ms)
{
#if defined(WL_HAVE_C11_THREADS)
    struct timespec now;
    struct timespec deadline;
    if (timespec_get(&now, TIME_UTC) != TIME_UTC)
        return ETIMEDOUT;
    deadline = now;
    deadline.tv_sec += timeout_ms / 1000u;
    deadline.tv_nsec += (long)(timeout_ms % 1000u) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }
    return cnd_timedwait(&cond->c, &mutex->m, &deadline) == thrd_success
        ? 0 : ETIMEDOUT;
#elif defined(_WIN32) || defined(_WIN64)
    return SleepConditionVariableCS(&cond->cv, &mutex->cs, timeout_ms)
        ? 0 : ETIMEDOUT;
#else
    struct timespec now;
    struct timespec deadline;
    if (clock_gettime(CLOCK_REALTIME, &now) != 0)
        return ETIMEDOUT;
    deadline = now;
    deadline.tv_sec += timeout_ms / 1000u;
    deadline.tv_nsec += (long)(timeout_ms % 1000u) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }
    return pthread_cond_timedwait(&cond->c, &mutex->m, &deadline) == 0
        ? 0 : ETIMEDOUT;
#endif
}

static bool
probe_wait(bool *condition, session_destroy_probe_t *probe,
    wl_cond_t *cond, wl_mutex_t *mutex)
{
    while (!*condition) {
        if (probe_cond_wait_for(cond, mutex, 5000) != 0)
            return false;
    }
    return true;
}

static void
test_session_destroy_orders_worker_retirement(void)
{
    session_destroy_probe_t probe = { 0 };
    wirelog_program_t *program = NULL;
    wl_plan_t *plan = NULL;
    wl_session_t *session = NULL;
    wl_col_session_t *coord;
    wl_thread_t destroy_thread;
    wl_thread_t snapshot_thread;
    col_rel_t *owner;
    col_rel_t *parts[1] = { NULL };
    int64_t edge[] = { 1 };
    int rc;
    bool destroy_started = false;
    bool snapshot_started = false;
    bool work_submitted = false;

    TEST("session destroy closes admission before draining worker aliases");
    if (wl_mutex_init(&probe.mutex) != 0) {
        FAIL("probe synchronization setup failed");
        return;
    }
    if (wl_cond_init(&probe.changed) != 0) {
        wl_mutex_destroy(&probe.mutex);
        FAIL("probe synchronization setup failed");
        return;
    }
    if (wl_mutex_init(&probe.task_mutex) != 0) {
        wl_cond_destroy(&probe.changed);
        wl_mutex_destroy(&probe.mutex);
        FAIL("probe synchronization setup failed");
        return;
    }
    if (wl_cond_init(&probe.task_changed) != 0) {
        wl_mutex_destroy(&probe.task_mutex);
        wl_cond_destroy(&probe.changed);
        wl_mutex_destroy(&probe.mutex);
        FAIL("probe synchronization setup failed");
        return;
    }
    plan = build_plan(".decl edge(x: int32)\n"
            ".decl out(x: int32)\n"
            "out(x) :- edge(x).\n");
    rc = plan ? wl_session_create(wl_backend_columnar(), plan, 2, &session)
              : ENOMEM;
    coord = session ? COL_SESSION(session) : NULL;
    owner = coord ? session_find_rel(coord, "edge") : NULL;
    if (rc == 0)
        rc = wl_session_insert(session, "edge", edge, 1, 1);
    if (rc == 0)
        rc = wl_session_snapshot(session, probe_snapshot_noop, NULL);
    if (rc == 0)
        rc = wl_columnar_session_ensure_tdd_worker_slots(coord, 1);
    if (rc == 0)
        parts[0] = col_rel_new_like("edge_alias", owner);
    if (rc == 0 && parts[0])
        rc = col_rel_install_shared_view(parts[0], owner);
    if (rc == 0 && parts[0])
        rc = col_worker_session_create(coord, 0, parts, 1,
                &coord->tdd_workers[0]);
    if (rc == 0)
        coord->tdd_workers_count = 1;
    if (rc == 0)
        rc = wl_columnar_session_ensure_workqueue(coord, 2);
    probe.session = session;
    probe.owner = owner;
    probe.alias = coord && coord->tdd_workers_count == 1
        ? coord->tdd_workers[0].rels[0] : NULL;
    if (rc == 0) {
        session_destroy_probe = &probe;
        wl_session_testhook_set_admission_closed(probe_admission_closed);
        wl_session_testhook_set_before_workqueue_drain(probe_before_drain);
        wl_session_testhook_set_after_worker_lease_release(
            probe_after_worker_lease_release);
        if (wl_thread_create(&snapshot_thread, probe_snapshot_thread, &probe)
            != 0)
            rc = EAGAIN;
        else
            snapshot_started = true;
    }
    if (rc == 0) {
        wl_mutex_lock(&probe.mutex);
        if (!probe_wait(&probe.callback_entered, &probe,
            &probe.changed, &probe.mutex))
            rc = ETIMEDOUT;
        wl_mutex_unlock(&probe.mutex);
    }
    if (rc == 0) {
        rc = wl_workqueue_submit(coord->wq, probe_work_item, &probe);
        if (rc == 0)
            work_submitted = true;
    }
    if (rc == 0) {
        if (wl_thread_create(&destroy_thread, probe_destroy_thread, &probe)
            != 0)
            rc = EAGAIN;
        else
            destroy_started = true;
    }
    if (rc == 0) {
        wl_mutex_lock(&probe.mutex);
        if (!probe_wait(&probe.admission_closed, &probe,
            &probe.changed, &probe.mutex))
            rc = ETIMEDOUT;
        if (wl_session_memory_governor(session) != NULL
            || probe.destroy_finished
            || probe.snapshot_finished
            || col_rel_storage_alias_borrow_count(owner) != 1)
            rc = EFAULT;
        probe.release_admission = true;
        wl_cond_broadcast(&probe.changed);
        wl_mutex_unlock(&probe.mutex);
    }
    if (rc == 0) {
        wl_mutex_lock(&probe.mutex);
        probe.release_callback = true;
        wl_cond_broadcast(&probe.changed);
        if (!probe_wait(&probe.snapshot_finished, &probe,
            &probe.changed, &probe.mutex))
            rc = ETIMEDOUT;
        if (probe.snapshot_rc != 0) {
            rc = EFAULT;
        }
        wl_mutex_unlock(&probe.mutex);
    }
    if (rc == 0) {
        wl_mutex_lock(&probe.mutex);
        if (!probe_wait(&probe.before_drain, &probe,
            &probe.changed, &probe.mutex))
            rc = ETIMEDOUT;
        wl_mutex_unlock(&probe.mutex);
        if (rc == 0) {
            wl_mutex_lock(&probe.task_mutex);
            if (!probe_wait(&probe.task_started, &probe,
                &probe.task_changed, &probe.task_mutex))
                rc = ETIMEDOUT;
            bool destroy_finished_before_release;
            bool task_finished_before_release = probe.task_finished;
            wl_mutex_unlock(&probe.task_mutex);
            wl_mutex_lock(&probe.mutex);
            destroy_finished_before_release = probe.destroy_finished;
            wl_mutex_unlock(&probe.mutex);
            if (destroy_finished_before_release || task_finished_before_release
                || col_rel_storage_alias_borrow_count(owner) != 1)
                rc = EFAULT;
            wl_mutex_lock(&probe.task_mutex);
            probe.release_task = true;
            wl_cond_broadcast(&probe.task_changed);
            wl_mutex_unlock(&probe.task_mutex);
        }
    }
    if (snapshot_started && rc != 0) {
        wl_mutex_lock(&probe.mutex);
        probe.release_callback = true;
        wl_cond_broadcast(&probe.changed);
        wl_mutex_unlock(&probe.mutex);
        wl_mutex_lock(&probe.task_mutex);
        probe.release_task = true;
        wl_cond_broadcast(&probe.task_changed);
        wl_mutex_unlock(&probe.task_mutex);
    }
    if (!destroy_started && (snapshot_started || work_submitted)) {
        wl_mutex_lock(&probe.mutex);
        probe.release_admission = true;
        probe.release_callback = true;
        wl_cond_broadcast(&probe.changed);
        wl_mutex_unlock(&probe.mutex);
        wl_mutex_lock(&probe.task_mutex);
        probe.release_task = true;
        wl_cond_broadcast(&probe.task_changed);
        wl_mutex_unlock(&probe.task_mutex);
    }
    if (destroy_started && rc != 0) {
        /* Never leave a started destroy thread behind when an assertion
         * above fails; both gates are owned by this test fixture. */
        wl_mutex_lock(&probe.mutex);
        probe.release_admission = true;
        wl_cond_broadcast(&probe.changed);
        wl_mutex_unlock(&probe.mutex);
        wl_mutex_lock(&probe.task_mutex);
        probe.release_task = true;
        wl_cond_broadcast(&probe.task_changed);
        wl_mutex_unlock(&probe.task_mutex);
    }
    if (destroy_started) {
        if (wl_thread_join(&destroy_thread) != 0) {
            fputs("session destroy probe: destroy thread join failed\n",
                stderr);
            exit(EXIT_FAILURE);
        }
    }
    if (snapshot_started) {
        if (wl_thread_join(&snapshot_thread) != 0) {
            fputs("session destroy probe: snapshot thread join failed\n",
                stderr);
            exit(EXIT_FAILURE);
        }
    }
    if (rc == 0) {
        if (!probe.after_worker_lease_release || !probe.task_finished
            || probe.borrow_count_after_release != 0)
            rc = EFAULT;
    }
    session_destroy_probe = NULL;
    wl_session_testhook_set_admission_closed(NULL);
    wl_session_testhook_set_before_workqueue_drain(NULL);
    wl_session_testhook_set_after_worker_lease_release(NULL);
    if (!destroy_started && session)
        wl_session_destroy(session);
    if (parts[0])
        col_rel_destroy(parts[0]);
    if (plan)
        wl_plan_free(plan);
    if (program)
        wirelog_program_free(program);
    wl_cond_destroy(&probe.changed);
    wl_mutex_destroy(&probe.mutex);
    wl_cond_destroy(&probe.task_changed);
    wl_mutex_destroy(&probe.task_mutex);
    if (rc != 0) {
        FAIL("session teardown did not preserve worker/lease ordering");
        return;
    }
    PASS();
}
#endif

static void
test_session_hash_overflow_rejected(void)
{
    TEST("session hash rejects overflowing relation counts");

    wl_col_session_t sess = { 0 };
    sess.nrels = UINT32_MAX / 2u + 2u;

    int rc = session_rel_build_hash(&sess);

    if (rc != ENOMEM || sess.rel_hash_nbuckets != 0
        || sess.rel_hash_head != NULL) {
        FAIL("overflowing relation count changed hash state");
        return;
    }
    PASS();
}

static void
test_session_hash_admission_and_image_lifetime(void)
{
    TEST("session hash reserves peak rebuild and registry image bytes");
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = 1024;
    resolution.usable_bytes = 1024;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    wl_columnar_memory_governor_ref_t *ref
        = wl_columnar_memory_governor_ref_create(&resolution);
    if (!ref) {
        FAIL("governor setup failed");
        return;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    col_rel_t first = { .name = "first" };
    col_rel_t second = { .name = "second" };
    col_rel_t third = { .name = "third" };
    col_rel_t fourth = { .name = "fourth" };
    wl_col_session_t sess = { 0 };
    sess.memory_governor = ref;
    wl_columnar_memory_reservation_init(&sess.rel_hash_reservation);
    sess.rel_cap = 3;
    sess.rels = calloc(sess.rel_cap, sizeof(*sess.rels));
    if (!sess.rels) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("registry setup failed");
        return;
    }
    sess.rels[0] = &first;
    sess.nrels = 1;
    const uint64_t first_bytes = 16u * sizeof(uint32_t)
        + sizeof(uint32_t);
    const uint64_t second_bytes = first_bytes + sizeof(uint32_t);
    const uint64_t image_bytes = second_bytes + sizeof(uint32_t);
    const uint64_t image_rels_bytes = 3u * sizeof(col_rel_t *);
    const uint64_t expected_bytes = 2u * sizeof(col_rel_t *);
    const char *failure = NULL;
    wl_columnar_session_hash_registry_image_t image = { 0 };
#define HASH_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    atomic_store_explicit(&governor->usable_bytes, first_bytes - 1u,
        memory_order_release);
    HASH_CHECK(session_rel_build_hash(&sess) == ENOSPC
        && wl_columnar_memory_reserved(governor) == 0
        && !sess.rel_hash_head && session_find_rel(&sess, "first") == &first
        && !wl_columnar_session_budget_denied(&sess),
        "one-byte-under initial hash denial changed lookup");
    atomic_store_explicit(&governor->usable_bytes, first_bytes,
        memory_order_release);
    HASH_CHECK(session_rel_build_hash(&sess) == 0
        && wl_columnar_memory_reserved(governor) == first_bytes,
        "exact-fit first hash was not charged");
    uint32_t *old_head = sess.rel_hash_head;
    uint32_t *old_next = sess.rel_hash_next;
    sess.rels[1] = &second;
    sess.nrels = 2;
    atomic_store_explicit(&governor->usable_bytes,
        first_bytes + second_bytes - 1u, memory_order_release);
    HASH_CHECK(session_rel_hash_insert(&sess, 1) == ENOSPC
        && sess.rel_hash_head == old_head && sess.rel_hash_next == old_next
        && wl_columnar_memory_reserved(governor) == first_bytes
        && session_find_rel(&sess, "second") == &second
        && !wl_columnar_session_budget_denied(&sess),
        "one-byte-under rebuild changed old hash or linear lookup");
    sess.memory_budget_denied = true;
    HASH_CHECK(session_rel_build_hash(&sess) == ENOSPC
        && wl_columnar_session_budget_denied(&sess)
        && sess.rel_hash_head == old_head
        && wl_columnar_memory_reserved(governor) == first_bytes,
        "optional fallback cleared an earlier budget denial");
    sess.memory_budget_denied = false;
    atomic_store_explicit(&governor->usable_bytes,
        first_bytes + second_bytes, memory_order_release);
    HASH_CHECK(session_rel_build_hash(&sess) == 0
        && wl_columnar_memory_reserved(governor) == second_bytes,
        "exact-fit rebuild did not transfer reservation");
    col_rel_t *additions[] = { &third };
    col_rel_t **old_registry = sess.rels;
    atomic_store_explicit(&governor->usable_bytes,
        second_bytes + image_rels_bytes - 1u, memory_order_release);
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == ENOSPC
        && wl_columnar_session_budget_denied(&sess)
        && wl_columnar_memory_reserved(governor) == second_bytes
        && sess.rels == old_registry,
        "one-byte-under image registry denial changed reservation");
    atomic_store_explicit(&governor->usable_bytes,
        second_bytes + image_rels_bytes + expected_bytes - 1u,
        memory_order_release);
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == ENOSPC
        && wl_columnar_memory_reserved(governor) == second_bytes
        && sess.rels == old_registry,
        "one-byte-under validation copy denial leaked reservation");
    atomic_store_explicit(&governor->usable_bytes,
        second_bytes + image_rels_bytes + expected_bytes + image_bytes - 1u,
        memory_order_release);
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == ENOSPC
        && wl_columnar_memory_reserved(governor) == second_bytes
        && sess.rels == old_registry,
        "one-byte-under hash denial leaked image reservations");
    atomic_store_explicit(&governor->usable_bytes,
        second_bytes + image_rels_bytes + expected_bytes + image_bytes,
        memory_order_release);
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = (size_t)image_rels_bytes;
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == ENOMEM
        && fail_malloc_size == 0 && sess.rels == old_registry
        && wl_columnar_memory_reserved(governor) == second_bytes,
        "image registry allocator failure leaked reservation");
    fail_malloc_size = (size_t)expected_bytes;
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == ENOMEM
        && fail_malloc_size == 0 && sess.rels == old_registry
        && wl_columnar_memory_reserved(governor) == second_bytes,
        "image validation allocator failure leaked reservation");
#endif
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == 0
        && image.rels_reservation.bytes == image_rels_bytes
        && image.expected_rels_reservation.bytes == expected_bytes
        && wl_columnar_memory_reserved(governor)
        == second_bytes + image_rels_bytes + expected_bytes + image_bytes,
        "exact-fit prepared image was not charged");
    wl_columnar_session_hash_registry_image_discard(&image);
    HASH_CHECK(wl_columnar_memory_reserved(governor) == second_bytes,
        "discard did not release image reservation");
    HASH_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == 0,
        "image retry failed after discard");
    wl_columnar_session_hash_registry_image_publish(&image);
    HASH_CHECK(session_find_rel(&sess, "third") == &third
        && wl_columnar_memory_reserved(governor)
        == image_bytes + image_rels_bytes,
        "publication did not replace old reservation");
    uint32_t *published_head = sess.rel_hash_head;
    atomic_store_explicit(&governor->usable_bytes,
        image_bytes + 6u * sizeof(col_rel_t *) + 16u * sizeof(uint32_t)
        + 4u * sizeof(uint32_t) - 1u, memory_order_release);
    HASH_CHECK(session_add_rel(&sess, &fourth) == 0
        && session_find_rel(&sess, "fourth") == &fourth
        && sess.rel_hash_head == published_head
        && wl_columnar_memory_reserved(governor)
        == image_bytes + 6u * sizeof(col_rel_t *)
        && wl_columnar_session_budget_denied(&sess),
        "optional insertion fallback lost lookup or earlier budget denial");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = 0;
#endif
    wl_columnar_session_hash_registry_image_discard(&image);
    session_rel_free_hash(&sess);
    if (atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        (void)wl_columnar_memory_rollback(&sess.rels_reservation);
    if (!failure && wl_columnar_memory_reserved(governor) != 0)
        failure = "hash teardown leaked reservation";
    free(sess.rels);
    wl_columnar_memory_governor_ref_release(ref);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef HASH_CHECK
}

static void
test_session_hash_governor_transition(void)
{
    TEST("session hash token follows allocation across governor changes");
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = 1024;
    resolution.usable_bytes = 1024;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    wl_columnar_memory_governor_ref_t *ref
        = wl_columnar_memory_governor_ref_create(&resolution);
    wl_col_session_t sess = { 0 };
    col_rel_t first = { .name = "first" };
    col_rel_t second = { .name = "second" };
    col_rel_t third = { .name = "third" };
    col_rel_t *additions[] = { &second };
    wl_columnar_session_hash_registry_image_t image = { 0 };
    const char *failure = NULL;
    const uint64_t hash_bytes = 16u * sizeof(uint32_t)
        + sizeof(uint32_t);
    if (!ref) {
        FAIL("governor setup failed");
        return;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    sess.rel_cap = 2;
    sess.rels = calloc(sess.rel_cap, sizeof(*sess.rels));
    if (!sess.rels) {
        failure = "registry setup failed";
        goto cleanup;
    }
    sess.rels[0] = &first;
    sess.nrels = 1;
#define TRANSITION_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    TRANSITION_CHECK(session_rel_build_hash(&sess) == 0,
        "ungoverned initial hash failed");
    sess.memory_governor = ref;
    session_rel_free_hash(&sess);
    TRANSITION_CHECK(wl_columnar_memory_reserved(governor) == 0,
        "ungoverned hash teardown tried to release a token");
    TRANSITION_CHECK(session_rel_build_hash(&sess) == 0
        && wl_columnar_memory_reserved(governor) == hash_bytes,
        "governed hash was not admitted");
    sess.memory_governor = NULL;
    TRANSITION_CHECK(session_rel_build_hash(&sess) == 0
        && wl_columnar_memory_reserved(governor) == 0,
        "ungoverned rebuild retained old governed credit");
    sess.memory_governor = ref;
    TRANSITION_CHECK(session_rel_build_hash(&sess) == 0
        && wl_columnar_memory_reserved(governor) == hash_bytes,
        "governed rebuild did not admit a new token");
    const uint64_t old_rels_bytes = sess.rel_cap * sizeof(*sess.rels);
    wl_columnar_memory_reservation_init(&sess.rels_reservation);
    TRANSITION_CHECK(wl_columnar_memory_reserve_checked(governor,
        old_rels_bytes, &sess.rels_reservation)
        == WL_COLUMNAR_MEMORY_ADMISSION_OK
        && wl_columnar_memory_reserved(governor)
        == hash_bytes + old_rels_bytes,
        "old registry token setup failed");
    sess.memory_governor = NULL;
    TRANSITION_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == 0,
        "ungoverned registry image preparation failed");
    sess.memory_governor = ref;
    wl_columnar_session_hash_registry_image_publish(&image);
    TRANSITION_CHECK(session_find_rel(&sess, "second") == &second
        && wl_columnar_memory_reserved(governor) == 0,
        "ungoverned image did not retire governed registry and hash tokens");
    additions[0] = &third;
    TRANSITION_CHECK(wl_columnar_session_hash_registry_image_prepare(&sess,
        additions, 1, &image) == 0
        && image.rels_reservation.bytes > 0
        && image.hash_reservation.bytes > 0,
        "governed image preparation did not stage registry and hash tokens");
    const uint64_t staged_live_bytes = image.rels_reservation.bytes
        + image.hash_reservation.bytes;
    sess.memory_governor = NULL;
    wl_columnar_session_hash_registry_image_publish(&image);
    sess.memory_governor = ref;
    TRANSITION_CHECK(session_find_rel(&sess, "third") == &third
        && wl_columnar_memory_reserved(governor) == staged_live_bytes,
        "governed staged tokens were lost during ungoverned publication");
cleanup:
    wl_columnar_session_hash_registry_image_discard(&image);
    session_rel_free_hash(&sess);
    free(sess.rels);
    if (sess.rels_reservation.identity == &sess.rels_reservation
        && atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        && !wl_columnar_memory_rollback(&sess.rels_reservation))
        failure = "registry teardown could not release staged token";
    if (!failure && wl_columnar_memory_reserved(governor) != 0)
        failure = "hash transition teardown leaked credit";
    wl_columnar_memory_governor_ref_release(ref);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef TRANSITION_CHECK
}

static void
test_session_registry_pointer_admission(void)
{
    TEST("session relation pointer growth admits overlap and retries");
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = 512;
    resolution.usable_bytes = 512;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    wl_columnar_memory_governor_ref_t *ref
        = wl_columnar_memory_governor_ref_create(&resolution);
    if (!ref) {
        FAIL("governor setup failed");
        return;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    wl_col_session_t sess = { 0 };
    col_rel_t first = { .name = "first" };
    col_rel_t second = { .name = "second" };
    sess.memory_governor = ref;
    sess.rel_cap = 1;
    wl_columnar_memory_reservation_init(&sess.rels_reservation);
    const uint64_t one = sizeof(col_rel_t *), two = 2u * one;
    const char *failure = NULL;
#define POINTER_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    POINTER_CHECK(wl_columnar_memory_reserve_checked(governor, one,
        &sess.rels_reservation) == WL_COLUMNAR_MEMORY_ADMISSION_OK,
        "initial admission failed");
    sess.rels = calloc(1, sizeof(*sess.rels));
    POINTER_CHECK(sess.rels != NULL, "initial allocation failed");
    sess.rels[0] = &first;
    sess.nrels = 1;
    col_rel_t **old_rels = sess.rels;
    atomic_store_explicit(&governor->usable_bytes, one + two - 1u,
        memory_order_release);
    POINTER_CHECK(session_add_rel(&sess, &second) == ENOSPC
        && wl_columnar_session_budget_denied(&sess)
        && sess.rels == old_rels && sess.nrels == 1 && sess.rel_cap == 1
        && sess.rels[0] == &first
        && wl_columnar_memory_reserved(governor) == one,
        "one-byte-under growth changed registry");
    sess.memory_budget_denied = false;
    atomic_store_explicit(&governor->usable_bytes, one + two,
        memory_order_release);
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = (size_t)two;
    POINTER_CHECK(session_add_rel(&sess, &second) == ENOMEM
        && fail_malloc_size == 0 && sess.rels == old_rels
        && sess.nrels == 1 && sess.rel_cap == 1
        && wl_columnar_memory_reserved(governor) == one,
        "allocator failure changed registry or reservation");
#endif
    POINTER_CHECK(session_add_rel(&sess, &second) == 0
        && sess.rels != old_rels && sess.nrels == 2 && sess.rel_cap == 2
        && session_find_rel(&sess, "second") == &second
        && wl_columnar_memory_reserved(governor) == two
        && !wl_columnar_session_budget_denied(&sess),
        "exact-fit retry failed to transfer registry token");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = 0;
#endif
    session_rel_free_hash(&sess);
    if (atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        (void)wl_columnar_memory_rollback(&sess.rels_reservation);
    if (!failure && wl_columnar_memory_reserved(governor) != 0)
        failure = "registry teardown leaked reservation";
    free(sess.rels);
    wl_columnar_memory_governor_ref_release(ref);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef POINTER_CHECK
}

static void
test_retraction_registry_pointer_admission(void)
{
    TEST("retraction registry replacement reserves, discards and publishes");
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = 512;
    resolution.usable_bytes = 512;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    wl_columnar_memory_governor_ref_t *ref
        = wl_columnar_memory_governor_ref_create(&resolution);
    col_rel_t *edb = col_rel_new_auto("edb", 1);
    col_rel_t *retraction = col_rel_new_auto("$r$edb", 1);
    col_rel_t *stale_candidate = NULL;
    if (!ref || !edb || !retraction
        || col_rel_append_row(edb, (int64_t[]){ 42 }) != 0) {
        if (edb) col_rel_destroy(edb);
        if (retraction) col_rel_destroy(retraction);
        if (ref) wl_columnar_memory_governor_ref_release(ref);
        FAIL("retraction fixture setup failed");
        return;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    wl_col_session_t sess = { 0 };
    sess.memory_governor = ref;
    sess.rel_cap = 1;
    wl_columnar_memory_reservation_init(&sess.rels_reservation);
    const uint64_t one = sizeof(col_rel_t *), two = 2u * one;
    const char *failure = NULL;
#define RETRACTION_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    RETRACTION_CHECK(wl_columnar_memory_reserve_checked(governor, one,
        &sess.rels_reservation) == WL_COLUMNAR_MEMORY_ADMISSION_OK,
        "initial array admission failed");
    sess.rels = calloc(1, sizeof(*sess.rels));
    RETRACTION_CHECK(sess.rels != NULL, "initial array allocation failed");
    sess.rels[0] = edb;
    edb = NULL;
    sess.nrels = 1;
    col_rel_t **original = sess.rels;
    stale_candidate = col_rel_new_auto("edb", 1);
    RETRACTION_CHECK(stale_candidate != NULL,
        "stale-head candidate allocation failed");
    RETRACTION_CHECK(wl_columnar_session_test_register_expected_head(&sess,
        stale_candidate, sess.rels[0], sess.rels[0]->relation_identity + 1,
        sess.rels[0]->view_generation, sess.rels[0]->storage_generation,
        true) == EINVAL
        && sess.rels == original && sess.nrels == 1
        && sess.rels[0]->columns[0][0] == 42
        && wl_columnar_memory_reserved(governor) == one,
        "stale expected head was accepted or changed the registry");
    col_rel_destroy(stale_candidate);
    stale_candidate = NULL;
    atomic_store_explicit(&governor->usable_bytes, one + two - 1u,
        memory_order_release);
    RETRACTION_CHECK(wl_columnar_session_test_register_retraction(&sess,
        retraction, true) == ENOSPC
        && sess.rels == original && sess.nrels == 1 && sess.rel_cap == 1
        && sess.rels[0]->columns[0][0] == 42
        && wl_columnar_memory_reserved(governor) == one,
        "denied retraction changed EDB or registry");
    atomic_store_explicit(&governor->usable_bytes, one + two,
        memory_order_release);
    RETRACTION_CHECK(wl_columnar_session_test_register_retraction(&sess,
        retraction, false) == 0
        && sess.rels == original && sess.nrels == 1 && sess.rel_cap == 1
        && sess.rels[0]->columns[0][0] == 42
        && wl_columnar_memory_reserved(governor) == one,
        "discard did not roll back replacement reservation");
#ifdef WL_TEST_ALLOC_WRAP
    fail_calloc_size = (size_t)two;
    RETRACTION_CHECK(wl_columnar_session_test_register_retraction(&sess,
        retraction, true) == ENOMEM
        && fail_calloc_size == 0 && sess.rels == original
        && sess.nrels == 1 && wl_columnar_memory_reserved(governor) == one,
        "replacement allocator failure changed registry");
#endif
    int rc = wl_columnar_session_test_register_retraction(&sess,
            retraction, true);
    if (rc == 0)
        retraction = NULL;
    RETRACTION_CHECK(rc == 0 && sess.rels != original
        && sess.nrels == 2 && sess.rel_cap == 2
        && sess.rels[0]->columns[0][0] == 42
        && sess.rels[1] && strcmp(sess.rels[1]->name, "$r$edb") == 0
        && wl_columnar_memory_reserved(governor) == two
        && sess.rels_reservation.bytes == two,
        "commit did not transfer replacement reservation");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_calloc_size = 0;
#endif
    for (uint32_t i = 0; i < sess.nrels; i++)
        if (sess.rels && sess.rels[i])
            col_rel_destroy(sess.rels[i]);
    col_rel_destroy(edb);
    col_rel_destroy(retraction);
    col_rel_destroy(stale_candidate);
    free(sess.rels);
    if (atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        (void)wl_columnar_memory_rollback(&sess.rels_reservation);
    if (!failure && wl_columnar_memory_reserved(governor) != 0)
        failure = "retraction registry teardown leaked reservation";
    wl_columnar_memory_governor_ref_release(ref);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef RETRACTION_CHECK
}

static void
test_worker_registry_pointer_admission(void)
{
    TEST("worker relation array denial preserves partitions and retries");
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = 32u * 1024u * 1024u;
    resolution.usable_bytes = resolution.budget_bytes;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    wl_columnar_memory_governor_ref_t *ref
        = wl_columnar_memory_governor_ref_create(&resolution);
    col_rel_t *partition = col_rel_new_auto("partition", 1);
    if (!ref || !partition) {
        if (partition) col_rel_destroy(partition);
        if (ref) wl_columnar_memory_governor_ref_release(ref);
        FAIL("worker fixture setup failed");
        return;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    wl_col_session_t coordinator = { 0 }, worker = { 0 };
    col_rel_t *parts[] = { partition };
    coordinator.memory_governor = ref;
    coordinator.num_workers = 1;
    const char *failure = NULL;
    if (col_worker_session_create(&coordinator, 0, NULL, 0,
        &coordinator) != EINVAL
        || coordinator.memory_governor != ref
        || wl_columnar_memory_reserved(governor) != 0)
        failure = "self worker clone did not reject before mutation";

    atomic_store_explicit(&governor->usable_bytes,
        sizeof(col_rel_t *) - 1u, memory_order_release);
    int rc = col_worker_session_create(&coordinator, 0, parts, 1, &worker);
    if (rc != ENOSPC || parts[0] != partition
        || !wl_columnar_session_budget_denied(&coordinator)
        || wl_columnar_memory_reserved(governor) != 0)
        failure = "one-byte-under worker admission changed ownership";
    if (!failure) {
        coordinator.memory_budget_denied = false;
        atomic_store_explicit(&governor->usable_bytes,
            sizeof(col_rel_t *), memory_order_release);
        rc = col_worker_session_create(&coordinator, 0, parts, 1, &worker);
        if (rc != 0 || parts[0] != NULL
            || worker.rels[0] != partition
            || wl_columnar_memory_reserved(governor)
            != sizeof(col_rel_t *))
            failure = "exact-fit worker retry lost relation array token";
    }
    if (parts[0])
        col_rel_destroy(parts[0]);
    if (worker.memory_governor && col_worker_session_destroy(&worker) != 0)
        failure = "worker teardown failed";
    if (!failure && wl_columnar_memory_reserved(governor) != 0)
        failure = "worker teardown leaked relation array token";
    wl_columnar_memory_governor_ref_release(ref);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
}

static void
test_worker_diff_registry_accounting(void)
{
    TEST("worker differential registry clone is governed and ledger-accounted");
    wl_plan_t *plan = build_plan(".decl right(x: int64)\n"
            ".decl out(x: int64)\n"
            "out(x) :- right(x).\n");
    wl_session_t *session = NULL;
    wl_col_session_t worker = { 0 };
    int64_t value = 17;
    uint32_t key_col = 0;
    const char *failure = NULL;
    if (!plan || wl_session_create(wl_backend_columnar(), plan, 2,
        &session) != 0 || !session) {
        failure = "session fixture";
        goto cleanup;
    }
    wl_col_session_t *coordinator = COL_SESSION(session);
    if (wl_session_insert(session, "right", &value, 1, 1) != 0) {
        failure = "source relation setup";
        goto cleanup;
    }
    col_rel_t *right = session_find_rel(coordinator, "right");
    if (!right || !col_session_get_diff_arrangement(coordinator, "right",
        right, &key_col, 1, NULL)) {
        failure = "coordinator differential arrangement setup";
        goto cleanup;
    }
    wl_columnar_memory_governor_ref_t *governor_ref =
        coordinator->memory_governor;
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(governor_ref);
    uint64_t governor_baseline = wl_columnar_memory_reserved(governor);
    uint64_t expected_array_bytes;
    uint64_t expected_metadata_bytes;
    if (col_diff_arr_entries_registry_size(coordinator->diff_arr_entries,
        coordinator->diff_arr_count, &expected_array_bytes,
        &expected_metadata_bytes) != 0) {
        failure = "worker registry clone size";
        goto cleanup;
    }
    uint64_t expected_bytes = expected_array_bytes + expected_metadata_bytes;
    uint64_t clone_arrangement_bytes;
    uint64_t clone_key_bytes;
    if (!wl_columnar_memory_size_mul(
            coordinator->diff_arr_entries[0].diff_arr->key_count,
            sizeof(uint32_t), &clone_key_bytes)
        || !wl_columnar_memory_size_add(sizeof(col_diff_arrangement_t),
        clone_key_bytes, &clone_arrangement_bytes)) {
        failure = "worker arrangement clone size";
        goto cleanup;
    }
    wl_columnar_memory_reservation_t registry_reservation;
    wl_columnar_memory_reservation_init(&registry_reservation);
    wl_columnar_memory_admission_status_t admission_status
        = wl_columnar_memory_reserve_checked(governor, expected_bytes,
            &registry_reservation);
    if (admission_status != WL_COLUMNAR_MEMORY_ADMISSION_OK
        && admission_status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY) {
        failure = "worker registry reservation fixture";
        goto cleanup;
    }
    if (!wl_columnar_memory_commit(&registry_reservation,
        &registry_reservation)) {
        (void)wl_columnar_memory_rollback(&registry_reservation);
        failure = "worker registry reservation commit";
        goto cleanup;
    }
    uint64_t clone_baseline = wl_columnar_memory_reserved(governor);
    uint64_t usable_before = atomic_load_explicit(&governor->usable_bytes,
            memory_order_acquire);
    if (clone_arrangement_bytes == 0
        || clone_baseline > UINT64_MAX - clone_arrangement_bytes) {
        failure = "worker arrangement clone budget size";
        (void)wl_columnar_memory_release(&registry_reservation);
        goto cleanup;
    }
    atomic_store_explicit(&governor->usable_bytes,
        clone_baseline + clone_arrangement_bytes - 1u,
        memory_order_release);
    col_diff_arr_entry_t *denied_clone = NULL;
    uint32_t denied_clone_capacity = 0;
    int clone_rc = col_diff_arr_entries_clone(coordinator->diff_arr_entries,
            coordinator->diff_arr_count, &denied_clone, &denied_clone_capacity,
            governor_ref);
    atomic_store_explicit(&governor->usable_bytes, usable_before,
        memory_order_release);
    bool clone_denial_balanced = clone_rc == ENOSPC && !denied_clone
        && denied_clone_capacity == 0
        && wl_columnar_memory_reserved(governor) == clone_baseline;
    if (!wl_columnar_memory_release(&registry_reservation)
        || !clone_denial_balanced
        || wl_columnar_memory_reserved(governor) != governor_baseline) {
        failure = "worker arrangement clone denial did not roll back";
        goto cleanup;
    }
    if (col_worker_session_create(coordinator, 0, NULL, 0, &worker) != 0) {
        failure = "worker clone";
        goto cleanup;
    }
    wl_mem_ledger_snapshot_t worker_ledger;
    wl_mem_ledger_snapshot(&worker.mem_ledger, &worker_ledger);
    if (!worker.diff_arr_entries
        || worker.diff_arr_count != coordinator->diff_arr_count
        || worker.diff_arr_registry_reserved_bytes != expected_array_bytes
        || worker.diff_arr_registry_metadata_reserved_bytes
        != expected_metadata_bytes
        || worker.diff_arr_registry_reservation.bytes != expected_bytes
        || atomic_load_explicit(&worker.diff_arr_registry_reservation.state,
        memory_order_acquire)
        != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED
        || worker_ledger.subsys_bytes[WL_MEM_SUBSYS_ARRANGEMENT]
        < expected_bytes) {
        failure = "worker registry clone accounting";
        goto cleanup;
    }
    if (col_worker_session_destroy(&worker) != 0) {
        failure = "worker cleanup";
        goto cleanup;
    }
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(coordinator->memory_governor))
        != governor_baseline) {
        failure = "worker clone cleanup leaked reservation";
        goto cleanup;
    }
cleanup:
    if (worker.memory_governor)
        (void)col_worker_session_destroy(&worker);
    if (session)
        wl_session_destroy(session);
    if (plan)
        wl_plan_free(plan);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
}

static uint64_t
test_auto_metadata_bytes(uint32_t ncols)
{
    uint64_t bytes = 3u + (uint64_t)ncols
        * (sizeof(char *) + sizeof(struct ArrowSchema *)
        + sizeof(struct ArrowSchema) + 2u);
    for (uint32_t i = 0; i < ncols; i++) {
        char name[32];
        snprintf(name, sizeof(name), "col%u", i);
        bytes += 2u * (strlen(name) + 1u);
    }
    return bytes;
}

static void
test_retained_relation_admission(void)
{
    const uint64_t descriptor_bytes = sizeof(col_rel_t)
        + sizeof("retained");
    const uint64_t denied_descriptor_bytes = sizeof(col_rel_t)
        + sizeof("retained-denied");
    const uint64_t table_and_scratch = sizeof(int64_t *) + sizeof(int64_t);
    const uint64_t initial_bytes = 64u * sizeof(int64_t)
        + 64u * sizeof(col_delta_timestamp_t) + table_and_scratch;
    const uint64_t grown_bytes = 128u * sizeof(int64_t)
        + 128u * sizeof(col_delta_timestamp_t) + table_and_scratch;
    const uint64_t metadata_bytes = test_auto_metadata_bytes(1);
    const uint64_t exact_budget = initial_bytes
        + grown_bytes - sizeof(int64_t)
        + descriptor_bytes + metadata_bytes;
    wl_columnar_memory_resolution_t resolution = { 0 };
    wl_columnar_memory_governor_ref_t *ref = NULL;
    col_rel_t *rel = NULL;
    int64_t row = 7;
    int rc;

    TEST("retained relation growth admits peak and releases on destroy");
    resolution.budget_bytes = exact_budget;
    resolution.usable_bytes = exact_budget;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    if (!ref || col_rel_alloc(&rel, "retained") != 0
        || col_rel_attach_memory_governor(rel, ref) != 0) {
        if (rel)
            col_rel_destroy(rel);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        FAIL("retained relation setup failed");
        return;
    }
    rc = col_rel_set_schema(rel, 1, NULL);
    if (rc == 0)
        rc = col_rel_enable_timestamps(rel);
    for (uint32_t i = 0; rc == 0 && i < 64u; i++)
        rc = col_rel_append_row(rel, &row);
    if (rc == 0)
        rc = col_rel_append_row(rel, &row);
    if (rc != 0 || rel->capacity != 128u || rel->nrows != 65u
        || rel->timestamps[0].iteration != 0
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != grown_bytes + descriptor_bytes + metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("exact-fit retained growth was not committed");
        return;
    }
    rel->nrows = 1;
    col_rel_compact(rel);
    if (rel->capacity != 64u || rel->nrows != 1u
        || rel->timestamps[0].iteration != 0
        || col_rel_transport_bytes(rel) != initial_bytes
        || rel->retained_reserved_bytes != initial_bytes
        || atomic_load_explicit(&rel->retained_reservation.state,
        memory_order_acquire)
        != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != initial_bytes + descriptor_bytes + metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("governed non-empty compaction did not commit replacement");
        return;
    }
    rel->nrows = 0;
    col_rel_compact(rel);
    if (rel->capacity != 0u
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != descriptor_bytes + metadata_bytes + sizeof(int64_t)
        || col_rel_append_row(rel, &row) != 0
        || rel->capacity != 64u
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != 64u * sizeof(int64_t) + table_and_scratch + descriptor_bytes
        + metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("empty compaction left a stale retained admission");
        return;
    }
    col_rel_destroy(rel);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("retained reservation leaked after destroy");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    TEST("retained relation denial preserves old rows and capacity");
    resolution.usable_bytes = initial_bytes
        + grown_bytes - sizeof(int64_t)
        + denied_descriptor_bytes + metadata_bytes - 1u;
    resolution.budget_bytes = resolution.usable_bytes;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    rel = NULL;
    if (!ref || col_rel_alloc(&rel, "retained-denied") != 0
        || col_rel_attach_memory_governor(rel, ref) != 0) {
        if (rel)
            col_rel_destroy(rel);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        FAIL("denial setup failed");
        return;
    }
    rc = col_rel_set_schema(rel, 1, NULL);
    if (rc == 0)
        rc = col_rel_enable_timestamps(rel);
    for (uint32_t i = 0; rc == 0 && i < 64u; i++)
        rc = col_rel_append_row(rel, &row);
    rc = rc == 0 ? col_rel_append_row(rel, &row) : rc;
    if (rc != ENOMEM || rel->capacity != 64u || rel->nrows != 64u
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != initial_bytes + denied_descriptor_bytes + metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("denied retained growth changed relation state");
        return;
    }
    col_rel_destroy(rel);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("denied relation reservation leaked after destroy");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    TEST("batch compaction rolls back denied replacements");
    const uint64_t batch_descriptor_bytes = 2u * sizeof(col_rel_t)
        + sizeof("batch-first") + sizeof("batch-second");
    const uint64_t batch_metadata_bytes = metadata_bytes
        + test_auto_metadata_bytes(2);
    resolution.usable_bytes = 8192u + batch_descriptor_bytes
        + batch_metadata_bytes;
    resolution.budget_bytes = resolution.usable_bytes;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    col_rel_t *first = NULL;
    col_rel_t *second = NULL;
    if (!ref || col_rel_alloc(&first, "batch-first") != 0
        || col_rel_alloc(&second, "batch-second") != 0
        || col_rel_attach_memory_governor(first, ref) != 0
        || col_rel_attach_memory_governor(second, ref) != 0
        || col_rel_set_schema(first, 1, NULL) != 0
        || col_rel_set_schema(second, 2, NULL) != 0) {
        col_rel_destroy(first);
        col_rel_destroy(second);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        FAIL("batch compaction setup failed");
        return;
    }
    int64_t first_row[1] = { 1 };
    int64_t second_row[2] = { 1, 2 };
    rc = 0;
    for (uint32_t i = 0; rc == 0 && i < 65u; i++) {
        rc = col_rel_append_row(first, first_row);
        if (rc == 0)
            rc = col_rel_append_row(second, second_row);
    }
    uint64_t batch_live = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(ref));
    const uint64_t first_incoming = sizeof(int64_t *)
        + 64u * sizeof(int64_t);
    const uint64_t second_incoming = 2u * sizeof(int64_t *)
        + 2u * 64u * sizeof(int64_t);
    atomic_store_explicit(
        &wl_columnar_memory_governor_ref_get(ref)->usable_bytes,
        batch_live + first_incoming + second_incoming - 1u,
        memory_order_release);
    first->nrows = 1;
    second->nrows = 1;
    int batch_rc = col_rel_compact_many((col_rel_t *[]) { first, second }, 2);
    if (rc != 0 || first->capacity != 128u || second->capacity != 128u
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != batch_live
        || batch_rc != 0
        || first->capacity != 128u || second->capacity != 128u
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != batch_live) {
        col_rel_destroy(first);
        col_rel_destroy(second);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("batch replacement denial changed relation state");
        return;
    }
    col_rel_destroy(first);
    col_rel_destroy(second);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("batch replacement rollback leaked admission");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();
}

static void
test_bulk_relation_append_transaction(void)
{
    const uint64_t descriptor_bytes = sizeof(col_rel_t)
        + sizeof("bulk-fresh");
    const uint64_t one_column_capacity_64 = 64u * sizeof(int64_t)
        + sizeof(int64_t *) + sizeof(int64_t);
    const uint64_t one_column_capacity_128 = 128u * sizeof(int64_t)
        + sizeof(int64_t *) + sizeof(int64_t);
    const uint64_t metadata_bytes = test_auto_metadata_bytes(1);
    wl_columnar_memory_resolution_t resolution = { 0 };
    wl_columnar_memory_governor_ref_t *ref = NULL;
    col_rel_t *rel = NULL;
    bool denied = false;
    int64_t initial[64];
    int64_t batch[65];
    int rc;

    TEST("bulk append denial leaves unset schema unchanged, exact fit commits");
    for (uint32_t i = 0; i < 65u; i++)
        batch[i] = (int64_t)i + 1000;
    resolution.budget_bytes = one_column_capacity_128 + descriptor_bytes
        + metadata_bytes - 1u;
    resolution.usable_bytes = resolution.budget_bytes;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    if (!ref || col_rel_alloc(&rel, "bulk-fresh") != 0
        || col_rel_attach_memory_governor(rel, ref) != 0) {
        col_rel_destroy(rel);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        FAIL("fresh relation setup failed");
        return;
    }
    rc = col_rel_append_rows_atomic(rel, batch, 65u, 1u, &denied);
    if (rc != ENOMEM || !denied || rel->ncols != 0 || rel->nrows != 0
        || rel->capacity != 0 || rel->columns != NULL
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) != descriptor_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("denied lazy schema changed relation state");
        return;
    }
    atomic_store_explicit(
        &wl_columnar_memory_governor_ref_get(ref)->usable_bytes,
        one_column_capacity_128 + descriptor_bytes + metadata_bytes,
        memory_order_release);
    rc = col_rel_append_rows_atomic(rel, batch, 65u, 1u, &denied);
    if (rc != 0 || denied || rel->ncols != 1 || rel->nrows != 65u
        || rel->capacity != 128u || rel->columns[0][64] != batch[64]
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != one_column_capacity_128 + descriptor_bytes + metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("exact-fit lazy schema batch did not commit completely");
        return;
    }
    col_rel_destroy(rel);
    rel = NULL;
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("fresh relation admission leaked after destroy");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    TEST("bulk append denial preserves rows, timestamps, and generation");
    for (uint32_t i = 0; i < 64u; i++)
        initial[i] = (int64_t)i;
    const uint64_t old_bytes = one_column_capacity_64
        + 64u * sizeof(col_delta_timestamp_t);
    const uint64_t new_bytes = one_column_capacity_128
        + 128u * sizeof(col_delta_timestamp_t);
    const uint64_t populated_descriptor_bytes = sizeof(col_rel_t)
        + sizeof("bulk-populated");
    const uint64_t populated_metadata_bytes = metadata_bytes
        + sizeof(wirelog_column_type_t);
    resolution.budget_bytes = old_bytes + new_bytes - sizeof(int64_t)
        + populated_descriptor_bytes + populated_metadata_bytes;
    resolution.usable_bytes = resolution.budget_bytes;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    rel = NULL;
    if (!ref || col_rel_alloc(&rel, "bulk-populated") != 0
        || col_rel_attach_memory_governor(rel, ref) != 0
        || col_rel_set_schema(rel, 1u, NULL) != 0
        || col_rel_set_column_types(rel,
        &(wirelog_column_type_t){ WIRELOG_TYPE_FLOAT }, 1u) != 0
        || col_rel_enable_timestamps(rel) != 0
        || col_rel_append_rows_atomic(rel, initial, 64u, 1u,
        &denied) != 0) {
        col_rel_destroy(rel);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        FAIL("populated relation setup failed");
        return;
    }
    int64_t **old_columns = rel->columns;
    col_delta_timestamp_t *old_timestamps = rel->timestamps;
    uint64_t old_view_generation = rel->view_generation;
    uint64_t old_storage_generation = rel->storage_generation;
    int64_t invalid_batch[2] = { batch[0],
                                 (int64_t)UINT64_C(0x7ff0000000000000) };
    rc = col_rel_append_rows_atomic(rel, invalid_batch, 2u, 1u, &denied);
    if (rc != EINVAL || denied || rel->columns != old_columns
        || rel->timestamps != old_timestamps || rel->capacity != 64u
        || rel->nrows != 64u || rel->columns[0][63] != 63
        || rel->timestamps[0].iteration != 0
        || rel->view_generation != old_view_generation
        || rel->storage_generation != old_storage_generation
        || rel->retained_reserved_bytes != old_bytes
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != old_bytes + populated_descriptor_bytes
        + populated_metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("invalid final row changed typed relation or admission");
        return;
    }
    atomic_store_explicit(
        &wl_columnar_memory_governor_ref_get(ref)->usable_bytes,
        old_bytes + new_bytes - sizeof(int64_t) + populated_descriptor_bytes
        + populated_metadata_bytes - 1u,
        memory_order_release);
    denied = false;
    rc = col_rel_append_rows_atomic(rel, batch, 2u, 1u, &denied);
    if (rc != ENOMEM || !denied || rel->columns != old_columns
        || rel->timestamps != old_timestamps || rel->capacity != 64u
        || rel->nrows != 64u || rel->columns[0][63] != 63
        || rel->timestamps[0].iteration != 0
        || rel->view_generation != old_view_generation
        || rel->storage_generation != old_storage_generation
        || rel->retained_reserved_bytes != old_bytes
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != old_bytes + populated_descriptor_bytes
        + populated_metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("denied bulk growth changed populated relation");
        return;
    }
    atomic_store_explicit(
        &wl_columnar_memory_governor_ref_get(ref)->usable_bytes,
        old_bytes + new_bytes - sizeof(int64_t) + populated_descriptor_bytes
        + populated_metadata_bytes,
        memory_order_release);
    denied = true;
    rc = col_rel_append_rows_atomic(rel, batch, 2u, 1u, &denied);
    if (rc != 0 || denied || rel->capacity != 128u || rel->nrows != 66u
        || rel->columns[0][64] != batch[0]
        || rel->columns[0][65] != batch[1]
        || rel->timestamps[64].iteration != 0
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref))
        != new_bytes + populated_descriptor_bytes
        + populated_metadata_bytes) {
        col_rel_destroy(rel);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("exact-fit populated batch did not commit completely");
        return;
    }
    col_rel_destroy(rel);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("populated relation admission leaked after destroy");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();
}

static void
test_governed_compaction_transaction(void)
{
    const uint64_t descriptor_bytes = sizeof(col_rel_t)
        + sizeof("compaction-transaction");
    const uint64_t old_bytes = 128u * sizeof(int64_t)
        + 128u * sizeof(col_delta_timestamp_t)
        + sizeof(int64_t *) + sizeof(int64_t);
    const uint64_t new_bytes = 64u * sizeof(int64_t)
        + 64u * sizeof(col_delta_timestamp_t)
        + sizeof(int64_t *) + sizeof(int64_t);
    const uint64_t overlap_bytes = old_bytes + new_bytes
        - sizeof(int64_t);
    const uint64_t metadata_bytes = test_auto_metadata_bytes(1);
    wl_columnar_memory_resolution_t resolution = { 0 };
    wl_columnar_memory_governor_ref_t *ref = NULL;
    wl_columnar_memory_governor_t *governor = NULL;
    wl_mem_ledger_t ledger;
    wl_mem_ledger_snapshot_t snapshot;
    col_rel_t *rel = NULL;
    int64_t row = 7;
    int64_t **old_columns = NULL;
    const char *failure = NULL;
    int rc;

#define COMPACTION_CHECK(condition, message) \
        do { \
            if (!(condition)) { \
                failure = (message); \
                goto cleanup; \
            } \
        } while (0)

    TEST("governed compaction admits overlap and retries conservatively");
    resolution.budget_bytes = overlap_bytes + descriptor_bytes
        + metadata_bytes;
    resolution.usable_bytes = resolution.budget_bytes;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    wl_mem_ledger_init(&ledger, 0u);
    COMPACTION_CHECK(ref && col_rel_alloc(&rel, "compaction-transaction") == 0,
        "governed compaction setup");
    governor = wl_columnar_memory_governor_ref_get(ref);
    COMPACTION_CHECK(governor != NULL
        && col_rel_attach_memory_governor(rel, ref) == 0
        && col_rel_set_schema(rel, 1, NULL) == 0
        && col_rel_enable_timestamps(rel) == 0,
        "governed compaction admission setup");
    for (uint32_t i = 0; i < 65u; i++)
        COMPACTION_CHECK(col_rel_append_row(rel, &row) == 0,
            "governed compaction growth setup");
    rel->mem_ledger = &ledger;
    /* The direct relation fixture owns the ledger, so normalize the
     * baseline before checking the replacement accounting below. */
    col_rel_ledger_reconcile(rel, 0u);
    COMPACTION_CHECK(rel->capacity == 128u
        && rel->nrows == 65u
        && rel->retained_reserved_bytes == old_bytes
        && wl_columnar_memory_reserved(governor)
        == old_bytes + descriptor_bytes + metadata_bytes,
        "governed compaction old admission");

    old_columns = rel->columns;
    rel->nrows = 1;
    atomic_store_explicit(&governor->usable_bytes,
        overlap_bytes + descriptor_bytes + metadata_bytes - 1u,
        memory_order_release);
    rc = col_rel_compact(rel);
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    COMPACTION_CHECK(rc == 0 && rel->columns == old_columns
        && rel->capacity == 128u
        && atomic_load_explicit(&rel->retained_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED
        && wl_columnar_memory_reserved(governor)
        == old_bytes + descriptor_bytes + metadata_bytes
        && snapshot.current_bytes == old_bytes
        - sizeof(int64_t *) - sizeof(int64_t),
        "governed compaction denied overlap changed state");

    atomic_store_explicit(&governor->usable_bytes,
        overlap_bytes + descriptor_bytes + metadata_bytes,
        memory_order_release);
    rc = col_rel_compact(rel);
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    COMPACTION_CHECK(rc == 0 && rel->columns != old_columns
        && rel->capacity == 64u && rel->nrows == 1u
        && rel->retained_reserved_bytes == new_bytes
        && atomic_load_explicit(&rel->retained_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED
        && wl_columnar_memory_reserved(governor)
        == new_bytes + descriptor_bytes + metadata_bytes
        && snapshot.current_bytes == new_bytes
        - sizeof(int64_t *) - sizeof(int64_t)
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_RELATION]
        == 64u * sizeof(int64_t)
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP]
        == 64u * sizeof(col_delta_timestamp_t),
        "governed compaction replacement accounting");

    for (uint32_t i = 0; i < 64u; i++)
        COMPACTION_CHECK(col_rel_append_row(rel, &row) == 0,
            "governed compaction retry growth");
    COMPACTION_CHECK(rel->capacity == 128u && rel->nrows == 65u
        && rel->retained_reserved_bytes == old_bytes
        && wl_columnar_memory_reserved(governor)
        == old_bytes + descriptor_bytes + metadata_bytes,
        "governed compaction retry old admission");
    rel->nrows = 16;
    old_columns = rel->columns;
    atomic_store_explicit(&governor->usable_bytes,
        overlap_bytes + descriptor_bytes + metadata_bytes,
        memory_order_release);
    rc = col_rel_compact(rel);
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    COMPACTION_CHECK(rc == 0 && rel->columns != old_columns
        && rel->retained_reserved_bytes == new_bytes
        && atomic_load_explicit(&rel->retained_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED
        && wl_columnar_memory_reserved(governor)
        == new_bytes + descriptor_bytes + metadata_bytes
        && snapshot.current_bytes == new_bytes
        - sizeof(int64_t *) - sizeof(int64_t),
        "governed compaction retry did not settle token");

    col_rel_destroy(rel);
    rel = NULL;
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    COMPACTION_CHECK(wl_columnar_memory_reserved(governor) == 0u
        && snapshot.current_bytes == 0u,
        "governed compaction final release consistency");
    wl_columnar_memory_governor_ref_release(ref);
    ref = NULL;
    PASS();
    goto done;

cleanup:
    if (rel && ref
        && atomic_load_explicit(&rel->retained_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_REPLACING) {
        uint64_t replacement_bytes
            = rel->retained_reservation.replacement_bytes;
        atomic_store_explicit(&governor->reserved_bytes,
            rel->retained_reserved_bytes + replacement_bytes
            + descriptor_bytes + metadata_bytes,
            memory_order_release);
        if (col_rel_transport_bytes(rel) == replacement_bytes)
            (void)col_rel_compact(rel);
        else
            (void)wl_columnar_memory_rollback_replacement(
                &rel->retained_reservation);
    }
    col_rel_destroy(rel);
    if (ref)
        wl_columnar_memory_governor_ref_release(ref);
    FAIL(failure ? failure : "governed compaction test failed");

done:
#undef COMPACTION_CHECK
    return;
}

/* ======================================================================== */
/* Delta Collector                                                          */
/* ======================================================================== */

#define MAX_DELTAS 256
#define MAX_COLS 16

typedef struct {
    int count;
    char relations[MAX_DELTAS][64];
    int64_t rows[MAX_DELTAS][MAX_COLS];
    uint32_t ncols[MAX_DELTAS];
    int32_t diffs[MAX_DELTAS];
} delta_collector_t;

static void
collect_delta(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *user_data)
{
    delta_collector_t *c = (delta_collector_t *)user_data;
    if (c->count >= MAX_DELTAS)
        return;
    int idx = c->count++;
    strncpy(c->relations[idx], relation, 63);
    c->relations[idx][63] = '\0';
    c->ncols[idx] = ncols;
    c->diffs[idx] = diff;
    for (uint32_t i = 0; i < ncols && i < MAX_COLS; i++)
        c->rows[idx][i] = row[i];
}

/* ======================================================================== */
/* Tuple Collector (snapshot - no diff)                                    */
/* ======================================================================== */

typedef struct {
    int count;
    char relations[MAX_DELTAS][64];
    int64_t rows[MAX_DELTAS][MAX_COLS];
    uint32_t ncols[MAX_DELTAS];
} tuple_collector_t;

static void
collect_tuple(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    tuple_collector_t *c = (tuple_collector_t *)user_data;
    if (c->count >= MAX_DELTAS)
        return;
    int idx = c->count++;
    strncpy(c->relations[idx], relation, 63);
    c->relations[idx][63] = '\0';
    c->ncols[idx] = ncols;
    for (uint32_t i = 0; i < ncols && i < MAX_COLS; i++)
        c->rows[idx][i] = row[i];
}

static void
count_tuple_only(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (*(uint64_t *)user_data)++;
}

static void
count_delta_tuple_only(const char *relation, const int64_t *row, uint32_t ncols,
    int diff, void *user_data)
{
    (void)diff;
    count_tuple_only(relation, row, ncols, user_data);
}

/* ======================================================================== */
/* Delta Query Helpers                                                      */
/* ======================================================================== */

static int
count_deltas(const delta_collector_t *c, const char *relation, int32_t diff)
{
    int n = 0;
    for (int i = 0; i < c->count; i++) {
        if (strcmp(c->relations[i], relation) == 0 && c->diffs[i] == diff)
            n++;
    }
    return n;
}

static bool
has_delta(const delta_collector_t *c, const char *relation,
    const int64_t *expected, uint32_t ncols, int32_t diff)
{
    for (int i = 0; i < c->count; i++) {
        if (strcmp(c->relations[i], relation) != 0)
            continue;
        if (c->ncols[i] != ncols || c->diffs[i] != diff)
            continue;
        bool match = true;
        for (uint32_t j = 0; j < ncols; j++) {
            if (c->rows[i][j] != expected[j]) {
                match = false;
                break;
            }
        }
        if (match)
            return true;
    }
    return false;
}

static bool
has_tuple(const tuple_collector_t *c, const char *relation,
    const int64_t *expected, uint32_t ncols)
{
    for (int i = 0; i < c->count; i++) {
        if (strcmp(c->relations[i], relation) != 0)
            continue;
        if (c->ncols[i] != ncols)
            continue;
        bool match = true;
        for (uint32_t j = 0; j < ncols; j++) {
            if (c->rows[i][j] != expected[j]) {
                match = false;
                break;
            }
        }
        if (match)
            return true;
    }
    return false;
}

/* ======================================================================== */
/* Helper: Build plan from Datalog source                                   */
/* ======================================================================== */

static wl_plan_t *
build_plan(const char *src)
{
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    if (!prog)
        return NULL;

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    if (rc != 0) {
        wirelog_program_free(prog);
        return NULL;
    }
    plan_fixture_hold(prog);
    return plan;
}

/* ======================================================================== */
/* Tests                                                                    */
/* ======================================================================== */

/* Issue #1431: the program's intern table is charged to the governor of the
 * first session created from its plan, a second session from the same plan
 * tolerates that the table is already owned (EBUSY), destroying either
 * session leaves the program-owned reservation in place, and only
 * wirelog_program_free() releases it. */
static void
test_intern_reservation_program_lifetime(void)
{
    TEST("session: intern reservation is program-owned and survives destroy");
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(
        "edge(1, 2).\n"
        "path(x, y) :- edge(x, y).\n", &err);
    wl_plan_t *plan = NULL;
    wl_session_t *first = NULL;
    wl_session_t *second = NULL;
    wl_columnar_memory_governor_ref_t *owner = NULL;
    uint64_t with_first;
    uint64_t retained;

    if (!prog || wl_plan_from_program(prog, &plan) != 0 || !plan) {
        if (prog)
            wirelog_program_free(prog);
        FAIL("plan generation failed");
        return;
    }
    if (wl_session_create(wl_backend_columnar(), plan, 1, &first) != 0
        || !first) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("first session create failed");
        return;
    }
    owner = COL_SESSION(first)->memory_governor;
    wl_columnar_memory_governor_ref_retain(owner);
    with_first = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(owner));

    /* The second session gets its own governor; the intern stays with the
     * first one and is neither re-charged nor stolen. */
    if (wl_session_create(wl_backend_columnar(), plan, 1, &second) != 0
        || !second
        || COL_SESSION(second)->memory_governor == owner
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(owner)) != with_first) {
        if (second)
            wl_session_destroy(second);
        wl_session_destroy(first);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(owner);
        FAIL("second session did not tolerate the owned intern table");
        return;
    }
    wl_session_destroy(second);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(owner)) != with_first) {
        wl_session_destroy(first);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(owner);
        FAIL("destroying the second session changed the owner's reservation");
        return;
    }
    wl_session_destroy(first);
    retained = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(owner));
    wl_plan_free(plan);
    if (retained == 0 || retained > with_first
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(owner)) != retained) {
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(owner);
        FAIL("session destroy released or kept the wrong intern bytes");
        return;
    }
    wirelog_program_free(prog);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(owner)) != 0) {
        wl_columnar_memory_governor_ref_release(owner);
        FAIL("wirelog_program_free did not release the intern reservation");
        return;
    }
    wl_columnar_memory_governor_ref_release(owner);
    PASS();
}

/* Issue #1469: once no live session, worker or result holds the first
 * session's governor, the next session created from the same plan rebinds
 * the program-owned intern table to its own governor with the exact
 * retained footprint, and wirelog_program_free() releases it from there.
 * On the previous code the second governor never owned the table, so its
 * reservation read 0 after the session was destroyed. */
static void
test_intern_rebinds_to_next_session(void)
{
    TEST("session: orphaned intern reservation rebinds to the next session");
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(
        "edge(1, 2).\n"
        "path(x, y) :- edge(x, y).\n", &err);
    wl_plan_t *plan = NULL;
    wl_session_t *first = NULL;
    wl_session_t *second = NULL;
    wl_columnar_memory_governor_ref_t *owner = NULL;
    wl_columnar_memory_governor_ref_t *next = NULL;
    uint64_t retained;
    if (!prog || wl_plan_from_program(prog, &plan) != 0 || !plan) {
        if (prog)
            wirelog_program_free(prog);
        FAIL("plan generation failed");
        return;
    }
    if (wl_session_create(wl_backend_columnar(), plan, 1, &first) != 0
        || !first) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("first session create failed");
        return;
    }
    owner = COL_SESSION(first)->memory_governor;
    wl_columnar_memory_governor_ref_retain(owner);
    wl_session_destroy(first);
    retained = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(owner));
    /* Drop this test's reference so the table is the only holder.  The
     * owner must not be touched after this point: the rebind frees it. */
    wl_columnar_memory_governor_ref_release(owner);
    owner = NULL;
    if (retained == 0
        || wl_session_create(wl_backend_columnar(), plan, 1, &second) != 0
        || !second) {
        if (second)
            wl_session_destroy(second);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("second session create failed after the owner was released");
        return;
    }
    next = COL_SESSION(second)->memory_governor;
    wl_columnar_memory_governor_ref_retain(next);
    wl_session_destroy(second);
    wl_plan_free(plan);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(next)) != retained) {
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(next);
        FAIL("intern table was not rebound to the next session's governor");
        return;
    }
    wirelog_program_free(prog);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(next)) != 0) {
        wl_columnar_memory_governor_ref_release(next);
        FAIL("wirelog_program_free did not release the rebound reservation");
        return;
    }
    wl_columnar_memory_governor_ref_release(next);
    PASS();
}

/* Issue #1469: a governor reference that outlives its session, as a live
 * wirelog_result_t holds one, keeps the table with that governor: the next
 * session gets EBUSY and does not take the bytes; once that reference is
 * released the following session rebinds. */
static void
test_intern_rebind_waits_for_last_holder(void)
{
    TEST("session: a surviving governor holder keeps the intern table");
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(
        "edge(1, 2).\n"
        "path(x, y) :- edge(x, y).\n", &err);
    wl_plan_t *plan = NULL;
    wl_session_t *sess = NULL;
    wl_columnar_memory_governor_ref_t *holder = NULL;
    wl_columnar_memory_governor_ref_t *next = NULL;
    uint64_t retained;
    if (!prog || wl_plan_from_program(prog, &plan) != 0 || !plan) {
        if (prog)
            wirelog_program_free(prog);
        FAIL("plan generation failed");
        return;
    }
    if (wl_session_create(wl_backend_columnar(), plan, 1, &sess) != 0
        || !sess) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("first session create failed");
        return;
    }
    /* Stand-in for a result handle: retains the session's governor and
     * survives the session. */
    holder = COL_SESSION(sess)->memory_governor;
    wl_columnar_memory_governor_ref_retain(holder);
    wl_session_destroy(sess);
    sess = NULL;
    retained = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(holder));
    if (retained == 0
        || wl_session_create(wl_backend_columnar(), plan, 1, &sess) != 0
        || !sess) {
        if (sess)
            wl_session_destroy(sess);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(holder);
        FAIL("second session create failed while the holder survived");
        return;
    }
    next = COL_SESSION(sess)->memory_governor;
    wl_columnar_memory_governor_ref_retain(next);
    wl_session_destroy(sess);
    sess = NULL;
    /* The held governor kept the table; the new one never took it. */
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(holder)) != retained
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(next)) != 0) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(holder);
        wl_columnar_memory_governor_ref_release(next);
        FAIL("a surviving holder did not keep the intern table");
        return;
    }
    wl_columnar_memory_governor_ref_release(next);
    next = NULL;
    /* The holder goes away: the following session rebinds. */
    wl_columnar_memory_governor_ref_release(holder);
    holder = NULL;
    if (wl_session_create(wl_backend_columnar(), plan, 1, &sess) != 0
        || !sess) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("third session create failed after the holder was released");
        return;
    }
    next = COL_SESSION(sess)->memory_governor;
    wl_columnar_memory_governor_ref_retain(next);
    wl_session_destroy(sess);
    wl_plan_free(plan);
    if (wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(next)) != retained) {
        wirelog_program_free(prog);
        wl_columnar_memory_governor_ref_release(next);
        FAIL("the session after the last holder did not rebind the table");
        return;
    }
    wirelog_program_free(prog);
    wl_columnar_memory_governor_ref_release(next);
    PASS();
}

/*
 * Test: create a session and destroy it without crash.
 */
static void
test_session_create_destroy_impl(const wl_compute_backend_t *backend)
{
    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl b(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x), b(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(backend, ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    wl_col_session_t *col_session = COL_SESSION(session);
    uint64_t expected_registry_bytes = WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        * sizeof(col_diff_arr_entry_t);
    wl_mem_ledger_snapshot_t ledger;
    wl_mem_ledger_snapshot(&col_session->mem_ledger, &ledger);
    if (!col_session->diff_arr_entries
        || col_session->diff_arr_count != 0
        || col_session->diff_arr_cap != WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        || col_session->diff_arr_registry_reserved_bytes
        != expected_registry_bytes
        || ledger.subsys_bytes[WL_MEM_SUBSYS_ARRANGEMENT]
        < expected_registry_bytes) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("controlled differential registry was not pre-admitted");
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

static void
test_session_create_destroy(void)
{
    TEST("session(columnar): create and destroy");
    test_session_create_destroy_impl(wl_backend_columnar());
}

static void
test_session_nonjoin_skips_diff_registry_admission(void)
{
    TEST("session: non-JOIN plan skips differential registry admission");
    wl_plan_t *plan = build_plan(".decl input(x: int64)\n"
            ".decl output(x: int64)\n"
            "output(x) :- input(x).\n");
    wl_session_t *session = NULL;
    if (!plan || wl_session_create(wl_backend_columnar(), plan, 1,
        &session) != 0 || !session) {
        if (plan)
            wl_plan_free(plan);
        FAIL("session fixture");
        return;
    }
    wl_col_session_t *col_session = COL_SESSION(session);
    bool skipped = !col_session->diff_arr_entries
        && col_session->diff_arr_count == 0 && col_session->diff_arr_cap == 0
        && col_session->diff_arr_registry_reserved_bytes == 0
        && col_session->diff_arr_registry_metadata_reserved_bytes == 0;
    wl_session_destroy(session);
    wl_plan_free(plan);
    if (!skipped) {
        FAIL("unrelated plan retained a differential registry reservation");
        return;
    }
    PASS();
}

static void
test_session_preallocates_registry_for_join_candidates(void)
{
    TEST("session: differential registry covers all JOIN candidates");
    wl_plan_t *plan = build_plan(
        ".decl a(x: int64)\n"
        ".decl b(x: int64)\n"
        ".decl c(x: int64)\n"
        ".decl d(x: int64)\n"
        ".decl e(x: int64)\n"
        ".decl f(x: int64)\n"
        ".decl output(x: int64)\n"
        "output(x) :- a(x), b(x), c(x), d(x), e(x), f(x).\n");
    wl_session_t *session = NULL;
    if (!plan || wl_session_create(wl_backend_columnar(), plan, 1,
        &session) != 0 || !session) {
        if (plan)
            wl_plan_free(plan);
        FAIL("session fixture");
        return;
    }
    wl_col_session_t *columnar = COL_SESSION(session);
    bool admitted = columnar->diff_arr_entries
        && columnar->diff_arr_cap > WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_registry_reserved_bytes
        == (uint64_t)columnar->diff_arr_cap
        * sizeof(*columnar->diff_arr_entries);
    wl_session_destroy(session);
    wl_plan_free(plan);
    if (!admitted) {
        FAIL("JOIN candidate registry did not pre-admit its full capacity");
        return;
    }
    PASS();
}

static wl_columnar_memory_governor_ref_t *enforcing_governor(uint64_t usable);

static void
test_diff_registry_growth_admission(void)
{
    TEST("differential registry growth admits overlap and fails closed");
#define REGISTRY_CHECK(c, m) do { if (!(c)) { failure = (m); goto cleanup; \
                                  } } while (0)
    static const char source[] =
        ".decl a(x: int64)\n"
        ".decl b(x: int64)\n"
        ".decl c(x: int64)\n"
        ".decl d(x: int64)\n"
        ".decl e(x: int64)\n"
        ".decl oa(x: int64)\n"
        ".decl ob(x: int64)\n"
        ".decl oc(x: int64)\n"
        ".decl od(x: int64)\n"
        ".decl oe(x: int64)\n"
        "oa(x) :- a(x).\n"
        "ob(x) :- b(x).\n"
        "oc(x) :- c(x).\n"
        "od(x) :- d(x).\n"
        "oe(x) :- e(x).\n";
    static const char *const names[] = { "a", "b", "c", "d", "e" };
    wl_plan_t *plan = NULL;
    wl_session_t *session = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *memory_ref = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_col_session_t *columnar = NULL;
    wl_columnar_memory_governor_t *governor = NULL;
    bool control_active = false;
    uint64_t usable_before = UINT64_MAX;
    uint64_t registry_reserved_before_destroy = 0;
    uint64_t reserved_before_destroy = 0;
    uint32_t key_col = 0;
    int64_t value = 1;
    const char *failure = NULL;

    plan = build_plan(source);
    memory_ref = enforcing_governor(UINT64_MAX);
    REGISTRY_CHECK(plan && memory_ref, "fixture");
    REGISTRY_CHECK(wl_evaluation_control_create(0, &control) == 0,
        "control creation");
    wl_session_options_init(&options);
    options.memory_governor = memory_ref;
    options.evaluation_control = control;
    REGISTRY_CHECK(wl_session_create_with_options(wl_backend_columnar(),
        plan, 1, &options, &session) == 0 && session, "session creation");
    columnar = COL_SESSION(session);
    governor = wl_columnar_memory_governor_ref_get(memory_ref);
    usable_before = atomic_load_explicit(&governor->usable_bytes,
            memory_order_acquire);
    for (uint32_t i = 0; i < sizeof(names) / sizeof(names[0]); i++)
        REGISTRY_CHECK(wl_session_insert(session, names[i], &value, 1, 1)
            == 0, "source insertion");

    for (uint32_t i = 0; i < WL_DIFF_ARR_REGISTRY_INITIAL_CAP; i++) {
        col_rel_t *rel = session_find_rel(columnar, names[i]);
        REGISTRY_CHECK(rel && col_session_get_diff_arrangement(columnar,
            names[i], rel, &key_col, 1, NULL), "initial registry entry");
    }
    REGISTRY_CHECK(columnar->diff_arr_cap == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP,
        "initial capacity fixture");

    col_diff_arr_entry_t *old_entries = columnar->diff_arr_entries;
    uint64_t old_registry_bytes = columnar->diff_arr_registry_reserved_bytes;
    uint64_t old_metadata_bytes =
        columnar->diff_arr_registry_metadata_reserved_bytes;
    uint64_t old_reserved = wl_columnar_memory_reserved(governor);
    wl_mem_ledger_snapshot_t old_ledger;
    wl_mem_ledger_snapshot(&columnar->mem_ledger, &old_ledger);
    uint64_t old_ledger_bytes =
        old_ledger.subsys_bytes[WL_MEM_SUBSYS_ARRANGEMENT];
    uint64_t grown_registry_bytes;
    REGISTRY_CHECK(wl_columnar_memory_size_mul(2u
        * WL_DIFF_ARR_REGISTRY_INITIAL_CAP,
        sizeof(*columnar->diff_arr_entries), &grown_registry_bytes),
        "growth size");

    const void *owner = session->operation_admission;
    REGISTRY_CHECK(wl_evaluation_control_begin(control, owner) == 0,
        "controlled attempt begin");
    control_active = true;
    col_rel_t *fifth = session_find_rel(columnar, "e");
    wl_columnar_arrangement_diff_txn_t txn = { 0 };
    int rc = wl_columnar_arrangement_diff_txn_begin(columnar, "e", fifth,
            &key_col, 1, &txn);
    REGISTRY_CHECK(rc == ENOTSUP
        && columnar->diff_arr_entries == old_entries
        && columnar->diff_arr_cap == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP,
        "controlled attempt did not fail closed before growth");
    REGISTRY_CHECK(wl_evaluation_control_finish(control, owner, rc, 0)
        == ENOTSUP,
        "controlled attempt finish");
    control_active = false;
    REGISTRY_CHECK(wl_columnar_memory_reserved(governor) == old_reserved,
        "controlled refusal changed reservation");

    REGISTRY_CHECK(old_reserved <= UINT64_MAX - grown_registry_bytes,
        "short growth threshold overflow");
    atomic_store_explicit(&governor->usable_bytes,
        old_reserved + grown_registry_bytes - 1u, memory_order_release);
    int status = 0;
    REGISTRY_CHECK(!col_session_get_diff_arrangement(columnar, "e", fifth,
        &key_col, 1, &status) && status == ENOSPC
        && columnar->diff_arr_entries == old_entries
        && columnar->diff_arr_cap == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && wl_columnar_memory_reserved(governor) == old_reserved
        && columnar->diff_arr_registry_reserved_bytes == old_registry_bytes
        && columnar->diff_arr_registry_metadata_reserved_bytes
        == old_metadata_bytes,
        "one-byte-short overlap admission changed the registry");
    wl_mem_ledger_snapshot_t after_denial;
    wl_mem_ledger_snapshot(&columnar->mem_ledger, &after_denial);
    REGISTRY_CHECK(after_denial.subsys_bytes[WL_MEM_SUBSYS_ARRANGEMENT]
        == old_ledger_bytes, "denied growth changed arrangement ledger");
    atomic_store_explicit(&governor->usable_bytes, usable_before,
        memory_order_release);

#if defined(WL_TEST_ALLOC_WRAP)
    fail_calloc_size = (size_t)grown_registry_bytes;
    status = 0;
    REGISTRY_CHECK(!col_session_get_diff_arrangement(columnar, "e", fifth,
        &key_col, 1, &status) && status == ENOMEM && fail_calloc_size == 0
        && columnar->diff_arr_entries == old_entries
        && columnar->diff_arr_cap == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && wl_columnar_memory_reserved(governor) == old_reserved,
        "allocator failure did not roll back growth reservation");
#endif

    REGISTRY_CHECK(old_reserved <= UINT64_MAX - grown_registry_bytes,
        "exact growth threshold overflow");
    atomic_store_explicit(&governor->usable_bytes,
        old_reserved + grown_registry_bytes, memory_order_release);
    status = 0;
    REGISTRY_CHECK(!col_session_get_diff_arrangement(columnar, "e", fifth,
        &key_col, 1, &status) && status == ENOSPC
        && columnar->diff_arr_entries != old_entries
        && columnar->diff_arr_cap
        == 2u * WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_registry_reserved_bytes
        == grown_registry_bytes
        && columnar->diff_arr_registry_metadata_reserved_bytes
        == old_metadata_bytes
        && columnar->diff_arr_registry_reservation.bytes
        == grown_registry_bytes + old_metadata_bytes,
        "exact overlap fit did not publish only the grown registry");
    uint64_t grown_reserved = wl_columnar_memory_reserved(governor);
    REGISTRY_CHECK(grown_reserved == old_reserved
        + grown_registry_bytes - old_registry_bytes,
        "old registry credit did not follow the storage swap");

    uint64_t fifth_metadata_bytes = strlen("e") + 1u + sizeof(key_col);
    REGISTRY_CHECK(grown_reserved <= UINT64_MAX - fifth_metadata_bytes,
        "metadata threshold overflow");
    atomic_store_explicit(&governor->usable_bytes,
        grown_reserved + fifth_metadata_bytes - 1u, memory_order_release);
    status = 0;
    REGISTRY_CHECK(!col_session_get_diff_arrangement(columnar, "e", fifth,
        &key_col, 1, &status) && status == ENOSPC
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_registry_metadata_reserved_bytes
        == old_metadata_bytes
        && wl_columnar_memory_reserved(governor) == grown_reserved,
        "one-byte-short entry metadata admission changed the registry");

#if defined(WL_TEST_ALLOC_WRAP)
    atomic_store_explicit(&governor->usable_bytes, usable_before,
        memory_order_release);
    fail_malloc_size = sizeof(key_col);
    status = 0;
    REGISTRY_CHECK(!col_session_get_diff_arrangement(columnar, "e", fifth,
        &key_col, 1, &status) && status == ENOMEM && fail_malloc_size == 0
        && columnar->diff_arr_count == WL_DIFF_ARR_REGISTRY_INITIAL_CAP
        && columnar->diff_arr_registry_metadata_reserved_bytes
        == old_metadata_bytes
        && wl_columnar_memory_reserved(governor) == grown_reserved,
        "entry key allocation failure leaked admitted metadata");
#endif
    atomic_store_explicit(&governor->usable_bytes, usable_before,
        memory_order_release);
    REGISTRY_CHECK(col_session_get_diff_arrangement(columnar, "e", fifth,
        &key_col, 1, &status) && columnar->diff_arr_count
        == WL_DIFF_ARR_REGISTRY_INITIAL_CAP + 1u
        && columnar->diff_arr_registry_metadata_reserved_bytes
        == old_metadata_bytes + fifth_metadata_bytes,
        "registry entry creation after admission failed");

cleanup:
#if defined(WL_TEST_ALLOC_WRAP)
    fail_calloc_size = 0;
    fail_malloc_size = 0;
#endif
    if (governor && control_active)
        (void)wl_evaluation_control_finish(control,
            session ? session->operation_admission : NULL, EFAULT, 0);
    if (governor)
        atomic_store_explicit(&governor->usable_bytes, usable_before,
            memory_order_release);
    if (columnar && !failure) {
        registry_reserved_before_destroy =
            columnar->diff_arr_registry_reservation.bytes;
        reserved_before_destroy = wl_columnar_memory_reserved(governor);
    }
    if (session)
        wl_session_destroy(session);
    if (plan)
        wl_plan_free(plan);
    if (memory_ref && !failure
        && (registry_reserved_before_destroy > reserved_before_destroy
        || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(memory_ref))
        > reserved_before_destroy - registry_reserved_before_destroy))
        failure = "registry cleanup leaked governor reservation";
    if (control)
        wl_evaluation_control_release(control);
    if (memory_ref)
        wl_columnar_memory_governor_ref_release(memory_ref);
#undef REGISTRY_CHECK
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
}

static void
test_session_create_destroy_columnar(void)
{
    TEST("session(columnar): create and destroy (duplicate check)");
    test_session_create_destroy_impl(wl_backend_columnar());
}

static void
test_session_create_with_options(void)
{
    TEST("session: internal host options are accepted");
    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    wl_session_options_t options;
    wl_session_t *session = NULL;
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }
    wl_session_options_init(&options);
    /* Invalid on every host, but safe: providers must fall back to advisory. */
    options.windows_job_handle = (void *)(uintptr_t)1;
    int rc = wl_session_create_with_options(wl_backend_columnar(), ffi, 1,
            &options, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session options creation failed");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/* ======================================================================== */
/* Issue #1473: injected governor and create-time admission                 */
/* ======================================================================== */

static wl_columnar_memory_governor_ref_t *
enforcing_governor(uint64_t usable)
{
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = usable;
    resolution.usable_bytes = usable;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    return wl_columnar_memory_governor_ref_create(&resolution);
}

static uint64_t
reserved_on(wl_columnar_memory_governor_ref_t *ref)
{
    return wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(ref));
}

/* Bytes a session admits for the program's intern table when it attaches
 * the table (#1431), measured with a throwaway governor and detached again
 * so the table is free for the session under test. */
static int
probe_intern_bytes(wl_intern_t *intern, uint64_t *out)
{
    wl_columnar_memory_governor_ref_t *probe
        = enforcing_governor(UINT64_MAX / 4u);
    int rc;
    if (!probe)
        return -1;
    rc = wl_intern_attach_memory_governor(intern, probe);
    if (rc == 0) {
        *out = reserved_on(probe);
        rc = wl_intern_detach_memory_governor(intern, probe);
        if (rc == 0 && reserved_on(probe) != 0)
            rc = -1;
    }
    wl_columnar_memory_governor_ref_release(probe);
    return rc;
}

/* Bytes the session's fixed compound arena admits at creation, using the
 * same shape col_session_create_internal builds (seed, default_gen_cap and
 * the library-default epoch count; like the budget tests this assumes
 * WIRELOG_COMPOUND_MAX_EPOCHS is unset in the test environment). */
static int
probe_compound_bytes(uint64_t *out)
{
    wl_columnar_memory_governor_ref_t *probe
        = enforcing_governor(UINT64_MAX / 4u);
    wl_compound_arena_t *arena;
    int rc = 0;
    if (!probe)
        return -1;
    /* Match session creation, including the ref-owned admission context. */
    arena = wl_arena_compound_arena_create_managed_ref(0x53455353u,
            4096u, 0u, probe);
    if (!arena) {
        rc = -1;
    } else {
        *out = reserved_on(probe);
        wl_compound_arena_free(arena);
        if (reserved_on(probe) != 0)
            rc = -1;
    }
    wl_columnar_memory_governor_ref_release(probe);
    return rc;
}

/* A fact-free program: nothing but the create-time floor (intern table plus
 * fixed compound arena; the delta pool and eval arena degrade to malloc) is
 * admitted at session creation. */
static const char *INJECTED_GOVERNOR_SRC
    = ".decl edge(x: int64, y: int64)\n"
    ".decl path(x: int64, y: int64)\n"
    "path(x, y) :- edge(x, y).\n";

static void
test_session_injected_governor_admission(void)
{
    wirelog_error_t err;
    wirelog_program_t *prog = NULL;
    wl_plan_t *plan = NULL;
    wl_session_t *session = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    wl_columnar_memory_reservation_t token;
    wl_mem_ledger_snapshot_t ledger;
    uint64_t intern_bytes = 0;
    uint64_t compound_bytes = 0;
    uint64_t descriptor_bytes = 0;
    int rc;

    TEST("session(#1473): injected governor denies below the intern floor");
    prog = wirelog_parse_string(INJECTED_GOVERNOR_SRC, &err);
    if (!prog || wl_plan_from_program(prog, &plan) != 0 || !plan) {
        if (prog)
            wirelog_program_free(prog);
        FAIL("plan generation failed");
        return;
    }
    /* The overflow case below needs more than 16 intern bytes so that the
     * pre-reserved total overflows instead of being merely denied. */
    if (probe_intern_bytes(plan->intern, &intern_bytes) != 0
        || intern_bytes <= 16u || probe_compound_bytes(&compound_bytes) != 0
        || compound_bytes == 0) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("could not measure the create-time floor");
        return;
    }
    for (uint32_t i = 0; i < plan->edb_count; i++)
        descriptor_bytes += sizeof(col_rel_t)
            + strlen(plan->edb_relations[i]) + 1u;

    /* The whole intern table is admitted transactionally; one byte short
     * fails creation before anything else is charged and leaves the
     * caller's reference untouched (LSan proves the refcount). */
    ref = enforcing_governor(intern_bytes - 1u);
    wl_session_options_init(&options);
    options.memory_governor = ref;
    session = NULL;
    rc = ref ? wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) : -1;
    if (!ref || rc != WL_INTERN_ERR_MEMORY_BUDGET || session != NULL
        || reserved_on(ref) != 0) {
        if (session)
            wl_session_destroy(session);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("intern-floor denial did not fail creation with budget status");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    /* The intern table fits but the compound arena does not: creation fails
     * and the oom path detaches the table it attached. */
    TEST("session(#1473): injected governor denies below the compound floor");
    ref = enforcing_governor(intern_bytes + 16u * sizeof(col_rel_t *)
            + compound_bytes - 1u);
    options.memory_governor = ref;
    session = NULL;
    rc = ref ? wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) : -1;
    if (!ref || rc != WL_ERR_MEMORY_BUDGET || session != NULL
        || reserved_on(ref) != 0) {
        if (session)
            wl_session_destroy(session);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("compound-floor denial did not fail creation with budget status");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    const uint64_t registry_bytes = 16u * sizeof(col_rel_t *);
    TEST("session(#1929): relation registry denies one byte below exact fit");
    ref = enforcing_governor(intern_bytes + registry_bytes - 1u);
    options.memory_governor = ref;
    session = NULL;
    rc = ref ? wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) : -1;
    if (!ref || rc != WL_ERR_MEMORY_BUDGET || session != NULL
        || reserved_on(ref) != 0) {
        if (session)
            wl_session_destroy(session);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("registry denial did not roll back session creation");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    /* Exact fit includes the EDB descriptor/name alongside the existing
     * intern, compound and both session registry floors. Destroy releases
     * everything but the program-owned intern reservation. */
    TEST("session(#1473): injected governor admits the exact floor");
    ref = enforcing_governor(intern_bytes + compound_bytes
            + registry_bytes + descriptor_bytes);
    options.memory_governor = ref;
    session = NULL;
    rc = ref ? wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) : -1;
    if (rc == 0 && session)
        wl_mem_ledger_snapshot(&COL_SESSION(session)->mem_ledger, &ledger);
    if (!ref || rc != 0 || !session
        || COL_SESSION(session)->memory_governor != ref
        || wl_session_memory_governor(session)
        != wl_columnar_memory_governor_ref_get(ref)
        || reserved_on(ref) != intern_bytes + compound_bytes
        + registry_bytes + descriptor_bytes
        || ledger.total_budget != intern_bytes + compound_bytes
        + registry_bytes + descriptor_bytes) {
        if (session)
            wl_session_destroy(session);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("exact-fit creation did not use the injected governor");
        return;
    }
    wl_session_destroy(session);
    if (reserved_on(ref) != intern_bytes) {
        wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("destroy did not leave exactly the intern reservation");
        return;
    }
    wl_plan_free(plan);
    wirelog_program_free(prog);
    prog = NULL;
    plan = NULL;
    if (reserved_on(ref) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("program free did not release the intern reservation");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    /* Arithmetic overflow of the governor total is EOVERFLOW, not ENOMEM. */
    TEST("session(#1473): injected governor overflow fails with EOVERFLOW");
    prog = wirelog_parse_string(INJECTED_GOVERNOR_SRC, &err);
    if (!prog || wl_plan_from_program(prog, &plan) != 0 || !plan) {
        if (prog)
            wirelog_program_free(prog);
        FAIL("plan generation failed");
        return;
    }
    ref = enforcing_governor(UINT64_MAX);
    wl_columnar_memory_reservation_init(&token);
    if (!ref || wl_columnar_memory_reserve_checked(
            wl_columnar_memory_governor_ref_get(ref), UINT64_MAX - 16u,
            &token) != WL_COLUMNAR_MEMORY_ADMISSION_OK) {
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("overflow fixture setup failed");
        return;
    }
    options.memory_governor = ref;
    session = NULL;
    rc = wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session);
    if (rc != EOVERFLOW || session != NULL
        || reserved_on(ref) != UINT64_MAX - 16u) {
        if (session)
            wl_session_destroy(session);
        (void)wl_columnar_memory_release(&token);
        wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("governor overflow did not fail creation with EOVERFLOW");
        return;
    }
    (void)wl_columnar_memory_release(&token);
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    /* The test-only per-thread default stands in for options on the
     * option-less creators used by the public facades. */
    TEST("session(#1473): thread default options reach option-less create");
    ref = enforcing_governor(intern_bytes - 1u);
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    session = NULL;
    rc = ref ? wl_session_create(wl_backend_columnar(), plan, 1, &session)
        : -1;
    wl_session_testhook_set_default_options(NULL);
    if (!ref || rc != WL_INTERN_ERR_MEMORY_BUDGET || session != NULL
        || reserved_on(ref) != 0
        || wl_session_testhook_default_options() != NULL) {
        if (session)
            wl_session_destroy(session);
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("thread default options were not applied");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    session = NULL;
    rc = wl_session_create(wl_backend_columnar(), plan, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("clearing the thread default did not restore resolution");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

#ifdef _WIN32
/*
 * The provider and session plumbing must be tested with a real Job Object,
 * not only with injected resolver fields.  The session borrows the handle
 * during creation, so closing the caller's handle before destruction also
 * verifies that the session does not retain or close it.
 */
static void
test_session_windows_job_options(void)
{
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits;
    HANDLE job = NULL;
    char *saved_budget = NULL;
    size_t saved_budget_len = 0;
    wl_plan_t *plan = NULL;
    wl_session_t *session = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_t *governor;
    const uint64_t expected_budget = UINT64_C(512) * 1024 * 1024;
    int ok = 0;

    TEST("session: real Windows Job Object memory source");
    if (_dupenv_s(&saved_budget, &saved_budget_len,
        "WIRELOG_MEMORY_BUDGET") != 0)
        saved_budget = NULL;
    /* An explicit environment budget intentionally has precedence. */
    if (_putenv_s("WIRELOG_MEMORY_BUDGET", "") != 0) {
        FAIL("could not clear WIRELOG_MEMORY_BUDGET");
        goto cleanup;
    }

    job = CreateJobObjectW(NULL, NULL);
    if (!job) {
        FAIL("CreateJobObjectW failed");
        goto cleanup;
    }
    memset(&limits, 0, sizeof(limits));
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY;
    limits.ProcessMemoryLimit = (SIZE_T)expected_budget;
    if (!SetInformationJobObject(job, JobObjectExtendedLimitInformation,
        &limits, sizeof(limits))) {
        FAIL("SetInformationJobObject failed");
        goto cleanup;
    }

    plan = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!plan) {
        FAIL("could not generate Job Object test plan");
        goto cleanup;
    }
    wl_session_options_init(&options);
    options.windows_job_handle = (void *)job;
    if (wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session) != 0 || !session) {
        FAIL("session creation with Job Object failed");
        goto cleanup;
    }

    /* The session must have completed its synchronous probe by now. */
    CloseHandle(job);
    job = NULL;
    governor = wl_session_memory_governor(session);
    if (!governor
        || governor->source != WL_COLUMNAR_MEMORY_SOURCE_WINDOWS_JOB
        || governor->mode != WL_COLUMNAR_MEMORY_MODE_ENFORCING
        || governor->budget_bytes != expected_budget) {
        FAIL("session did not enforce the Job Object memory source");
        goto cleanup;
    }
    ok = 1;

cleanup:
    if (job)
        CloseHandle(job);
    if (session)
        wl_session_destroy(session);
    if (plan)
        wl_plan_free(plan);
    if (saved_budget)
        _putenv_s("WIRELOG_MEMORY_BUDGET", saved_budget);
    else
        _putenv_s("WIRELOG_MEMORY_BUDGET", "");
    free(saved_budget);
    if (ok)
        PASS();
}
#endif

/*
 * Test: num_workers > 1 is rejected.
 */
static void
test_session_create_multi_worker_rejected(void)
{
    TEST("session: multi-worker accepted");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 2, &session);
    wl_plan_free(ffi);

    if (rc == 0 && session) {
        wl_session_destroy(session);
        PASS();
    } else {
        FAIL("multi-worker session creation should succeed");
    }
}

/*
 * Test: initial step produces all results as diff=+1.
 * Datalog: r(X,Y,Z) :- a(X,Y), b(Y,Z).
 * EDB: a={(1,2)}, b={(2,3)}
 * Expected delta: r(1,2,3) with diff=+1
 */
static void
test_session_step_initial_delta(void)
{
    TEST("session: initial step produces diff=+1 deltas");

    wl_plan_t *ffi = build_plan(".decl a(x: int32, y: int32)\n"
            ".decl b(y: int32, z: int32)\n"
            ".decl r(x: int32, y: int32, z: int32)\n"
            "r(x, y, z) :- a(x, y), b(y, z).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    /* Set delta callback */
    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wl_session_set_delta_cb(session, collect_delta, &deltas);

    /* Insert EDB facts */
    int64_t a_data[] = { 1, 2 };
    rc = wl_session_insert(session, "a", a_data, 1, 2);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("insert a failed");
        return;
    }

    int64_t b_data[] = { 2, 3 };
    rc = wl_session_insert(session, "b", b_data, 1, 2);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("insert b failed");
        return;
    }

    /* Step: should produce delta r(1,2,3) with diff=+1 */
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("session_step failed");
        return;
    }

    int64_t expected[] = { 1, 2, 3 };
    if (!has_delta(&deltas, "r", expected, 3, +1)) {
        char msg[128];
        snprintf(msg, sizeof(msg),
            "expected r(1,2,3) diff=+1, got %d deltas total",
            deltas.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (count_deltas(&deltas, "r", +1) != 1) {
        char msg[128];
        snprintf(msg, sizeof(msg), "expected exactly 1 positive delta, got %d",
            count_deltas(&deltas, "r", +1));
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: incremental insert + step produces only new derivations.
 * After initial step (r(1,2,3)), insert a=(1,4), b=(4,5).
 * Second step should produce exactly r(1,4,5) with diff=+1.
 */
static void
test_session_step_incremental_delta(void)
{
    TEST("session: incremental step produces only new deltas");

    wl_plan_t *ffi = build_plan(".decl a(x: int32, y: int32)\n"
            ".decl b(y: int32, z: int32)\n"
            ".decl r(x: int32, y: int32, z: int32)\n"
            "r(x, y, z) :- a(x, y), b(y, z).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wl_session_set_delta_cb(session, collect_delta, &deltas);

    /* Initial data */
    int64_t a1[] = { 1, 2 };
    int64_t b1[] = { 2, 3 };
    wl_session_insert(session, "a", a1, 1, 2);
    wl_session_insert(session, "b", b1, 1, 2);
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("first step failed");
        return;
    }

    /* Reset collector for second step */
    memset(&deltas, 0, sizeof(deltas));

    /* Insert new facts */
    int64_t a2[] = { 1, 4 };
    int64_t b2[] = { 4, 5 };
    wl_session_insert(session, "a", a2, 1, 2);
    wl_session_insert(session, "b", b2, 1, 2);
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("second step failed");
        return;
    }

    /* Should have exactly r(1,4,5) with diff=+1 */
    int64_t expected[] = { 1, 4, 5 };
    if (!has_delta(&deltas, "r", expected, 3, +1)) {
        char msg[128];
        snprintf(msg, sizeof(msg),
            "expected r(1,4,5) diff=+1, got %d deltas total",
            deltas.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (count_deltas(&deltas, "r", +1) != 1) {
        char msg[128];
        snprintf(msg, sizeof(msg), "expected exactly 1 positive delta, got %d",
            count_deltas(&deltas, "r", +1));
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: step with no changes produces zero delta callbacks.
 */
static void
test_session_step_no_change(void)
{
    TEST("session: step with no changes produces no deltas");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wl_session_set_delta_cb(session, collect_delta, &deltas);

    /* Insert and step once */
    int64_t a_data[] = { 10 };
    wl_session_insert(session, "a", a_data, 1, 1);
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("first step failed");
        return;
    }

    /* Reset collector, step again with no changes */
    memset(&deltas, 0, sizeof(deltas));
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("second step failed");
        return;
    }

    if (deltas.count != 0) {
        char msg[64];
        snprintf(msg, sizeof(msg), "expected 0 deltas, got %d", deltas.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/* ======================================================================== */
/* RED Tests: remove and snapshot (require TASK 1-3 for GREEN)             */
/* ======================================================================== */

/*
 * Test: direct removal admits a writer before reading or compacting storage.
 */
static void
test_session_remove_admission(void)
{
    TEST("session: direct removal is admission-safe");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }
    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    int64_t value[] = { 1 };
    if (rc != 0 || !session
        || wl_session_insert(session, "a", value, 1, 1) != 0) {
        if (session)
            wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("session setup failed");
        return;
    }

    col_rel_t *source = NULL;
    for (uint32_t i = 0; i < COL_SESSION(session)->nrels; i++) {
        if (strcmp(COL_SESSION(session)->rels[i]->name, "a") == 0) {
            source = COL_SESSION(session)->rels[i];
            break;
        }
    }
    wl_columnar_source_access_reader_t reader = { 0 };
    uint64_t generation = source ? source->view_generation : 0;
    uint32_t rows = source ? source->nrows : 0;
    if (!source
        || wl_columnar_source_access_reader_acquire(
            &source->source_access, &reader) != 0
        || wl_session_remove(session, "a", value, 1, 1) != EBUSY
        || source->nrows != rows
        || source->view_generation != generation
        || wl_columnar_source_access_reader_release(&reader) != 0
        || wl_session_remove(session, "a", value, 1, 1) != 0
        || source->nrows != 0) {
        if (reader.owner)
            (void)wl_columnar_source_access_reader_release(&reader);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("direct removal was not admission-safe");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: removal is refused while a live storage alias borrows the source.
 *
 * A shared view borrows the source column buffers directly.  Removal
 * rewrites those buffers in place, so it must be refused with EBUSY while
 * any alias is outstanding, and must leave the source untouched.  The
 * check runs for both the direct and the delta-seeded removal path.
 */
static void
test_session_remove_rejects_live_alias(bool with_delta_cb)
{
    TEST(with_delta_cb
        ? "session: incremental removal refuses a live storage alias"
        : "session: direct removal refuses a live storage alias");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }
    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (rc == 0 && session && with_delta_cb)
        wl_session_set_delta_cb(session, collect_delta, &deltas);
    int64_t value[] = { 1 };
    if (rc != 0 || !session
        || wl_session_insert(session, "a", value, 1, 1) != 0) {
        if (session)
            wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("session setup failed");
        return;
    }

    col_rel_t *source = NULL;
    for (uint32_t i = 0; i < COL_SESSION(session)->nrels; i++) {
        if (strcmp(COL_SESSION(session)->rels[i]->name, "a") == 0) {
            source = COL_SESSION(session)->rels[i];
            break;
        }
    }
    col_rel_t *view = col_rel_new_auto("alias_view", 1);
    if (!source || !view) {
        col_rel_destroy(view);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("alias setup failed");
        return;
    }

    uint64_t generation = source->storage_generation;
    uint32_t rows = source->nrows;
    if (col_rel_install_shared_view(view, source) != 0
        || source->storage_alias_borrows != 1
        || wl_session_remove(session, "a", value, 1, 1) != EBUSY
        || source->nrows != rows
        || source->storage_generation != generation
        || source->storage_alias_borrows != 1) {
        col_rel_destroy(view);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("removal ignored a live storage alias");
        return;
    }

    /* Releasing the alias re-admits the removal. */
    if (col_rel_storage_alias_release(view) != 0
        || source->storage_alias_borrows != 0
        || wl_session_remove(session, "a", value, 1, 1) != 0
        || source->nrows != 0) {
        col_rel_destroy(view);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("removal stayed blocked after the alias was released");
        return;
    }
    col_rel_destroy(view);
    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: remove a tuple and step produces diff=-1 delta.
 *
 * RED: currently fails because dd_session_remove returns -1 (not implemented).
 * GREEN: after TASK 2+3 wire wl_dd_session_remove through the vtable.
 */
static void
test_session_remove_single_delta(void)
{
    TEST("session: remove tuple produces diff=-1 delta");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wl_session_set_delta_cb(session, collect_delta, &deltas);

    /* Insert a=(1) and step: establishes r(1) */
    int64_t a_data[] = { 1 };
    rc = wl_session_insert(session, "a", a_data, 1, 1);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("insert failed");
        return;
    }
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("first step failed");
        return;
    }

    /* Reset and remove a=(1) */
    memset(&deltas, 0, sizeof(deltas));
    col_rel_t *source = NULL;
    for (uint32_t i = 0; i < COL_SESSION(session)->nrels; i++) {
        if (strcmp(COL_SESSION(session)->rels[i]->name, "a") == 0) {
            source = COL_SESSION(session)->rels[i];
            break;
        }
    }
    wl_columnar_source_access_reader_t reader = { 0 };
    uint32_t rows_before = source ? source->nrows : 0;
    if (!source
        || wl_columnar_source_access_reader_acquire(
            &source->source_access, &reader) != 0
        || wl_session_remove(session, "a", a_data, 1, 1) != EBUSY
        || source->nrows != rows_before
        || wl_columnar_source_access_reader_release(&reader) != 0) {
        if (reader.owner)
            (void)wl_columnar_source_access_reader_release(&reader);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("incremental removal was not admission-safe");
        return;
    }
    rc = wl_session_remove(session, "a", a_data, 1, 1);
    if (rc != 0) {
        char msg[64];
        snprintf(msg, sizeof(msg), "remove returned %d (expected 0)", rc);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    /* Step: should produce r(1) diff=-1 */
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("second step failed");
        return;
    }

    int64_t expected[] = { 1 };
    if (!has_delta(&deltas, "r", expected, 1, -1)) {
        char msg[128];
        snprintf(msg, sizeof(msg), "expected r(1) diff=-1, got %d total deltas",
            deltas.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (count_deltas(&deltas, "r", -1) != 1) {
        char msg[128];
        snprintf(msg, sizeof(msg), "expected exactly 1 retraction, got %d",
            count_deltas(&deltas, "r", -1));
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: remove of non-existent tuple is a no-op (no crash, rc=0).
 *
 * RED: currently fails because dd_session_remove returns -1.
 * GREEN: after TASK 2+3 remove returns 0 and produces no phantom deltas.
 */
static void
test_session_remove_nonexistent(void)
{
    TEST("session: remove non-existent tuple is no-op");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    /* Remove a=(99) which was never inserted */
    int64_t a_data[] = { 99 };
    rc = wl_session_remove(session, "a", a_data, 1, 1);
    if (rc != 0) {
        char msg[64];
        snprintf(msg, sizeof(msg), "remove returned %d (expected 0)", rc);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

static col_rel_t *
test_session_relation(wl_session_t *session, const char *name)
{
    wl_col_session_t *sess = COL_SESSION(session);
    for (uint32_t i = 0; i < sess->nrels; i++) {
        if (sess->rels[i] && sess->rels[i]->name
            && strcmp(sess->rels[i]->name, name) == 0)
            return sess->rels[i];
    }
    return NULL;
}

static void
test_session_remove_bulk_transaction(void)
{
    TEST("session: bulk direct remove stages distinct matches atomically");
    const int64_t initial[] = { 1, 1, 2, 1 };
    const int64_t requests[] = { 1, 1 };
    const int64_t missing[] = { 99 };
    wl_plan_t *plan = build_plan(".decl a(x: int32)\n");
    wl_session_t *session = NULL;
    if (!plan || wl_session_create(wl_backend_columnar(), plan, 1,
        &session) != 0 || wl_session_insert(session, "a", initial, 4, 1) != 0) {
        if (session)
            wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("session setup failed");
        return;
    }
    col_rel_t *rel = test_session_relation(session, "a");
    wl_col_session_t *sess = COL_SESSION(session);
    if (!rel || col_rel_enable_timestamps(rel) != 0) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("timestamp relation setup failed");
        return;
    }
    for (uint32_t i = 0; i < 4; i++) {
        rel->timestamps[i].iteration = 10u + i;
        rel->timestamps[i].multiplicity = (int64_t)i + 1;
    }
    rel->base_nrows = 3;
    rel->sorted_nrows = 4;
    rel->run_count = 2;
    rel->run_ends[0] = 2;
    rel->run_ends[1] = 4;
    rel->dedup_slots = (uint64_t *)calloc(8, sizeof(*rel->dedup_slots));
    if (!rel->dedup_slots) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("dedup metadata setup failed");
        return;
    }
    rel->dedup_cap = 8;
    rel->dedup_count = 1;
    rel->dedup_slots[0] = 123;

    if (wl_session_remove(session, "a", requests, 2, 1) != 0
        || rel->nrows != 2 || rel->columns[0][0] != 2
        || rel->columns[0][1] != 1 || rel->timestamps[0].iteration != 12
        || rel->timestamps[0].multiplicity != 3
        || rel->timestamps[1].iteration != 13
        || rel->timestamps[1].multiplicity != 4
        || rel->base_nrows != 1 || rel->sorted_nrows != 0
        || rel->run_count != 0 || rel->run_ends[0] != 0
        || rel->dedup_slots != NULL || rel->dedup_cap != 0
        || rel->dedup_count != 0 || !sess->pending_input_change) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("duplicate requests did not consume distinct rows atomically");
        return;
    }

    uint64_t view_generation = rel->view_generation;
    sess->pending_input_change = false;
    sess->snapshot_stable_valid = true;
    if (wl_session_remove(session, "a", missing, 1, 1) != 0
        || rel->nrows != 2 || rel->columns[0][0] != 2
        || rel->columns[0][1] != 1
        || rel->timestamps[0].iteration != 12
        || rel->view_generation != view_generation
        || sess->pending_input_change || !sess->snapshot_stable_valid) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("missing remove request changed published state");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(plan);
    PASS();
}

static void
test_session_remove_incremental_batch_transaction(void)
{
    TEST(
        "session: incremental remove preserves and accumulates pending retractions");
    const int64_t a_initial[] = { 1, 1 };
    const int64_t b_initial[] = { 9 };
    const int64_t one[] = { 1 };
    const int64_t nine[] = { 9 };
    const int64_t missing[] = { 99 };
    wl_plan_t *plan = build_plan(".decl a(x: int32)\n"
            ".decl b(x: int32)\n"
            ".decl ra(x: int32)\n"
            ".decl rb(x: int32)\n"
            "ra(x) :- a(x).\n"
            "rb(x) :- b(x).\n");
    wl_session_t *session = NULL;
    delta_collector_t deltas = { 0 };
    if (!plan || wl_session_create(wl_backend_columnar(), plan, 1,
        &session) != 0 || wl_session_insert(session, "a", a_initial, 2, 1) != 0
        || wl_session_insert(session, "b", b_initial, 1, 1) != 0
        || wl_session_step(session) != 0) {
        if (session)
            wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("incremental removal setup failed");
        return;
    }
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    if (wl_session_step(session) != 0) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("initial incremental epoch failed");
        return;
    }
    memset(&deltas, 0, sizeof(deltas));
    col_rel_t *a = test_session_relation(session, "a");
    col_rel_t *b = test_session_relation(session, "b");
    if (!a || !b || col_rel_enable_timestamps(a) != 0) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("timestamp relation setup failed");
        return;
    }
    a->timestamps[0].iteration = 21;
    a->timestamps[1].iteration = 22;
    if (wl_session_remove(session, "a", one, 1, 1) != 0
        || a->nrows != 1 || a->columns[0][0] != 1
        || wl_session_remove(session, "a", one, 1, 1) != 0
        || a->nrows != 0) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("same-relation removals did not commit");
        return;
    }
    col_rel_t *pending = test_session_relation(session, "$r$a");
    uint32_t pending_rows = pending ? pending->nrows : 0;
    uint32_t pending_epoch = COL_SESSION(session)->outer_epoch;
    if (!pending || pending_rows != 2
        || !pending->timestamps || pending->timestamps[0].iteration != 21
        || pending->timestamps[1].iteration != 22
        || wl_session_remove(session, "b", missing, 1, 1) != 0
        || test_session_relation(session, "$r$a") != pending
        || pending->nrows != pending_rows
        || COL_SESSION(session)->outer_epoch != pending_epoch
        || wl_session_remove(session, "b", nine, 1, 1) != EBUSY
        || b->nrows != 1 || b->columns[0][0] != 9
        || test_session_relation(session, "$r$a") != pending
        || pending->nrows != pending_rows
        || COL_SESSION(session)->last_removed_relation == NULL
        || strcmp(COL_SESSION(session)->last_removed_relation, "a") != 0) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL(
            "pending retraction was lost or cross-relation removal mutated state");
        return;
    }
    if (wl_session_step(session) != 0
        || !has_delta(&deltas, "ra", one, 1, -1)
        || count_deltas(&deltas, "ra", -1) != 1
        || count_deltas(&deltas, "rb", -1) != 0
        || COL_SESSION(session)->last_removed_relation != NULL
        || test_session_relation(session, "$r$a") != NULL) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("accumulated same-relation retraction did not publish once");
        return;
    }
    memset(&deltas, 0, sizeof(deltas));
    if (wl_session_remove(session, "b", nine, 1, 1) != 0
        || b->nrows != 0 || wl_session_step(session) != 0
        || !has_delta(&deltas, "rb", nine, 1, -1)
        || count_deltas(&deltas, "rb", -1) != 1) {
        wl_session_destroy(session);
        wl_plan_free(plan);
        FAIL("cross-relation removal did not succeed after pending step");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(plan);
    PASS();
}

static bool
test_session_remove_alias_borrow_case(bool incremental)
{
    const int64_t rows[] = { 1, 2, 3 };
    const int64_t remove_row[] = { 2 };
    wl_plan_t *ffi = NULL;
    wl_session_t *session = NULL;
    col_rel_t *alias = NULL;
    col_rel_t *input = NULL;
    col_rel_t *derived = NULL;
    wl_col_session_t *sess = NULL;
    delta_collector_t deltas = { 0 };
    uint32_t before_nrels = 0;
    uint32_t before_outer_epoch = 0;
    uint32_t before_input_rows = 0;
    uint32_t before_derived_rows = 0;
    uint32_t before_input_base = 0;
    uint32_t before_delta_count = 0;
    uint64_t before_input_view = 0;
    uint64_t before_input_storage = 0;
    uint64_t before_derived_view = 0;
    uint64_t before_derived_storage = 0;
    const char *before_last_inserted = NULL;
    const char *before_last_removed = NULL;
    bool before_pending = false;
    bool before_pending_full = false;
    bool before_snapshot_stable = false;
    bool before_delta_seeded = false;
    bool before_retraction_seeded = false;
    bool before_rdelta_present = false;
    bool before_d_delta_present = false;
    bool ok = false;
    int rc;

    ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi)
        goto cleanup;
    rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session)
        goto cleanup;
    if (incremental)
        wl_session_set_delta_cb(session, collect_delta, &deltas);
    rc = wl_session_insert(session, "a", rows, 3, 1);
    if (rc == 0)
        rc = wl_session_step(session);
    if (rc != 0)
        goto cleanup;

    sess = COL_SESSION(session);
    input = test_session_relation(session, "a");
    derived = test_session_relation(session, "r");
    if (!input || !derived || input->nrows != 3 || derived->nrows != 3)
        goto cleanup;
    alias = col_rel_new_auto("test_alias_a", input->ncols);
    if (!alias || col_rel_install_shared_view(alias, input) != 0)
        goto cleanup;

    before_nrels = sess->nrels;
    before_outer_epoch = sess->outer_epoch;
    before_input_rows = input->nrows;
    before_derived_rows = derived->nrows;
    before_input_base = input->base_nrows;
    before_input_view = input->view_generation;
    before_input_storage = input->storage_generation;
    before_derived_view = derived->view_generation;
    before_derived_storage = derived->storage_generation;
    before_last_inserted = sess->last_inserted_relation;
    before_last_removed = sess->last_removed_relation;
    before_pending = sess->pending_input_change;
    before_pending_full = sess->pending_full_input_eval;
    before_snapshot_stable = sess->snapshot_stable_valid;
    before_delta_seeded = sess->delta_seeded;
    before_retraction_seeded = sess->retraction_seeded;
    before_delta_count = (uint32_t)deltas.count;
    before_rdelta_present = test_session_relation(session, "$r$a") != NULL;
    before_d_delta_present = test_session_relation(session, "$d$a") != NULL;

    rc = wl_session_remove(session, "a", remove_row, 1, 1);
    if (rc != EBUSY || input->storage_alias_borrows != 1
        || input->nrows != before_input_rows
        || input->columns[0][0] != rows[0]
        || input->columns[0][1] != rows[1]
        || input->columns[0][2] != rows[2]
        || derived->nrows != before_derived_rows
        || derived->columns[0][0] != rows[0]
        || derived->columns[0][1] != rows[1]
        || derived->columns[0][2] != rows[2]
        || input->base_nrows != before_input_base
        || input->view_generation != before_input_view
        || input->storage_generation != before_input_storage
        || derived->view_generation != before_derived_view
        || derived->storage_generation != before_derived_storage
        || sess->nrels != before_nrels
        || sess->outer_epoch != before_outer_epoch
        || sess->last_inserted_relation != before_last_inserted
        || sess->last_removed_relation != before_last_removed
        || sess->pending_input_change != before_pending
        || sess->pending_full_input_eval != before_pending_full
        || sess->snapshot_stable_valid != before_snapshot_stable
        || sess->delta_seeded != before_delta_seeded
        || sess->retraction_seeded != before_retraction_seeded
        || (uint32_t)deltas.count != before_delta_count
        || (test_session_relation(session, "$r$a") != NULL)
        != before_rdelta_present
        || (test_session_relation(session, "$d$a") != NULL)
        != before_d_delta_present)
        goto cleanup;

    col_rel_destroy(alias);
    alias = NULL;
    if (input->storage_alias_borrows != 0)
        goto cleanup;
    rc = wl_session_remove(session, "a", remove_row, 1, 1);
    if (rc != 0 || input->nrows != 2 || input->columns[0][0] != rows[0]
        || input->columns[0][1] != rows[2])
        goto cleanup;
    if (incremental) {
        col_rel_t *rdelta = test_session_relation(session, "$r$a");
        if (!rdelta || rdelta->nrows != 1
            || rdelta->columns[0][0] != remove_row[0]
            || sess->nrels != before_nrels + 1u
            || sess->last_removed_relation != input->name)
            goto cleanup;
    } else if (sess->nrels != before_nrels
        || test_session_relation(session, "$r$a") != NULL) {
        goto cleanup;
    }
    ok = true;

cleanup:
    if (alias)
        col_rel_destroy(alias);
    if (session)
        wl_session_destroy(session);
    if (ffi)
        wl_plan_free(ffi);
    return ok;
}

static void
test_session_remove_live_alias(void)
{
    TEST(
        "session: direct removal rejects a live storage alias transactionally");
    if (!test_session_remove_alias_borrow_case(false)) {
        FAIL("direct alias-blocked removal changed state or retry failed");
        return;
    }
    PASS();

    TEST(
        "session: incremental removal rejects a live storage alias transactionally");
    if (!test_session_remove_alias_borrow_case(true)) {
        FAIL("incremental alias-blocked removal changed state or retry failed");
        return;
    }
    PASS();
}

static void
test_session_remove_wide_alias_before_allocation(void)
{
    TEST("session: direct removal rejects wide live aliases before allocation");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n");
    wl_session_t *session = NULL;
    col_rel_t *wide = NULL;
    col_rel_t *alias = NULL;
    int64_t remove_row[COL_STACK_MAX + 1u] = { 0 };
    int rc = ffi ? wl_session_create(wl_backend_columnar(), ffi, 1, &session)
                 : ENOMEM;
    if (rc != 0 || !session)
        goto fail;

    wide = col_rel_new_auto("wide", COL_STACK_MAX + 1u);
    alias = col_rel_new_auto("wide_alias", COL_STACK_MAX + 1u);
    if (!wide || !alias || session_add_rel(COL_SESSION(session), wide) != 0)
        goto fail;
    wide = NULL;
    if (col_rel_install_shared_view(alias,
        test_session_relation(session, "wide")) != 0)
        goto fail;

#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = true;
#endif
    rc = wl_session_remove(session, "wide", remove_row, 1,
            COL_STACK_MAX + 1u);
#ifdef WL_TEST_ALLOC_WRAP
    bool allocation_was_not_attempted = fail_next_alloc;
    fail_next_alloc = false;
    if (rc != EBUSY || !allocation_was_not_attempted)
        goto fail;
#else
    if (rc != EBUSY)
        goto fail;
#endif

    col_rel_destroy(alias);
    alias = NULL;
    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
    return;

fail:
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (alias)
        col_rel_destroy(alias);
    if (wide)
        col_rel_destroy(wide);
    if (session)
        wl_session_destroy(session);
    if (ffi)
        wl_plan_free(ffi);
    FAIL("wide alias removal attempted allocation or did not return EBUSY");
}

static void
test_session_remove_reader_exclusion(void)
{
    TEST("session: removal is excluded while a source reader is active");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }
    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }
    int64_t a_data[] = { 1, 2, 3 };
    rc = wl_session_insert(session, "a", a_data, 3, 1);
    if (rc == 0)
        rc = wl_session_step(session);
    col_rel_t *rel = test_session_relation(session, "a");
    if (rc != 0 || !rel) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("insert or relation lookup failed");
        return;
    }
    uint32_t before_rows = rel->nrows;
    uint64_t before_view = rel->view_generation;
    int64_t before_value = rel->columns[0][1];
    wl_columnar_source_access_reader_t reader = { 0 };
    if (col_rel_source_reader_acquire(rel, &reader) != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("reader acquisition failed");
        return;
    }
    rc = wl_session_remove(session, "a", &a_data[1], 1, 1);
    int release_rc = col_rel_source_reader_release(&reader);
    if (rc != EBUSY || release_rc != 0
        || rel->nrows != before_rows
        || rel->view_generation != before_view
        || rel->columns[0][1] != before_value) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("reader-blocked plain removal was not transactional");
        return;
    }
    rc = wl_session_remove(session, "a", &a_data[1], 1, 1);
    if (rc != 0 || rel->nrows != before_rows - 1u
        || rel->columns[0][1] != 3) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("plain removal retry failed");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

static void
test_session_remove_incremental_reader_exclusion(void)
{
    TEST(
        "session: incremental removal is excluded while a source reader is active");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }
    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }
    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    int64_t value = 7;
    rc = wl_session_insert(session, "a", &value, 1, 1);
    col_rel_t *rel = test_session_relation(session, "a");
    if (rc != 0 || !rel) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("insert or relation lookup failed");
        return;
    }
    uint32_t before_rows = rel->nrows;
    uint32_t before_nrels = COL_SESSION(session)->nrels;
    wl_columnar_source_access_reader_t reader = { 0 };
    if (col_rel_source_reader_acquire(rel, &reader) != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("reader acquisition failed");
        return;
    }
    rc = wl_session_remove(session, "a", &value, 1, 1);
    int release_rc = col_rel_source_reader_release(&reader);
    if (rc != EBUSY || release_rc != 0 || rel->nrows != before_rows
        || COL_SESSION(session)->nrels != before_nrels
        || test_session_relation(session, "$r$a") != NULL) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("reader-blocked incremental removal changed session state");
        return;
    }
    rc = wl_session_remove(session, "a", &value, 1, 1);
    if (rc != 0 || rel->nrows != 0
        || test_session_relation(session, "$r$a") == NULL) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("incremental removal retry failed");
        return;
    }
    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

static void
test_session_full_idb_clear_reader_exclusion(void)
{
    TEST("session: full IDB clear is transactional across source owners");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl b(x: int32)\n"
            ".decl r(x: int32)\n"
            ".decl s(x: int32)\n"
            "r(x) :- a(x).\n"
            "s(x) :- b(x).\n");
    wl_session_t *session = NULL;
    tuple_collector_t tuples = { 0 };
    tuple_collector_t retry_tuples = { 0 };
    wl_columnar_source_access_reader_t reader = { 0 };
    bool reader_active = false;
    col_rel_t *reader_owner = NULL;
    col_rel_t *r = NULL;
    col_rel_t *s = NULL;
    col_rel_t *a = NULL;
    col_rel_t *b = NULL;
    wl_col_session_t *sess = NULL;
    uint32_t before_r_rows = 0;
    uint32_t before_s_rows = 0;
    uint32_t before_a_rows = 0;
    uint32_t before_b_rows = 0;
    int64_t before_r_value = 0;
    int64_t before_s_value = 0;
    int64_t before_a_first = 0;
    int64_t before_a_last = 0;
    int64_t before_b_first = 0;
    int64_t before_b_last = 0;
    uint64_t before_r_view_generation = 0;
    uint64_t before_s_view_generation = 0;
    uint64_t before_r_storage_generation = 0;
    uint64_t before_s_storage_generation = 0;
    uint64_t before_a_view_generation = 0;
    uint64_t before_b_view_generation = 0;
    uint64_t before_a_storage_generation = 0;
    uint64_t before_b_storage_generation = 0;
    uint32_t before_tuple_count = 0;
    uint32_t before_outer_epoch = 0;
    const char *before_last_inserted = NULL;
    const char *before_last_removed = NULL;
    bool before_pending_input_change = false;
    bool before_pending_full_input_eval = false;
    bool before_snapshot_stable_valid = false;
    bool before_delta_seeded = false;
    bool before_retraction_seeded = false;
    int rc = 0;
    const char *failure = NULL;

    if (!ffi) {
        failure = "could not generate FFI plan";
        goto cleanup;
    }
    rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        failure = "session_create failed";
        goto cleanup;
    }

    int64_t a_initial = 1;
    int64_t b_initial = 2;
    rc = wl_session_insert(session, "a", &a_initial, 1, 1);
    if (rc == 0)
        rc = wl_session_insert(session, "b", &b_initial, 1, 1);
    if (rc == 0)
        rc = wl_session_snapshot(session, collect_tuple, &tuples);
    if (rc != 0) {
        failure = "initial IDB snapshot failed";
        goto cleanup;
    }

    r = test_session_relation(session, "r");
    s = test_session_relation(session, "s");
    a = test_session_relation(session, "a");
    b = test_session_relation(session, "b");
    sess = COL_SESSION(session);
    col_rel_t *r_owner = NULL;
    col_rel_t *s_owner = NULL;
    uint32_t r_plan_pos = UINT32_MAX;
    uint32_t s_plan_pos = UINT32_MAX;
    if (!a || !b || !r || !s
        || col_rel_storage_owner_resolve(r, &r_owner) != 0
        || col_rel_storage_owner_resolve(s, &s_owner) != 0
        || r_owner == s_owner) {
        failure = "could not resolve source and distinct IDB owners";
        goto cleanup;
    }

    uint32_t plan_pos = 0;
    for (uint32_t si = 0; si < sess->plan->stratum_count; si++) {
        const wl_plan_stratum_t *sp = &sess->plan->strata[si];
        for (uint32_t ri = 0; ri < sp->relation_count; ri++, plan_pos++) {
            if (strcmp(sp->relations[ri].name, "r") == 0)
                r_plan_pos = plan_pos;
            if (strcmp(sp->relations[ri].name, "s") == 0)
                s_plan_pos = plan_pos;
        }
    }
    if (r_plan_pos >= s_plan_pos) {
        failure = "test plan does not place r before s";
        goto cleanup;
    }

    if (r->nrows != 1u || s->nrows != 1u
        || a->nrows != 1u || b->nrows != 1u
        || r->ncols != 1u || s->ncols != 1u
        || a->ncols != 1u || b->ncols != 1u) {
        failure = "initial source or IDB targets were not as expected";
        goto cleanup;
    }
    before_r_rows = r->nrows;
    before_s_rows = s->nrows;
    before_a_rows = a->nrows;
    before_b_rows = b->nrows;
    before_r_value = r->columns[0][0];
    before_s_value = s->columns[0][0];
    before_a_first = a->columns[0][0];
    before_a_last = before_a_first;
    before_b_first = b->columns[0][0];
    before_b_last = before_b_first;
    before_r_view_generation = r->view_generation;
    before_s_view_generation = s->view_generation;
    before_r_storage_generation = r->storage_generation;
    before_s_storage_generation = s->storage_generation;
    before_a_view_generation = a->view_generation;
    before_b_view_generation = b->view_generation;
    before_a_storage_generation = a->storage_generation;
    before_b_storage_generation = b->storage_generation;

    /* The plan visits s after r.  Holding s's reader ensures a clear that
     * mutates targets in plan order cannot leave r changed before it notices
     * the later owner is busy. */
    reader_owner = s_owner;
    rc = col_rel_source_reader_acquire(reader_owner, &reader);
    if (rc != 0) {
        failure = "reader acquisition on an IDB owner failed";
        goto cleanup;
    }
    reader_active = true;

    int64_t a_next = 3;
    int64_t b_next = 4;
    rc = wl_session_insert(session, "a", &a_next, 1, 1);
    if (rc == 0)
        rc = wl_session_insert(session, "b", &b_next, 1, 1);
    if (rc != 0) {
        failure = "source updates for full IDB clear setup failed";
        goto cleanup;
    }
    before_a_rows = a->nrows;
    before_b_rows = b->nrows;
    before_a_first = a->columns[0][0];
    before_b_first = b->columns[0][0];
    before_a_view_generation = a->view_generation;
    before_b_view_generation = b->view_generation;
    before_a_storage_generation = a->storage_generation;
    before_b_storage_generation = b->storage_generation;
    before_tuple_count = (uint32_t)tuples.count;
    before_outer_epoch = sess->outer_epoch;
    before_last_inserted = sess->last_inserted_relation;
    before_last_removed = sess->last_removed_relation;
    before_pending_input_change = sess->pending_input_change;
    before_pending_full_input_eval = sess->pending_full_input_eval;
    before_snapshot_stable_valid = sess->snapshot_stable_valid;
    before_delta_seeded = sess->delta_seeded;
    before_retraction_seeded = sess->retraction_seeded;
    before_a_last = a->columns[0][a->nrows - 1u];
    before_b_last = b->columns[0][b->nrows - 1u];
    rc = wl_session_snapshot(session, collect_tuple, &tuples);
    if (rc != EBUSY) {
        failure =
            "full IDB clear did not return EBUSY for a later owner reader";
        goto cleanup;
    }
    if ((uint32_t)tuples.count != before_tuple_count
        || a->nrows != before_a_rows
        || b->nrows != before_b_rows
        || a->columns[0][0] != before_a_first
        || a->columns[0][a->nrows - 1u] != before_a_last
        || b->columns[0][0] != before_b_first
        || b->columns[0][b->nrows - 1u] != before_b_last
        || sess->outer_epoch != before_outer_epoch
        || sess->last_inserted_relation != before_last_inserted
        || sess->last_removed_relation != before_last_removed
        || sess->pending_input_change != before_pending_input_change
        || sess->pending_full_input_eval != before_pending_full_input_eval
        || sess->snapshot_stable_valid != before_snapshot_stable_valid
        || sess->delta_seeded != before_delta_seeded
        || sess->retraction_seeded != before_retraction_seeded) {
        failure = "reader-blocked full clear changed input state";
        goto cleanup;
    }
    if (r->nrows != before_r_rows || s->nrows != before_s_rows
        || r->columns[0][0] != before_r_value
        || s->columns[0][0] != before_s_value
        || r->view_generation != before_r_view_generation
        || s->view_generation != before_s_view_generation
        || r->storage_generation != before_r_storage_generation
        || s->storage_generation != before_s_storage_generation
        || a->view_generation != before_a_view_generation
        || b->view_generation != before_b_view_generation
        || a->storage_generation != before_a_storage_generation
        || b->storage_generation != before_b_storage_generation
        || r_owner->storage_generation != before_r_storage_generation
        || s_owner->storage_generation != before_s_storage_generation) {
        failure = "reader-blocked full clear changed an IDB relation";
        goto cleanup;
    }

cleanup:
    if (reader_active) {
        int release_rc = col_rel_source_reader_release(&reader);
        reader_active = false;
        if (!failure && release_rc != 0)
            failure = "source reader release failed";
    }
    if (!failure && session) {
        rc = wl_session_snapshot(session, collect_tuple, &retry_tuples);
        if (rc != 0 || retry_tuples.count != 4
            || !has_tuple(&retry_tuples, "r", (int64_t[]){ 1 }, 1)
            || !has_tuple(&retry_tuples, "r", (int64_t[]){ 3 }, 1)
            || !has_tuple(&retry_tuples, "s", (int64_t[]){ 2 }, 1)
            || !has_tuple(&retry_tuples, "s", (int64_t[]){ 4 }, 1))
            failure = "full IDB snapshot retry failed after reader release";
    }
    if (session)
        wl_session_destroy(session);
    if (ffi)
        wl_plan_free(ffi);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
}

/*
 * Test: snapshot on empty session returns 0 tuples with rc=0.
 */
static void
test_session_snapshot_empty(void)
{
    TEST("session: snapshot of empty session returns 0 tuples");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    tuple_collector_t tuples;
    memset(&tuples, 0, sizeof(tuples));
    rc = wl_session_snapshot(session, collect_tuple, &tuples);
    if (rc != 0) {
        char msg[64];
        snprintf(msg, sizeof(msg), "snapshot returned %d (expected 0)", rc);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (tuples.count != 0) {
        char msg[64];
        snprintf(msg, sizeof(msg), "expected 0 tuples, got %d", tuples.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: snapshot after insert+step reflects current derived state.
 *
 * RED: currently fails because dd_session_snapshot uses empty batch worker.
 * GREEN: after TASK 2+3 snapshot reads from persistent session state.
 */
static void
test_session_snapshot_after_insert(void)
{
    TEST("session: snapshot reflects current derived state");

    wl_plan_t *ffi = build_plan(".decl a(x: int32, y: int32)\n"
            ".decl b(y: int32, z: int32)\n"
            ".decl r(x: int32, y: int32, z: int32)\n"
            "r(x, y, z) :- a(x, y), b(y, z).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    /* Insert a=(1,2), b=(2,3) and step */
    int64_t a_data[] = { 1, 2 };
    int64_t b_data[] = { 2, 3 };
    wl_session_insert(session, "a", a_data, 1, 2);
    wl_session_insert(session, "b", b_data, 1, 2);
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("step failed");
        return;
    }

    /* Snapshot: should contain r(1,2,3) */
    tuple_collector_t tuples;
    memset(&tuples, 0, sizeof(tuples));
    rc = wl_session_snapshot(session, collect_tuple, &tuples);
    if (rc != 0) {
        char msg[64];
        snprintf(msg, sizeof(msg), "snapshot returned %d (expected 0)", rc);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    int64_t expected[] = { 1, 2, 3 };
    if (!has_tuple(&tuples, "r", expected, 3)) {
        char msg[128];
        snprintf(msg, sizeof(msg),
            "expected r(1,2,3) in snapshot, got %d tuples total",
            tuples.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (tuples.count != 1) {
        char msg[64];
        snprintf(msg, sizeof(msg), "expected exactly 1 tuple, got %d",
            tuples.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/*
 * Test: duplicate insert of the same tuple produces exactly one positive delta.
 * DD set semantics via consolidate should not double-count.
 */
static void
test_session_duplicate_insert(void)
{
    TEST("session: duplicate insert produces single positive delta");

    wl_plan_t *ffi = build_plan(".decl a(x: int32)\n"
            ".decl r(x: int32)\n"
            "r(x) :- a(x).\n");
    if (!ffi) {
        FAIL("could not generate FFI plan");
        return;
    }

    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0 || !session) {
        wl_plan_free(ffi);
        FAIL("session_create failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wl_session_set_delta_cb(session, collect_delta, &deltas);

    /* Insert a=(5) twice before stepping */
    int64_t a_data[] = { 5 };
    wl_session_insert(session, "a", a_data, 1, 1);
    wl_session_insert(session, "a", a_data, 1, 1);

    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("step failed");
        return;
    }

    int64_t expected[] = { 5 };
    if (!has_delta(&deltas, "r", expected, 1, +1)) {
        char msg[128];
        snprintf(msg, sizeof(msg), "expected r(5) diff=+1, got %d deltas total",
            deltas.count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (count_deltas(&deltas, "r", +1) != 1) {
        char msg[128];
        snprintf(msg, sizeof(msg),
            "expected exactly 1 positive delta (set semantics), got %d",
            count_deltas(&deltas, "r", +1));
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/* ======================================================================== */
/* TEST: Transitive Closure Insert (RED phase - will FAIL)                 */
/* ======================================================================== */

static void
test_session_tc_insert(void)
{
    TEST("session: transitive closure insert test (recursive iterate)");

    /* Program:
       tc(X, Y) :- edge(X, Y).
       tc(X, Z) :- edge(X, Y), tc(Y, Z).
     */
    wl_plan_t *ffi = build_plan(".decl edge(x: int32, y: int32)\n"
            ".decl tc(x: int32, y: int32)\n"
            "tc(X, Y) :- edge(X, Y).\n"
            "tc(X, Z) :- edge(X, Y), tc(Y, Z).\n");

    if (!ffi) {
        FAIL("failed to parse TC program");
        return;
    }

    /* Create persistent session */
    wl_session_t *session = NULL;
    int rc = wl_session_create(wl_backend_columnar(), ffi, 1, &session);
    if (rc != 0) {
        wl_plan_free(ffi);
        FAIL("session creation failed");
        return;
    }

    /* Setup delta collector */
    delta_collector_t deltas = { 0 };
    wl_session_set_delta_cb(session, collect_delta, &deltas);

    /* Step 1: Insert edge(1,2), edge(2,3) */
    int64_t edge_12[] = { 1, 2 };
    int64_t edge_23[] = { 2, 3 };
    wl_session_insert(session, "edge", edge_12, 1, 2);
    wl_session_insert(session, "edge", edge_23, 1, 2);
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("first step failed");
        return;
    }

    /* Should have TC: (1,2), (2,3), (1,3) */
    if (!has_delta(&deltas, "tc", (int64_t[]){ 1, 2 }, 2, +1)) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("expected tc(1,2) with diff=+1");
        return;
    }
    if (!has_delta(&deltas, "tc", (int64_t[]){ 1, 3 }, 2, +1)) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("expected tc(1,3) with diff=+1 (recursive)");
        return;
    }

    /* Reset for step 2 */
    memset(&deltas, 0, sizeof(deltas));

    /* Step 2: Insert edge(3,4) - should derive tc(1,4), tc(2,4), tc(3,4) */
    int64_t edge_34[] = { 3, 4 };
    wl_session_insert(session, "edge", edge_34, 1, 2);
    rc = wl_session_step(session);
    if (rc != 0) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("second step failed");
        return;
    }

    /* Verify exactly 3 new TC tuples */
    int new_tc_count = count_deltas(&deltas, "tc", +1);
    if (new_tc_count != 3) {
        char msg[128];
        snprintf(msg, sizeof(msg), "expected 3 new TC deltas, got %d",
            new_tc_count);
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL(msg);
        return;
    }

    if (!has_delta(&deltas, "tc", (int64_t[]){ 1, 4 }, 2, +1)
        || !has_delta(&deltas, "tc", (int64_t[]){ 2, 4 }, 2, +1)
        || !has_delta(&deltas, "tc", (int64_t[]){ 3, 4 }, 2, +1)) {
        wl_session_destroy(session);
        wl_plan_free(ffi);
        FAIL("expected tc(1,4), tc(2,4), tc(3,4) deltas");
        return;
    }

    wl_session_destroy(session);
    wl_plan_free(ffi);
    PASS();
}

/* ======================================================================== */
/* Main                                                                     */
/* ======================================================================== */

static void
test_snapshot_error_preserves_delta_reader(void)
{
    TEST("snapshot: error cleanup preserves reader-busy delta owners");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE,
                        .relation_name = "missing" };
    wl_plan_relation_t relation = { .name = "output", .ops = &op,
                                    .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    col_rel_t *held = NULL;
    col_rel_t *unregistered = NULL;
    wl_columnar_source_access_reader_t reader = { 0 };
    bool reader_active = false;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    int64_t value = 42;
#define SNAP_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    SNAP_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1, &session)
        == 0, "create");
    sess = COL_SESSION(session);
    SNAP_CHECK(wl_session_insert(session, "input", &value, 1, 1) == 0,
        "insert input");
    const char *names[] = { "$d$free", "$d$held", "survivor" };
    for (uint32_t i = 0; i < 3; i++) {
        unregistered = col_rel_new_auto(names[i], 1);
        SNAP_CHECK(unregistered
            && col_rel_append_row(unregistered, &value) == 0, "delta fixture");
        SNAP_CHECK(session_add_rel(sess, unregistered) == 0, "registration");
        if (i == 1)
            held = unregistered;
        unregistered = NULL;
    }
    SNAP_CHECK(session_rel_build_hash(sess) == 0 && sess->rel_hash_head,
        "lookup hash fixture");
    SNAP_CHECK(col_rel_source_reader_acquire(held, &reader) == 0, "reader");
    reader_active = true;
    uint64_t view = held->view_generation;
    uint64_t storage = held->storage_generation;
    int64_t **columns = held->columns;
    int failed_rc = wl_session_snapshot(session, collect_tuple, &tuples);
    SNAP_CHECK(session_find_rel(sess, "$d$held") == held
        && !session_find_rel(sess, "$d$free")
        && session_find_rel(sess, "survivor") != NULL
        && session_find_rel(sess, "input") != NULL && tuples.count == 0,
        "ownership or compacted lookup lost");
    SNAP_CHECK(failed_rc == EBUSY, "cleanup refusal must take precedence");
    uint32_t nrels = sess->nrels;
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    SNAP_CHECK(session_rel_build_hash(sess) == 0, "rebuild lookup hash");
    SNAP_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY,
        "repeated refusal");
    SNAP_CHECK(session_find_rel(sess, "$d$held") == held
        && held->columns == columns && held->nrows == 1
        && held->columns[0][0] == value && held->view_generation == view
        && held->storage_generation == storage && sess->nrels == nrels
        && tuples.count == 0
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            sess->memory_governor)) == reserved,
        "refusal changed retained state");
    SNAP_CHECK(col_rel_source_reader_release(&reader) == 0, "reader release");
    reader_active = false;
    held = NULL; /* The session owns the relation until cleanup consumes it. */
    SNAP_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == ENOENT,
        "original evaluation error after cleanup");
    SNAP_CHECK(!session_find_rel(sess, "$d$held") && tuples.count == 0,
        "delta not removed after release");
    op.relation_name = "input";
    SNAP_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0,
        "valid plan retry");
    SNAP_CHECK(tuples.count == 1 && strcmp(tuples.relations[0], "output") == 0
        && tuples.ncols[0] == 1 && tuples.rows[0][0] == value,
        "retry differs from exact oracle");
cleanup:
    if (reader_active)
        (void)col_rel_source_reader_release(&reader);
    /* The red baseline drops the registry owner; clean that fixture too. */
    if (held && session_find_rel(sess, "$d$held") != held)
        col_rel_destroy(held);
    col_rel_destroy(unregistered);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef SNAP_CHECK
}

static void
test_recursive_delta_publication_failure(bool allocation_failure)
{
    TEST(allocation_failure
        ? "recursive: delta promotion allocation failure is propagated"
        : "recursive: delta publication preserves reader-busy owner");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relations[] = {
        { .name = "prefix", .delta_name = "$d$prefix", .ops = &op,
          .op_count = 1 },
        { .name = "output", .delta_name = "$d$output", .ops = &op,
          .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = allocation_failure
        ? &relations[1] : relations,
                                  .relation_count = allocation_failure ? 1 : 2,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    col_rel_t *held = NULL;
    col_rel_t *unregistered = NULL;
    wl_columnar_source_access_reader_t reader = { 0 };
    bool reader_active = false;
    const char *failure = NULL;
#define PUB_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PUB_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1, &session) == 0,
        "create");
    sess = COL_SESSION(session);
    if (!allocation_failure) {
        unregistered = col_rel_new_auto("prefix", 1);
        PUB_CHECK(unregistered && session_add_rel(sess, unregistered) == 0,
            "precreate prefix output");
        unregistered = NULL;
    }
    unregistered = col_rel_new_auto("output", 1);
    PUB_CHECK(unregistered && session_add_rel(sess, unregistered) == 0,
        "precreate output");
    unregistered = NULL;
    int64_t marker = 99;
    unregistered = col_rel_new_auto("$d$output", 1);
    PUB_CHECK(unregistered && col_rel_append_row(unregistered, &marker) == 0
        && col_rel_enable_timestamps(unregistered) == 0, "old delta fixture");
    unregistered->timestamps[0].multiplicity = 1;
    PUB_CHECK(session_add_rel(sess, unregistered) == 0, "register old delta");
    held = unregistered;
    unregistered = NULL;
    PUB_CHECK(col_rel_source_reader_acquire(held, &reader) == 0, "reader");
    reader_active = true;
    uint64_t view = held->view_generation;
    uint64_t storage = held->storage_generation;
    int64_t **columns = held->columns;
    col_delta_timestamp_t *timestamps = held->timestamps;
    bool saved_diff = sess->diff_operators_active;
    for (int attempt = 1; attempt <= 2; attempt++) {
        int64_t input = attempt;
        PUB_CHECK(wl_session_insert(session, "input", &input, 1, 1) == 0,
            "insert next input");
#ifdef WL_TEST_ALLOC_WRAP
        /* Output and old delta descriptors already exist. The generated delta
         * uses a pool slot; this allocation is its iteration-1 promotion. */
        if (allocation_failure) {
            if (!reader_active) {
                PUB_CHECK(col_rel_source_reader_acquire(held, &reader) == 0,
                    "reacquire before next promotion");
                reader_active = true;
            }
            release_on_calloc_failure = &reader;
            calloc_reader_release_rc = EINVAL;
        }
        fail_calloc_size = allocation_failure ? sizeof(col_rel_t) : 0;
#endif
        int rc = col_eval_stratum(&stratum, sess, 0);
#ifdef WL_TEST_ALLOC_WRAP
        bool fault_fired = fail_calloc_size == 0;
        fail_calloc_size = 0;
        if (allocation_failure && release_on_calloc_failure == NULL
            && calloc_reader_release_rc == 0)
            reader_active = false;
        PUB_CHECK(fault_fired, "promotion allocation fault did not fire");
        PUB_CHECK(!allocation_failure || (!reader_active
            && calloc_reader_release_rc == 0),
            "promotion reader release failed");
#endif
        PUB_CHECK(rc == (allocation_failure ? ENOMEM : EBUSY)
            && sess->current_iteration == 1,
            "publication failure not propagated");
        PUB_CHECK(session_find_rel(sess, "$d$output") == held
            && held->columns == columns && held->timestamps == timestamps
            && held->nrows == 1 && held->columns[0][0] == marker
            && held->timestamps[0].multiplicity == 1
            && held->view_generation == view &&
            held->storage_generation == storage
            && sess->diff_operators_active == saved_diff,
            "retained owner changed");
        PUB_CHECK(!allocation_failure
            || !wl_columnar_source_access_gate_busy(&held->source_access),
            "old owner is still pinned after allocation failure");
        col_rel_t *output = session_find_rel(sess, "output");
        PUB_CHECK(output && output->nrows == (uint32_t)attempt,
            "partial output count");
        for (int row = 0; row < attempt; row++)
            PUB_CHECK(output->columns[0][row] == row + 1,
                "partial output oracle");
        if (!allocation_failure) {
            col_rel_t *prefix = session_find_rel(sess, "$d$prefix");
            PUB_CHECK(prefix && prefix->nrows == 1
                && prefix->columns[0][0] == attempt,
                "successfully published prefix lost");
        }
        /* The failed delta follows any prefix slot. Resetting the pool does
        * not free its heap payload; destruction must clear that payload. */
        col_rel_t *retired = (col_rel_t *)(sess->delta_pool->slab
            + (allocation_failure ? 0 : sess->delta_pool->slot_size));
        PUB_CHECK(retired->name == NULL && retired->columns == NULL
            && retired->timestamps == NULL, "unpublished delta payload leaked");
    }
    if (reader_active) {
        PUB_CHECK(col_rel_source_reader_release(&reader) == 0, "release");
        reader_active = false;
    }
    held = NULL;
    int64_t input = 3;
    PUB_CHECK(wl_session_insert(session, "input", &input, 1, 1) == 0
        && col_eval_stratum(&stratum, sess, 0) == 0, "retry evaluation");
    col_rel_t *output = session_find_rel(sess, "output");
    PUB_CHECK(output && output->nrows == 3
        && output->columns[0][0] == 1 && output->columns[0][1] == 2
        && output->columns[0][2] == 3 && !session_find_rel(sess, "$d$output")
        && sess->diff_operators_active == saved_diff, "retry exact oracle");
    if (!allocation_failure) {
        col_rel_t *prefix = session_find_rel(sess, "prefix");
        PUB_CHECK(prefix && prefix->nrows == 3 && prefix->columns[0][0] == 1
            && prefix->columns[0][1] == 2 && prefix->columns[0][2] == 3
            && !session_find_rel(sess, "$d$prefix"),
            "prefix retry exact oracle");
    }
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_calloc_size = 0;
    release_on_calloc_failure = NULL;
#endif
    if (reader_active)
        (void)col_rel_source_reader_release(&reader);
    col_rel_destroy(unregistered);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef PUB_CHECK
}

extern void (*wl_columnar_eval_serial_test_after_delta_stamp)(
    wl_col_session_t *, col_rel_t *, col_rel_t *);
static void recursive_delta_after_stamp(wl_col_session_t *, col_rel_t *,
    col_rel_t *);
static bool recursive_delta_stamp_seen;
static col_delta_timestamp_t recursive_delta_first_stamp;
static col_delta_timestamp_t recursive_delta_last_stamp;
static wl_columnar_memory_governor_ref_t *recursive_delta_governor;
static uint32_t recursive_delta_stamp_rows;

static void
test_recursive_nullary_delta_stamping(void)
{
    TEST("recursive: nullary delta reserves timestamp storage");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *input = NULL;
    const char *failure = NULL;
#define NULLARY_CHECK(c, m) do { if (!(c)) { failure = m; goto cleanup; \
                                 } } while (0)
    NULLARY_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    input = col_rel_new_auto("input", 0);
    int64_t marker = 0;
    NULLARY_CHECK(input && col_rel_append_row(input, &marker) == 0
        && session_add_rel(sess, input) == 0, "nullary input");
    input = NULL;
    recursive_delta_stamp_seen = false;
    recursive_delta_stamp_rows = 0;
    wl_columnar_eval_serial_test_after_delta_stamp =
        recursive_delta_after_stamp;
    NULLARY_CHECK(col_eval_stratum(&stratum, sess, 0) == 0,
        "recursive nullary evaluation");
    wl_columnar_eval_serial_test_after_delta_stamp = NULL;
    col_rel_t *published = session_find_rel(sess, "output");
    NULLARY_CHECK(published && published->ncols == 0 && published->nrows == 1,
        "nullary output");
    NULLARY_CHECK(recursive_delta_stamp_seen && recursive_delta_stamp_rows == 1
        && recursive_delta_governor == sess->memory_governor
        && recursive_delta_first_stamp.iteration == 0
        && recursive_delta_first_stamp.stratum == 0
        && recursive_delta_first_stamp.worker == 0
        && recursive_delta_first_stamp.multiplicity == 1,
        "nullary provenance");
cleanup:
    wl_columnar_eval_serial_test_after_delta_stamp = NULL;
    col_rel_destroy(input);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef NULLARY_CHECK
}

extern void (*wl_columnar_eval_serial_test_before_delta_consolidate)(
    wl_col_session_t *, col_rel_t *, col_rel_t *);
extern void (*wl_columnar_eval_serial_test_before_delta_clone)(
    wl_col_session_t *, col_rel_t *);
extern void (*wl_columnar_eval_serial_test_before_delta_timestamps)(
    wl_col_session_t *, col_rel_t *, col_rel_t *);
extern void (*wl_columnar_eval_serial_test_after_delta_stamp)(
    wl_col_session_t *, col_rel_t *, col_rel_t *);
static bool recursive_delta_admission_hit;
static uint64_t recursive_delta_saved_limit;
static wl_columnar_memory_mode_t recursive_delta_saved_mode;
static unsigned recursive_delta_admission_stage;
static col_rel_t *recursive_delta_source;
static uint32_t recursive_delta_source_rows;
static int64_t recursive_delta_source_first;

static void
recursive_delta_force_budget(wl_col_session_t *sess, col_rel_t *source)
{
    recursive_delta_source = source;
    recursive_delta_source_rows = source->nrows;
    recursive_delta_source_first = source->nrows ? source->columns[0][0] : 0;
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    recursive_delta_saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    recursive_delta_saved_mode = budget->mode;
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&budget->usable_bytes,
        wl_columnar_memory_reserved(budget), memory_order_relaxed);
    recursive_delta_admission_hit = true;
}

static void
recursive_delta_deny_before_consolidate(wl_col_session_t *sess,
    col_rel_t *source, col_rel_t *delta)
{
    (void)delta;
    if (recursive_delta_admission_stage == 3)
        recursive_delta_force_budget(sess, source);
}

static void
recursive_delta_deny_before_clone(wl_col_session_t *sess, col_rel_t *source)
{
    if (recursive_delta_admission_stage != 1)
        return;
    recursive_delta_source = source;
    recursive_delta_source_rows = source->nrows;
    recursive_delta_source_first = source->nrows ? source->columns[0][0] : 0;
    recursive_delta_force_budget(sess, source);
}

static void
recursive_delta_deny_before_timestamps(wl_col_session_t *sess,
    col_rel_t *source, col_rel_t *delta)
{
    if (recursive_delta_admission_stage != 2)
        return;
    recursive_delta_source = source;
    recursive_delta_source_rows = source->nrows;
    recursive_delta_source_first = source->nrows ? source->columns[0][0] : 0;
    recursive_delta_force_budget(sess, source);
}

static void
recursive_delta_after_stamp(wl_col_session_t *sess, col_rel_t *source,
    col_rel_t *delta)
{
    (void)source;
    recursive_delta_stamp_seen = true;
    recursive_delta_stamp_rows = delta->nrows;
    if (delta->nrows) {
        recursive_delta_first_stamp = delta->timestamps[0];
        recursive_delta_last_stamp = delta->timestamps[delta->nrows - 1];
    }
    recursive_delta_governor = delta->memory_governor;
    if (recursive_delta_governor != sess->memory_governor)
        recursive_delta_governor = NULL;
}

static void
test_recursive_delta_admission_retry(unsigned stage)
{
    TEST("recursive: delta admission refusal preserves retry state");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relations[] = {
        { .name = "prefix", .delta_name = "$d$prefix", .ops = &op,
          .op_count = 1 },
        { .name = "output", .delta_name = "$d$output", .ops = &op,
          .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *output_rel = NULL;
    col_rel_t *old_delta = NULL;
    col_rel_t *prefix_rel = NULL;
    col_rel_t *old_prefix_delta = NULL;
    int64_t *values = NULL;
    wl_columnar_memory_governor_ref_t *held_governor = NULL;
    const char *failure = NULL;
#define ADMISSION_CHECK(c, m) do { if (!(c)) { failure = m; goto cleanup; \
                                   } } while (0)
    ADMISSION_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    held_governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(held_governor);
    uint32_t value_count = stage == 3 ? 100u : 1u;
    values = calloc(value_count, sizeof(*values));
    ADMISSION_CHECK(values, "values");
    for (uint32_t i = 0; i < value_count; i++) values[i] = (int64_t)(i + 7);
    ADMISSION_CHECK(wl_session_insert(session, "input", values, value_count,
        1) == 0,
        "insert");
    output_rel = col_rel_new_auto("output", 1);
    ADMISSION_CHECK(output_rel && session_add_rel(sess, output_rel) == 0,
        "output setup");
    output_rel = NULL;
    prefix_rel = col_rel_new_auto("prefix", 1);
    ADMISSION_CHECK(prefix_rel && session_add_rel(sess, prefix_rel) == 0,
        "prefix setup");
    prefix_rel = NULL;
    old_delta = col_rel_new_auto("$d$output", 1);
    ADMISSION_CHECK(old_delta && session_add_rel(sess, old_delta) == 0,
        "delta setup");
    old_delta = NULL;
    old_prefix_delta = col_rel_new_auto("$d$prefix", 1);
    ADMISSION_CHECK(old_prefix_delta
        && session_add_rel(sess, old_prefix_delta) == 0,
        "prefix delta setup");
    old_prefix_delta = NULL;
    col_rel_t *input = session_find_rel(sess, "input");
    uint32_t input_rows = input ? input->nrows : 0;
    uint64_t baseline = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    recursive_delta_admission_stage = stage;
    recursive_delta_admission_hit = false;
    recursive_delta_source = NULL;
    recursive_delta_source_rows = 0;
    recursive_delta_source_first = 0;
    recursive_delta_stamp_seen = false;
    recursive_delta_stamp_rows = 0;
    recursive_delta_governor = NULL;
    wl_columnar_eval_serial_test_before_delta_clone =
        recursive_delta_deny_before_clone;
    wl_columnar_eval_serial_test_before_delta_timestamps =
        recursive_delta_deny_before_timestamps;
    wl_columnar_eval_serial_test_after_delta_stamp =
        recursive_delta_after_stamp;
    wl_columnar_eval_serial_test_before_delta_consolidate =
        recursive_delta_deny_before_consolidate;
    int rc = wl_session_step(session);
    wl_columnar_eval_serial_test_before_delta_consolidate = NULL;
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    wl_columnar_eval_serial_test_before_delta_timestamps = NULL;
    wl_columnar_eval_serial_test_after_delta_stamp = NULL;
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    budget->mode = recursive_delta_saved_mode;
    atomic_store_explicit(&budget->usable_bytes, recursive_delta_saved_limit,
        memory_order_relaxed);
    ADMISSION_CHECK(recursive_delta_admission_hit
        && (rc == ENOMEM || rc == ENOSPC),
        "admission refusal not observed");
    ADMISSION_CHECK(recursive_delta_source
        && recursive_delta_source->nrows == recursive_delta_source_rows
        && (!recursive_delta_source_rows
        || recursive_delta_source->columns[0][0]
        == recursive_delta_source_first)
        && input && input->nrows == input_rows
        && wl_columnar_memory_reserved(budget) == baseline,
        "refusal changed source or reservation");
    wl_columnar_eval_serial_test_after_delta_stamp =
        recursive_delta_after_stamp;
    ADMISSION_CHECK(wl_session_step(session) == 0,
        "retry");
    col_rel_t *retry_output = session_find_rel(sess, "output");
    ADMISSION_CHECK(retry_output, "retry output relation");
    ADMISSION_CHECK(retry_output->nrows
        == value_count, "retry output rows");
    ADMISSION_CHECK(retry_output->columns[0][0] == 7
        && retry_output->columns[0][value_count - 1]
        == (int64_t)(value_count + 6), "retry output values");
    int64_t extra_value = (int64_t)(value_count + 6);
    ADMISSION_CHECK(wl_session_insert(session, "input", &extra_value, 1, 1)
        == 0 && col_eval_stratum(&stratum, sess, 0) == 0,
        "next sub-pass retry");
    retry_output = session_find_rel(sess, "output");
    ADMISSION_CHECK(retry_output, "next sub-pass output");
cleanup:
    wl_columnar_eval_serial_test_before_delta_consolidate = NULL;
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    wl_columnar_eval_serial_test_before_delta_timestamps = NULL;
    wl_columnar_eval_serial_test_after_delta_stamp = NULL;
    col_rel_destroy(output_rel);
    col_rel_destroy(old_delta);
    col_rel_destroy(prefix_rel);
    col_rel_destroy(old_prefix_delta);
    free(values);
    if (session)
        wl_session_destroy(session);
    if (held_governor) {
        if (wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(held_governor)) != 0
            && !failure)
            failure = "reservation remained after teardown";
        wl_columnar_memory_governor_ref_release(held_governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef ADMISSION_CHECK
}

static bool
compound_cleanup_refusal_unchanged(wl_session_t *session)
{
    wl_col_session_t *sess = COL_SESSION(session);
    wl_compound_arena_t *arena = sess->compound_arena;
    uint32_t epoch = sess->outer_epoch, nrels = sess->nrels;
    uint32_t arena_epoch = arena->current_epoch;
    uint64_t live = arena->live_handles;
    wl_compound_gen_t generation = arena->gens[arena_epoch];
    bool pending = sess->pending_input_change;
    const char *last = sess->last_inserted_relation;
    wirelog_compound_arg_t arg = { WIRELOG_TYPE_INT64, 42 };
    uint64_t handle = 123;
    int rc = wl_session_make_compound(session, "cleanup_guard", 1, &arg,
            &handle);
    return rc == EBUSY && handle == WIRELOG_COMPOUND_HANDLE_NULL
           && sess->outer_epoch == epoch && sess->nrels == nrels
           && sess->pending_input_change == pending &&
           sess->last_inserted_relation == last
           && arena->current_epoch == arena_epoch && arena->live_handles == live
           && arena->gens[arena_epoch].base == generation.base
           && arena->gens[arena_epoch].capacity == generation.capacity
           && arena->gens[arena_epoch].used == generation.used
           && arena->gens[arena_epoch].entry_count == generation.entry_count;
}

static bool
compound_cleanup_retry_once(wl_session_t *session)
{
    wl_col_session_t *sess = COL_SESSION(session);
    uint64_t live = sess->compound_arena->live_handles;
    uint32_t epoch = sess->outer_epoch;
    wirelog_compound_arg_t arg = { WIRELOG_TYPE_INT64, 42 };
    uint64_t handle = WIRELOG_COMPOUND_HANDLE_NULL;
    return wl_session_make_compound(session, "cleanup_guard", 1, &arg,
               &handle) == 0
           && handle != WIRELOG_COMPOUND_HANDLE_NULL
           && sess->compound_arena->live_handles == live + 1
           && sess->outer_epoch == epoch + 1;
}

static void
test_pending_cleanup_operation_guards(unsigned storage, bool in_worker)
{
    TEST(in_worker ? "session: retained worker cleanup gates operations"
        : storage == 0 ? "session: retained heap cleanup gates operations"
        : storage == 1 ? "session: retained pool cleanup gates operations"
        : "session: retained arena cleanup gates operations");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relation = { .name = "output", .ops = &op,
                                    .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL, *owner = NULL;
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    wl_columnar_source_access_reader_t reader = { 0 };
    bool reader_active = false;
    col_rel_t *unowned = NULL;
    col_rel_t *held = NULL;
    tuple_collector_t tuples = { 0 };
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t value = 42, extra = 43;
#define GUARD_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    GUARD_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0
        && wl_session_insert(session, "input", &value, 1, 1) == 0, "fixture");
    sess = COL_SESSION(session);
    owner = sess;
    if (in_worker) {
        GUARD_CHECK(wl_columnar_session_ensure_tdd_worker_slots(sess, 1) == 0,
            "worker slots");
        owner = &sess->tdd_workers[0];
        sess->tdd_workers_count = 1;
        GUARD_CHECK(col_worker_session_create(sess, 0, NULL, 0, owner) == 0,
            "worker create");
    }
    unowned = storage == 0 ? col_rel_new_auto("held", 1)
        : col_rel_pool_new_auto(owner->delta_pool,
            storage == 2 ? owner->eval_arena : NULL, "held", 1);
    GUARD_CHECK(unowned && col_rel_append_row(unowned, &value) == 0,
        "held relation");
    held = unowned;
    GUARD_CHECK(col_rel_source_reader_acquire(held, &reader) == 0, "reader");
    reader_active = true;
    GUARD_CHECK(wl_columnar_eval_stack_cleanup_begin(owner, &frame) == 0,
        "begin frame");
    eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(frame);
    result->rel = unowned;
    result->owned = true;
    unowned = NULL;
    result->seg_boundaries = malloc(2 * sizeof(uint32_t));
    GUARD_CHECK(result->seg_boundaries, "result segments");
    result->seg_boundaries[0] = 0;
    result->seg_boundaries[1] = 1;
    result->seg_count = 1;
    unowned = col_rel_new_auto("lower", 1);
    GUARD_CHECK(unowned && eval_stack_push(
            wl_columnar_eval_stack_cleanup_stack(frame), unowned, true) == 0,
        "lower stack owner");
    unowned = NULL;
    GUARD_CHECK(wl_columnar_eval_stack_cleanup_finish(&frame) == EBUSY,
        "retain frame");
    uint64_t bytes = owner->cleanup_reserved_bytes;
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    uint32_t epoch = sess->outer_epoch;
    uint32_t nrels = sess->nrels;
    uint32_t slots = owner->delta_pool->slot_used;
    size_t arena_used = owner->eval_arena->used;
    int64_t **columns = held->columns;
    uint64_t view = held->view_generation,
        generation = held->storage_generation;
    for (int attempt = 0; attempt < 2; attempt++) {
        GUARD_CHECK(compound_cleanup_refusal_unchanged(session),
            "compound mutation bypassed cleanup");
        GUARD_CHECK(wl_session_insert(session, "input", &extra, 0, 1) == 0,
            "zero insert is no-op");
        GUARD_CHECK(wl_session_insert(session, "input", &extra, 1, 1) == EBUSY,
            "insert bypassed cleanup");
        GUARD_CHECK(wl_session_remove(session, "input", &value, 1, 1) == EBUSY,
            "remove bypassed cleanup");
        wl_session_set_delta_cb(session, collect_delta, &deltas);
        GUARD_CHECK(wl_session_insert(session, "input", &extra, 0, 1) == 0,
            "zero incremental insert is no-op");
        GUARD_CHECK(wl_session_insert(session, "input", &extra, 1, 1) == EBUSY
            && wl_session_remove(session, "input", &value, 1, 1) == EBUSY,
            "incremental update bypassed cleanup");
        GUARD_CHECK(wl_session_step(session) == EBUSY, "step bypassed cleanup");
        wl_session_set_delta_cb(session, NULL, NULL);
        GUARD_CHECK(wl_session_snapshot(session, collect_tuple,
            &tuples) == EBUSY,
            "snapshot bypassed cleanup");
        if (!in_worker) {
            GUARD_CHECK(col_eval_stratum(&stratum, sess, 0) == EBUSY,
                "serial direct entry bypassed cleanup");
            GUARD_CHECK(col_stratum_step_with_delta(&stratum, sess, 0) == EBUSY,
                "delta direct entry bypassed cleanup");
        } else {
            GUARD_CHECK(col_worker_session_destroy(owner) == EBUSY
                && !owner->teardown_started, "worker teardown mutated state");
        }
        GUARD_CHECK(held->columns == columns && held->columns[0][0] == value
            && held->view_generation == view &&
            held->storage_generation == generation
            && owner->cleanup_pending_count == 1 &&
            owner->cleanup_reserved_bytes == bytes
            && owner->delta_pool->slot_used == slots
            && owner->eval_arena->used == arena_used
            && sess->outer_epoch == epoch && sess->nrels == nrels
            && session_find_rel(sess, "input")->nrows == 1
            && tuples.count == 0 && deltas.count == 0
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                sess->memory_governor)) == reserved,
            "refusal changed owned state");
    }
    GUARD_CHECK(col_rel_source_reader_release(&reader) == 0, "release");
    reader_active = false;
    held = NULL;
    GUARD_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == 1 && tuples.rows[0][0] == value
        && strcmp(tuples.relations[0], "output") == 0,
        "released cleanup retry exact oracle");
    GUARD_CHECK(!owner->cleanup_pending && owner->cleanup_reserved_bytes == 0,
        "cleanup accounting not released");
    if (in_worker) {
        GUARD_CHECK(col_worker_session_destroy(owner) == 0,
            "release manually retained worker arena borrow");
        sess->tdd_workers_count = 0;
    }
    GUARD_CHECK(compound_cleanup_retry_once(session), "compound release retry");
cleanup:
    if (reader_active)
        (void)col_rel_source_reader_release(&reader);
    if (frame)
        (void)wl_columnar_eval_stack_cleanup_finish(&frame);
    if (owner)
        (void)wl_columnar_eval_stack_cleanup_retry(owner);
    col_rel_destroy(unowned);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef GUARD_CHECK
}

extern void (*wl_columnar_eval_serial_test_after_plan)(wl_col_session_t *,
    eval_stack_t *, eval_entry_t *);
static wl_columnar_source_access_reader_t serial_cleanup_reader;
static col_rel_t *serial_cleanup_held;
static unsigned serial_cleanup_storage;
static bool serial_cleanup_lower;
static int serial_cleanup_hook_rc;
static uint32_t serial_cleanup_iteration;
static uint32_t serial_cleanup_expected_rows = 2;
static col_rel_t *serial_cleanup_delta;
static wl_columnar_source_access_reader_t serial_cleanup_delta_reader;

static void
inject_serial_cleanup_reader(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    if (sess->current_iteration != serial_cleanup_iteration
        || !result->owned || !result->rel || result->seg_count != 2)
        return;
    wl_columnar_eval_serial_test_after_plan = NULL;
    serial_cleanup_hook_rc = EINVAL;
    if (!result->seg_boundaries ||
        result->seg_boundaries[2] != serial_cleanup_expected_rows)
        return;
    if (serial_cleanup_iteration != 0) {
        serial_cleanup_delta = session_find_rel(sess, "$d$output");
        if (!serial_cleanup_delta
            || eval_stack_push(stack, serial_cleanup_delta, false) != 0
            || col_rel_source_reader_acquire(serial_cleanup_delta,
            &serial_cleanup_delta_reader) != 0)
            return;
    }
    serial_cleanup_held = result->rel;
    if (serial_cleanup_lower) {
        col_rel_t *lower = serial_cleanup_storage == 0
            ? col_rel_new_auto("lower", 1)
            : col_rel_pool_new_auto(sess->delta_pool,
                serial_cleanup_storage == 2 ? sess->eval_arena : NULL,
                "lower", 1);
        int64_t value = 42;
        if (!lower || col_rel_append_row(lower, &value) != 0
            || eval_stack_push(stack, lower, true) != 0) {
            col_rel_destroy(lower);
            return;
        }
        serial_cleanup_held = lower;
    }
    serial_cleanup_hook_rc = col_rel_source_reader_acquire(
        serial_cleanup_held, &serial_cleanup_reader);
}

static int
serial_cleanup_run(wl_session_t *session, tuple_collector_t *tuples,
    delta_collector_t *deltas, bool delta_step)
{
    if (!delta_step)
        return wl_session_snapshot(session, collect_tuple, tuples);
    int rc = wl_session_step(session);
    if (rc != 0)
        return rc;
    for (int i = 0; i < deltas->count; i++) {
        if (deltas->diffs[i] != 1)
            return EINVAL;
        collect_tuple(deltas->relations[i], deltas->rows[i], deltas->ncols[i],
            tuples);
    }
    return 0;
}

static void
test_serial_cleanup_caller(unsigned storage, bool lower, bool existing,
    unsigned recursive_mode, uint32_t workers)
{
    TEST(lower ? "serial caller: lower owner refusal retains production frame"
        : "serial caller: CONCAT result refusal retains production frame");
    bool delta_step = recursive_mode >= 5;
    if (delta_step)
        recursive_mode -= 4;
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    if (recursive_mode == 2) {
        ops[0].delta_mode = WL_DELTA_FORCE_FULL;
        ops[1].delta_mode = WL_DELTA_FORCE_FULL;
    }
    if (recursive_mode == 4) {
        ops[0].delta_mode = WL_DELTA_FORCE_EMPTY;
        ops[1].delta_mode = WL_DELTA_FORCE_EMPTY;
    }
    wl_plan_op_t prefix_op = { .op = WL_PLAN_OP_VARIABLE,
                               .relation_name = "input" };
    wl_plan_relation_t relations[] = {
        { .name = "prefix", .delta_name = "$d$prefix", .ops = &prefix_op,
          .op_count = 1 },
        { .name = "output", .delta_name = "$d$output", .ops = ops,
          .op_count = 3 }
    };
    wl_plan_stratum_t stratum = {
        .relations = recursive_mode == 3 ? relations : &relations[1],
        .relation_count = recursive_mode == 3 ? 2 : 1,
        .is_recursive = recursive_mode != 0
    };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    delta_pool_t *saved_pool = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
    delta_collector_t deltas = { 0 };
    int64_t value = 42;
    uint64_t target_generation = 0;
#define SERIAL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&serial_cleanup_reader, 0, sizeof(serial_cleanup_reader));
    serial_cleanup_held = NULL;
    serial_cleanup_delta = NULL;
    memset(&serial_cleanup_delta_reader, 0,
        sizeof(serial_cleanup_delta_reader));
    serial_cleanup_iteration = recursive_mode == 2 ? 1 : 0;
    serial_cleanup_expected_rows = recursive_mode == 4 ? 0 : 2;
    SERIAL_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0
        && wl_session_insert(session, "input", &value, 1, 1) == 0, "fixture");
    sess = COL_SESSION(session);
    SERIAL_CHECK(sess->num_workers == workers, "requested worker count");
    if (workers > 1 && !recursive_mode) {
        uint32_t registered = sess->nrels;
        SERIAL_CHECK(wl_columnar_eval_nonrec_relation_parallel(&relations[1],
            sess, false) == EAGAIN && sess->nrels == registered
            && sess->tdd_workers_count == 0, "real parallel fallback boundary");
    }
    if (delta_step)
        wl_session_set_delta_cb(session, collect_delta, &deltas);
    if (existing) {
        col_rel_t *target = col_rel_new_auto("output", 1);
        SERIAL_CHECK(target, "existing target allocation");
        int add_rc = session_add_rel(sess, target);
        if (add_rc != 0)
            col_rel_destroy(target);
        SERIAL_CHECK(add_rc == 0, "existing target registration");
        target_generation = target->view_generation;
    }
    if (!lower && storage == 0) {
        saved_pool = sess->delta_pool;
        sess->delta_pool = NULL;
    }
    serial_cleanup_storage = storage;
    serial_cleanup_lower = lower;
    wl_columnar_eval_serial_test_after_plan = inject_serial_cleanup_reader;
    int rc = serial_cleanup_run(session, &tuples, &deltas, delta_step);
    if (saved_pool) {
        sess->delta_pool = saved_pool;
        saved_pool = NULL;
    }
    SERIAL_CHECK(rc == EBUSY && serial_cleanup_hook_rc == 0
        && sess->cleanup_pending_count == 1 && !sess->cleanup_active,
        "caller did not retain refusal");
    SERIAL_CHECK(workers == 1 || sess->tdd_workers_count == 0,
        "fallback unexpectedly dispatched workers");
    SERIAL_CHECK(serial_cleanup_held->pool_owned == (storage != 0)
        && serial_cleanup_held->arena_owned == (storage == 2), "storage");
    SERIAL_CHECK(!existing || (session_find_rel(sess, "output")->nrows == 0
        && session_find_rel(sess,
        "output")->view_generation == target_generation),
        "cleanup refusal published rows before retry");
    if (recursive_mode == 2)
        SERIAL_CHECK(serial_cleanup_delta
            && session_find_rel(sess, "$d$output") == serial_cleanup_delta
            && serial_cleanup_delta->nrows == 1,
            "next-subpass delta owner lost on unwind");
    char *name = serial_cleanup_held->name;
    int64_t **columns = serial_cleanup_held->columns;
    uint32_t slots = sess->delta_pool->slot_used;
    size_t used = sess->eval_arena->used;
    uint32_t nrels = sess->nrels;
    uint64_t bytes = sess->cleanup_reserved_bytes;
    SERIAL_CHECK(strcmp(name, lower ? "lower" : "$concat") == 0,
        "rename modified reader-held relation");
    for (unsigned retry = 0; retry < 2; retry++) {
        SERIAL_CHECK(serial_cleanup_run(session, &tuples, &deltas, delta_step)
            == EBUSY, "pending caller did not refuse");
        SERIAL_CHECK(serial_cleanup_held->name == name
            && serial_cleanup_held->columns == columns
            && (recursive_mode == 4 ? serial_cleanup_held->nrows == 0
                : col_rel_get(serial_cleanup_held, 0, 0) == value)
            && sess->delta_pool->slot_used == slots
            && sess->eval_arena->used == used && sess->nrels == nrels
            && sess->cleanup_reserved_bytes == bytes && bytes != 0
            && tuples.count == 0 && deltas.count == 0
            && (recursive_mode != 2 || (session_find_rel(sess, "$d$output")
            == serial_cleanup_delta && col_rel_get(serial_cleanup_delta, 0,
            0) == value))
            && (!existing || (session_find_rel(sess, "output")->nrows == 0
            && session_find_rel(sess,
            "output")->view_generation == target_generation)),
            "pending state changed");
    }
    SERIAL_CHECK(col_rel_source_reader_release(&serial_cleanup_reader) == 0,
        "reader release");
    serial_cleanup_held = NULL;
    if (serial_cleanup_delta_reader.owner)
        SERIAL_CHECK(col_rel_source_reader_release(
                &serial_cleanup_delta_reader) == 0,
            "delta reader release");
    serial_cleanup_delta = NULL;
    SERIAL_CHECK(serial_cleanup_run(session, &tuples, &deltas, delta_step) == 0
        && tuples.count ==
        (recursive_mode == 4 ? 0 : recursive_mode ==
        3 ? 2 : recursive_mode ? 1 : 2)
        && (tuples.count == 0 || tuples.rows[0][0] == value)
        && (tuples.count <= 1 || tuples.rows[1][0] == value)
        && (recursive_mode == 4 || (recursive_mode == 3
            ? ((strcmp(tuples.relations[0], "prefix") == 0
        && strcmp(tuples.relations[1], "output") == 0)
        || (strcmp(tuples.relations[1], "prefix") == 0
        && strcmp(tuples.relations[0], "output") == 0))
            : strcmp(tuples.relations[0], "output") == 0))
        && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0,
        "same-session exact retry");
    if (delta_step) {
        deltas.count = 0;
        SERIAL_CHECK(wl_session_step(session) == 0 && deltas.count == 0,
            "completed delta step duplicated notifications");
    }
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (serial_cleanup_reader.owner)
        (void)col_rel_source_reader_release(&serial_cleanup_reader);
    if (serial_cleanup_delta_reader.owner)
        (void)col_rel_source_reader_release(&serial_cleanup_delta_reader);
    serial_cleanup_iteration = 0;
    serial_cleanup_expected_rows = 2;
    if (saved_pool)
        sess->delta_pool = saved_pool;
    if (sess)
        (void)wl_columnar_eval_stack_cleanup_retry(sess);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef SERIAL_CHECK
}

#ifdef WL_TEST_ALLOC_WRAP
static bool serial_fail_promotion;
static bool serial_deny_copy;
static void
inject_serial_publication_failure(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (serial_deny_copy) {
        wl_columnar_memory_governor_t *budget =
            wl_columnar_memory_governor_ref_get(sess->memory_governor);
        budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
        atomic_store_explicit(&budget->usable_bytes,
            wl_columnar_memory_reserved(budget), memory_order_relaxed);
    } else if (serial_fail_promotion)
        fail_calloc_size = sizeof(col_rel_t);
    else
        fail_next_alloc = true;
}
#endif

static void
test_serial_cleanup_admission_and_failures(bool recursive, uint32_t workers)
{
    TEST("serial caller: admission and publication failures release ownership");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_relation_t relation = { .name = "output", .delta_name = "$d$output",
                                    .ops = ops,
                                    .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = recursive };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
    int64_t value = 42;
#define SERIAL_FAIL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    SERIAL_FAIL_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0
        && wl_session_insert(session, "input", &value, 1, 1) == 0, "fixture");
    sess = COL_SESSION(session);
    SERIAL_FAIL_CHECK(wl_columnar_eval_stack_cleanup_begin(sess, &frame) == 0,
        "parent frame");
    uint32_t slots = sess->delta_pool->slot_used;
    SERIAL_FAIL_CHECK(col_eval_stratum(&stratum, sess, 0) == EBUSY
        && sess->cleanup_active_count == 1
        && sess->delta_pool->slot_used == slots, "active parent not excluded");
    SERIAL_FAIL_CHECK(wl_columnar_eval_stack_cleanup_finish(&frame) == 0,
        "finish parent");
    wl_columnar_memory_governor_t *budget = wl_columnar_memory_governor_ref_get(
        sess->memory_governor);
    uint64_t saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    wl_columnar_memory_mode_t saved_mode = budget->mode;
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&budget->usable_bytes,
        wl_columnar_memory_reserved(budget), memory_order_relaxed);
    int rc = col_eval_stratum(&stratum, sess, 0);
    budget->mode = saved_mode;
    atomic_store_explicit(&budget->usable_bytes, saved_limit,
        memory_order_relaxed);
    SERIAL_FAIL_CHECK(rc == ENOSPC && !sess->cleanup_active
        && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0
        && sess->delta_pool->slot_used == slots
        && (!recursive ? !session_find_rel(sess, "output")
            : session_find_rel(sess, "output")->nrows == 0),
        "admission ran operators");
#ifdef WL_TEST_ALLOC_WRAP
    for (unsigned mode = 0; mode < 2; mode++) {
        serial_fail_promotion = mode != 0;
        wl_columnar_eval_serial_test_after_plan =
            inject_serial_publication_failure;
        rc = col_eval_stratum(&stratum, sess, 0);
        SERIAL_FAIL_CHECK(rc == ENOMEM && !fail_next_alloc
            && fail_calloc_size == 0 && !sess->cleanup_active
            && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0
            && (!recursive ? !session_find_rel(sess, "output")
            : session_find_rel(sess, "output")->nrows == 0),
            "publication failure lost ownership");
    }
    col_rel_t *target = col_rel_new_auto("output", 1);
    SERIAL_FAIL_CHECK(target, "existing target allocation");
    rc = session_add_rel(sess, target);
    if (rc != 0)
        col_rel_destroy(target);
    SERIAL_FAIL_CHECK(rc == 0, "existing target registration");
    uint64_t target_generation = target->view_generation;
    uint64_t reserved_before = wl_columnar_memory_reserved(budget);
    for (unsigned mode = 0; mode < 2; mode++) {
        serial_fail_promotion = false;
        serial_deny_copy = mode != 0;
        wl_columnar_eval_serial_test_after_plan =
            inject_serial_publication_failure;
        rc = col_eval_stratum(&stratum, sess, 0);
        budget->mode = saved_mode;
        atomic_store_explicit(&budget->usable_bytes, saved_limit,
            memory_order_relaxed);
        serial_deny_copy = false;
        SERIAL_FAIL_CHECK(rc == (mode ? ENOSPC : ENOMEM)
            && !fail_next_alloc && target->nrows == 0
            && target->view_generation == target_generation
            && wl_columnar_memory_reserved(budget) == reserved_before
            && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0,
            "private copy failure changed target or accounting");
    }
#endif
    SERIAL_FAIL_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == (recursive ? 1 : 2) && tuples.rows[0][0] == value
        && (recursive || tuples.rows[1][0] == value) &&
        sess->cleanup_reserved_bytes == 0,
        "publication retry oracle");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
    fail_calloc_size = 0;
    serial_deny_copy = false;
#endif
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (frame)
        (void)wl_columnar_eval_stack_cleanup_finish(&frame);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef SERIAL_FAIL_CHECK
}

static int serial_metadata_rc;
static void
inject_serial_metadata(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    wl_columnar_eval_serial_test_after_plan = NULL;
    serial_metadata_rc = EINVAL;
    col_rel_t *source = result->rel;
    if (!source || source->nrows != 2 || col_rel_enable_timestamps(source) != 0)
        return;
    source->timestamps[0] = (col_delta_timestamp_t){
        .iteration = 7, .stratum = 3, .worker = 2, .multiplicity = -4
    };
    source->timestamps[1] = (col_delta_timestamp_t){
        .iteration = 8, .stratum = 4, .worker = 1, .multiplicity = 6
    };
    const col_rel_logical_col_t logical = {
        WIRELOG_COMPOUND_KIND_INLINE, 1u, 1u
    };
    if (col_rel_apply_compound_schema(source, &logical, 1u) != 0)
        return;
    col_rel_t *copy = wl_columnar_relation_new_like_governed("metadata", source,
            sess->memory_governor);
    if (!copy)
        return;
    bool preserved = copy->compound_kind == source->compound_kind
        && copy->compound_count == 1 && copy->compound_arity_map
        && copy->compound_arity_map != source->compound_arity_map
        && copy->compound_arity_map[0] == 1 && copy->timestamps;
    col_rel_destroy(copy);
    if (!preserved)
        return;
#ifdef WL_TEST_ALLOC_WRAP
    uint64_t before = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    fail_malloc_size = sizeof(uint32_t);
    copy = wl_columnar_relation_new_like_governed("metadata", source,
            sess->memory_governor);
    bool refused = !copy && fail_malloc_size == 0;
    fail_malloc_size = 0;
    col_rel_destroy(copy);
    if (!refused || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(sess->memory_governor)) !=
        before)
        return;
#endif
    serial_metadata_rc = 0;
}

static void
test_serial_staging_metadata(void)
{
    TEST(
        "serial caller: governed staging preserves timestamp and compound metadata");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_relation_t relation = { .name = "output", .ops = ops,
                                    .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *target = NULL;
    const char *failure = NULL;
    int64_t value = 42;
#define META_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    META_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0
        && wl_session_insert(session, "input", &value, 1, 1) == 0, "fixture");
    wl_col_session_t *sess = COL_SESSION(session);
    target = col_rel_new_auto("output", 1);
    META_CHECK(target && col_rel_enable_timestamps(target) == 0, "target");
    col_rel_t *registered = target;
    META_CHECK(session_add_rel(sess, target) == 0, "register");
    target = NULL;
    wl_columnar_eval_serial_test_after_plan = inject_serial_metadata;
    META_CHECK(col_eval_stratum(&stratum, sess,
        0) == 0 && serial_metadata_rc == 0,
        "metadata staging");
    META_CHECK(registered->nrows == 2 && registered->timestamps
        && registered->timestamps[0].iteration == 7
        && registered->timestamps[0].stratum == 3
        && registered->timestamps[0].worker == 2
        && registered->timestamps[0].multiplicity == -4
        && registered->timestamps[1].iteration == 8
        && registered->timestamps[1].stratum == 4
        && registered->timestamps[1].worker == 1
        && registered->timestamps[1].multiplicity == 6
        && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0,
        "staging lost provenance or multiplicity");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    col_rel_destroy(target);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef META_CHECK
}

static void
test_recursive_delta_operator_error(void)
{
    TEST(
        "recursive delta: operator error releases CONCAT metadata before retry");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "missing" }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define ERROR_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    ERROR_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    ERROR_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0 && deltas.count == 1, "baseline");
    deltas.count = 0;
    ERROR_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "new input");
    output.op_count = 4;
    uint64_t retained = 0;
    for (unsigned retry = 0; retry < 3; retry++) {
        ERROR_CHECK(wl_session_step(session) == ENOENT && deltas.count == 0
            && sess->delta_observer && !sess->cleanup_pending
            && !sess->cleanup_active && sess->cleanup_reserved_bytes == 0,
            "operator error lost observer or leaked frame");
        uint64_t now = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(sess->memory_governor));
        ERROR_CHECK(retry == 0 || now == retained, "retry accounting growth");
        retained = now;
    }
    output.op_count = 3;
    ERROR_CHECK(wl_session_step(session) == 0 && deltas.count == 1
        && has_delta(&deltas, "output", &two, 1, +1)
        && session_find_rel(sess, "output")->nrows == 2,
        "exact successful retry");
    deltas.count = 0;
    ERROR_CHECK(wl_session_step(session) == 0 && deltas.count == 0,
        "duplicate notification");
cleanup:
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef ERROR_CHECK
}

static unsigned serial_scope_hook_calls;
static void
count_serial_scope_hook(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)sess;
    (void)stack;
    (void)result;
    serial_scope_hook_calls++;
}

static void
test_coordinator_specialized_parallel(void)
{
    TEST("coordinator: safe parallel evaluation still bypasses serial frames");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t output = { .name = "output", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    const uint32_t count = 65536;
#define PARALLEL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PARALLEL_CHECK(wl_session_create(wl_backend_columnar(), &plan, 2,
        &session) == 0, "create");
    values = malloc((size_t)count * sizeof(*values));
    PARALLEL_CHECK(values, "allocate input");
    for (uint32_t row = 0; row < count; row++)
        values[row] = row;
    PARALLEL_CHECK(wl_session_insert(session, "input", values, count, 1) == 0,
        "insert");
    serial_scope_hook_calls = 0;
    wl_columnar_eval_serial_test_after_plan = count_serial_scope_hook;
    wl_col_session_t *sess = COL_SESSION(session);
    PARALLEL_CHECK(col_eval_stratum(&stratum, sess, 0) == 0
        && sess->tdd_workers_cap >= 2 && sess->tdd_workers_count == 0
        && serial_scope_hook_calls == 0 && !sess->cleanup_pending,
        "specialized worker path did not complete");
    col_rel_t *result = session_find_rel(sess, "output");
    PARALLEL_CHECK(result && result->nrows == count, "parallel row count");
    for (uint32_t row = 0; row < count; row++)
        PARALLEL_CHECK(col_rel_get(result, row, 0) == (int64_t)row,
            "parallel exact rows");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef PARALLEL_CHECK
}

extern bool wl_columnar_session_test_enable_correctness_replay;
extern void (*wl_columnar_session_test_before_correctness_replay)(
    wl_col_session_t *);
static bool correctness_replay_entered, correctness_replay_lower;
static wl_plan_op_t *correctness_replay_fault_op;
static wl_plan_relation_t *correctness_replay_plan;
static wl_plan_op_t *correctness_replay_ops;
static int correctness_replay_hook_rc;
static wl_columnar_source_access_reader_t correctness_replay_reader;
static col_rel_t *correctness_replay_held;
static col_rel_t *correctness_replay_target;
static uint64_t correctness_replay_target_view;
static uint32_t correctness_replay_target_rows;
static int64_t **correctness_replay_target_columns;

static void
correctness_replay_before(wl_col_session_t *sess)
{
    correctness_replay_entered = sess->tdd_executed_strata > 0
        && sess->tdd_workers_cap >= 2 && sess->tdd_workers_count == 0;
    correctness_replay_plan->ops = correctness_replay_ops;
    correctness_replay_plan->op_count = 4;
    if (correctness_replay_fault_op)
        correctness_replay_fault_op->relation_name = "missing_replay_input";
}

static void
correctness_replay_hold(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    if (sess->coordinator || !correctness_replay_entered || !result->owned
        || !result->rel || result->seg_count != 2)
        return;
    wl_columnar_eval_serial_test_after_plan = NULL;
    correctness_replay_hook_rc = EINVAL;
    correctness_replay_held = result->rel;
    if (correctness_replay_lower) {
        col_rel_t *lower = col_rel_pool_new_auto(sess->delta_pool,
                sess->eval_arena, "replay_lower", 1);
        int64_t value = 42;
        if (!lower || col_rel_append_row(lower, &value) != 0
            || eval_stack_push(stack, lower, true) != 0) {
            col_rel_destroy(lower);
            return;
        }
        correctness_replay_held = lower;
    }
    correctness_replay_target = session_find_rel(sess, "output");
    if (!correctness_replay_target)
        return;
    correctness_replay_target_view = correctness_replay_target->view_generation;
    correctness_replay_target_rows = correctness_replay_target->nrows;
    correctness_replay_target_columns = correctness_replay_target->columns;
    correctness_replay_hook_rc = col_rel_source_reader_acquire(
        correctness_replay_held, &correctness_replay_reader);
}

static void
test_correctness_replay_refusal(unsigned mode)
{
    TEST(
        "TDD correctness replay: refusal preserves live owners before restoration");
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    /* Worker CONCAT metadata is tracked separately by #1686. Run real TDD
     * with VARIABLE+EXCHANGE, then substitute a set-equivalent duplicate
     * CONCAT only after workers drain, at the production replay boundary. */
    wl_plan_op_t worker_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = worker_ops, .op_count = 2 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    const uint32_t count = 8192;
#define REPLAY_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    correctness_replay_plan = &output;
    correctness_replay_ops = ops;
    correctness_replay_entered = false;
    correctness_replay_lower = mode == 1;
    correctness_replay_fault_op = mode == 2 ? &ops[0] : NULL;
    correctness_replay_hook_rc = EINVAL;
    correctness_replay_held = NULL;
    memset(&correctness_replay_reader, 0, sizeof(correctness_replay_reader));
    REPLAY_CHECK(wl_session_create(wl_backend_columnar(), &plan, 2,
        &session) == 0, "create");
    values = malloc((size_t)count * sizeof(*values));
    REPLAY_CHECK(values, "allocate input");
    for (uint32_t row = 0; row < count; row++)
        values[row] = 42;
    REPLAY_CHECK(wl_session_insert(session, "input", values, count, 1) == 0,
        "insert");
    wl_columnar_session_test_enable_correctness_replay = true;
    wl_columnar_session_test_before_correctness_replay =
        correctness_replay_before;
    wl_columnar_eval_serial_test_after_plan = correctness_replay_hold;
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
    wl_col_session_t *sess = COL_SESSION(session);
    if (mode == 2) {
        REPLAY_CHECK(rc == ENOENT && correctness_replay_entered
            && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0
            && tuples.count == 0, "replay operator error not propagated");
        ops[0].relation_name = "input";
        correctness_replay_fault_op = NULL;
        goto retry;
    }
    REPLAY_CHECK(rc == EBUSY && correctness_replay_entered
        && correctness_replay_hook_rc == 0 && sess->cleanup_pending_count == 1
        && tuples.count == 0, "actual replay refusal not propagated");
    REPLAY_CHECK(correctness_replay_target->columns ==
        correctness_replay_target_columns
        && correctness_replay_target->nrows == correctness_replay_target_rows
        && correctness_replay_target->view_generation ==
        correctness_replay_target_view,
        "TDD restoration changed pending replay target");
    size_t arena_used = sess->eval_arena->used;
    uint32_t pool_slots = sess->delta_pool->slot_used;
    uint64_t bytes = sess->cleanup_reserved_bytes;
    int64_t **held_columns = correctness_replay_held->columns;
    for (unsigned retry = 0; retry < 2; retry++) {
        output.ops = worker_ops;
        output.op_count = 2;
        REPLAY_CHECK(wl_session_snapshot(session, collect_tuple,
            &tuples) == EBUSY
            && tuples.count == 0 && sess->cleanup_reserved_bytes == bytes
            && sess->eval_arena->used == arena_used
            && sess->delta_pool->slot_used == pool_slots
            && correctness_replay_held->columns == held_columns
            && col_rel_get(correctness_replay_held, 0, 0) == 42,
            "retry reset retained replay storage");
    }
    REPLAY_CHECK(col_rel_source_reader_release(&correctness_replay_reader) == 0,
        "release");
retry:
    output.ops = worker_ops;
    output.op_count = 2;
    wl_columnar_eval_serial_test_after_plan = NULL;
    int retry_rc = wl_session_snapshot(session, collect_tuple, &tuples);
    REPLAY_CHECK(retry_rc == 0
        && tuples.count == 1 && tuples.rows[0][0] == 42
        && strcmp(tuples.relations[0], "output") == 0
        && !sess->cleanup_pending && sess->cleanup_reserved_bytes == 0,
        "exact snapshot retry");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    wl_columnar_session_test_before_correctness_replay = NULL;
    wl_columnar_session_test_enable_correctness_replay = false;
    correctness_replay_fault_op = NULL;
    correctness_replay_plan = NULL;
    correctness_replay_ops = NULL;
    if (correctness_replay_reader.owner)
        (void)col_rel_source_reader_release(&correctness_replay_reader);
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef REPLAY_CHECK
}

extern void (*wl_columnar_eval_serial_test_before_aggregate)(
    wl_col_session_t *, col_rel_t *);

static void
test_aggregate_publication_guard(unsigned mode, bool maximum)
{
    TEST("aggregate publication: refuse dependencies and preserve provenance");
    wl_plan_relation_t output = {
        .name = "output",
        .recursive_agg = { .has_spec = true,
                           .fn = maximum ? WIRELOG_AGG_MAX : WIRELOG_AGG_MIN,
                           .operand_type = WL_PLAN_AGG_OPERAND_SCALAR,
                           .group_by_count = 1, .aggregate_index = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = true };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL, *alias = NULL, *root = NULL;
    wl_columnar_source_access_reader_t reader = { 0 };
    const char *failure = NULL;
#define AGG_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    AGG_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "aggregate session");
    wl_col_session_t *sess = COL_SESSION(session);
    unowned = col_rel_new_auto("output", 2);
    AGG_CHECK(unowned && col_rel_enable_timestamps(unowned) == 0,
        "aggregate relation");
    int64_t rows[][2] = { { 42, 30 }, { 42, 10 }, { 43, 20 } };
    for (unsigned i = 0; i < 3; i++) {
        AGG_CHECK(col_rel_append_row(unowned, rows[i]) == 0, "aggregate rows");
        unowned->timestamps[i].iteration = 10 + i;
        unowned->timestamps[i].multiplicity = (int32_t)i + 1;
    }
    AGG_CHECK(session_add_rel(sess, unowned) == 0, "aggregate register");
    root = unowned;
    unowned = NULL;
    uint32_t key = 0;
    AGG_CHECK(col_session_get_arrangement(session, "output", &key, 1),
        "aggregate arrangement");
    col_arr_entry_t arrangement = sess->arr_entries[0];
    uint64_t view = root->view_generation, storage = root->storage_generation;
    col_delta_timestamp_t timestamps[3];
    memcpy(timestamps, root->timestamps, sizeof(timestamps));
    int64_t **columns = root->columns;
    if (mode >= 1 && mode <= 3) {
        alias = col_rel_new_like("alias", root);
        AGG_CHECK(alias && col_rel_install_shared_view(alias, root) == 0,
            "aggregate shared alias");
    }
    if (mode <= 1)
        AGG_CHECK(col_rel_source_reader_acquire(mode ? alias : root,
            &reader) == 0, "aggregate reader");
    if (mode == 3) {
        AGG_CHECK(session_add_rel(sess, alias) == 0, "alias destination");
        alias = NULL;
        output.name = "alias";
    }
    for (unsigned attempt = 0; attempt < 2; attempt++) {
#ifdef WL_TEST_ALLOC_WRAP
        if (mode == 4)
            fail_next_alloc = true;
#endif
        if (mode == 5)
            output.recursive_agg.group_by_count = 2;
        int rc = wl_columnar_eval_serial_canonicalize_aggregates(&stratum,
                sess);
        AGG_CHECK(rc == (mode == 4 ? ENOMEM : mode == 5 ? EINVAL : EBUSY),
            "aggregate refusal code");
        AGG_CHECK(root->nrows == 3 && root->columns == columns
            && root->view_generation == view &&
            root->storage_generation == storage
            && memcmp(timestamps, root->timestamps, sizeof(timestamps)) == 0
            && memcmp(&arrangement, &sess->arr_entries[0],
            sizeof(arrangement)) == 0,
            "refusal mutated relation or arrangement");
        for (unsigned row = 0; row < 3; row++)
            AGG_CHECK(root->columns[0][row] == rows[row][0]
                && root->columns[1][row] == rows[row][1],
                "refusal changed rows");
        if (mode >= 4) {
            wl_columnar_source_access_writer_t writer = { 0 };
            AGG_CHECK(col_rel_source_writer_acquire(root, &writer) == 0
                && wl_columnar_source_access_writer_release(&writer) == 0,
                "failed aggregate retained writer");
        }
    }
    if (reader.owner)
        AGG_CHECK(col_rel_source_reader_release(&reader) == 0,
            "release reader");
    if (mode == 3) {
        AGG_CHECK(session_remove_rel(sess, "alias") == 0, "retire alias");
        output.name = "output";
    }
    col_rel_destroy(alias); alias = NULL;
    output.recursive_agg.group_by_count = 1;
    AGG_CHECK(wl_columnar_eval_serial_canonicalize_aggregates(&stratum,
        sess) == 0
        && root->nrows == 2 && root->columns[0][0] == 42
        && root->columns[1][0] == (maximum ? 30 : 10)
        && root->timestamps[0].iteration == (maximum ? 10u : 11u)
        && root->timestamps[0].multiplicity == (maximum ? 1 : 2)
        && root->columns[0][1] == 43 && root->columns[1][1] == 20
        && root->timestamps[1].iteration == 12,
        "exact aggregate/provenance retry");
    view = root->view_generation;
    AGG_CHECK(wl_columnar_eval_serial_canonicalize_aggregates(&stratum,
        sess) == 0
        && root->nrows == 2 && root->view_generation == view,
        "aggregate retry not idempotent");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (reader.owner)
        (void)col_rel_source_reader_release(&reader);
    col_rel_destroy(alias);
    col_rel_destroy(unowned);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef AGG_CHECK
}

/* Use the repository's 64-bit CAS abstraction: MSVC has no C11 atomic
 * qualifier, atomic_uint, or generic atomic_fetch_or shim. */
static void
record_actual_worker(wl_atomic_u64 *workers, uint32_t worker_id)
{
    uint64_t expected = atomic_load_explicit(workers, memory_order_relaxed);
    uint64_t bit = UINT64_C(1) << worker_id;
    while (!atomic_compare_exchange_weak_explicit(workers, &expected,
        expected | bit, memory_order_relaxed, memory_order_relaxed)) {
    }
}

static wl_columnar_source_access_reader_t aggregate_public_reader;
static col_rel_t *aggregate_public_target;
static col_rel_t *aggregate_public_alias;
static bool aggregate_public_hold_alias;
static int aggregate_public_hook_rc;
static wl_atomic_u64 aggregate_public_workers;
extern void (*wl_columnar_eval_test_outbound_after_plan)(wl_col_session_t *,
    eval_stack_t *, eval_entry_t *);

static void
observe_aggregate_worker(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    if (worker->coordinator)
        record_actual_worker(&aggregate_public_workers, worker->worker_id);
}

static void
hold_aggregate_publication(wl_col_session_t *sess, col_rel_t *rel)
{
    if (sess->coordinator || aggregate_public_target || !rel || rel->nrows < 2)
        return;
    aggregate_public_target = rel;
    if (aggregate_public_hold_alias) {
        aggregate_public_alias = col_rel_new_like("aggregate_alias", rel);
        if (!aggregate_public_alias) {
            aggregate_public_hook_rc = ENOMEM;
            return;
        }
        aggregate_public_hook_rc = col_rel_install_shared_view(
            aggregate_public_alias, rel);
        if (aggregate_public_hook_rc != 0)
            return;
    }
    aggregate_public_hook_rc = col_rel_source_reader_acquire(
        aggregate_public_hold_alias ? aggregate_public_alias : rel,
        &aggregate_public_reader);
}

static void
test_aggregate_public_retry(uint32_t workers, bool alias_reader,
    bool plain_step)
{
    TEST("public aggregate: final publication refusal and exact retry");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t output = {
        .name = "output", .delta_name = "$d$output", .ops = ops, .op_count = 3,
        .recursive_agg = { .has_spec = true, .fn = WIRELOG_AGG_MIN,
                           .operand_type = WL_PLAN_AGG_OPERAND_SCALAR,
                           .group_by_count = 1, .aggregate_index = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
    memset(&aggregate_public_reader, 0, sizeof(aggregate_public_reader));
    aggregate_public_target = NULL;
    aggregate_public_alias = NULL;
    aggregate_public_hold_alias = alias_reader;
    aggregate_public_hook_rc = EINVAL;
#define PUBLIC_AGG_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PUBLIC_AGG_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "public aggregate session");
    wl_col_session_t *sess = COL_SESSION(session);
    values = malloc(65536 * 2 * sizeof(*values));
    PUBLIC_AGG_CHECK(values, "public aggregate input");
    for (unsigned i = 0; i < 65536; i++) {
        values[2 * i] = 42;
        values[2 * i + 1] = i % 2 ? 10 : 30;
    }
    PUBLIC_AGG_CHECK(wl_session_insert(session, "input", values, 65536, 2) == 0,
        "public aggregate insert");
    atomic_store_explicit(&aggregate_public_workers, 0, memory_order_relaxed);
    wl_columnar_eval_test_outbound_after_plan = observe_aggregate_worker;
    wl_columnar_eval_serial_test_before_aggregate = hold_aggregate_publication;
    int rc = plain_step ? wl_session_step(session)
        : wl_session_snapshot(session, collect_tuple, &tuples);
    wl_columnar_eval_serial_test_before_aggregate = NULL;
    wl_columnar_eval_test_outbound_after_plan = NULL;
    PUBLIC_AGG_CHECK(rc == EBUSY && aggregate_public_hook_rc == 0
        && aggregate_public_target && aggregate_public_target->nrows == 2
        && tuples.count == 0, "public final aggregate refusal");
    if (workers > 1)
        PUBLIC_AGG_CHECK((plain_step || sess->tdd_executed_strata == 1)
            && atomic_load_explicit(&aggregate_public_workers,
            memory_order_relaxed) == (1u << workers) - 1u,
            "actual aggregate workers");
    if (plain_step)
        PUBLIC_AGG_CHECK(sess->plain_step_completion_pending
            && sess->plain_step_completion_phase ==
            WL_COLUMNAR_PLAIN_STEP_COMPLETION_CANONICALIZE_RECURSIVE,
            "recursive aggregate completion cursor");
    PUBLIC_AGG_CHECK(col_session_get_arrangement(session, "output", &key, 1),
        "held target arrangement");
    uint32_t arrangement_index = 0;
    while (arrangement_index < sess->arr_count &&
        strcmp(sess->arr_entries[arrangement_index].rel_name, "output") != 0)
        arrangement_index++;
    PUBLIC_AGG_CHECK(arrangement_index < sess->arr_count,
        "held arrangement registration");
    col_arr_entry_t held_arrangement = sess->arr_entries[arrangement_index];
    uint64_t view = aggregate_public_target->view_generation;
    uint64_t storage = aggregate_public_target->storage_generation;
    uint32_t capacity = aggregate_public_target->capacity;
    int64_t **columns = aggregate_public_target->columns;
    /* Repeated public evaluation must also preserve this held target
     * through the earlier final relation normalization boundary. */
    col_delta_timestamp_t saved_timestamps[2];
    bool timestamped = aggregate_public_target->timestamps != NULL;
    if (timestamped)
        memcpy(saved_timestamps, aggregate_public_target->timestamps,
            sizeof(saved_timestamps));
    for (unsigned attempt = 0; attempt < 2; attempt++) {
        int retry_rc = wl_session_snapshot(session, collect_tuple, &tuples);
        PUBLIC_AGG_CHECK(retry_rc == EBUSY && tuples.count == 0
            && aggregate_public_target->nrows == 2
            && aggregate_public_target->view_generation == view
            && aggregate_public_target->columns == columns
            && aggregate_public_target->storage_generation == storage
            && aggregate_public_target->capacity == capacity
            && memcmp(&held_arrangement, &sess->arr_entries[arrangement_index],
            sizeof(held_arrangement)) == 0
            && (!timestamped || memcmp(saved_timestamps,
            aggregate_public_target->timestamps,
            sizeof(saved_timestamps)) == 0),
            "repeated aggregate boundary refusal");
    }
    PUBLIC_AGG_CHECK(col_rel_source_reader_release(&aggregate_public_reader) ==
        0,
        "public aggregate release");
    col_rel_destroy(aggregate_public_alias);
    aggregate_public_alias = NULL;
    PUBLIC_AGG_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == 1 && tuples.rows[0][0] == 42
        && tuples.rows[0][1] == 10
        && strcmp(tuples.relations[0], "output") == 0,
        "public exact aggregate retry");
    if (plain_step)
        PUBLIC_AGG_CHECK(!sess->plain_step_completion_pending,
            "aggregate completion cursor drained");
cleanup:
    wl_columnar_eval_serial_test_before_aggregate = NULL;
    wl_columnar_eval_test_outbound_after_plan = NULL;
    if (aggregate_public_reader.owner)
        (void)col_rel_source_reader_release(&aggregate_public_reader);
    col_rel_destroy(aggregate_public_alias);
    aggregate_public_alias = NULL;
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef PUBLIC_AGG_CHECK
}

static wl_atomic_u64 schema_parity_workers;

static void
observe_schema_parity_worker(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    if (worker->coordinator)
        record_actual_worker(&schema_parity_workers, worker->worker_id);
}

static void
test_parallel_schema_parity(uint32_t workers, bool typed, bool existing)
{
    TEST("parallel schema parity: clean step and exact snapshot");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
#define PARITY_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PARITY_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "create parity session");
    wl_col_session_t *coord = COL_SESSION(session);
    values = malloc(65536 * sizeof(*values));
    PARITY_CHECK(values, "parity rows");
    for (unsigned i = 0; i < 65536; i++)
        values[i] = 42;
    PARITY_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "parity input");
    wirelog_column_type_t type = WIRELOG_TYPE_INT64;
    if (typed)
        PARITY_CHECK(col_rel_set_column_types(session_find_rel(coord, "input"),
            &type, 1) == 0, "typed input");
    if (existing) {
        unowned = col_rel_new_like("output", session_find_rel(coord, "input"));
        PARITY_CHECK(unowned && session_add_rel(coord, unowned) == 0,
            "empty existing output");
        unowned = NULL;
    }
    atomic_store_explicit(&schema_parity_workers, 0, memory_order_relaxed);
    wl_columnar_eval_serial_test_after_plan = observe_schema_parity_worker;
    int step_rc = wl_session_step(session);
    wl_columnar_eval_serial_test_after_plan = NULL;
    PARITY_CHECK(step_rc == 0
        && atomic_load_explicit(&schema_parity_workers,
        memory_order_relaxed) == (1u << workers) - 1u,
        "clean actual parallel step");
    col_rel_t *result = session_find_rel(coord, "output");
    PARITY_CHECK(result && result->nrows == 1
        && col_rel_get(result, 0, 0) == 42
        && (result->column_types != NULL) == typed,
        "parallel step exact output schema");
    PARITY_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == 1 && tuples.rows[0][0] == 42
        && strcmp(tuples.relations[0], "output") == 0,
        "parallel exact snapshot");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef PARITY_CHECK
}

static void
test_worker_serial_segments(bool recursive, unsigned mode)
{
    TEST("worker serial CONCAT: consumed metadata, empty and error retry");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, mode == 1 ? 0 : 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "missing" }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = mode == 2 ? 6 : 5 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = recursive };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *worker = NULL;
    col_rel_t *partition = NULL;
    const char *failure = NULL;
    bool initialized = false;
#define SEG_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    SEG_CHECK(wl_session_create(wl_backend_columnar(), &plan, 2,
        &session) == 0, "create");
    worker = calloc(1, sizeof(*worker));
    SEG_CHECK(worker && col_worker_session_create(COL_SESSION(session), 0,
        NULL, 0, worker) == 0, "worker create");
    initialized = true;
    partition = col_rel_new_auto("input", 1);
    int64_t value = 42;
    SEG_CHECK(partition && col_rel_append_row(partition, &value) == 0,
        "worker input");
    SEG_CHECK(session_add_rel(worker, partition) == 0, "register input");
    partition = NULL;
    if (mode == 2) {
        SEG_CHECK(col_eval_stratum(&stratum, worker, 0) == ENOENT,
            "post-CONCAT operator error");
        output.op_count = 5;
    }
    SEG_CHECK(col_eval_stratum(&stratum, worker, 0) == 0,
        "worker evaluation/retry");
    col_rel_t *result = session_find_rel(worker, "output");
    uint32_t expected = mode == 1 ? 0 : recursive ? 1 : 2;
    SEG_CHECK(result && result->nrows == expected
        && !worker->cleanup_active && !worker->cleanup_pending,
        "legacy worker exact count or accidental frame activation");
    for (uint32_t row = 0; row < expected; row++)
        SEG_CHECK(col_rel_get(result, row, 0) == 42, "exact worker rows");
cleanup:
    col_rel_destroy(partition);
    if (initialized && col_worker_session_destroy(worker) != 0)
        failure = "worker cleanup";
    free(worker);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef SEG_CHECK
}

static unsigned worker_frame_storage;
static uint32_t worker_frame_target;
static const char *worker_frame_delta_name = "$d$output";
static col_rel_t *worker_frame_delta_owner;
static uint64_t worker_frame_delta_view, worker_frame_owner_view,
    worker_frame_owner_storage;

static uint32_t worker_frame_iteration;
static bool worker_frame_injected;
static int worker_frame_hook_rc;
static eval_entry_t *worker_frame_entry;
static col_rel_t *worker_frame_delta;
static wl_columnar_source_access_reader_t worker_frame_reader;
static wl_columnar_source_access_reader_t worker_frame_delta_reader;

/* Configuration and hook pointer remain fixed until the dispatch barrier.
 * Only the selected worker writes these captures; the caller reads them after join. */
static void
hold_worker_frame(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    if (!worker->coordinator || worker->worker_id != worker_frame_target)
        return;
    if (worker_frame_injected ||
        worker->current_iteration != worker_frame_iteration
        || !result->owned || !result->rel || result->seg_count != 2)
        return;
    worker_frame_injected = true;
    worker_frame_hook_rc = EINVAL;
    if (worker_frame_iteration != 0) {
        worker_frame_delta = session_find_rel(worker, worker_frame_delta_name);
        if (!worker_frame_delta
            || eval_stack_push(stack, worker_frame_delta, false) != 0
            || col_rel_source_reader_acquire_transferable(worker_frame_delta,
            &worker_frame_delta_reader) != 0)
            return;
        if (col_rel_storage_owner_resolve(worker_frame_delta,
            &worker_frame_delta_owner) != 0)
            return;
        worker_frame_delta_view = worker_frame_delta->view_generation;
        worker_frame_owner_view = worker_frame_delta_owner->view_generation;
        worker_frame_owner_storage =
            worker_frame_delta_owner->storage_generation;
    }
    worker_frame_entry = result;
    if (worker_frame_storage >= 1 && worker_frame_storage <= 3) {
        col_rel_t *lower = worker_frame_storage == 1
            ? col_rel_new_auto("worker_lower", 1)
            : col_rel_pool_new_auto(worker->delta_pool,
                worker_frame_storage == 3 ? worker->eval_arena : NULL,
                "worker_lower", 1);
        int64_t value = 42;
        if (!lower || col_rel_append_row(lower, &value) != 0
            || eval_stack_push(stack, lower, true) != 0) {
            col_rel_destroy(lower);
            return;
        }
        worker_frame_entry = &stack->items[stack->top - 1];
        worker_frame_entry->seg_boundaries = malloc(3 * sizeof(uint32_t));
        if (!worker_frame_entry->seg_boundaries)
            return;
        worker_frame_entry->seg_boundaries[0] = 0;
        worker_frame_entry->seg_boundaries[1] = 1;
        worker_frame_entry->seg_boundaries[2] = 1;
        worker_frame_entry->seg_count = 2;
    } else if (worker_frame_storage == 4) {
        col_rel_t *heap = NULL;
        if (col_rel_deep_copy(result->rel, &heap, NULL) != 0)
            return;
        col_rel_destroy(result->rel);
        result->rel = heap;
    }
    worker_frame_hook_rc = col_rel_source_reader_acquire_transferable(
        worker_frame_entry->rel, &worker_frame_reader);
}

static void
test_worker_frame_retention(uint32_t workers, unsigned storage,
    bool public_step, bool recursive, uint32_t iteration)
{
    TEST(
        "worker frame: actual dispatch retains result, stack and coordinator owners");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input",
          .delta_mode = WL_DELTA_FORCE_FULL },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input",
          .delta_mode = WL_DELTA_FORCE_FULL },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = recursive };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *external = NULL;
    uint32_t initialized = 0;
    col_rel_t *unowned = NULL, *cache_left = NULL, *cache_right = NULL;
    col_rel_t *cache_result = NULL, *marker = NULL;
    col_mat_entry_t cache_before = { 0 };
    int64_t *values = NULL;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    worker_frame_target = 0;
    worker_frame_delta_name = "$d$output";
    worker_frame_storage = storage;
    worker_frame_iteration = iteration;
    worker_frame_injected = false;
    worker_frame_hook_rc = EINVAL;
    worker_frame_entry = NULL;
    worker_frame_delta = NULL;
    memset(&worker_frame_reader, 0, sizeof(worker_frame_reader));
    memset(&worker_frame_delta_reader, 0, sizeof(worker_frame_delta_reader));
#define FRAME_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    FRAME_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    uint32_t count = public_step ? 65536 : 1;
    values = malloc((size_t)count * sizeof(*values));
    FRAME_CHECK(values, "input allocation");
    for (uint32_t row = 0; row < count; row++)
        values[row] = 42;
    FRAME_CHECK(wl_session_insert(session, "input", values, count, 1) == 0,
        "insert");
    if (public_step) {
        /* Existing untyped IDB isolates cleanup from schema-clone defects
         * tracked in #1698 (empty/pool targets and typed partitions). */
        unowned = col_rel_new_auto("output", 1);
        FRAME_CHECK(unowned && col_rel_append_row(unowned, values) == 0
            && session_add_rel(sess, unowned) == 0, "existing output");
        unowned = NULL;
        unowned = col_rel_new_auto("$d$guard", 1);
        FRAME_CHECK(unowned && col_rel_append_row(unowned, values) == 0
            && session_add_rel(sess, unowned) == 0, "registry marker");
        marker = unowned;
        unowned = NULL;
        cache_left = col_rel_new_auto("cache_left", 1);
        cache_right = col_rel_new_auto("cache_right", 1);
        unowned = col_rel_new_auto("cache_result", 1);
        FRAME_CHECK(cache_left && cache_right && unowned
            && col_rel_append_row(cache_left, values) == 0
            && col_rel_append_row(cache_right, values) == 0
            && col_rel_append_row(unowned, values) == 0
            && col_mat_cache_insert(&sess->mat_cache, cache_left, cache_right,
            unowned) == 0, "cache fixture");
        cache_result = unowned;
        unowned = NULL;
        FRAME_CHECK(col_mat_cache_lookup(&sess->mat_cache, cache_left,
            cache_right) == cache_result, "cache epoch pin");
        col_mat_cache_clear(&sess->mat_cache);
        FRAME_CHECK(sess->mat_cache.count == 1
            && sess->mat_cache.entries[0].eviction_deferred
            && sess->mat_cache.active_pins == 1, "deferred cache owner");
        cache_before = sess->mat_cache.entries[0];
    } else {
        FRAME_CHECK(wl_columnar_session_ensure_workqueue(sess, workers) == 0,
            "workqueue");
        external = calloc(workers, sizeof(*external));
        FRAME_CHECK(external, "worker array");
        for (uint32_t w = 0; w < workers; w++) {
            FRAME_CHECK(col_worker_session_create(sess, w, NULL, 0,
                &external[w]) == 0, "worker create");
            initialized++;
            external[w].frontier_ops->reset_rule_frontier(&external[w], 0,
                external[w].outer_epoch);
            unowned = col_rel_new_auto("input", 1);
            FRAME_CHECK(unowned && col_rel_append_row(unowned, values) == 0
                && col_rel_enable_timestamps(unowned) == 0
                && session_add_rel(&external[w], unowned) == 0,
                "worker input");
            unowned->timestamps[0].multiplicity = 1;
            unowned = NULL;
        }
    }
    wl_columnar_eval_serial_test_after_plan = hold_worker_frame;
    int rc = public_step
        ? wl_session_step(session)
        : col_eval_stratum_multiworker(&stratum, sess, 0, external, workers);
    FRAME_CHECK(rc == EBUSY && worker_frame_injected
        && worker_frame_hook_rc == 0 && tuples.count == 0,
        "actual worker cleanup refusal");
    wl_col_session_t *worker =
        public_step ? &sess->tdd_workers[0] : external;
    FRAME_CHECK(worker->cleanup_pending_count == 1 && !worker->cleanup_active
        && worker_frame_entry && worker_frame_entry->rel
        && worker_frame_entry->seg_boundaries &&
        worker_frame_entry->seg_count == 2,
        "retained worker frame and segments");
    col_rel_t *held = worker_frame_entry->rel;
    int64_t **columns = held->columns;
    uint32_t *segments = worker_frame_entry->seg_boundaries;
    uint64_t bytes = worker->cleanup_reserved_bytes;
    size_t arena_used = worker->eval_arena->used;
    uint32_t slots = worker->delta_pool->slot_used;
    if (public_step)
        FRAME_CHECK(sess->tdd_workers_count == workers
            && sess->tdd_workers_cap >= workers &&
            worker->coordinator == sess,
            "actual public TDD worker cohort");
    for (unsigned retry = 0; retry < 2; retry++) {
        int retry_rc = public_step
            ? wl_session_snapshot(session, collect_tuple, &tuples)
            : col_eval_stratum(&stratum, worker, 0);
        FRAME_CHECK(retry_rc == EBUSY && tuples.count == 0
            && worker->cleanup_pending_count == 1
            && worker->cleanup_reserved_bytes == bytes
            && worker->eval_arena->used == arena_used
            && worker->delta_pool->slot_used == slots
            && worker_frame_entry->rel == held && held->columns == columns
            && worker_frame_entry->seg_boundaries == segments
            && col_rel_get(held, 0, 0) == 42,
            "retry changed retained worker storage");
        if (iteration != 0)
            FRAME_CHECK(session_find_rel(worker,
                "$d$output") == worker_frame_delta
                && worker_frame_delta->nrows == 1,
                "next-subpass registered delta reclaimed");
        if (public_step) {
            FRAME_CHECK(compound_cleanup_refusal_unchanged(session),
                "compound mutation bypassed worker cleanup");
            FRAME_CHECK(wl_session_step(session) == EBUSY,
                "step bypassed worker readiness");
            FRAME_CHECK(wl_session_insert(session, "input", values, 1,
                1) == EBUSY
                && wl_session_remove(session, "input", values, 1, 1) == EBUSY,
                "mutation bypassed worker readiness");
            col_mat_entry_t *entry = &sess->mat_cache.entries[0];
            FRAME_CHECK(session_find_rel(sess, "$d$guard") == marker
                && col_rel_get(marker, 0, 0) == 42
                && sess->mat_cache.count == 1 &&
                sess->mat_cache.active_pins == 1
                && entry->result == cache_result && entry->owner_alive
                && entry->identity == cache_before.identity
                && entry->generation == cache_before.generation
                && entry->pin_epoch == cache_before.pin_epoch
                && entry->epoch_pin_count == cache_before.epoch_pin_count
                && entry->pin_count == cache_before.pin_count
                && entry->ledger_bytes == cache_before.ledger_bytes
                && col_rel_get(cache_result, 0, 0) == 42,
                "coordinator reclaimed retained worker dependencies");
        } else {
            FRAME_CHECK(col_worker_session_destroy(worker) == EBUSY
                && worker->cleanup_pending_count == 1,
                "caller-owned worker destroyed live frame");
        }
    }
    FRAME_CHECK(col_rel_source_reader_release(&worker_frame_reader) == 0,
        "release result/lower reader");
    if (worker_frame_delta_reader.owner)
        FRAME_CHECK(col_rel_source_reader_release(&worker_frame_delta_reader) ==
            0,
            "release registered delta reader");
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (public_step) {
        rc = wl_session_step(session);
        FRAME_CHECK(rc == 0, "public step retry");
        FRAME_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
            && tuples.count == 1 && tuples.rows[0][0] == 42
            && strcmp(tuples.relations[0], "output") == 0
            && sess->tdd_workers_count == 0,
            "exact public snapshot retry");
        FRAME_CHECK(compound_cleanup_retry_once(session),
            "compound retry after actual worker cleanup");
    } else {
        /* The external caller owns the entire cohort. Recreate all workers
         * before a whole-evaluation retry so earlier nonrecursive publications
         * cannot be appended a second time. */
        for (uint32_t w = 0; w < initialized; w++)
            FRAME_CHECK(col_worker_session_destroy(&external[w]) == 0,
                "checked caller-owned cleanup");
        initialized = 0;
        memset(external, 0, (size_t)workers * sizeof(*external));
        for (uint32_t w = 0; w < workers; w++) {
            FRAME_CHECK(col_worker_session_create(sess, w, NULL, 0,
                &external[w]) == 0, "retry worker create");
            initialized++;
            external[w].frontier_ops->reset_rule_frontier(&external[w], 0,
                external[w].outer_epoch);
            unowned = col_rel_new_auto("input", 1);
            FRAME_CHECK(unowned && col_rel_append_row(unowned, values) == 0
                && col_rel_enable_timestamps(unowned) == 0
                && session_add_rel(&external[w], unowned) == 0, "retry input");
            unowned->timestamps[0].multiplicity = 1;
            unowned = NULL;
        }
        FRAME_CHECK(col_eval_stratum_multiworker(&stratum, sess, 0, external,
            workers) == 0, "caller-owned cohort retry");
        for (uint32_t w = 0; w < workers; w++) {
            col_rel_t *r = session_find_rel(&external[w], "output");
            FRAME_CHECK(r && r->nrows == (recursive ? 1u : 2u)
                && col_rel_get(r, 0, 0) == 42
                && !external[w].cleanup_pending
                && external[w].cleanup_reserved_bytes == 0,
                "exact recreated worker result");
        }
    }
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (worker_frame_reader.owner)
        (void)col_rel_source_reader_release(&worker_frame_reader);
    if (worker_frame_delta_reader.owner)
        (void)col_rel_source_reader_release(&worker_frame_delta_reader);
    for (uint32_t w = 0; w < initialized; w++)
        (void)col_worker_session_destroy(&external[w]);
    free(external);
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    col_rel_destroy(cache_left);
    col_rel_destroy(cache_right);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef FRAME_CHECK
}

extern void (*wl_columnar_eval_test_outbound_after_plan)(wl_col_session_t *,
    eval_stack_t *, eval_entry_t *);
static bool global_read_frame_flags;
static void
hold_global_read_frame(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    if (worker->worker_id == worker_frame_target)
        global_read_frame_flags = worker->tdd_outbound_only_active &&
            worker->diff_operators_active;
    hold_worker_frame(worker, stack, result);
}

static void
test_tdd_recursive_frame_retention(uint32_t workers, unsigned storage,
    uint32_t held_worker, bool global_read)
{
    TEST(
        "recursive TDD frames: retained dependencies survive public readiness");
    uint32_t width = global_read ? 2 : 1;
    uint32_t key = 0, projection[] = { 0, 1 };
    const char *keys[] = { global_read ? "col1" : "col0" };
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t output_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN,
          .right_relation = global_read ? "input" : "output", .left_keys = keys,
          .right_keys = keys, .key_count = 1, .project_indices = projection,
          .project_count = width },
        { .op = WL_PLAN_OP_VARIABLE,
          .relation_name = global_read ? "input" : "relay" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_op_t relay_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t relations[] = {
        { .name = "output", .delta_name = "$d$output", .ops = output_ops,
          .op_count = 5 },
        { .name = "relay", .delta_name = "$d$relay", .ops = relay_ops,
          .op_count = 3 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL, *cache_left = NULL, *cache_right = NULL;
    col_rel_t *cache_result = NULL, *marker = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
    global_read_frame_flags = false;
    worker_frame_target = held_worker;
    worker_frame_storage = storage;
    worker_frame_iteration = global_read ? 0 : 1;
    worker_frame_delta_name = "$d$relay";
    worker_frame_injected = false;
    worker_frame_hook_rc = EINVAL;
    worker_frame_entry = NULL;
    worker_frame_delta = worker_frame_delta_owner = NULL;
    memset(&worker_frame_reader, 0, sizeof(worker_frame_reader));
    memset(&worker_frame_delta_reader, 0, sizeof(worker_frame_delta_reader));
#define TDD_FRAME_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    TDD_FRAME_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    values = malloc((size_t)65536 * width * sizeof(*values));
    TDD_FRAME_CHECK(values, "input allocation");
    for (uint32_t i = 0; i < 65536 * width; i++) values[i] = 42;
    TDD_FRAME_CHECK(wl_session_insert(session, "input", values, 65536,
        width) == 0,
        "input");
    wirelog_column_type_t types[] = { WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64 };
    for (unsigned i = 0; i < 2; i++) {
        unowned = col_rel_new_auto(relations[i].name, width);
        TDD_FRAME_CHECK(unowned && col_rel_set_column_types(unowned, types,
            width) == 0
            && session_add_rel(sess, unowned) == 0, "typed empty IDB");
        unowned = NULL;
    }
    unowned = col_rel_new_auto("$d$guard", 1);
    TDD_FRAME_CHECK(unowned && col_rel_append_row(unowned, values) == 0
        && session_add_rel(sess, unowned) == 0, "coordinator delta owner");
    marker = unowned;
    unowned = NULL;
    cache_left = col_rel_new_auto("cache_left", 1);
    cache_right = col_rel_new_auto("cache_right", 1);
    unowned = col_rel_new_auto("cache_result", 1);
    TDD_FRAME_CHECK(cache_left && cache_right && unowned
        && col_rel_append_row(cache_left, values) == 0
        && col_rel_append_row(cache_right, values) == 0
        && col_rel_append_row(unowned, values) == 0
        && col_mat_cache_insert(&sess->mat_cache, cache_left, cache_right,
        unowned) == 0, "cache owner");
    cache_result = unowned;
    unowned = NULL;
    TDD_FRAME_CHECK(col_mat_cache_lookup(&sess->mat_cache, cache_left,
        cache_right)
        == cache_result, "cache epoch pin");
    col_mat_cache_clear(&sess->mat_cache);
    col_mat_entry_t cache_before = sess->mat_cache.entries[0];
    if (global_read)
        wl_columnar_eval_test_outbound_after_plan = hold_global_read_frame;
    else
        wl_columnar_eval_serial_test_after_plan = hold_worker_frame;
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
    TDD_FRAME_CHECK(rc == EBUSY && (!global_read || global_read_frame_flags) &&
        worker_frame_injected
        && worker_frame_hook_rc == 0 && tuples.count == 0
        && sess->tdd_executed_strata == 1 && sess->tdd_workers_count == workers,
        "actual recursive worker refusal");
    wl_col_session_t *worker = &sess->tdd_workers[held_worker];
    TDD_FRAME_CHECK(worker->cleanup_pending_count == 1 &&
        !worker->cleanup_active
        && (global_read || (worker_frame_delta && worker_frame_delta_owner
        && (held_worker == 0 ? worker_frame_delta == worker_frame_delta_owner
            : worker_frame_delta != worker_frame_delta_owner))),
        "natural shared root or alias dependency");
    col_rel_t *held = worker_frame_entry->rel;
    uint32_t *segments = worker_frame_entry->seg_boundaries;
    int64_t **columns = held->columns;
    uint64_t bytes = worker->cleanup_reserved_bytes;
    uint32_t slots = worker->delta_pool->slot_used;
    size_t used = worker->eval_arena->used;
    uint32_t epoch = sess->outer_epoch;
    uint32_t root_rows = global_read ? 0 : worker_frame_delta_owner->nrows;
    col_delta_timestamp_t *timestamps =
        global_read ? NULL : worker_frame_delta_owner->timestamps;
    TDD_FRAME_CHECK(segments && worker_frame_entry->seg_count == 2 && bytes > 0,
        "retained entry metadata");
    for (unsigned attempt = 0; attempt < 2; attempt++) {
        TDD_FRAME_CHECK(wl_session_snapshot(session, collect_tuple,
            &tuples) == EBUSY
            && wl_session_step(session) == EBUSY
            && wl_session_insert(session, "input", values, 1, 1) == EBUSY
            && wl_session_remove(session, "input", values, 1, 1) == EBUSY
            && compound_cleanup_refusal_unchanged(session), "public readiness");
        TDD_FRAME_CHECK(tuples.count == 0 && sess->outer_epoch == epoch
            && worker->cleanup_pending_count == 1
            && worker->cleanup_reserved_bytes == bytes
            && worker->delta_pool->slot_used == slots &&
            worker->eval_arena->used == used
            && worker_frame_entry->rel == held && held->columns == columns
            && worker_frame_entry->seg_boundaries == segments
            && worker_frame_entry->seg_count == 2 && col_rel_get(held, 0,
            0) == 42,
            "retained entry or allocator changed");
        if (!global_read)
            TDD_FRAME_CHECK(session_find_rel(worker,
                "$d$relay") == worker_frame_delta
                && worker_frame_delta->view_generation ==
                worker_frame_delta_view
                && worker_frame_delta->nrows == 1
                && worker_frame_delta_owner->nrows == root_rows &&
                root_rows == 1
                && worker_frame_delta_owner->view_generation ==
                worker_frame_owner_view
                && worker_frame_delta_owner->storage_generation ==
                worker_frame_owner_storage
                && worker_frame_delta_owner->timestamps == timestamps
                && col_rel_get(worker_frame_delta_owner, 0, 0) == 42,
                "shared prior delta reclaimed or invalidated");
        col_mat_entry_t *cache = &sess->mat_cache.entries[0];
        TDD_FRAME_CHECK(session_find_rel(sess, "$d$guard") == marker
            && col_rel_get(marker, 0, 0) == 42 && sess->mat_cache.count == 1
            && sess->mat_cache.active_pins == 1 && cache->result == cache_result
            && cache->identity == cache_before.identity
            && cache->generation == cache_before.generation
            && cache->pin_count == cache_before.pin_count
            && cache->epoch_pin_count == cache_before.epoch_pin_count
            && cache->ledger_bytes == cache_before.ledger_bytes
            && col_rel_get(cache_result, 0, 0) == 42,
            "coordinator dependencies reclaimed");
    }
    TDD_FRAME_CHECK(col_rel_source_reader_release(&worker_frame_reader) == 0
        && (global_read ||
        col_rel_source_reader_release(&worker_frame_delta_reader) == 0),
        "release readers");
    wl_columnar_eval_serial_test_after_plan = NULL;
    wl_columnar_eval_test_outbound_after_plan = NULL;
    TDD_FRAME_CHECK(wl_session_snapshot(session, collect_tuple,
        &tuples) == 0
        && tuples.count == 2 && tuples.rows[0][0] == 42 &&
        tuples.rows[1][0] == 42
        && strcmp(tuples.relations[0], "output") == 0
        && strcmp(tuples.relations[1],
        "relay") == 0 && sess->tdd_workers_count == 0,
        "exact public snapshot retry");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    wl_columnar_eval_test_outbound_after_plan = NULL;
    worker_frame_target = 0;
    worker_frame_delta_name = "$d$output";
    if (worker_frame_reader.owner)
        (void)col_rel_source_reader_release(&worker_frame_reader);
    if (worker_frame_delta_reader.owner)
        (void)col_rel_source_reader_release(&worker_frame_delta_reader);
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    col_rel_destroy(cache_left);
    col_rel_destroy(cache_right);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef TDD_FRAME_CHECK
}

extern void (*wl_columnar_eval_test_outbound_after_plan)(wl_col_session_t *,
    eval_stack_t *, eval_entry_t *);
extern void (*wl_columnar_eval_test_outbound_before_publish)(wl_col_session_t *,
    eval_entry_t *);
static col_delta_timestamp_t *outbound_frame_timestamps;
static uint64_t outbound_frame_storage_generation;
static uint32_t outbound_frame_rows;
static bool outbound_frame_prefix;

static void
hold_outbound_frame(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    if (worker->worker_id == worker_frame_target && result->seg_count == 2) {
        /* The coordinator pumps while workers run (#1373), so a published
         * prefix may already have been taken and its CHANNEL charge freed;
         * the channel's publication count records it either way. */
        wl_tdd_channel_stats_t stats;
        wl_tdd_channel_stats(worker->coordinator->tdd_channel, &stats);
        outbound_frame_prefix = stats.published > 0;
    }
    if (worker_frame_storage < 5) {
        hold_worker_frame(worker, stack, result);
        return;
    }
    if (worker->worker_id == worker_frame_target && result->rel
        && result->seg_count == 2 && worker_frame_storage == 5)
        worker_frame_hook_rc = col_rel_enable_timestamps(result->rel);
}

static void
hold_outbound_candidate(wl_col_session_t *worker, eval_entry_t *result)
{
    if (worker_frame_storage < 5 || worker->worker_id != worker_frame_target
        || worker_frame_injected || !result->rel
        || worker->current_iteration != worker_frame_iteration
        || strcmp(result->rel->name, "$d$output") != 0)
        return;
    worker_frame_injected = true;
    worker_frame_entry = result;
    outbound_frame_timestamps = result->rel->timestamps;
    outbound_frame_storage_generation = result->rel->storage_generation;
    outbound_frame_rows = result->rel->nrows;
    worker_frame_hook_rc = col_rel_source_reader_acquire_transferable(
        result->rel, &worker_frame_reader);
}

static void
test_tdd_outbound_frame_retention(uint32_t workers, unsigned storage,
    uint32_t held_worker, bool later)
{
    TEST(
        "outbound TDD frames: queue prefix and retained owners survive public retry");
    uint32_t key = 0, projection[] = { 0 };
    const char *keys[] = { "col0" };
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t output_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN, .right_relation = "output", .left_keys = keys,
          .right_keys = keys, .key_count = 1, .project_indices = projection,
          .project_count = 1 },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "relay" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_op_t relay_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t relations[] = {
        { .name = "output", .delta_name = "$d$output", .ops = output_ops,
          .op_count = 5 },
        { .name = "relay", .delta_name = "$d$relay", .ops = relay_ops,
          .op_count = 3 }
    };
    output_ops[0].relation_name = "input";
    output_ops[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_FILTER,
                                    .filter_expr = { predicate, 2 } };
    output_ops[2].relation_name = "input";
    output_ops[0].delta_mode = WL_DELTA_FORCE_FULL;
    output_ops[2].delta_mode = WL_DELTA_FORCE_FULL;
    wl_plan_relation_t tmp = relations[0];
    relations[0] = relations[1];
    relations[1] = tmp;
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL, *cache_left = NULL, *cache_right = NULL;
    col_rel_t *cache_result = NULL, *marker = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
    outbound_frame_prefix = false;
    worker_frame_target = held_worker;
    worker_frame_storage = storage;
    worker_frame_iteration = later ? 1 : 0;
    worker_frame_delta_name = "$d$relay";
    worker_frame_injected = false;
    worker_frame_hook_rc = EINVAL;
    worker_frame_entry = NULL;
    worker_frame_delta = worker_frame_delta_owner = NULL;
    memset(&worker_frame_reader, 0, sizeof(worker_frame_reader));
    memset(&worker_frame_delta_reader, 0, sizeof(worker_frame_delta_reader));
#define TDD_FRAME_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    TDD_FRAME_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    values = malloc(65536 * sizeof(*values));
    TDD_FRAME_CHECK(values, "input allocation");
    for (uint32_t i = 0; i < 65536; i++) values[i] = 42;
    TDD_FRAME_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "input");
    unowned = col_rel_new_auto("$d$guard", 1);
    TDD_FRAME_CHECK(unowned && col_rel_append_row(unowned, values) == 0
        && session_add_rel(sess, unowned) == 0, "coordinator delta owner");
    marker = unowned;
    unowned = NULL;
    cache_left = col_rel_new_auto("cache_left", 1);
    cache_right = col_rel_new_auto("cache_right", 1);
    unowned = col_rel_new_auto("cache_result", 1);
    TDD_FRAME_CHECK(cache_left && cache_right && unowned
        && col_rel_append_row(cache_left, values) == 0
        && col_rel_append_row(cache_right, values) == 0
        && col_rel_append_row(unowned, values) == 0
        && col_mat_cache_insert(&sess->mat_cache, cache_left, cache_right,
        unowned) == 0, "cache owner");
    cache_result = unowned;
    unowned = NULL;
    TDD_FRAME_CHECK(col_mat_cache_lookup(&sess->mat_cache, cache_left,
        cache_right)
        == cache_result, "cache epoch pin");
    col_mat_cache_clear(&sess->mat_cache);
    col_mat_entry_t cache_before = sess->mat_cache.entries[0];
    wl_columnar_eval_test_outbound_after_plan = hold_outbound_frame;
    wl_columnar_eval_test_outbound_before_publish = hold_outbound_candidate;
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
    TDD_FRAME_CHECK(rc == EBUSY && worker_frame_injected
        && worker_frame_hook_rc == 0 && tuples.count == 0
        && sess->tdd_executed_strata == 1 && sess->tdd_workers_count == workers,
        "actual outbound worker refusal");
    TDD_FRAME_CHECK(later || outbound_frame_prefix,
        "earlier rule did not publish a queue prefix");
    wl_col_session_t *worker = &sess->tdd_workers[held_worker];
    TDD_FRAME_CHECK(worker->cleanup_pending_count == 1 &&
        !worker->cleanup_active,
        "retained outbound frame");
    if (later && storage < 5)
        TDD_FRAME_CHECK(worker_frame_delta && worker_frame_delta_owner,
            "later-round registered delta dependency");
    col_rel_t *held = worker_frame_entry->rel;
    if (later && storage >= 5)
        TDD_FRAME_CHECK(held->nrows == 0, "empty prepared candidate");
    uint32_t *segments = worker_frame_entry->seg_boundaries;
    int64_t **columns = held->columns;
    uint64_t bytes = worker->cleanup_reserved_bytes;
    uint32_t slots = worker->delta_pool->slot_used;
    size_t used = worker->eval_arena->used;
    uint32_t epoch = sess->outer_epoch;
    TDD_FRAME_CHECK((storage >= 5 ||
        (segments && worker_frame_entry->seg_count == 2)) && bytes > 0,
        "retained entry metadata");
    for (unsigned attempt = 0; attempt < 2; attempt++) {
        TDD_FRAME_CHECK(wl_session_snapshot(session, collect_tuple,
            &tuples) == EBUSY
            && wl_session_step(session) == EBUSY
            && wl_session_insert(session, "input", values, 1, 1) == EBUSY
            && wl_session_remove(session, "input", values, 1, 1) == EBUSY
            && compound_cleanup_refusal_unchanged(session), "public readiness");
        TDD_FRAME_CHECK(tuples.count == 0 && sess->outer_epoch == epoch
            && worker->cleanup_pending_count == 1
            && worker->cleanup_reserved_bytes == bytes
            && worker->delta_pool->slot_used == slots &&
            worker->eval_arena->used == used
            && worker_frame_entry->rel == held && held->columns == columns
            && worker_frame_entry->seg_boundaries == segments
            && (storage >= 5 || worker_frame_entry->seg_count == 2) &&
            (held->nrows == 0 || col_rel_get(held, 0, 0) == 42),
            "retained entry or allocator changed");
        if (storage >= 5)
            TDD_FRAME_CHECK(held->timestamps == outbound_frame_timestamps
                && held->storage_generation == outbound_frame_storage_generation
                && held->nrows == outbound_frame_rows
                && held->timestamps != NULL,
                "late candidate mutated before reader release");
        wl_mem_ledger_snapshot_t queue_ledger;
        wl_mem_ledger_snapshot(&sess->mem_ledger, &queue_ledger);
        TDD_FRAME_CHECK(queue_ledger.subsys_bytes[WL_MEM_SUBSYS_CHANNEL] == 0
            && !sess->tdd_channel && sess->mem_channel_side_bytes == 0,
            "earlier queue prefix not reclaimed");
        if (later && storage < 5)
            TDD_FRAME_CHECK(session_find_rel(worker,
                "$d$relay") == worker_frame_delta
                && worker_frame_delta->view_generation ==
                worker_frame_delta_view
                && worker_frame_delta_owner->view_generation ==
                worker_frame_owner_view
                && worker_frame_delta_owner->storage_generation ==
                worker_frame_owner_storage,
                "prior-round dependency invalidated");
        col_mat_entry_t *cache = &sess->mat_cache.entries[0];
        TDD_FRAME_CHECK(session_find_rel(sess, "$d$guard") == marker
            && col_rel_get(marker, 0, 0) == 42 && sess->mat_cache.count == 1
            && sess->mat_cache.active_pins == 1 && cache->result == cache_result
            && cache->identity == cache_before.identity
            && cache->generation == cache_before.generation
            && cache->pin_count == cache_before.pin_count
            && cache->epoch_pin_count == cache_before.epoch_pin_count
            && cache->ledger_bytes == cache_before.ledger_bytes
            && col_rel_get(cache_result, 0, 0) == 42,
            "coordinator dependencies reclaimed");
    }
    TDD_FRAME_CHECK(col_rel_source_reader_release(&worker_frame_reader) == 0,
        "release readers");
    if (later && storage < 5)
        TDD_FRAME_CHECK(col_rel_source_reader_release(
                &worker_frame_delta_reader) == 0,
            "release prior delta reader");
    wl_columnar_eval_test_outbound_after_plan = NULL;
    wl_columnar_eval_test_outbound_before_publish = NULL;
    TDD_FRAME_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == 2 && tuples.rows[0][0] == 42 &&
        tuples.rows[1][0] == 42
        && strcmp(tuples.relations[0], "relay") == 0
        && strcmp(tuples.relations[1],
        "output") == 0 && sess->tdd_workers_count == 0,
        "exact public snapshot retry");
cleanup:
    wl_columnar_eval_test_outbound_after_plan = NULL;
    wl_columnar_eval_test_outbound_before_publish = NULL;
    worker_frame_target = 0;
    worker_frame_delta_name = "$d$output";
    if (worker_frame_reader.owner)
        (void)col_rel_source_reader_release(&worker_frame_reader);
    if (worker_frame_delta_reader.owner)
        (void)col_rel_source_reader_release(&worker_frame_delta_reader);
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    col_rel_destroy(cache_left);
    col_rel_destroy(cache_right);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef TDD_FRAME_CHECK
}

extern void (*wl_columnar_eval_test_subpass_boundary)(wl_col_session_t *,
    uint32_t,
    bool);
static unsigned ordinary_gate_mode, ordinary_gate_calls;
static uint32_t ordinary_gate_workers, ordinary_gate_slots;
static size_t ordinary_gate_used;
static bool ordinary_gate_verified, ordinary_gate_budget_changed;
static int ordinary_gate_rc;
static wl_columnar_eval_stack_cleanup_frame_t *ordinary_gate_frame;
static wl_columnar_memory_governor_t *ordinary_gate_budget;
static wl_columnar_memory_mode_t ordinary_gate_saved_mode;
static uint64_t ordinary_gate_saved_limit;
extern int wl_columnar_eval_test_prepare_worker_delta(col_rel_t **out,
    const char *name, const col_rel_t *source, uint32_t rows,
    wl_columnar_memory_governor_ref_t *governor);
extern void (*wl_columnar_eval_test_before_worker_delta)(wl_col_session_t *,
    col_rel_t *, const char *, uint32_t);
extern void (*wl_columnar_eval_test_after_worker_delta)(wl_col_session_t *,
    col_rel_t *, int);
extern void (*wl_columnar_eval_test_before_worker_image)(wl_col_session_t *,
    col_rel_t *, col_rel_t *);
static bool ordinary_delta_hook_seen, ordinary_delta_hook_ok;
static bool ordinary_delta_refusal_unchanged;
static atomic_bool ordinary_delta_check_complete = ATOMIC_VAR_INIT(false);
static col_rel_t *ordinary_delta_source;
static uint32_t ordinary_delta_rows;
static uint64_t ordinary_delta_view, ordinary_delta_storage;
static int64_t **ordinary_delta_columns;

static void
ordinary_worker_delta_deny(wl_col_session_t *worker, col_rel_t *source,
    const char *name, uint32_t rows)
{
    if (worker->worker_id != 0 || ordinary_delta_hook_seen)
        return;
    ordinary_delta_hook_seen = true;
    ordinary_delta_source = source;
    ordinary_delta_rows = source->nrows;
    ordinary_delta_view = source->view_generation;
    ordinary_delta_storage = source->storage_generation;
    ordinary_delta_columns = source->columns;
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(worker->memory_governor);
    col_rel_t *measured = NULL;
    int rc = wl_columnar_eval_test_prepare_worker_delta(&measured, name,
            source, rows, worker->memory_governor);
    ordinary_delta_hook_ok = rc == 0 && measured;
    col_rel_destroy(measured);
    if (!ordinary_delta_hook_ok)
        return;
    atomic_store_explicit(&budget->usable_bytes, 0, memory_order_release);
}

static void
ordinary_worker_delta_check(wl_col_session_t *worker, col_rel_t *source,
    int rc)
{
    if (worker->worker_id != 0 || source != ordinary_delta_source)
        return;
    ordinary_delta_refusal_unchanged = rc == ENOSPC
        && source->nrows == ordinary_delta_rows
        && source->view_generation == ordinary_delta_view
        && source->storage_generation == ordinary_delta_storage
        && source->columns == ordinary_delta_columns;
    atomic_store_explicit(&ordinary_delta_check_complete, true,
        memory_order_release);
}

static void
count_ordinary_worker_plan(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    if (sess->coordinator && sess->worker_id == 0)
        ordinary_gate_calls++;
}

static void
ordinary_worker_gate_boundary(wl_col_session_t *coord, uint32_t iteration,
    bool before)
{
    if (iteration != 0)
        return;
    wl_col_session_t *worker = &coord->tdd_workers[0];
    if (before) {
        ordinary_gate_workers = coord->tdd_workers_count;
        ordinary_gate_slots = worker->delta_pool->slot_used;
        ordinary_gate_used = worker->eval_arena->used;
        if (ordinary_gate_mode == 0 || ordinary_gate_mode == 3) {
            worker->current_iteration = 7;
            ordinary_gate_rc = wl_columnar_eval_stack_cleanup_begin(worker,
                    &ordinary_gate_frame);
        } else if (ordinary_gate_mode == 1 || ordinary_gate_mode == 4
            || ordinary_gate_mode == 5) {
            ordinary_gate_budget =
                wl_columnar_memory_governor_ref_get(coord->memory_governor);
            ordinary_gate_saved_mode = ordinary_gate_budget->mode;
            ordinary_gate_saved_limit =
                atomic_load_explicit(&ordinary_gate_budget->usable_bytes,
                    memory_order_relaxed);
            ordinary_gate_budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
            if (ordinary_gate_mode != 5)
                atomic_store_explicit(&ordinary_gate_budget->usable_bytes, 0,
                    memory_order_relaxed);
            ordinary_gate_budget_changed = true;
        }
        return;
    }
    if (ordinary_gate_budget_changed) {
        ordinary_gate_budget->mode = ordinary_gate_saved_mode;
        atomic_store_explicit(&ordinary_gate_budget->usable_bytes,
            ordinary_gate_saved_limit, memory_order_relaxed);
        ordinary_gate_budget_changed = false;
    }
    if (ordinary_gate_mode == 0 || ordinary_gate_mode == 3)
        ordinary_gate_verified = ordinary_gate_rc == 0 && ordinary_gate_frame
            && worker->cleanup_active_count == 1 &&
            worker->current_iteration == 7
            && !worker->tdd_subpass_active && !worker->tdd_outbound_only_active
            && worker->delta_pool->slot_used == ordinary_gate_slots
            && worker->eval_arena->used == ordinary_gate_used;
    else if (ordinary_gate_mode == 1 || ordinary_gate_mode == 4) {
        ordinary_gate_verified = worker->delta_pool->slot_used ==
            ordinary_gate_slots
            && worker->eval_arena->used == ordinary_gate_used;
        for (uint32_t w = 0; w < coord->tdd_workers_count; w++)
            ordinary_gate_verified &= !coord->tdd_workers[w].cleanup_active
                && !coord->tdd_workers[w].cleanup_pending
                && coord->tdd_workers[w].cleanup_reserved_bytes == 0;
    } else
        ordinary_gate_verified = true;
}

static void
test_tdd_ordinary_frame_gates(uint32_t workers, unsigned mode)
{
    TEST("ordinary TDD frames: entry guards, admission and outbound exclusion");
    uint32_t key = 0, projection[] = { 0 };
    const char *keys[] = { "col0" };
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN, .right_relation = "output", .left_keys = keys,
          .right_keys = keys, .key_count = 1, .project_indices = projection,
          .project_count = 1 },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    if (mode >= 2 && mode != 5) {
        ops[0].relation_name = "input";
        ops[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_FILTER,
                                 .filter_expr = { predicate, 2 } };
    }
    wl_plan_relation_t relation = { .name = "output", .delta_name = "$d$output",
                                    .ops = ops, .op_count = 6 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    tuple_collector_t tuples = { 0 };
    ordinary_gate_mode = mode;
    ordinary_gate_calls = ordinary_gate_workers = 0;
    ordinary_gate_verified = ordinary_gate_budget_changed = false;
    ordinary_gate_rc = 0;
    ordinary_gate_frame = NULL;
    ordinary_delta_hook_seen = ordinary_delta_hook_ok = false;
    ordinary_delta_refusal_unchanged = false;
    ordinary_delta_source = NULL;
    atomic_store_explicit(&ordinary_delta_check_complete, false,
        memory_order_release);
#define TDD_GATE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    TDD_GATE_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    values = malloc(65536 * sizeof(*values));
    TDD_GATE_CHECK(values, "input allocation");
    for (uint32_t i = 0; i < 65536; i++) values[i] = 42;
    TDD_GATE_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "input");
    if (mode < 2) {
        wirelog_column_type_t type = WIRELOG_TYPE_INT64;
        unowned = col_rel_new_auto("output", 1);
        TDD_GATE_CHECK(unowned && col_rel_set_column_types(unowned, &type,
            1) == 0
            && session_add_rel(sess, unowned) == 0, "typed empty IDB");
        unowned = NULL;
    }
    wl_columnar_eval_serial_test_after_plan = count_ordinary_worker_plan;
    wl_columnar_eval_test_subpass_boundary = ordinary_worker_gate_boundary;
    if (mode == 5) {
        wl_columnar_eval_test_before_worker_delta = ordinary_worker_delta_deny;
        wl_columnar_eval_test_after_worker_delta = ordinary_worker_delta_check;
    }
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
    wl_columnar_eval_test_subpass_boundary = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
    wl_columnar_eval_test_before_worker_delta = NULL;
    wl_columnar_eval_test_after_worker_delta = NULL;
    if (mode == 5)
        TDD_GATE_CHECK(atomic_load_explicit(
                &ordinary_delta_check_complete, memory_order_acquire)
            && ordinary_delta_hook_seen && ordinary_delta_hook_ok
            && ordinary_delta_refusal_unchanged, "worker delta preflight");
    else
        TDD_GATE_CHECK(ordinary_gate_verified &&
            ordinary_gate_workers == workers
            && ordinary_gate_calls == 0 && sess->tdd_executed_strata == 1,
            "actual dispatch bypassed gate or outbound exclusion");
    if (mode != 2) {
        if (mode == 5) {
            TDD_GATE_CHECK(sess->memory_budget_denied
                && wl_columnar_session_budget_denied(sess)
                && wl_facade_session_error_code_with_budget(rc, 0,
                wl_columnar_session_budget_denied(sess))
                == WIRELOG_ERR_MEMORY_BUDGET,
                "worker budget denial lost public error type");
            wl_columnar_session_budget_denial_clear(sess);
        }
        TDD_GATE_CHECK(rc == ((mode == 0 || mode == 3) ? EBUSY : ENOSPC) &&
            tuples.count == 0,
            "failure not propagated before output");
        if (ordinary_gate_frame)
            TDD_GATE_CHECK(wl_columnar_eval_stack_cleanup_finish(
                    &ordinary_gate_frame) == 0,
                "release active frame");
        rc = wl_session_snapshot(session, collect_tuple, &tuples);
    }
    TDD_GATE_CHECK(rc == 0 && tuples.count == 1 && tuples.rows[0][0] == 42
        && strcmp(tuples.relations[0],
        "output") == 0 && sess->tdd_workers_count == 0,
        "exact admitted snapshot retry");
cleanup:
    wl_columnar_eval_test_subpass_boundary = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
    wl_columnar_eval_test_before_worker_delta = NULL;
    wl_columnar_eval_test_after_worker_delta = NULL;
    if (ordinary_gate_budget_changed) {
        ordinary_gate_budget->mode = ordinary_gate_saved_mode;
        atomic_store_explicit(&ordinary_gate_budget->usable_bytes,
            ordinary_gate_saved_limit, memory_order_relaxed);
        ordinary_gate_budget_changed = false;
    }
    if (ordinary_gate_frame)
        (void)wl_columnar_eval_stack_cleanup_finish(&ordinary_gate_frame);
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef TDD_GATE_CHECK
}

extern int (*wl_columnar_eval_test_after_worker_private)(wl_col_session_t *,
    col_rel_t *, col_rel_t *, col_rel_t *);
extern void (*wl_columnar_eval_test_after_worker_image)(wl_col_session_t *,
    col_rel_t *, int);
extern int (*wl_columnar_eval_test_before_worker_dedup)(wl_col_session_t *,
    col_rel_t *, col_rel_t *, col_rel_t *);
extern void (*wl_columnar_eval_test_after_worker_dedup)(wl_col_session_t *,
    col_rel_t *, int);
extern void (*wl_columnar_eval_test_after_worker_private_error)(
    wl_col_session_t *, col_rel_t *, col_rel_t *, col_rel_t *, int);

enum {
    WL_WIDE_ROLLBACK_UNCLAIMED = -1,
    WL_WIDE_ROLLBACK_CLAIMED = -2
};

static atomic_int wide_rollback_worker =
    ATOMIC_VAR_INIT(WL_WIDE_ROLLBACK_UNCLAIMED);

static bool
wide_rollback_try_claim(void)
{
#ifdef _MSC_VER
    return _InterlockedCompareExchange((volatile LONG *)&wide_rollback_worker,
               WL_WIDE_ROLLBACK_CLAIMED,
               WL_WIDE_ROLLBACK_UNCLAIMED) == WL_WIDE_ROLLBACK_UNCLAIMED;
#else
    int unclaimed = WL_WIDE_ROLLBACK_UNCLAIMED;
    return atomic_compare_exchange_strong_explicit(&wide_rollback_worker,
               &unclaimed, WL_WIDE_ROLLBACK_CLAIMED, memory_order_acq_rel,
               memory_order_acquire);
#endif
}

static void
wide_rollback_publish(uint32_t worker_id)
{
#ifdef _MSC_VER
    (void)_InterlockedExchange((volatile LONG *)&wide_rollback_worker,
        (LONG)worker_id);
#else
    atomic_store_explicit(&wide_rollback_worker, (int)worker_id,
        memory_order_release);
#endif
}

static col_rel_t *wide_rollback_source;
static uint64_t wide_rollback_before;
static bool wide_rollback_private_seen, wide_rollback_source_unchanged;
static bool wide_rollback_prep_fault;
static bool wide_rollback_prep_seen, wide_rollback_prep_source_unchanged;
static bool wide_rollback_prep_fault_consumed;
static int wide_rollback_prep_rc;
static bool wide_dedup_seeded, wide_dedup_after_seen;
static bool wide_dedup_arm_alloc = true;
static bool wide_dedup_fault_consumed, wide_dedup_source_unchanged;
static int wide_dedup_after_rc;
static struct {
    wl_mutex_t mutex;
    wl_cond_t changed;
    bool initialized, failed, released, changed_budget;
    bool seeded, after_seen, source_unchanged, image_unchanged;
    bool reservation_unchanged, growth_succeeded;
    bool overflow, pad_held, pad_released, peer_blocked;
    unsigned arrived;
    int after_rc;
    col_rel_t *image;
    wl_columnar_memory_governor_t *governor;
    wl_columnar_memory_mode_t saved_mode;
    uint64_t saved_limit, baseline;
    bool exact_fit;
    uint64_t pad_bytes, request_bytes;
    wl_columnar_memory_reservation_t pad;
    uint64_t *slots, *slots_copy;
    uint64_t token_bytes, token_replacement, token_owner, token_state;
    uint8_t token_transition;
    const void *token_identity;
    wl_columnar_memory_governor_t *token_governor;
} wide_dedup_admission;
static struct {
    wl_mutex_t mutex;
    wl_cond_t changed;
    bool initialized, failed, released, changed_budget, exact_fit;
    bool overflow, pad_held, pad_released;
    bool prepared, after_seen, error_seen, image_unchanged;
    bool reservation_unchanged, source_unchanged, growth_succeeded;
    unsigned arrived;
    int after_rc;
    col_rel_t *image, *delta;
    wl_columnar_memory_governor_t *governor;
    wl_columnar_memory_mode_t saved_mode;
    uint64_t saved_limit, baseline, bytes, retained_bytes, token_bytes;
    uint64_t pad_bytes;
    wl_columnar_memory_reservation_t pad;
    uint64_t token_replacement, token_owner, token_state;
    uint8_t token_transition;
    const void *token_identity;
    wl_columnar_memory_governor_t *token_governor;
} wide_timestamp_admission;
static bool wide_merge_provisional[2], wide_merge_private_seen;
static uint32_t wide_merge_seeded_rows[2];
static bool wide_merge_after_seen, wide_merge_source_unchanged;
static bool wide_merge_fault_consumed;
static bool wide_merge_check_timestamps, wide_merge_timestamp_source_valid;
static atomic_bool wide_merge_timestamp_admission_failed;
static atomic_bool wide_merge_timestamp_seed_invalid;
static int wide_merge_after_rc;
static struct {
    wl_mutex_t mutex;
    wl_cond_t changed;
    bool initialized, failed, released, changed_budget, exact_fit;
    bool overflow, pad_held, pad_released, token_unchanged;
    bool prepared, pre_seen, post_seen, after_seen;
    bool source_unchanged, credit_returned, private_cleared;
    bool private_abort_seen;
    unsigned arrived;
    int after_rc;
    uint32_t rows;
    uint64_t bytes, baseline, saved_limit;
    uint64_t pad_bytes, token_bytes, token_replacement, token_owner;
    uint64_t token_state;
    uint8_t token_transition;
    const void *token_identity;
    wl_columnar_memory_governor_t *token_governor;
    wl_columnar_memory_reservation_t pad;
    col_rel_t *image;
    wl_columnar_memory_governor_t *governor;
    wl_columnar_memory_mode_t saved_mode;
    wl_columnar_memory_admission_status_t status;
} wide_radix_admission;
static col_rel_t *wide_timestamp_image, *wide_timestamp_delta;
static bool wide_timestamp_prepared, wide_timestamp_armed;
static bool wide_timestamp_error_seen, wide_timestamp_fault_consumed;
static bool wide_timestamp_source_unchanged, wide_timestamp_image_unpublished;
static int wide_timestamp_error_rc;
static col_arr_entry_t *wide_timestamp_arr_entry;
static uint64_t *wide_timestamp_ht_head;
static uint32_t *wide_timestamp_ht_next;
static uint32_t wide_timestamp_nbuckets, wide_timestamp_ht_cap;
static uint32_t wide_timestamp_indexed_rows, wide_timestamp_generation;
static uint64_t wide_timestamp_reserved_bytes;
static wl_columnar_memory_governor_t *wide_timestamp_reservation_governor;
static uint64_t wide_timestamp_reservation_bytes;
static uint64_t wide_timestamp_replacement_bytes;
static uint8_t wide_timestamp_transition_kind;
static uint64_t wide_timestamp_owner_bits, wide_timestamp_reservation_state;
static const void *wide_timestamp_reservation_identity;
static bool wide_timestamp_arr_built, wide_timestamp_boundary_seen;
static bool wide_timestamp_arr_unchanged;
static bool wide_timestamp_boundary_source_unchanged;
static bool wide_timestamp_capture_arr;
#ifdef _MSC_VER
#define WL_WIDE_MERGE_THREAD_LOCAL __declspec(thread)
#else
#define WL_WIDE_MERGE_THREAD_LOCAL _Thread_local
#endif
static WL_WIDE_MERGE_THREAD_LOCAL bool wide_merge_fail_next_alloc;
static WL_WIDE_MERGE_THREAD_LOCAL col_rel_t *wide_radix_armed_image;
#undef WL_WIDE_MERGE_THREAD_LOCAL

static bool
wide_merge_alloc_hook(const char *site)
{
    if (wide_merge_fail_next_alloc
        && strcmp(site, "radix_workspace_perm_a") == 0) {
        wide_merge_fail_next_alloc = false;
        return true;
    }
    return false;
}

wl_columnar_consolidate_alloc_hook_t wl_columnar_consolidate_alloc_hook
    = wide_merge_alloc_hook;

static uint64_t
wide_rollback_fingerprint(const col_rel_t *source)
{
    uint64_t hash = UINT64_C(1469598103934665603);
#define WIDE_MIX(value) do { hash ^= (uint64_t)(uintptr_t)(value); \
                             hash *= UINT64_C(1099511628211); } while (0)
    WIDE_MIX(source->nrows);
    WIDE_MIX(source->sorted_nrows);
    WIDE_MIX(source->base_nrows);
    WIDE_MIX(source->run_count);
    WIDE_MIX(source->merge_buf_cap);
    WIDE_MIX(source->view_generation);
    WIDE_MIX(source->storage_generation);
    WIDE_MIX(source->columns);
    WIDE_MIX(source->timestamps);
    WIDE_MIX(source->timestamp_capacity);
    WIDE_MIX(source->dedup_slots);
    WIDE_MIX(source->dedup_cap);
    WIDE_MIX(source->dedup_count);
    WIDE_MIX(source->dedup_reserved_bytes);
    WIDE_MIX(source->dedup_reservation.bytes);
    for (uint32_t i = 0; i < source->run_count; i++)
        WIDE_MIX(source->run_ends[i]);
    for (uint32_t r = 0; r < source->nrows; r++)
        for (uint32_t c = 0; c < source->ncols; c++)
            WIDE_MIX(source->columns[c][r]);
    if (source->timestamps && source->timestamp_capacity >= source->nrows)
        for (uint32_t r = 0; r < source->nrows; r++) {
            const col_delta_timestamp_t *stamp = &source->timestamps[r];
            WIDE_MIX(stamp->iteration);
            WIDE_MIX(stamp->stratum);
            WIDE_MIX(stamp->worker);
            WIDE_MIX(stamp->_reserved);
            WIDE_MIX(stamp->multiplicity);
        }
    for (uint32_t i = 0; i < source->dedup_cap; i++)
        WIDE_MIX(source->dedup_slots[i]);
#undef WIDE_MIX
    return hash;
}

static void
wide_rollback_before_image(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *delta)
{
    (void)delta;
    bool stamped_source_valid = true;
    /* Nonempty partition scatter creates an ungoverned relation; admit it
     * before the private-image transaction on both attempts. */
    if (wide_merge_check_timestamps && !source->memory_governor
        && col_rel_attach_memory_governor(source,
        worker->memory_governor) != 0)
        atomic_store_explicit(&wide_merge_timestamp_admission_failed, true,
            memory_order_release);
    if (wide_merge_check_timestamps) {
        uint32_t seeded = wide_merge_seeded_rows[worker->worker_id];
        stamped_source_valid = seeded > 0 && seeded <= source->nrows
            && source->ncols == 9 && source->columns
            && source->timestamps
            && source->timestamp_capacity >= source->nrows;
        for (uint32_t c = 0; stamped_source_valid
            && c < source->ncols; c++)
            if (!source->columns[c])
                stamped_source_valid = false;
        uint32_t seen = 0;
        for (uint32_t r = 0; stamped_source_valid
            && r < source->nrows; r++) {
            int64_t key = source->columns[0][r];
            if (key < 0 || key >= 4) {
                stamped_source_valid = false;
                break;
            }
            for (uint32_t c = 1; c < source->ncols; c++)
                if (source->columns[c][r] != key * 100 + c)
                    stamped_source_valid = false;
            if (r < seeded) {
                const col_delta_timestamp_t *stamp = &source->timestamps[r];
                if ((seen & (1u << key)) != 0
                    || stamp->iteration != (uint32_t)key + 1u
                    || stamp->stratum != (uint32_t)key + 2u
                    || stamp->worker != (uint32_t)key + 3u
                    || stamp->_reserved != 0 || stamp->multiplicity != 1)
                    stamped_source_valid = false;
                seen |= 1u << key;
            }
        }
        if (!stamped_source_valid) {
            atomic_store_explicit(&wide_merge_timestamp_seed_invalid, true,
                memory_order_release);
            return;
        }
        /* Provisional rows have not been stamped yet. Initialize only that
         * suffix before the fingerprint and private-image copy. */
        for (uint32_t r = seeded; r < source->nrows; r++) {
            uint32_t key = (uint32_t)source->columns[0][r];
            source->timestamps[r] = (col_delta_timestamp_t){
                .iteration = key + 1u, .stratum = key + 2u,
                .worker = key + 3u, ._reserved = 0, .multiplicity = 1
            };
        }
        for (uint32_t r = 0; r < source->nrows; r++) {
            uint32_t key = (uint32_t)source->columns[0][r];
            const col_delta_timestamp_t *stamp = &source->timestamps[r];
            if (stamp->iteration != key + 1u
                || stamp->stratum != key + 2u
                || stamp->worker != key + 3u
                || stamp->_reserved != 0 || stamp->multiplicity != 1) {
                atomic_store_explicit(&wide_merge_timestamp_seed_invalid,
                    true, memory_order_release);
                return;
            }
        }
    }
    if (!wide_rollback_try_claim())
        return;
    wide_rollback_source = source;
    wide_rollback_before = wide_rollback_fingerprint(source);
    if (wide_merge_check_timestamps)
        wide_merge_timestamp_source_valid = stamped_source_valid;
    if (wide_timestamp_capture_arr) {
        for (uint32_t i = 0; i < worker->arr_count; i++) {
            col_arr_entry_t *entry = &worker->arr_entries[i];
            if (!entry->rel_name || strcmp(entry->rel_name, "output") != 0
                || entry->key_count != 1 || !entry->key_cols
                || entry->key_cols[0] != 0)
                continue;
            col_arrangement_t *arr = &entry->arr;
            /* An empty source has no ht_next allocation or indexed rows. */
            wide_timestamp_arr_built = arr->nbuckets > 0 && arr->ht_head
                && arr->generation != 0
                && arr->reserved_bytes > 0
                && arr->reservation.bytes > 0;
            wide_timestamp_arr_entry = entry;
            wide_timestamp_ht_head = arr->ht_head;
            wide_timestamp_ht_next = arr->ht_next;
            wide_timestamp_nbuckets = arr->nbuckets;
            wide_timestamp_ht_cap = arr->ht_cap;
            wide_timestamp_indexed_rows = arr->indexed_rows;
            wide_timestamp_generation = arr->generation;
            wide_timestamp_reserved_bytes = arr->reserved_bytes;
            wide_timestamp_reservation_governor = arr->reservation.governor;
            wide_timestamp_reservation_bytes = arr->reservation.bytes;
            wide_timestamp_replacement_bytes =
                arr->reservation.replacement_bytes;
            wide_timestamp_transition_kind = arr->reservation.transition_kind;
            wide_timestamp_owner_bits = atomic_load_explicit(
                &arr->reservation.owner_bits, memory_order_acquire);
            wide_timestamp_reservation_state = atomic_load_explicit(
                &arr->reservation.state, memory_order_acquire);
            wide_timestamp_reservation_identity = arr->reservation.identity;
            break;
        }
    }
    if (wide_rollback_prep_fault)
        wl_columnar_relation_test_fail_next_governed_copy_payload_alloc();
    wide_rollback_publish(worker->worker_id);
}

static void
wide_timestamp_after_subpass(wl_col_session_t *coord, uint32_t iteration,
    bool before)
{
    (void)iteration;
    if (before || wide_timestamp_boundary_seen)
        return;
    wide_timestamp_boundary_seen = true;
    if (!wide_timestamp_arr_entry)
        return;
    int worker_id = atomic_load_explicit(&wide_rollback_worker,
            memory_order_acquire);
    if (worker_id < 0 || (uint32_t)worker_id >= coord->tdd_workers_count)
        return;
    wl_col_session_t *worker = &coord->tdd_workers[worker_id];
    wide_timestamp_boundary_source_unchanged = wide_rollback_source
        && wide_rollback_fingerprint(wide_rollback_source)
        == wide_rollback_before;
    for (uint32_t i = 0; i < worker->arr_count; i++) {
        col_arr_entry_t *entry = &worker->arr_entries[i];
        if (!entry->rel_name || strcmp(entry->rel_name, "output") != 0
            || entry->key_count != 1 || !entry->key_cols
            || entry->key_cols[0] != 0)
            continue;
        col_arrangement_t *arr = &entry->arr;
        wide_timestamp_arr_unchanged = entry == wide_timestamp_arr_entry
            && arr->ht_head == wide_timestamp_ht_head
            && arr->ht_next == wide_timestamp_ht_next
            && arr->nbuckets == wide_timestamp_nbuckets
            && arr->ht_cap == wide_timestamp_ht_cap
            && arr->indexed_rows == wide_timestamp_indexed_rows
            && arr->generation == wide_timestamp_generation
            && arr->reserved_bytes == wide_timestamp_reserved_bytes
            && arr->reservation.governor
            == wide_timestamp_reservation_governor
            && arr->reservation.bytes == wide_timestamp_reservation_bytes
            && arr->reservation.replacement_bytes
            == wide_timestamp_replacement_bytes
            && arr->reservation.transition_kind
            == wide_timestamp_transition_kind
            && atomic_load_explicit(&arr->reservation.owner_bits,
                memory_order_acquire) == wide_timestamp_owner_bits
            && atomic_load_explicit(&arr->reservation.state,
                memory_order_acquire) == wide_timestamp_reservation_state
            && arr->reservation.identity
            == wide_timestamp_reservation_identity;
        break;
    }
}

static void
wide_rollback_after_image(wl_col_session_t *worker, col_rel_t *source,
    int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return;
    wide_rollback_prep_seen = true;
    wide_rollback_prep_rc = rc;
    wide_rollback_prep_fault_consumed =
        !wl_columnar_relation_test_governed_copy_payload_alloc_pending();
    wl_columnar_relation_test_clear_governed_copy_payload_alloc();
    wide_rollback_prep_source_unchanged =
        wide_rollback_fingerprint(source) == wide_rollback_before;
}

static int
wide_rollback_after_private(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source || wide_rollback_private_seen)
        return 0;
    wide_rollback_private_seen = image && image != source && delta
        && delta->nrows > 0 && image->nrows > 0;
    wide_rollback_source_unchanged =
        wide_rollback_fingerprint(source) == wide_rollback_before;
    return ENOMEM; /* fail after private consolidation, before source commit */
}

static int
wide_dedup_before(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return 0;
    if (!image || image == source || !delta || !image->dedup_slots
        || image->dedup_cap != 1024 || image->dedup_count != 0
        || image->nrows == 0)
        return EINVAL;
    uint64_t *row_hashes = malloc((size_t)image->nrows * sizeof(uint64_t));
    if (!row_hashes)
        return ENOMEM;
    for (uint32_t r = 0; r < image->nrows; r++)
        row_hashes[r] = wl_columnar_eval_dedup_row_hash(image, r);
    uint32_t seeded = 0;
    for (uint64_t candidate = 1; seeded < 717; candidate++) {
        bool collision = false;
        for (uint32_t r = 0; r < image->nrows; r++)
            if (candidate == row_hashes[r]) {
                collision = true;
                break;
            }
        if (collision)
            continue;
        bool inserted = false;
        int rc = wl_columnar_eval_dedup_set_insert_checked(image,
                candidate, &inserted);
        if (rc != 0 || !inserted) {
            free(row_hashes);
            return rc ? rc : EINVAL;
        }
        seeded++;
    }
    free(row_hashes);
    if (image->dedup_cap != 1024 || image->dedup_count != 717
        || wide_rollback_fingerprint(source) != wide_rollback_before)
        return EINVAL;
    wide_dedup_seeded = true;
    if (wide_dedup_arm_alloc)
        wl_columnar_eval_dedup_test_fail_next_worker_growth_alloc();
    return 0;
}

static void
wide_dedup_after(wl_col_session_t *worker, col_rel_t *source, int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return;
    wide_dedup_after_seen = true;
    wide_dedup_after_rc = rc;
    wide_dedup_fault_consumed =
        !wl_columnar_eval_dedup_test_worker_growth_alloc_pending();
    wide_dedup_source_unchanged =
        wide_rollback_fingerprint(source) == wide_rollback_before;
}

static void
wide_dedup_admission_release(void)
{
    if (wide_dedup_admission.pad_held) {
        if (!wl_columnar_memory_rollback(&wide_dedup_admission.pad)
            || wl_columnar_memory_reserved(wide_dedup_admission.governor)
            != wide_dedup_admission.baseline)
            wide_dedup_admission.failed = true;
        wide_dedup_admission.pad_held = false;
        wide_dedup_admission.pad_released = true;
    }
    if (wide_dedup_admission.changed_budget) {
        if (!wide_dedup_admission.overflow)
            wide_dedup_admission.governor->mode =
                wide_dedup_admission.saved_mode;
        atomic_store_explicit(&wide_dedup_admission.governor->usable_bytes,
            wide_dedup_admission.saved_limit, memory_order_relaxed);
        wide_dedup_admission.changed_budget = false;
    }
    wide_dedup_admission.released = true;
    wl_cond_broadcast(&wide_dedup_admission.changed);
}

static bool
wide_dedup_admission_token_unchanged(const col_rel_t *image)
{
    const wl_columnar_memory_reservation_t *token =
        &image->dedup_reservation;
    return image->dedup_slots == wide_dedup_admission.slots
           && image->dedup_cap == 1024u && image->dedup_count == 717u
           && image->dedup_reserved_bytes == 8192u
           && wide_dedup_admission.slots_copy
           && memcmp(image->dedup_slots, wide_dedup_admission.slots_copy,
               8192u) == 0
           && token->governor == wide_dedup_admission.token_governor
           && token->bytes == wide_dedup_admission.token_bytes
           && token->replacement_bytes ==
           wide_dedup_admission.token_replacement
           && token->transition_kind ==
           wide_dedup_admission.token_transition
           && atomic_load_explicit(&token->owner_bits, memory_order_acquire)
           == wide_dedup_admission.token_owner
           && atomic_load_explicit(&token->state, memory_order_acquire)
           == wide_dedup_admission.token_state
           && token->identity == wide_dedup_admission.token_identity;
}

static void
wide_dedup_admission_fail(void)
{
    wide_dedup_admission.failed = true;
    wide_dedup_admission_release();
}

static int
wide_dedup_admission_before(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    wl_mutex_lock(&wide_dedup_admission.mutex);
    bool finished = wide_dedup_admission.released;
    wl_mutex_unlock(&wide_dedup_admission.mutex);
    if (finished)
        return 0;
    bool target = (int)worker->worker_id == atomic_load_explicit(
        &wide_rollback_worker, memory_order_acquire);
    if (target) {
        if (source != wide_rollback_source || !image || image == source
            || !delta || !image->memory_governor
            || wide_dedup_before(worker, source, image, delta) != 0
            || image->dedup_reserved_bytes != 8192u
            || image->dedup_reservation.bytes != 8192u) {
            wl_mutex_lock(&wide_dedup_admission.mutex);
            wide_dedup_admission_fail();
            wl_mutex_unlock(&wide_dedup_admission.mutex);
            return EINVAL;
        }
        wide_dedup_admission.seeded = true;
        wide_dedup_admission.image = image;
    }
    wl_mutex_lock(&wide_dedup_admission.mutex);
    wide_dedup_admission.arrived++;
    wl_cond_broadcast(&wide_dedup_admission.changed);
    if (!target) {
        while (!wide_dedup_admission.released) {
            wide_dedup_admission.peer_blocked = true;
            if (probe_cond_wait_for(&wide_dedup_admission.changed,
                &wide_dedup_admission.mutex, 5000) != 0)
                wide_dedup_admission_fail();
        }
        bool failed = wide_dedup_admission.failed;
        wl_mutex_unlock(&wide_dedup_admission.mutex);
        return failed ? ETIMEDOUT : 0;
    }
    while (wide_dedup_admission.arrived != 2
        && !wide_dedup_admission.failed)
        if (probe_cond_wait_for(&wide_dedup_admission.changed,
            &wide_dedup_admission.mutex, 5000) != 0)
            wide_dedup_admission_fail();
    if (wide_dedup_admission.failed) {
        wl_mutex_unlock(&wide_dedup_admission.mutex);
        return ETIMEDOUT;
    }
    wide_dedup_admission.governor = wl_columnar_memory_governor_ref_get(
        image->memory_governor);
    wide_dedup_admission.baseline = wl_columnar_memory_reserved(
        wide_dedup_admission.governor);
    wide_dedup_admission.saved_mode = wide_dedup_admission.governor->mode;
    wide_dedup_admission.saved_limit = atomic_load_explicit(
        &wide_dedup_admission.governor->usable_bytes, memory_order_relaxed);
    if (wide_dedup_admission.overflow) {
        const wl_columnar_memory_reservation_t *token =
            &image->dedup_reservation;
        wide_dedup_admission.request_bytes = 2048u * sizeof(uint64_t);
        if (wide_dedup_admission.request_bytes == 0
            || wide_dedup_admission.baseline > UINT64_MAX
            - wide_dedup_admission.request_bytes) {
            wide_dedup_admission_fail();
            wl_mutex_unlock(&wide_dedup_admission.mutex);
            return EINVAL;
        }
        wide_dedup_admission.slots = image->dedup_slots;
        wide_dedup_admission.slots_copy = malloc(8192u);
        if (!wide_dedup_admission.slots_copy) {
            wide_dedup_admission_fail();
            wl_mutex_unlock(&wide_dedup_admission.mutex);
            return ENOMEM;
        }
        memcpy(wide_dedup_admission.slots_copy, image->dedup_slots, 8192u);
        wide_dedup_admission.token_governor = token->governor;
        wide_dedup_admission.token_bytes = token->bytes;
        wide_dedup_admission.token_replacement = token->replacement_bytes;
        wide_dedup_admission.token_transition = token->transition_kind;
        wide_dedup_admission.token_owner = atomic_load_explicit(
            &token->owner_bits, memory_order_acquire);
        wide_dedup_admission.token_state = atomic_load_explicit(
            &token->state, memory_order_acquire);
        wide_dedup_admission.token_identity = token->identity;
        wide_dedup_admission.pad_bytes = UINT64_MAX
            - wide_dedup_admission.baseline
            - wide_dedup_admission.request_bytes + 1u;
        wl_columnar_memory_reservation_init(&wide_dedup_admission.pad);
        atomic_store_explicit(&wide_dedup_admission.governor->usable_bytes,
            UINT64_MAX, memory_order_relaxed);
        wide_dedup_admission.changed_budget = true;
        wl_columnar_memory_admission_status_t status =
            wl_columnar_memory_reserve_checked(
            wide_dedup_admission.governor,
            wide_dedup_admission.pad_bytes, &wide_dedup_admission.pad);
        if (status != WL_COLUMNAR_MEMORY_ADMISSION_OK
            && status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY) {
            wide_dedup_admission_fail();
            wl_mutex_unlock(&wide_dedup_admission.mutex);
            return EINVAL;
        }
        wide_dedup_admission.pad_held = true;
        if (wl_columnar_memory_reserved(wide_dedup_admission.governor)
            != wide_dedup_admission.baseline
            + wide_dedup_admission.pad_bytes) {
            wide_dedup_admission_fail();
            wl_mutex_unlock(&wide_dedup_admission.mutex);
            return EINVAL;
        }
        wl_mutex_unlock(&wide_dedup_admission.mutex);
        return 0;
    }
    wide_dedup_admission.governor->mode =
        WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&wide_dedup_admission.governor->usable_bytes,
        wide_dedup_admission.baseline
        + (wide_dedup_admission.exact_fit ? 16384u : 16383u),
        memory_order_relaxed);
    wide_dedup_admission.changed_budget = true;
    wl_mutex_unlock(&wide_dedup_admission.mutex);
    return 0;
}

static void
wide_dedup_admission_after(wl_col_session_t *worker, col_rel_t *source,
    int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire))
        return;
    wl_mutex_lock(&wide_dedup_admission.mutex);
    if (wide_dedup_admission.released) {
        wl_mutex_unlock(&wide_dedup_admission.mutex);
        return;
    }
    wide_dedup_admission.after_seen = true;
    wide_dedup_admission.after_rc = rc;
    wide_dedup_admission.source_unchanged = source == wide_rollback_source
        && wide_rollback_fingerprint(source) == wide_rollback_before;
    col_rel_t *image = wide_dedup_admission.image;
    wide_dedup_admission.image_unchanged = image
        && image->dedup_cap == 1024u && image->dedup_count == 717u
        && image->dedup_reserved_bytes == 8192u
        && image->dedup_reservation.bytes == 8192u
        && (!wide_dedup_admission.overflow
        || wide_dedup_admission_token_unchanged(image));
    wide_dedup_admission.growth_succeeded = image
        && image->dedup_cap == 2048u
        && image->dedup_reserved_bytes == 16384u
        && image->dedup_reservation.bytes == 16384u;
    wide_dedup_admission.reservation_unchanged =
        wide_dedup_admission.governor
        && wl_columnar_memory_reserved(wide_dedup_admission.governor)
        == wide_dedup_admission.baseline
        + (wide_dedup_admission.overflow
                ? wide_dedup_admission.pad_bytes : 0u);
    wide_dedup_admission_release();
    wl_mutex_unlock(&wide_dedup_admission.mutex);
}

static void
wide_merge_before_delta(wl_col_session_t *worker, col_rel_t *source,
    const char *name, uint32_t new_rows)
{
    (void)name;
    if (worker->worker_id >= 2 || !source || !source->columns
        || !source->column_types || source->ncols <= 8 || new_rows <= 32
        || new_rows > source->nrows)
        return;
    for (uint32_t c = 0; c < source->ncols; c++)
        if (source->column_types[c] != WIRELOG_TYPE_INT64)
            return;
    uint32_t first = source->nrows - new_rows;
    if (wide_merge_check_timestamps)
        wide_merge_seeded_rows[worker->worker_id] = first;
    for (uint32_t r = first + 1; r < source->nrows; r++) {
        if (source->columns[0][r - 1] > source->columns[0][r]) {
            wide_merge_provisional[worker->worker_id] = true;
            break;
        }
    }
}

static int
wide_merge_before(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return 0;
    if (!image || image == source || !delta || !image->dedup_slots
        || image->nrows == 0 || !wide_merge_provisional[worker->worker_id]
        || wide_rollback_fingerprint(source) != wide_rollback_before)
        return EINVAL;
    wl_columnar_eval_dedup_set_clear(image);
    wide_merge_private_seen = !image->dedup_slots;
    wide_merge_fail_next_alloc = true;
    return 0;
}

static void
wide_merge_after(wl_col_session_t *worker, col_rel_t *source, int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return;
    wide_merge_after_seen = true;
    wide_merge_after_rc = rc;
    wide_merge_fault_consumed = !wide_merge_fail_next_alloc;
    wide_merge_source_unchanged =
        wide_rollback_fingerprint(source) == wide_rollback_before;
}

static void
wide_radix_release_locked(void)
{
    if (wide_radix_admission.pad_held) {
        if (!wl_columnar_memory_rollback(&wide_radix_admission.pad)
            || wl_columnar_memory_reserved(wide_radix_admission.governor)
            != wide_radix_admission.baseline)
            wide_radix_admission.failed = true;
        wide_radix_admission.pad_held = false;
        wide_radix_admission.pad_released = true;
    }
    if (wide_radix_admission.changed_budget) {
        if (!wide_radix_admission.overflow)
            wide_radix_admission.governor->mode =
                wide_radix_admission.saved_mode;
        atomic_store_explicit(&wide_radix_admission.governor->usable_bytes,
            wide_radix_admission.saved_limit, memory_order_relaxed);
        wide_radix_admission.changed_budget = false;
    }
    wide_radix_admission.released = true;
    wl_cond_broadcast(&wide_radix_admission.changed);
}

static void
wide_radix_transition(const col_rel_t *rel, uint64_t workspace_bytes,
    uint64_t additional_scratch_bytes, uint64_t total_scratch_bytes,
    wl_columnar_radix_admission_phase_t phase,
    wl_columnar_memory_admission_status_t status)
{
    if (!wide_radix_armed_image || rel != wide_radix_armed_image)
        return;
    wl_mutex_lock(&wide_radix_admission.mutex);
    if (phase == WL_COLUMNAR_RADIX_ADMISSION_BEFORE) {
        wide_radix_admission.pre_seen = true;
        uint32_t rows = rel->nrows;
        bool integer_columns = rel->column_types && rel->ncols > 0;
        for (uint32_t c = 0; integer_columns && c < rel->ncols; c++)
            integer_columns = rel->column_types[c] == WIRELOG_TYPE_INT64;
        if (wide_radix_admission.failed || wide_radix_admission.arrived != 2
            || wide_radix_admission.image != rel || rel->timestamps
            || !integer_columns
            || rows < 33u || rows >= 50000u
            || workspace_bytes != (uint64_t)17u * rows
            || additional_scratch_bytes != 0
            || total_scratch_bytes != workspace_bytes
            || !rel->memory_governor) {
            wide_radix_admission.failed = true;
        } else {
            wide_radix_admission.rows = rows;
            wide_radix_admission.bytes = workspace_bytes;
            wide_radix_admission.governor =
                wl_columnar_memory_governor_ref_get(rel->memory_governor);
            wide_radix_admission.baseline = wl_columnar_memory_reserved(
                wide_radix_admission.governor);
            if (workspace_bytes == 0 || wide_radix_admission.baseline
                > UINT64_MAX - total_scratch_bytes) {
                wide_radix_admission.failed = true;
                wl_mutex_unlock(&wide_radix_admission.mutex);
                return;
            }
            const wl_columnar_memory_reservation_t *token =
                &rel->retained_reservation;
            wide_radix_admission.token_bytes = token->bytes;
            wide_radix_admission.token_replacement =
                token->replacement_bytes;
            wide_radix_admission.token_transition = token->transition_kind;
            wide_radix_admission.token_governor = token->governor;
            wide_radix_admission.token_owner = atomic_load_explicit(
                &token->owner_bits, memory_order_acquire);
            wide_radix_admission.token_state = atomic_load_explicit(
                &token->state, memory_order_acquire);
            wide_radix_admission.token_identity = token->identity;
            if (!wide_radix_admission.overflow)
                wide_radix_admission.saved_mode =
                    wide_radix_admission.governor->mode;
            wide_radix_admission.saved_limit = atomic_load_explicit(
                &wide_radix_admission.governor->usable_bytes,
                memory_order_relaxed);
            if (wide_radix_admission.overflow) {
                wide_radix_admission.pad_bytes = UINT64_MAX
                    - wide_radix_admission.baseline
                    - total_scratch_bytes + 1u;
                wl_columnar_memory_reservation_init(&wide_radix_admission.pad);
                atomic_store_explicit(
                    &wide_radix_admission.governor->usable_bytes,
                    UINT64_MAX, memory_order_relaxed);
                wide_radix_admission.changed_budget = true;
                wl_columnar_memory_admission_status_t pad_status =
                    wl_columnar_memory_reserve_checked(
                    wide_radix_admission.governor,
                    wide_radix_admission.pad_bytes,
                    &wide_radix_admission.pad);
                if (pad_status != WL_COLUMNAR_MEMORY_ADMISSION_OK
                    && pad_status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY)
                    wide_radix_admission.failed = true;
                else {
                    wide_radix_admission.pad_held = true;
                    if (wl_columnar_memory_reserved(
                            wide_radix_admission.governor)
                        != wide_radix_admission.baseline
                        + wide_radix_admission.pad_bytes)
                        wide_radix_admission.failed = true;
                }
            } else {
                wide_radix_admission.governor->mode =
                    WL_COLUMNAR_MEMORY_MODE_ENFORCING;
                atomic_store_explicit(
                    &wide_radix_admission.governor->usable_bytes,
                    wide_radix_admission.baseline + workspace_bytes
                    - (wide_radix_admission.exact_fit ? 0u : 1u),
                    memory_order_relaxed);
                wide_radix_admission.changed_budget = true;
            }
        }
    } else {
        wide_radix_admission.post_seen = true;
        wide_radix_admission.status = status;
        uint64_t expected = wide_radix_admission.baseline
            + (wide_radix_admission.overflow
                ? wide_radix_admission.pad_bytes
                : wide_radix_admission.exact_fit
                ? wide_radix_admission.bytes : 0u);
        const wl_columnar_memory_reservation_t *token =
            &rel->retained_reservation;
        wide_radix_admission.token_unchanged =
            token->bytes == wide_radix_admission.token_bytes
            && token->replacement_bytes
            == wide_radix_admission.token_replacement
            && token->transition_kind
            == wide_radix_admission.token_transition
            && token->governor == wide_radix_admission.token_governor
            && atomic_load_explicit(&token->owner_bits,
                memory_order_acquire) == wide_radix_admission.token_owner
            && atomic_load_explicit(&token->state,
                memory_order_acquire) == wide_radix_admission.token_state
            && token->identity == wide_radix_admission.token_identity;
        if (!wide_radix_admission.pre_seen
            || status != (wide_radix_admission.overflow
                ? WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW
                : wide_radix_admission.exact_fit
                ? WL_COLUMNAR_MEMORY_ADMISSION_OK
                : WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
            || !wide_radix_admission.token_unchanged
            || !wide_radix_admission.governor
            || wl_columnar_memory_reserved(wide_radix_admission.governor)
            != expected)
            wide_radix_admission.failed = true;
        wide_radix_armed_image = NULL;
        /* The budget applies only to this exact reservation attempt. */
        if (wide_radix_admission.changed_budget
            && !wide_radix_admission.overflow) {
            wide_radix_admission.governor->mode =
                wide_radix_admission.saved_mode;
            atomic_store_explicit(&wide_radix_admission.governor->usable_bytes,
                wide_radix_admission.saved_limit, memory_order_relaxed);
            wide_radix_admission.changed_budget = false;
        }
    }
    wl_mutex_unlock(&wide_radix_admission.mutex);
}

static int
wide_radix_before(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    bool target = (int)worker->worker_id == atomic_load_explicit(
        &wide_rollback_worker, memory_order_acquire);
    wl_mutex_lock(&wide_radix_admission.mutex);
    if (wide_radix_admission.released) {
        wl_mutex_unlock(&wide_radix_admission.mutex);
        return 0;
    }
    if (target) {
        if (source != wide_rollback_source || !image || image == source
            || !delta || !image->dedup_slots || image->nrows == 0
            || !wide_merge_provisional[worker->worker_id]
            || wide_rollback_fingerprint(source) != wide_rollback_before) {
            wide_radix_admission.failed = true;
            wide_radix_release_locked();
            wl_mutex_unlock(&wide_radix_admission.mutex);
            return EINVAL;
        }
        wl_columnar_eval_dedup_set_clear(image);
        wide_radix_admission.private_cleared = !image->dedup_slots;
        wide_radix_admission.image = image;
        wide_radix_admission.prepared = true;
        wide_radix_armed_image = image;
    }
    wide_radix_admission.arrived++;
    wl_cond_broadcast(&wide_radix_admission.changed);
    if (!target) {
        while (!wide_radix_admission.released)
            if (probe_cond_wait_for(&wide_radix_admission.changed,
                &wide_radix_admission.mutex, 5000) != 0) {
                wide_radix_admission.failed = true;
                wide_radix_release_locked();
            }
        bool failed = wide_radix_admission.failed;
        wl_mutex_unlock(&wide_radix_admission.mutex);
        return failed ? ETIMEDOUT : 0;
    }
    while (wide_radix_admission.arrived != 2
        && !wide_radix_admission.failed)
        if (probe_cond_wait_for(&wide_radix_admission.changed,
            &wide_radix_admission.mutex, 5000) != 0) {
            wide_radix_admission.failed = true;
            wide_radix_release_locked();
        }
    bool failed = wide_radix_admission.failed;
    wl_mutex_unlock(&wide_radix_admission.mutex);
    return failed ? ETIMEDOUT : 0;
}

static void
wide_radix_after(wl_col_session_t *worker, col_rel_t *source, int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire))
        return;
    wl_mutex_lock(&wide_radix_admission.mutex);
    if (wide_radix_admission.released) {
        wl_mutex_unlock(&wide_radix_admission.mutex);
        return;
    }
    wide_radix_admission.after_seen = true;
    wide_radix_admission.after_rc = rc;
    wide_radix_admission.source_unchanged = source == wide_rollback_source
        && wide_rollback_fingerprint(source) == wide_rollback_before;
    wide_radix_admission.credit_returned = wide_radix_admission.governor
        && wl_columnar_memory_reserved(wide_radix_admission.governor)
        == wide_radix_admission.baseline
        + (wide_radix_admission.overflow
                ? wide_radix_admission.pad_bytes : 0u);
    if (!wide_radix_admission.pre_seen || !wide_radix_admission.post_seen
        || !wide_radix_admission.source_unchanged
        || !wide_radix_admission.credit_returned
        || !wide_radix_admission.token_unchanged
        || rc != (wide_radix_admission.overflow ? EOVERFLOW
            : wide_radix_admission.exact_fit ? 0 : ENOMEM))
        wide_radix_admission.failed = true;
    wide_radix_release_locked();
    wl_mutex_unlock(&wide_radix_admission.mutex);
}

static int
wide_radix_abort_private(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    (void)delta;
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire))
        return 0;
    wl_mutex_lock(&wide_radix_admission.mutex);
    wide_radix_admission.private_abort_seen =
        wide_radix_admission.exact_fit && wide_radix_admission.after_seen
        && wide_radix_admission.after_rc == 0
        && image == wide_radix_admission.image
        && source == wide_rollback_source
        && wide_radix_admission.source_unchanged
        && wide_radix_admission.credit_returned;
    if (!wide_radix_admission.private_abort_seen)
        wide_radix_admission.failed = true;
    wl_mutex_unlock(&wide_radix_admission.mutex);
    return ENOMEM;
}

static int
wide_timestamp_before(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return 0;
    if (!image || image == source || !delta || !image->dedup_slots
        || image->timestamps || image->capacity == 0
        || !image->memory_governor
        || wide_rollback_fingerprint(source) != wide_rollback_before)
        return EINVAL;
    wide_timestamp_image = image;
    wide_timestamp_delta = delta;
    wide_timestamp_prepared = true;
    return 0;
}

static void
wide_timestamp_after_dedup(wl_col_session_t *worker, col_rel_t *source,
    int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return;
    if (rc != 0 || !wide_timestamp_prepared || !wide_timestamp_image
        || !wide_timestamp_delta || wide_timestamp_delta->nrows == 0
        || wide_timestamp_image->timestamps)
        return;
    wide_timestamp_armed = true;
    wl_columnar_relation_test_fail_next_governed_timestamp_alloc();
}

static void
wide_timestamp_after_error(wl_col_session_t *worker, col_rel_t *source,
    col_rel_t *image, col_rel_t *delta, int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire)
        || source != wide_rollback_source)
        return;
    wide_timestamp_error_seen = true;
    wide_timestamp_error_rc = rc;
    wide_timestamp_fault_consumed =
        !wl_columnar_relation_test_governed_timestamp_alloc_pending();
    wide_timestamp_image_unpublished = image == wide_timestamp_image
        && delta == wide_timestamp_delta && image != source
        && image && !image->timestamps && image->timestamp_capacity == 0;
    wide_timestamp_source_unchanged =
        wide_rollback_fingerprint(source) == wide_rollback_before;
}

static void
wide_timestamp_admission_release(void)
{
    if (wide_timestamp_admission.pad_held) {
        if (!wl_columnar_memory_rollback(&wide_timestamp_admission.pad)
            || wl_columnar_memory_reserved(
                wide_timestamp_admission.governor)
            != wide_timestamp_admission.baseline)
            wide_timestamp_admission.failed = true;
        wide_timestamp_admission.pad_held = false;
        wide_timestamp_admission.pad_released = true;
    }
    if (wide_timestamp_admission.changed_budget) {
        if (!wide_timestamp_admission.overflow)
            wide_timestamp_admission.governor->mode =
                wide_timestamp_admission.saved_mode;
        atomic_store_explicit(&wide_timestamp_admission.governor->usable_bytes,
            wide_timestamp_admission.saved_limit, memory_order_relaxed);
        wide_timestamp_admission.changed_budget = false;
    }
    wide_timestamp_admission.released = true;
    wl_cond_broadcast(&wide_timestamp_admission.changed);
}

static int
wide_timestamp_admission_before(wl_col_session_t *worker,
    col_rel_t *source, col_rel_t *image, col_rel_t *delta)
{
    wl_mutex_lock(&wide_timestamp_admission.mutex);
    bool released = wide_timestamp_admission.released;
    wl_mutex_unlock(&wide_timestamp_admission.mutex);
    return released ? 0 : wide_timestamp_before(worker, source, image, delta);
}

static void
wide_timestamp_admission_fail(void)
{
    wide_timestamp_admission.failed = true;
    wide_timestamp_admission_release();
}

static bool
wide_timestamp_admission_token_unchanged(const col_rel_t *image)
{
    const wl_columnar_memory_reservation_t *token =
        &image->retained_reservation;
    return image->retained_reserved_bytes
           == wide_timestamp_admission.retained_bytes
           && token->governor == wide_timestamp_admission.token_governor
           && token->bytes == wide_timestamp_admission.token_bytes
           && token->replacement_bytes ==
           wide_timestamp_admission.token_replacement
           && token->transition_kind ==
           wide_timestamp_admission.token_transition
           && atomic_load_explicit(&token->owner_bits, memory_order_acquire)
           == wide_timestamp_admission.token_owner
           && atomic_load_explicit(&token->state, memory_order_acquire)
           == wide_timestamp_admission.token_state
           && token->identity == wide_timestamp_admission.token_identity;
}

static void
wide_timestamp_admission_after_dedup(wl_col_session_t *worker,
    col_rel_t *source, int rc)
{
    wl_mutex_lock(&wide_timestamp_admission.mutex);
    if (wide_timestamp_admission.released) {
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return;
    }
    bool target = (int)worker->worker_id == atomic_load_explicit(
        &wide_rollback_worker, memory_order_acquire);
    if (target) {
        wide_timestamp_admission.after_seen = true;
        wide_timestamp_admission.after_rc = rc;
        col_rel_t *image = wide_timestamp_image;
        col_rel_t *delta = wide_timestamp_delta;
        size_t timestamp_bytes = 0;
        if (source != wide_rollback_source || rc != 0 || !image
            || image == source || !delta || delta->nrows == 0
            || image->timestamps || image->timestamp_capacity != 0
            || !image->memory_governor || image->capacity == 0
            || wl_columnar_eval_checked_size_mul(image->capacity,
            sizeof(col_delta_timestamp_t), &timestamp_bytes) != 0
            || wide_rollback_fingerprint(source) != wide_rollback_before) {
            wide_timestamp_admission_fail();
            wl_mutex_unlock(&wide_timestamp_admission.mutex);
            return;
        }
        wide_timestamp_admission.image = image;
        wide_timestamp_admission.delta = delta;
        wide_timestamp_admission.bytes = (uint64_t)timestamp_bytes;
        wide_timestamp_admission.prepared = true;
    } else if (rc != 0) {
        wide_timestamp_admission_fail();
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return;
    }
    wide_timestamp_admission.arrived++;
    wl_cond_broadcast(&wide_timestamp_admission.changed);
    if (!target) {
        while (!wide_timestamp_admission.released)
            if (probe_cond_wait_for(&wide_timestamp_admission.changed,
                &wide_timestamp_admission.mutex, 5000) != 0)
                wide_timestamp_admission_fail();
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return;
    }
    while (wide_timestamp_admission.arrived != 2
        && !wide_timestamp_admission.failed)
        if (probe_cond_wait_for(&wide_timestamp_admission.changed,
            &wide_timestamp_admission.mutex, 5000) != 0)
            wide_timestamp_admission_fail();
    if (wide_timestamp_admission.failed) {
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return;
    }
    col_rel_t *image = wide_timestamp_admission.image;
    const wl_columnar_memory_reservation_t *token =
        &image->retained_reservation;
    wide_timestamp_admission.governor = wl_columnar_memory_governor_ref_get(
        image->memory_governor);
    wide_timestamp_admission.baseline = wl_columnar_memory_reserved(
        wide_timestamp_admission.governor);
    wide_timestamp_admission.retained_bytes = image->retained_reserved_bytes;
    wide_timestamp_admission.token_governor = token->governor;
    wide_timestamp_admission.token_bytes = token->bytes;
    wide_timestamp_admission.token_replacement = token->replacement_bytes;
    wide_timestamp_admission.token_transition = token->transition_kind;
    wide_timestamp_admission.token_owner = atomic_load_explicit(
        &token->owner_bits, memory_order_acquire);
    wide_timestamp_admission.token_state = atomic_load_explicit(
        &token->state, memory_order_acquire);
    wide_timestamp_admission.token_identity = token->identity;
    if (wide_timestamp_admission.bytes == 0
        || wide_timestamp_admission.baseline > UINT64_MAX
        - wide_timestamp_admission.bytes
        || token->bytes != image->retained_reserved_bytes) {
        wide_timestamp_admission_fail();
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return;
    }
    if (!wide_timestamp_admission.overflow)
        wide_timestamp_admission.saved_mode =
            wide_timestamp_admission.governor->mode;
    wide_timestamp_admission.saved_limit = atomic_load_explicit(
        &wide_timestamp_admission.governor->usable_bytes, memory_order_relaxed);
    if (wide_timestamp_admission.overflow) {
        wide_timestamp_admission.pad_bytes = UINT64_MAX
            - wide_timestamp_admission.baseline
            - wide_timestamp_admission.bytes + 1u;
        wl_columnar_memory_reservation_init(&wide_timestamp_admission.pad);
        atomic_store_explicit(&wide_timestamp_admission.governor->usable_bytes,
            UINT64_MAX, memory_order_relaxed);
        wide_timestamp_admission.changed_budget = true;
        wl_columnar_memory_admission_status_t status =
            wl_columnar_memory_reserve_checked(
            wide_timestamp_admission.governor,
            wide_timestamp_admission.pad_bytes,
            &wide_timestamp_admission.pad);
        if (status != WL_COLUMNAR_MEMORY_ADMISSION_OK
            && status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY) {
            wide_timestamp_admission_fail();
            wl_mutex_unlock(&wide_timestamp_admission.mutex);
            return;
        }
        wide_timestamp_admission.pad_held = true;
        if (wl_columnar_memory_reserved(wide_timestamp_admission.governor)
            != wide_timestamp_admission.baseline
            + wide_timestamp_admission.pad_bytes) {
            wide_timestamp_admission_fail();
            wl_mutex_unlock(&wide_timestamp_admission.mutex);
            return;
        }
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return;
    }
    wide_timestamp_admission.governor->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&wide_timestamp_admission.governor->usable_bytes,
        wide_timestamp_admission.baseline + wide_timestamp_admission.bytes
        - (wide_timestamp_admission.exact_fit ? 0u : 1u),
        memory_order_relaxed);
    wide_timestamp_admission.changed_budget = true;
    wl_mutex_unlock(&wide_timestamp_admission.mutex);
}

static void
wide_timestamp_admission_after_error(wl_col_session_t *worker,
    col_rel_t *source, col_rel_t *image, col_rel_t *delta, int rc)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire))
        return;
    wl_mutex_lock(&wide_timestamp_admission.mutex);
    wide_timestamp_admission.error_seen = true;
    wide_timestamp_admission.image_unchanged =
        rc == (wide_timestamp_admission.overflow ? EOVERFLOW : ENOSPC)
        && image == wide_timestamp_admission.image
        && delta == wide_timestamp_admission.delta
        && image && !image->timestamps && image->timestamp_capacity == 0;
    wide_timestamp_admission.reservation_unchanged = image
        && wide_timestamp_admission.governor
        && wide_timestamp_admission_token_unchanged(image)
        && wl_columnar_memory_reserved(wide_timestamp_admission.governor)
        == wide_timestamp_admission.baseline
        + (wide_timestamp_admission.overflow
                ? wide_timestamp_admission.pad_bytes : 0u);
    wide_timestamp_admission.source_unchanged = source == wide_rollback_source
        && wide_rollback_fingerprint(source) == wide_rollback_before;
    wide_timestamp_admission_release();
    wl_mutex_unlock(&wide_timestamp_admission.mutex);
}

static int
wide_timestamp_admission_after_private(wl_col_session_t *worker,
    col_rel_t *source, col_rel_t *image, col_rel_t *delta)
{
    if ((int)worker->worker_id != atomic_load_explicit(
            &wide_rollback_worker, memory_order_acquire))
        return 0;
    wl_mutex_lock(&wide_timestamp_admission.mutex);
    if (wide_timestamp_admission.released) {
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        return 0;
    }
    wide_timestamp_admission.growth_succeeded =
        source == wide_rollback_source
        && wide_rollback_fingerprint(source) == wide_rollback_before
        && image == wide_timestamp_admission.image
        && delta == wide_timestamp_admission.delta && image
        && image->timestamps && image->timestamp_capacity == image->capacity
        && image->retained_reserved_bytes
        == wide_timestamp_admission.retained_bytes
        + wide_timestamp_admission.bytes
        && image->retained_reservation.bytes
        == wide_timestamp_admission.token_bytes
        + wide_timestamp_admission.bytes
        && image->retained_reservation.governor
        == wide_timestamp_admission.token_governor
        && image->retained_reservation.replacement_bytes
        == wide_timestamp_admission.token_replacement
        && image->retained_reservation.transition_kind
        == wide_timestamp_admission.token_transition
        && atomic_load_explicit(&image->retained_reservation.owner_bits,
            memory_order_acquire) == wide_timestamp_admission.token_owner
        && image->retained_reservation.identity
        == wide_timestamp_admission.token_identity
        && atomic_load_explicit(&image->retained_reservation.state,
            memory_order_acquire) == wide_timestamp_admission.token_state
        && wide_timestamp_admission.governor
        && wl_columnar_memory_reserved(wide_timestamp_admission.governor)
        == wide_timestamp_admission.baseline
        + wide_timestamp_admission.bytes;
    wide_timestamp_admission_release();
    wl_mutex_unlock(&wide_timestamp_admission.mutex);
    return 0;
}

typedef struct {
    uint32_t width;
    uint32_t seen;
    uint32_t count;
    bool invalid;
} wide_rollback_rows_t;

static void
wide_rollback_collect(const char *relation, const int64_t *row,
    uint32_t ncols, void *user)
{
    wide_rollback_rows_t *rows = user;
    rows->count++;
    if (strcmp(relation, "output") != 0 || ncols != rows->width
        || row[0] < 0 || row[0] >= 4) {
        rows->invalid = true;
        return;
    }
    uint32_t key = (uint32_t)row[0];
    if (rows->seen & (1u << key))
        rows->invalid = true;
    rows->seen |= 1u << key;
    for (uint32_t c = 1; c < ncols; c++)
        if (row[c] != (int64_t)(key * 100u + c))
            rows->invalid = true;
}

static void
test_tdd_wide_worker_private_rollback(uint32_t width, unsigned fault_mode)
{
    TEST(fault_mode == 8 ?
        "wide TDD worker stamped merge failure and session retry"
        : fault_mode == 11 ?
        "wide TDD worker radix workspace governor overflow and retry"
        : fault_mode == 10 ?
        "wide TDD worker dedup growth governor overflow and retry"
        : fault_mode == 9 ?
        "wide TDD worker timestamp governor overflow and retry"
        : fault_mode == 6 ?
        "wide TDD worker timestamp admission boundary and retry"
        : fault_mode == 7 ?
        "wide TDD worker radix workspace admission boundary and retry"
        : fault_mode == 5 ?
        "wide TDD worker dedup growth admission boundary and retry"
        : fault_mode == 4 ?
        "wide TDD worker timestamp allocation failure and retry"
        : fault_mode == 3 ?
        "wide TDD worker merge allocation failure and session retry"
        : fault_mode == 2 ?
        "wide TDD worker dedup growth allocator failure and retry"
        : fault_mode == 1 ?
        "wide TDD worker private image allocation failure and retry"
        : "wide TDD worker rollback after private consolidation and retry");
    uint32_t key = 0;
    uint32_t projection[32];
    wirelog_column_type_t types[32];
    for (uint32_t c = 0; c < width; c++) {
        projection[c] = c;
        types[c] = WIRELOG_TYPE_INT64;
    }
    const char *keys[] = { "col0" };
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN, .right_relation = "output",
          .left_keys = keys, .right_keys = keys, .key_count = 1,
          .project_indices = projection, .project_count = width },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t relation = { .name = "output",
                                    .delta_name = "$d$output", .ops = ops,
                                    .op_count = 6 };
    wl_plan_stratum_t stratum = { .relations = &relation,
                                  .relation_count = 1, .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    const uint32_t input_rows = 8192;
    int64_t *values = malloc((size_t)input_rows * width
            * sizeof(*values));
    if (!values) {
        FAIL("input allocation"); return;
    }
    for (uint32_t r = 0; r < input_rows; r++)
        for (uint32_t c = 0; c < width; c++)
            values[(size_t)r * width + c] = c
                ? (int64_t)((r % 4u) * 100u + c) : (int64_t)(r % 4u);
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL;
    wl_columnar_memory_governor_ref_t *governor_ref = NULL;
    const char *failure = NULL;
    wide_rollback_rows_t rows = { .width = width };
#define WIDE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    WIDE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 2,
        &session) == 0, "create");
    if (fault_mode == 4 || fault_mode == 5 || fault_mode == 6
        || fault_mode == 10
        || fault_mode == 9
        || fault_mode == 7 || fault_mode == 11) {
        governor_ref = COL_SESSION(session)->memory_governor;
        WIDE_CHECK(governor_ref, "wide rollback governor");
        wl_columnar_memory_governor_ref_retain(governor_ref);
    }
    if (fault_mode == 5 || fault_mode == 10) {
        memset(&wide_dedup_admission, 0, sizeof(wide_dedup_admission));
        wide_dedup_admission.overflow = fault_mode == 10;
        WIDE_CHECK(wl_mutex_init(&wide_dedup_admission.mutex) == 0,
            "dedup rendezvous mutex");
        wide_dedup_admission.initialized = true;
        if (wl_cond_init(&wide_dedup_admission.changed) != 0) {
            wl_mutex_destroy(&wide_dedup_admission.mutex);
            wide_dedup_admission.initialized = false;
            WIDE_CHECK(false, "dedup rendezvous condition");
        }
    }
    if (fault_mode == 6 || fault_mode == 9) {
        memset(&wide_timestamp_admission, 0,
            sizeof(wide_timestamp_admission));
        wide_timestamp_admission.overflow = fault_mode == 9;
        WIDE_CHECK(wl_mutex_init(&wide_timestamp_admission.mutex) == 0,
            "timestamp rendezvous mutex");
        wide_timestamp_admission.initialized = true;
        if (wl_cond_init(&wide_timestamp_admission.changed) != 0) {
            wl_mutex_destroy(&wide_timestamp_admission.mutex);
            wide_timestamp_admission.initialized = false;
            WIDE_CHECK(false, "timestamp rendezvous condition");
        }
    }
    if (fault_mode == 7 || fault_mode == 11) {
        memset(&wide_radix_admission, 0, sizeof(wide_radix_admission));
        wide_radix_admission.overflow = fault_mode == 11;
        WIDE_CHECK(wl_mutex_init(&wide_radix_admission.mutex) == 0,
            "radix rendezvous mutex");
        wide_radix_admission.initialized = true;
        if (wl_cond_init(&wide_radix_admission.changed) != 0) {
            wl_mutex_destroy(&wide_radix_admission.mutex);
            wide_radix_admission.initialized = false;
            WIDE_CHECK(false, "radix rendezvous condition");
        }
    }
    unowned = col_rel_new_auto("output", width);
    WIDE_CHECK(unowned && col_rel_set_column_types(unowned, types,
        width) == 0, "typed output");
    if (fault_mode == 8) {
        for (uint32_t k = 0; k < 4; k++) {
            int64_t tuple[32];
            for (uint32_t c = 0; c < width; c++)
                tuple[c] = c ? (int64_t)(k * 100u + c) : (int64_t)k;
            WIDE_CHECK(col_rel_append_row(unowned, tuple) == 0,
                "seed stamped output");
        }
        WIDE_CHECK(col_rel_enable_timestamps(unowned) == 0
            && unowned->timestamps
            && unowned->timestamp_capacity >= unowned->nrows,
            "enable stamped output");
        for (uint32_t k = 0; k < 4; k++)
            unowned->timestamps[k] = (col_delta_timestamp_t){
                .iteration = k + 1u, .stratum = k + 2u,
                .worker = k + 3u, ._reserved = 0, .multiplicity = 1
            };
    }
    WIDE_CHECK(session_add_rel(COL_SESSION(session), unowned) == 0,
        "add typed output");
    unowned = NULL;
    WIDE_CHECK(wl_session_insert(session, "input", values, input_rows,
        width) == 0, "insert");
    atomic_store_explicit(&wide_rollback_worker, -1, memory_order_release);
    wide_rollback_source = NULL;
    wide_rollback_private_seen = wide_rollback_source_unchanged = false;
    wide_rollback_prep_fault = fault_mode == 1;
    wide_rollback_prep_seen = wide_rollback_prep_source_unchanged = false;
    wide_rollback_prep_fault_consumed = false;
    wide_rollback_prep_rc = 0;
    wide_dedup_seeded = wide_dedup_after_seen = false;
    wide_dedup_arm_alloc = fault_mode == 2;
    wide_dedup_fault_consumed = wide_dedup_source_unchanged = false;
    wide_dedup_after_rc = 0;
    wide_merge_provisional[0] = wide_merge_provisional[1] = false;
    wide_merge_seeded_rows[0] = wide_merge_seeded_rows[1] = 0;
    wide_merge_private_seen = wide_merge_after_seen = false;
    wide_merge_source_unchanged = wide_merge_fault_consumed = false;
    wide_merge_check_timestamps = fault_mode == 8;
    wide_merge_timestamp_source_valid = false;
    atomic_store_explicit(&wide_merge_timestamp_admission_failed, false,
        memory_order_release);
    atomic_store_explicit(&wide_merge_timestamp_seed_invalid, false,
        memory_order_release);
    wide_merge_after_rc = 0;
    wide_timestamp_image = wide_timestamp_delta = NULL;
    wide_timestamp_prepared = wide_timestamp_armed = false;
    wide_timestamp_error_seen = wide_timestamp_fault_consumed = false;
    wide_timestamp_source_unchanged = wide_timestamp_image_unpublished = false;
    wide_timestamp_error_rc = 0;
    wide_timestamp_arr_entry = NULL;
    wide_timestamp_arr_built = wide_timestamp_boundary_seen = false;
    wide_timestamp_arr_unchanged = false;
    wide_timestamp_boundary_source_unchanged = false;
    wide_timestamp_capture_arr = fault_mode == 2 || fault_mode == 3
        || fault_mode == 8
        || fault_mode == 4 || fault_mode == 5 || fault_mode == 10
        || fault_mode == 6 || fault_mode == 7 || fault_mode == 9
        || fault_mode == 11;
    wl_columnar_eval_test_before_worker_delta = fault_mode == 3
        || fault_mode == 8
        || fault_mode == 7 || fault_mode == 11
        ? wide_merge_before_delta : NULL;
    wl_columnar_eval_test_before_worker_image = wide_rollback_before_image;
    wl_columnar_eval_test_subpass_boundary = fault_mode == 2
        || fault_mode == 3 || fault_mode == 4 || fault_mode == 5
        || fault_mode == 10
        || fault_mode == 8
        || fault_mode == 6 || fault_mode == 7 || fault_mode == 9
        || fault_mode == 11
        ? wide_timestamp_after_subpass : NULL;
    wl_columnar_eval_test_after_worker_image = fault_mode == 1
        ? wide_rollback_after_image : NULL;
    wl_columnar_eval_test_after_worker_private = fault_mode == 0
        ? wide_rollback_after_private : NULL;
    wl_columnar_eval_test_before_worker_dedup = fault_mode == 5
        || fault_mode == 10
        ? wide_dedup_admission_before : fault_mode == 2
        ? wide_dedup_before : fault_mode == 3 || fault_mode == 8
        ? wide_merge_before
        : fault_mode == 7 || fault_mode == 11 ? wide_radix_before
        : fault_mode == 6 || fault_mode == 9
        ? wide_timestamp_admission_before
        : fault_mode == 4 ? wide_timestamp_before : NULL;
    wl_columnar_eval_test_after_worker_dedup = fault_mode == 6
        || fault_mode == 9
        ? wide_timestamp_admission_after_dedup : fault_mode == 5
        || fault_mode == 10
        ? wide_dedup_admission_after : fault_mode == 2
        ? wide_dedup_after : fault_mode == 3 || fault_mode == 8
        ? wide_merge_after
        : fault_mode == 7 || fault_mode == 11 ? wide_radix_after
        : fault_mode == 4 ? wide_timestamp_after_dedup : NULL;
    wl_columnar_radix_admission_test_hook = fault_mode == 7
        || fault_mode == 11
        ? wide_radix_transition : NULL;
    wl_columnar_eval_test_after_worker_private_error = fault_mode == 6
        || fault_mode == 9
        ? wide_timestamp_admission_after_error : fault_mode == 4
        ? wide_timestamp_after_error : NULL;
    int rc = wl_session_snapshot(session, wide_rollback_collect, &rows);
    wl_columnar_eval_test_before_worker_image = NULL;
    wl_columnar_eval_test_subpass_boundary = NULL;
    wl_columnar_eval_test_after_worker_image = NULL;
    wl_columnar_eval_test_after_worker_private = NULL;
    wl_columnar_eval_test_before_worker_delta = NULL;
    wl_columnar_eval_test_before_worker_dedup = NULL;
    wl_columnar_eval_test_after_worker_dedup = NULL;
    wl_columnar_eval_test_after_worker_private_error = NULL;
    wl_columnar_radix_admission_test_hook = NULL;
    WIDE_CHECK(rc == (fault_mode == 9 || fault_mode == 10
        || fault_mode == 11 ? EOVERFLOW
        : fault_mode == 5 || fault_mode == 6
        || fault_mode == 7 ? ENOSPC : ENOMEM)
        && rows.count == 0
        && (fault_mode == 7 || fault_mode == 11
        ? (wide_radix_admission.prepared
        && wide_radix_admission.arrived == 2
        && wide_radix_admission.private_cleared
        && wide_radix_admission.pre_seen
        && wide_radix_admission.post_seen
        && wide_radix_admission.status
        == (fault_mode == 11 ? WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW
            : WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
        && wide_radix_admission.after_seen
        && wide_radix_admission.after_rc
        == (fault_mode == 11 ? EOVERFLOW : ENOMEM)
        && wide_radix_admission.credit_returned
        && wide_radix_admission.token_unchanged
        && (fault_mode != 11 || wide_radix_admission.pad_released)
        && wide_radix_admission.source_unchanged
        && !wide_radix_admission.failed
        && wide_timestamp_arr_built && wide_timestamp_boundary_seen
        && wide_timestamp_arr_unchanged
        && wide_timestamp_boundary_source_unchanged)
        : fault_mode == 6 || fault_mode == 9
        ? (wide_timestamp_admission.prepared
        && wide_timestamp_admission.arrived == 2
        && wide_timestamp_admission.after_seen
        && wide_timestamp_admission.after_rc == 0
        && wide_timestamp_admission.error_seen
        && wide_timestamp_admission.image_unchanged
        && wide_timestamp_admission.reservation_unchanged
        && wide_timestamp_admission.source_unchanged
        && (fault_mode != 9 || wide_timestamp_admission.pad_released)
        && !wide_timestamp_admission.failed
        && wide_timestamp_arr_built && wide_timestamp_boundary_seen
        && wide_timestamp_arr_unchanged
        && wide_timestamp_boundary_source_unchanged)
        : fault_mode == 5 || fault_mode == 10
        ? (wide_dedup_admission.seeded
        && wide_dedup_admission.arrived == 2
        && wide_dedup_admission.after_seen
        && wide_dedup_admission.after_rc
        == (fault_mode == 10 ? EOVERFLOW : ENOSPC)
        && wide_dedup_admission.source_unchanged
        && wide_dedup_admission.image_unchanged
        && wide_dedup_admission.reservation_unchanged
        && (fault_mode != 10 || (wide_dedup_admission.pad_released
        && wide_dedup_admission.peer_blocked
        && wide_dedup_admission.request_bytes == 16384u))
        && !wide_dedup_admission.failed
        && wide_timestamp_arr_built && wide_timestamp_boundary_seen
        && wide_timestamp_arr_unchanged
        && wide_timestamp_boundary_source_unchanged)
        : fault_mode == 4 ? (wide_timestamp_prepared
        && wide_timestamp_armed && wide_timestamp_error_seen
        && wide_timestamp_error_rc == rc
        && wide_timestamp_fault_consumed
        && wide_timestamp_image_unpublished
        && wide_timestamp_source_unchanged
        && wide_timestamp_arr_built && wide_timestamp_boundary_seen
        && wide_timestamp_arr_unchanged
        && wide_timestamp_boundary_source_unchanged)
        : fault_mode == 3 || fault_mode == 8 ? (wide_merge_private_seen
        && wide_merge_after_seen && wide_merge_after_rc == rc
        && wide_merge_fault_consumed && wide_merge_source_unchanged
        && (fault_mode != 8 || wide_merge_timestamp_source_valid)
        && (fault_mode != 8 || !atomic_load_explicit(
            &wide_merge_timestamp_admission_failed, memory_order_acquire))
        && (fault_mode != 8 || !atomic_load_explicit(
            &wide_merge_timestamp_seed_invalid, memory_order_acquire))
        && wide_timestamp_arr_built && wide_timestamp_boundary_seen
        && wide_timestamp_arr_unchanged
        && wide_timestamp_boundary_source_unchanged)
        : fault_mode == 2 ? (wide_dedup_seeded
        && wide_dedup_after_seen && wide_dedup_after_rc == rc
        && wide_dedup_fault_consumed && wide_dedup_source_unchanged
        && wide_timestamp_arr_built && wide_timestamp_boundary_seen
        && wide_timestamp_arr_unchanged
        && wide_timestamp_boundary_source_unchanged)
        : fault_mode == 1 ? (wide_rollback_prep_seen
        && wide_rollback_prep_rc == rc
        && wide_rollback_prep_fault_consumed
        && wide_rollback_prep_source_unchanged)
            : (wide_rollback_private_seen
        && wide_rollback_source_unchanged)),
        "private failure changed source or published output");
    if (fault_mode == 5) {
        atomic_store_explicit(&wide_rollback_worker, -1,
            memory_order_release);
        wide_rollback_source = NULL;
        wide_dedup_admission.arrived = 0;
        wide_dedup_admission.released = false;
        wide_dedup_admission.seeded = false;
        wide_dedup_admission.after_seen = false;
        wide_dedup_admission.image = NULL;
        wide_dedup_admission.exact_fit = true;
        wide_timestamp_capture_arr = false;
        wl_columnar_eval_test_before_worker_image = wide_rollback_before_image;
        wl_columnar_eval_test_before_worker_dedup =
            wide_dedup_admission_before;
        wl_columnar_eval_test_after_worker_dedup =
            wide_dedup_admission_after;
    }
    if (fault_mode == 6) {
        wl_mutex_lock(&wide_timestamp_admission.mutex);
        atomic_store_explicit(&wide_rollback_worker, -1,
            memory_order_release);
        wide_rollback_source = NULL;
        wide_rollback_before = 0;
        wide_timestamp_image = wide_timestamp_delta = NULL;
        wide_timestamp_prepared = false;
        wide_timestamp_admission.arrived = 0;
        wide_timestamp_admission.released = false;
        wide_timestamp_admission.failed = false;
        wide_timestamp_admission.prepared = false;
        wide_timestamp_admission.after_seen = false;
        wide_timestamp_admission.error_seen = false;
        wide_timestamp_admission.image_unchanged = false;
        wide_timestamp_admission.reservation_unchanged = false;
        wide_timestamp_admission.source_unchanged = false;
        wide_timestamp_admission.growth_succeeded = false;
        wide_timestamp_admission.after_rc = 0;
        wide_timestamp_admission.image = NULL;
        wide_timestamp_admission.delta = NULL;
        wide_timestamp_admission.governor = NULL;
        wide_timestamp_admission.baseline = 0;
        wide_timestamp_admission.bytes = 0;
        wide_timestamp_admission.retained_bytes = 0;
        wide_timestamp_admission.token_bytes = 0;
        wide_timestamp_admission.token_replacement = 0;
        wide_timestamp_admission.token_owner = 0;
        wide_timestamp_admission.token_state = 0;
        wide_timestamp_admission.token_transition = 0;
        wide_timestamp_admission.token_identity = NULL;
        wide_timestamp_admission.token_governor = NULL;
        wide_timestamp_admission.exact_fit = true;
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        wide_timestamp_capture_arr = false;
        wl_columnar_eval_test_before_worker_image = wide_rollback_before_image;
        wl_columnar_eval_test_before_worker_dedup =
            wide_timestamp_admission_before;
        wl_columnar_eval_test_after_worker_dedup =
            wide_timestamp_admission_after_dedup;
        wl_columnar_eval_test_after_worker_private =
            wide_timestamp_admission_after_private;
    }
    if (fault_mode == 7) {
        wl_mutex_lock(&wide_radix_admission.mutex);
        atomic_store_explicit(&wide_rollback_worker, -1,
            memory_order_release);
        wide_rollback_source = NULL;
        wide_radix_admission.failed = false;
        wide_radix_admission.released = false;
        wide_radix_admission.exact_fit = true;
        wide_radix_admission.prepared = false;
        wide_radix_admission.pre_seen = false;
        wide_radix_admission.post_seen = false;
        wide_radix_admission.after_seen = false;
        wide_radix_admission.source_unchanged = false;
        wide_radix_admission.credit_returned = false;
        wide_radix_admission.private_cleared = false;
        wide_radix_admission.private_abort_seen = false;
        wide_radix_admission.arrived = 0;
        wide_radix_admission.image = NULL;
        wide_radix_admission.governor = NULL;
        wide_radix_admission.baseline = 0;
        wide_radix_admission.bytes = 0;
        wl_mutex_unlock(&wide_radix_admission.mutex);
        wide_merge_provisional[0] = wide_merge_provisional[1] = false;
        wide_timestamp_capture_arr = true;
        wide_timestamp_arr_built = false;
        wide_timestamp_boundary_seen = false;
        wide_timestamp_arr_unchanged = false;
        wide_timestamp_boundary_source_unchanged = false;
        wl_columnar_eval_test_before_worker_delta = wide_merge_before_delta;
        wl_columnar_eval_test_before_worker_image = wide_rollback_before_image;
        wl_columnar_eval_test_before_worker_dedup = wide_radix_before;
        wl_columnar_eval_test_after_worker_dedup = wide_radix_after;
        wl_columnar_eval_test_after_worker_private =
            wide_radix_abort_private;
        wl_columnar_eval_test_subpass_boundary =
            wide_timestamp_after_subpass;
        wl_columnar_radix_admission_test_hook = wide_radix_transition;
    }
    /* The retry discards the planted stamped rows, which have no input shadow,
     * and derives every key again (#2348). */
    if (fault_mode == 8)
        wide_merge_check_timestamps = false;
    int retry_rc = wl_session_snapshot(session, wide_rollback_collect,
            &rows);
    if (fault_mode == 7) {
        WIDE_CHECK(retry_rc == ENOMEM && rows.count == 0
            && wide_radix_admission.prepared
            && wide_radix_admission.arrived == 2
            && wide_radix_admission.private_cleared
            && wide_radix_admission.pre_seen
            && wide_radix_admission.post_seen
            && wide_radix_admission.status
            == WL_COLUMNAR_MEMORY_ADMISSION_OK
            && wide_radix_admission.after_seen
            && wide_radix_admission.after_rc == 0
            && wide_radix_admission.credit_returned
            && wide_radix_admission.source_unchanged
            && wide_radix_admission.private_abort_seen
            && !wide_radix_admission.failed
            && wide_timestamp_arr_built && wide_timestamp_boundary_seen
            && wide_timestamp_arr_unchanged
            && wide_timestamp_boundary_source_unchanged,
            "exact admitted private image did not roll back");
        wl_columnar_eval_test_before_worker_delta = NULL;
        wl_columnar_eval_test_before_worker_image = NULL;
        wl_columnar_eval_test_before_worker_dedup = NULL;
        wl_columnar_eval_test_after_worker_dedup = NULL;
        wl_columnar_eval_test_after_worker_private = NULL;
        wl_columnar_eval_test_subpass_boundary = NULL;
        wl_columnar_radix_admission_test_hook = NULL;
        wide_radix_armed_image = NULL;
        retry_rc = wl_session_snapshot(session, wide_rollback_collect,
                &rows);
    }
    WIDE_CHECK(retry_rc == 0 && rows.count == 4 && rows.seen == 15u
        && !rows.invalid
        && (fault_mode != 8 || !atomic_load_explicit(
            &wide_merge_timestamp_admission_failed, memory_order_acquire))
        && (fault_mode != 8 || !atomic_load_explicit(
            &wide_merge_timestamp_seed_invalid, memory_order_acquire))
        && (fault_mode != 6 || (wide_timestamp_admission.prepared
        && wide_timestamp_admission.arrived == 2
        && wide_timestamp_admission.after_seen
        && wide_timestamp_admission.after_rc == 0
        && wide_timestamp_admission.growth_succeeded
        && !wide_timestamp_admission.failed))
        && (fault_mode != 5 || (wide_dedup_admission.seeded
        && wide_dedup_admission.arrived == 2
        && wide_dedup_admission.after_seen
        && wide_dedup_admission.after_rc == 0
        && wide_dedup_admission.growth_succeeded
        && !wide_dedup_admission.failed)),
        "retry lost or duplicated wide worker rows");
cleanup:
    wl_columnar_eval_test_subpass_boundary = NULL;
    wl_columnar_eval_test_before_worker_delta = NULL;
    wl_columnar_eval_test_before_worker_image = NULL;
    wl_columnar_eval_test_after_worker_image = NULL;
    wl_columnar_eval_test_after_worker_private = NULL;
    wl_columnar_eval_test_before_worker_dedup = NULL;
    wl_columnar_eval_test_after_worker_dedup = NULL;
    wl_columnar_eval_test_after_worker_private_error = NULL;
    wl_columnar_radix_admission_test_hook = NULL;
    wide_radix_armed_image = NULL;
    wide_timestamp_capture_arr = false;
    wide_merge_check_timestamps = false;
    if ((fault_mode == 5 || fault_mode == 10)
        && wide_dedup_admission.initialized) {
        wl_mutex_lock(&wide_dedup_admission.mutex);
        wide_dedup_admission_release();
        wl_mutex_unlock(&wide_dedup_admission.mutex);
    }
    if ((fault_mode == 6 || fault_mode == 9)
        && wide_timestamp_admission.initialized) {
        wl_mutex_lock(&wide_timestamp_admission.mutex);
        wide_timestamp_admission_release();
        wl_mutex_unlock(&wide_timestamp_admission.mutex);
        wl_cond_destroy(&wide_timestamp_admission.changed);
        wl_mutex_destroy(&wide_timestamp_admission.mutex);
        wide_timestamp_admission.initialized = false;
    }
    if ((fault_mode == 7 || fault_mode == 11)
        && wide_radix_admission.initialized) {
        wl_mutex_lock(&wide_radix_admission.mutex);
        wide_radix_release_locked();
        wl_mutex_unlock(&wide_radix_admission.mutex);
        wl_cond_destroy(&wide_radix_admission.changed);
        wl_mutex_destroy(&wide_radix_admission.mutex);
        wide_radix_admission.initialized = false;
    }
    if ((fault_mode == 5 || fault_mode == 10)
        && wide_dedup_admission.initialized) {
        wl_cond_destroy(&wide_dedup_admission.changed);
        wl_mutex_destroy(&wide_dedup_admission.mutex);
        wide_dedup_admission.initialized = false;
    }
    free(wide_dedup_admission.slots_copy);
    wide_dedup_admission.slots_copy = NULL;
    wide_rollback_prep_fault = 0;
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    if (governor_ref) {
        if (!failure && wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor_ref)) != 0)
            failure = "wide retry leaked governor reservations";
        wl_columnar_memory_governor_ref_release(governor_ref);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef WIDE_CHECK
}

/* Close the fixture channel's only lane and release it through the
 * production disposal, which frees each queued batch's CHANNEL charge. */
static bool
publisher_channel_teardown(wl_col_session_t *coord)
{
    if (!coord->tdd_channel)
        return true;
    wl_tdd_channel_close_lane(coord->tdd_channel, 0, 0);
    wl_columnar_eval_tdd_dispose_channel(coord);
    return coord->tdd_channel == NULL;
}

/*
 * Modes: 0 empty candidate; 1-2 held reader; 3 alias borrow; 4 the channel
 * accepts two prefixes and then refuses a cancelled reservation after the
 * candidate was stamped; 5-6 timestamp admission failure; 7 the governor
 * denies the channel descriptor.
 */
static void
test_outbound_publisher_ownership(unsigned mode)
{
    TEST("outbound publisher: refusal retains owner and retry transfers once");
    wl_plan_t plan = { 0 };
    wl_session_t *session = NULL;
    wl_col_session_t worker = { 0 };
    bool initialized = false, budget_changed = false;
    col_rel_t *candidate = NULL, *alias = NULL;
    col_rel_t *slots[1] = { NULL };
    wl_columnar_source_access_reader_t reader = { 0 };
    wl_columnar_memory_governor_t *budget = NULL;
    wl_columnar_memory_mode_t saved_mode = 0;
    uint64_t saved_limit = 0;
    const char *failure = NULL;
    int64_t value = 42;
#define PUB_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PUB_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1, &session) == 0,
        "create");
    wl_col_session_t *coord = COL_SESSION(session);
    PUB_CHECK(col_worker_session_create(coord, 0, NULL, 0, &worker) == 0,
        "worker");
    initialized = true;
    col_eval_tdd_worker_ctx_t ctx = { .worker_sess = &worker,
                                      .delta_rels = slots, .stratum_idx = 3 };
    candidate = col_rel_new_auto("$d$output", 1);
    PUB_CHECK(candidate && col_rel_attach_memory_governor(candidate,
        coord->memory_governor) == 0, "candidate governor");
    if (mode != 0)
        PUB_CHECK(col_rel_append_row(candidate, &value) == 0, "candidate row");
    if ((mode != 0 && mode <= 4) || mode == 7)
        PUB_CHECK(col_rel_enable_timestamps(candidate) == 0, "timestamps");
    col_rel_t *original = candidate;
    col_delta_timestamp_t *timestamps = candidate->timestamps;
    uint64_t generation = candidate->storage_generation;
    if (mode <= 2)
        PUB_CHECK(col_rel_source_reader_acquire(candidate, &reader) == 0,
            "held reader");
    if (mode == 3) {
        alias = col_rel_new_auto("alias", 1);
        PUB_CHECK(alias && col_rel_install_shared_view(alias, candidate) == 0,
            "alias");
    }
    if (mode == 4 || mode == 7) {
        coord->tdd_channel = wl_tdd_channel_create(1, UINT64_MAX,
                coord->memory_governor
                ? wl_columnar_memory_governor_ref_get(coord->memory_governor)
                : NULL, coord);
        PUB_CHECK(coord->tdd_channel && wl_tdd_channel_begin_round(
                coord->tdd_channel, 3, 7) == 0, "channel");
    }
    if (mode == 4) {
        for (unsigned i = 0; i < 2; i++) {
            col_rel_t *prefix = col_rel_new_auto("prefix", 1);
            PUB_CHECK(prefix && col_rel_append_row(prefix, &value) == 0,
                "prefix");
            PUB_CHECK(col_rel_enable_timestamps(prefix) == 0,
                "prefix timestamps");
            int rc = wl_columnar_eval_tdd_channel_publish_delta(&ctx, &worker,
                    &prefix, 0, 7);
            if (rc != 0) col_rel_destroy(prefix);
            PUB_CHECK(rc == 0 && !prefix, "prefix transfer");
        }
        wl_tdd_channel_stats_t stats;
        wl_tdd_channel_stats(coord->tdd_channel, &stats);
        wl_mem_ledger_snapshot_t ledger;
        wl_mem_ledger_snapshot(&coord->mem_ledger, &ledger);
        PUB_CHECK(stats.published == 2 && stats.queued_batches == 2
            && ledger.subsys_bytes[WL_MEM_SUBSYS_CHANNEL]
            == stats.queued_bytes && stats.queued_bytes != 0,
            "prefixes queued and charged");
        wl_tdd_channel_cancel(coord->tdd_channel, ECANCELED);
    }
#ifdef WL_TEST_ALLOC_WRAP
    if (mode == 5)
        fail_next_alloc = true;
#endif
    if (mode == 6 || mode == 7) {
        budget = wl_columnar_memory_governor_ref_get(coord->memory_governor);
        saved_mode = budget->mode;
        saved_limit = atomic_load_explicit(&budget->usable_bytes,
                memory_order_relaxed);
        budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
        atomic_store_explicit(&budget->usable_bytes, 0, memory_order_relaxed);
        budget_changed = true;
    }
    worker.memory_budget_denied = false;
    int rc = mode == 5 || mode == 6 ? col_rel_enable_timestamps(candidate)
        : wl_columnar_eval_tdd_channel_publish_delta(&ctx, &worker,
            &candidate, 0, 7);
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (budget_changed) {
        budget->mode = saved_mode;
        atomic_store_explicit(&budget->usable_bytes, saved_limit,
            memory_order_relaxed);
        budget_changed = false;
    }
    PUB_CHECK(rc != 0 && candidate == original && !slots[0],
        "refusal lost candidate ownership");
    if (mode <= 3)
        PUB_CHECK(rc == EBUSY && candidate->timestamps == timestamps
            && candidate->storage_generation == generation,
            "reader/alias refusal mutated candidate");
    if (mode == 4)
        PUB_CHECK(rc == ECANCELED, "cancelled channel refuses publication");
    if (mode == 7)
        PUB_CHECK(rc == ENOSPC && worker.memory_budget_denied,
            "denied descriptor refuses publication");
    if (coord->tdd_channel) {
        wl_tdd_channel_stats_t stats;
        wl_tdd_channel_stats(coord->tdd_channel, &stats);
        PUB_CHECK(stats.published == (mode == 4 ? 2u : 0u)
            && stats.reserved_bytes == 0,
            "refused publication left no batch or reservation");
    }
    if (reader.owner)
        PUB_CHECK(col_rel_source_reader_release(&reader) == 0, "release");
    col_rel_destroy(alias);
    alias = NULL;
    if (coord->tdd_channel) {
        PUB_CHECK(publisher_channel_teardown(coord), "channel teardown");
        wl_mem_ledger_snapshot_t ledger;
        wl_mem_ledger_snapshot(&coord->mem_ledger, &ledger);
        PUB_CHECK(ledger.subsys_bytes[WL_MEM_SUBSYS_CHANNEL] == 0,
            "prefix accounting leaked");
    }
    if (mode == 5 || mode == 6)
        PUB_CHECK(col_rel_enable_timestamps(candidate) == 0,
            "retry timestamp admission");
    PUB_CHECK(wl_columnar_eval_tdd_channel_publish_delta(&ctx, &worker,
        &candidate, 0, 7) == 0 && !candidate, "retry transfer");
    PUB_CHECK(mode == 0 ? slots[0] == NULL : slots[0] == original,
        "matrix ownership");
    if (mode != 0)
        PUB_CHECK(slots[0]->nrows == 1 && col_rel_get(slots[0], 0, 0) == 42
            && slots[0]->timestamps[0].iteration == 7
            && slots[0]->timestamps[0].stratum == 3
            && slots[0]->timestamps[0].multiplicity == 1,
            "provenance or exact row");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (budget_changed) {
        budget->mode = saved_mode;
        atomic_store_explicit(&budget->usable_bytes, saved_limit,
            memory_order_relaxed);
    }
    if (reader.owner) (void)col_rel_source_reader_release(&reader);
    col_rel_destroy(alias);
    col_rel_destroy(candidate);
    col_rel_destroy(slots[0]);
    if (session && !publisher_channel_teardown(COL_SESSION(session)) &&
        !failure)
        failure = "channel teardown";
    if (initialized && col_worker_session_destroy(&worker) != 0)
        failure = "worker teardown";
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef PUB_CHECK
}

static void
test_worker_delta_preflight(uint32_t ncols, uint32_t rows)
{
    TEST("TDD worker delta: physical image exact admission and rollback");
    wl_plan_t plan = { 0 };
    wl_session_t *session = NULL;
    col_rel_t *source = NULL, *delta = NULL;
    const char *failure = NULL;
    int64_t value = 7;
    wl_columnar_memory_governor_t *budget = NULL;
    wl_columnar_memory_mode_t saved_mode = 0;
    uint64_t saved_limit = 0;
#define DELTA_CHECK(c, m) do { if (!(c)) { failure = m; goto cleanup; \
                               } } while (0)
    DELTA_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "session");
    wl_col_session_t *sess = COL_SESSION(session);
    budget = wl_columnar_memory_governor_ref_get(sess->memory_governor);
    saved_mode = budget->mode;
    saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    source = col_rel_new_auto("source", ncols);
    DELTA_CHECK(source, "source");
    for (uint32_t i = 0; i < rows; i++)
        DELTA_CHECK(col_rel_append_row(source, &value) == 0, "source rows");
    uint64_t source_view = source->view_generation;
    uint64_t source_storage = source->storage_generation;
    int64_t **source_columns = source->columns;
    uint64_t baseline = wl_columnar_memory_reserved(budget);
    if (rows == 0) {
        uint32_t initial_capacity = source->capacity;
        DELTA_CHECK(wl_columnar_eval_test_prepare_worker_delta(&delta,
            "$d$source", source, 0, sess->memory_governor) == 0
            && delta && delta->capacity == initial_capacity
            && delta->timestamp_capacity == initial_capacity
            && (!!delta->timestamps == (initial_capacity != 0)),
            "empty worker delta keeps its initial capacity and timestamps");
        DELTA_CHECK(col_rel_destroy_checked(delta) == 0,
            "empty worker delta teardown");
        delta = NULL;
        DELTA_CHECK(wl_columnar_memory_reserved(budget) == baseline,
            "empty worker delta returns its credit");
        goto cleanup;
    }
    DELTA_CHECK(wl_columnar_eval_test_prepare_worker_delta(&delta,
        "$d$source", source, UINT32_MAX, sess->memory_governor)
        == EOVERFLOW && !delta
        && wl_columnar_memory_reserved(budget) == baseline,
        "unrepresentable delta capacity leaves no reservation");
    DELTA_CHECK(wl_columnar_eval_test_prepare_worker_delta(&delta,
        "$d$source", source, rows, sess->memory_governor) == 0,
        "measure exact delta");
    uint64_t peak = wl_columnar_memory_reserved(budget);
    DELTA_CHECK(peak > baseline && delta->capacity >= rows
        && delta->timestamps && delta->timestamp_capacity == delta->capacity
        && delta->retained_reserved_bytes > 0,
        "complete physical delta image");
    DELTA_CHECK(col_rel_destroy_checked(delta) == 0, "measured teardown");
    delta = NULL;
    DELTA_CHECK(wl_columnar_memory_reserved(budget) == baseline,
        "measured credit returned");
    uint64_t constructor_peak = baseline, grid_peak = baseline;
    DELTA_CHECK(wl_columnar_relation_new_like_governed_checked(&delta,
        "$d$source", source, sess->memory_governor) == 0,
        "measure descriptor stage");
    constructor_peak = wl_columnar_memory_reserved(budget);
    uint32_t target_capacity = delta->capacity
        ? delta->capacity : COL_REL_INIT_CAP;
    while (target_capacity < rows) {
        DELTA_CHECK(target_capacity <= UINT32_MAX / 2u,
            "measure capacity bound");
        target_capacity *= 2u;
    }
    int stage_rc = col_rel_reserve_capacity_admitted(delta, target_capacity,
            NULL);
    DELTA_CHECK(stage_rc == 0, "measure grid stage");
    grid_peak = wl_columnar_memory_reserved(budget);
    DELTA_CHECK(constructor_peak > baseline && grid_peak >= constructor_peak
        && peak > grid_peak, "strict timestamp stage");
    DELTA_CHECK(col_rel_destroy_checked(delta) == 0, "stage teardown");
    delta = NULL;
    DELTA_CHECK(wl_columnar_memory_reserved(budget) == baseline,
        "stage credit returned");
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    uint64_t denial_limits[3] = { constructor_peak - 1,
                                  grid_peak >
                                  constructor_peak ? grid_peak - 1 : 0,
                                  peak - 1 };
    for (unsigned stage = 0; stage < 3; stage++) {
        if (denial_limits[stage] == 0)
            continue;
        atomic_store_explicit(&budget->usable_bytes, denial_limits[stage],
            memory_order_relaxed);
        DELTA_CHECK(wl_columnar_eval_test_prepare_worker_delta(&delta,
            "$d$source", source, rows, sess->memory_governor) == ENOSPC
            && !delta && wl_columnar_memory_reserved(budget) == baseline,
            "stage one-byte denial");
    }
#ifdef WL_TEST_ALLOC_WRAP
    budget->mode = saved_mode;
    atomic_store_explicit(&budget->usable_bytes, saved_limit,
        memory_order_relaxed);
    fail_next_alloc = true;
    int alloc_rc = wl_columnar_eval_test_prepare_worker_delta(&delta,
            "$d$source", source, rows, sess->memory_governor);
    bool alloc_fired = !fail_next_alloc;
    fail_next_alloc = false;
    DELTA_CHECK(alloc_rc == ENOMEM && alloc_fired && !delta
        && wl_columnar_memory_reserved(budget) == baseline,
        "allocation failure returned credit");
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
#endif
    atomic_store_explicit(&budget->usable_bytes, peak - 1,
        memory_order_relaxed);
    DELTA_CHECK(wl_columnar_eval_test_prepare_worker_delta(&delta,
        "$d$source", source, rows, sess->memory_governor) == ENOSPC
        && !delta && wl_columnar_memory_reserved(budget) == baseline
        && source->nrows == rows && source->columns == source_columns
        && source->view_generation == source_view
        && source->storage_generation == source_storage,
        "one-byte denial left source and credit unchanged");
    atomic_store_explicit(&budget->usable_bytes, peak,
        memory_order_relaxed);
    DELTA_CHECK(wl_columnar_eval_test_prepare_worker_delta(&delta,
        "$d$source", source, rows, sess->memory_governor) == 0
        && delta && wl_columnar_memory_reserved(budget) == peak,
        "exact-fit retry");
cleanup:
    if (budget) {
        budget->mode = saved_mode;
        atomic_store_explicit(&budget->usable_bytes, saved_limit,
            memory_order_relaxed);
    }
    col_rel_destroy(delta);
    col_rel_destroy(source);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef DELTA_CHECK
}

static void
test_worker_frame_admission(bool recursive)
{
    TEST("worker frame: active parent and admission gate operator execution");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_relation_t relation = { .name = "output", .delta_name = "$d$output",
                                    .ops = ops, .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = recursive };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *worker = NULL;
    bool initialized = false;
    col_rel_t *unowned = NULL;
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    const char *failure = NULL;
#define ADMISSION_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    ADMISSION_CHECK(wl_session_create(wl_backend_columnar(), &plan, 2,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    uint64_t baseline = wl_columnar_memory_reserved(budget);
    worker = calloc(1, sizeof(*worker));
    ADMISSION_CHECK(worker && col_worker_session_create(sess, 0, NULL, 0,
        worker) == 0, "worker create");
    initialized = true;
    wirelog_column_type_t type = WIRELOG_TYPE_INT64;
    int64_t value = 42;
    unowned = col_rel_new_auto("input", 1);
    ADMISSION_CHECK(unowned && col_rel_set_column_types(unowned, &type, 1) == 0
        && col_rel_append_row(unowned, &value) == 0
        && session_add_rel(worker, unowned) == 0, "input");
    unowned = col_rel_new_auto("output", 1);
    ADMISSION_CHECK(unowned && col_rel_set_column_types(unowned, &type, 1) == 0
        && session_add_rel(worker, unowned) == 0, "output");
    col_rel_t *output = unowned;
    unowned = NULL;
    uint64_t generation = output->view_generation;
    worker->current_iteration = 7;
    worker->frontier_ops->reset_rule_frontier(worker, 0, worker->outer_epoch);
    ADMISSION_CHECK(wl_columnar_eval_stack_cleanup_begin(worker, &frame) == 0,
        "active frame");
    uint32_t slots = worker->delta_pool->slot_used;
    size_t used = worker->eval_arena->used;
    serial_scope_hook_calls = 0;
    wl_columnar_eval_serial_test_after_plan = count_serial_scope_hook;
    ADMISSION_CHECK(col_eval_stratum(&stratum, worker, 0) == EBUSY
        && worker->cleanup_active_count == 1 && worker->current_iteration == 7
        && worker->delta_pool->slot_used == slots &&
        worker->eval_arena->used == used
        && output->nrows == 0 && output->view_generation == generation
        && serial_scope_hook_calls == 0, "active frame did not gate entry");
    ADMISSION_CHECK(wl_columnar_eval_stack_cleanup_finish(&frame) == 0,
        "finish active frame");
    uint64_t saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    wl_columnar_memory_mode_t saved_mode = budget->mode;
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&budget->usable_bytes,
        wl_columnar_memory_reserved(budget), memory_order_relaxed);
    int rc = col_eval_stratum(&stratum, worker, 0);
    budget->mode = saved_mode;
    atomic_store_explicit(&budget->usable_bytes, saved_limit,
        memory_order_relaxed);
    ADMISSION_CHECK(rc == ENOSPC && serial_scope_hook_calls == 0
        && !worker->cleanup_active && !worker->cleanup_pending
        && worker->cleanup_reserved_bytes == 0 &&
        worker->delta_pool->slot_used == slots
        && worker->eval_arena->used == used && output->nrows == 0
        && output->view_generation == generation,
        "admission ran plan or changed owner");
    ADMISSION_CHECK(col_eval_stratum(&stratum, worker, 0) == 0
        && serial_scope_hook_calls > 0 && output->nrows == (recursive ? 1u : 2u)
        && col_rel_get(output, 0, 0) == value && !worker->cleanup_pending
        && !worker->cleanup_active && worker->cleanup_reserved_bytes == 0,
        "exact admitted retry");
    ADMISSION_CHECK(col_worker_session_destroy(worker) == 0, "worker destroy");
    initialized = false;
    ADMISSION_CHECK(wl_columnar_memory_reserved(budget) == baseline,
        "worker admission leaked reservation");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (frame)
        (void)wl_columnar_eval_stack_cleanup_finish(&frame);
    col_rel_destroy(unowned);
    if (initialized)
        (void)col_worker_session_destroy(worker);
    free(worker);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef ADMISSION_CHECK
}

static void
test_recursive_cleanup_scope(unsigned mode)
{
    TEST(
        "recursive frame scope includes coordinator fallback and workers");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relation = { .name = "output", .delta_name = "$d$output",
                                    .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *worker = NULL;
    bool worker_initialized = false;
    const char *failure = NULL;
    delta_collector_t deltas = { 0 };
    int64_t value = 42;
#define SCOPE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    SCOPE_CHECK(wl_session_create(wl_backend_columnar(), &plan,
        mode == 2 ? 2 : 1, &session) == 0
        && wl_session_insert(session, "input", &value, 1, 1) == 0, "fixture");
    wl_col_session_t *sess = COL_SESSION(session);
    wl_col_session_t *owner = sess;
    if (mode == 1) {
        worker = calloc(1, sizeof(*worker));
        SCOPE_CHECK(worker && col_worker_session_create(sess, 0, NULL, 0,
            worker) == 0, "worker create");
        worker_initialized = true;
        col_rel_t *partition = col_rel_new_auto("input", 1);
        SCOPE_CHECK(partition, "worker partition allocation");
        int partition_rc = col_rel_append_row(partition, &value);
        if (partition_rc == 0)
            partition_rc = session_add_rel(worker, partition);
        if (partition_rc != 0)
            col_rel_destroy(partition);
        SCOPE_CHECK(partition_rc == 0, "worker partition");
        owner = worker;
    }
    serial_scope_hook_calls = 0;
    wl_columnar_eval_serial_test_after_plan = count_serial_scope_hook;
    int rc;
    if (mode == 0) {
        wl_session_set_delta_cb(session, collect_delta, &deltas);
        rc = wl_session_step(session);
    } else {
        rc = col_eval_stratum(&stratum, owner, 0);
    }
    wl_columnar_eval_serial_test_after_plan = NULL;
    SCOPE_CHECK(rc == 0 && serial_scope_hook_calls > 0
        && !owner->cleanup_active && !owner->cleanup_pending,
        "caller did not complete framed evaluation");
    col_rel_t *output = session_find_rel(owner, "output");
    SCOPE_CHECK(output && output->nrows == 1
        && col_rel_get(output, 0, 0) == value,
        "framed path result changed");
    SCOPE_CHECK(mode != 0 || (deltas.count == 1
        && has_delta(&deltas, "output", &value, 1, +1)), "delta callback");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (worker_initialized && col_worker_session_destroy(worker) != 0)
        failure = "worker destroy";
    free(worker);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef SCOPE_CHECK
}

extern void (*wl_columnar_eval_delta_test_observer_boundary)(wl_col_session_t *,
    unsigned);
extern void (*wl_columnar_eval_delta_test_before_retire_credit)(
    wl_col_session_t *, unsigned, wl_columnar_memory_reservation_t *);
static unsigned observer_seen_plans;
static wl_columnar_source_access_reader_t observer_result_reader;

static void
observer_hold_second_result(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    /* A recursive stratum may execute several plans before the next stratum.
     * Stop at the next first-pass rule, not A's second subpass. */
    if (++observer_seen_plans < 2 || sess->current_iteration != 0)
        return;
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (result->owned && result->rel)
        (void)col_rel_source_reader_acquire(result->rel,
            &observer_result_reader);
}

static void
test_observer_retry(bool separate_strata, bool recursive, unsigned cancel,
    bool destroy_pending)
{
    TEST(
        "observer: whole-step retry preserves signed notifications and ownership");
    wl_plan_op_t a_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_op_t b_ops[3];
    memcpy(b_ops, a_ops, sizeof(b_ops));
    wl_plan_relation_t relations[] = {
        { .name = "A", .delta_name = "$d$A", .ops = a_ops,
          .op_count = 3 },
        { .name = "B", .delta_name = "$d$B", .ops = b_ops,
          .op_count = 3 }
    };
    wl_plan_stratum_t strata[] = {
        { .relations = relations, .relation_count = separate_strata ? 1 : 2,
          .is_recursive = recursive },
        { .relations = &relations[1], .relation_count = 1,
          .is_recursive = recursive }
    };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = strata,
                       .stratum_count = separate_strata ? 2 : 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    delta_collector_t deltas = { 0 }, replacement = { 0 };
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    int64_t initial[] = { 300, -2, 1 }, add = 2, remove = 300, later = 9;
#define OBS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&observer_result_reader, 0, sizeof(observer_result_reader));
    OBS_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1, &session) == 0,
        "create");
    sess = COL_SESSION(session);
    governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    OBS_CHECK(wl_session_insert(session, "input", initial, 3, 1) == 0
        && wl_session_step(session) == 0 && deltas.count == 6, "baseline");
    deltas.count = 0;
    OBS_CHECK(wl_session_insert(session, "input", &add, 1, 1) == 0
        && wl_session_remove(session, "input", &remove, 1, 1) == 0,
        "mixed input changes");
    observer_seen_plans = 0;
    wl_columnar_eval_serial_test_after_plan = observer_hold_second_result;
    int expected = EBUSY;
    OBS_CHECK(wl_session_step(session) == expected && deltas.count == 0
        && sess->delta_observer &&
        !wl_columnar_eval_delta_observer_active(sess),
        "failed step lost observer baseline");
    OBS_CHECK(observer_result_reader.owner && sess->cleanup_pending_count == 1,
        "actual result refusal missing");
    col_rel_t *prefix = session_find_rel(sess, "A");
    col_rel_t *pending = session_find_rel(sess, "B");
    bool prefix_added = false, prefix_removed = false, pending_added = false;
    OBS_CHECK(prefix && pending && (!separate_strata || prefix->nrows == 3),
        "completed prefix stratum");
    for (uint32_t row = 0; row < prefix->nrows; row++) {
        prefix_added |= col_rel_get(prefix, row, 0) == add;
        prefix_removed |= col_rel_get(prefix, row, 0) == remove;
    }
    for (uint32_t row = 0; row < pending->nrows; row++)
        pending_added |= col_rel_get(pending, row, 0) == add;
    OBS_CHECK(prefix_added && !prefix_removed && !pending_added,
        "refusal did not occur after completed prefix output");
    uint64_t observer_bytes = sess->delta_observer_reserved_bytes;
    uint32_t epoch = sess->outer_epoch, nrels = sess->nrels;
    OBS_CHECK(wl_session_insert(session, "input", &later, 1, 1) == EBUSY
        && wl_session_remove(session, "input", &add, 1, 1) == EBUSY
        && wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && wl_session_insert(session, "input", &later, 0, 1) == 0
        && wl_session_remove(session, "input", &later, 0, 1) == 0,
        "pending input/snapshot guards");
    wirelog_compound_arg_t arg = { WIRELOG_TYPE_INT64, 1 };
    uint64_t handle = 123;
    OBS_CHECK(wl_session_make_compound(session, "blocked", 1, &arg, &handle)
        == EBUSY && handle == WIRELOG_COMPOUND_HANDLE_NULL
        && sess->outer_epoch == epoch && sess->nrels == nrels,
        "compound input bypassed observer guard");
    for (unsigned retry = 0; retry < 2; retry++)
        OBS_CHECK(wl_session_step(session) == expected && deltas.count == 0
            && sess->delta_observer_reserved_bytes == observer_bytes,
            "repeated refusal changed baseline");
    if (cancel) {
        wl_session_set_delta_cb(session, NULL, NULL);
        if (cancel == 1)
            wl_session_set_delta_cb(session, collect_delta, &replacement);
    }
    if (observer_result_reader.owner)
        OBS_CHECK(col_rel_source_reader_release(&observer_result_reader) == 0,
            "reader release");
    b_ops[1].relation_name = "input";
    if (destroy_pending)
        goto cleanup;
    OBS_CHECK(wl_session_step(session) == 0 && !sess->delta_observer
        && !sess->delta_rollback && !sess->cleanup_pending,
        "retry completion");
    for (unsigned i = 0; i < 2; i++) {
        col_rel_t *rel = session_find_rel(sess, relations[i].name);
        OBS_CHECK(rel && rel->nrows == 3, "exact final row count");
        if (!cancel)
            OBS_CHECK(has_delta(&deltas, relations[i].name, &add, 1, +1)
                && has_delta(&deltas, relations[i].name, &remove, 1, -1),
                "missing signed notification after retry");
    }
    OBS_CHECK(deltas.count == (cancel ? 0 : 4) && replacement.count == 0,
        "duplicate or cancelled notifications");
    OBS_CHECK(wl_session_step(session) == 0
        && deltas.count == (cancel ? 0 : 4) && replacement.count == 0,
        "no-change retry duplicated events");
    if (cancel) {
        wl_session_set_delta_cb(session, collect_delta, &replacement);
        OBS_CHECK(wl_session_insert(session, "input", &later, 1, 1) == 0
            && wl_session_step(session) == 0 && replacement.count == 2
            && has_delta(&replacement, "A", &later, 1, +1)
            && has_delta(&replacement, "B", &later, 1, +1),
            "replacement did not observe subsequent transaction");
    }
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (observer_result_reader.owner)
        (void)col_rel_source_reader_release(&observer_result_reader);
    wl_session_destroy(session);
    if (governor) {
        if (wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) != 0)
            failure = "observer teardown reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef OBS_CHECK
}

extern void (*wl_columnar_eval_delta_test_consolidation_boundary)(
    wl_col_session_t *, col_rel_t *, col_rel_t *, unsigned);
static unsigned idb_failure_mode;
static bool idb_timestamped;
static int idb_hook_rc;
static wl_columnar_source_access_reader_t idb_reader;
static col_rel_t *idb_held;
static uint64_t idb_saved_limit;
static wl_columnar_memory_mode_t idb_saved_mode;
static bool idb_budget_changed;
static int64_t **idb_target_columns;
static uint64_t idb_target_view, idb_target_storage;
static col_delta_timestamp_t idb_timestamp(uint32_t row)
{
    return (col_delta_timestamp_t){ .iteration = row + 10, .stratum = row + 20,
                                    .worker = row + 30,
                                    .multiplicity = row %
                                        2 ? -(int64_t)(row + 1)
        : (int64_t)(row + 1) };
}

static void
idb_set_budget(wl_col_session_t *sess)
{
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    idb_saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    idb_saved_mode = budget->mode;
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&budget->usable_bytes,
        wl_columnar_memory_reserved(budget), memory_order_relaxed);
    idb_budget_changed = true;
}

static void
idb_restore_budget(wl_col_session_t *sess)
{
    if (!idb_budget_changed)
        return;
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    budget->mode = idb_saved_mode;
    atomic_store_explicit(&budget->usable_bytes, idb_saved_limit,
        memory_order_relaxed);
    idb_budget_changed = false;
}

static void
idb_after_eval(wl_col_session_t *sess)
{
    col_rel_t *target = session_find_rel(sess, "output");
    idb_hook_rc = EINVAL;
    if (!target || target->nrows != 4)
        return;
    if (idb_timestamped) {
        if (col_rel_enable_timestamps(target) != 0)
            return;
        for (uint32_t row = 0; row < target->nrows; row++)
            target->timestamps[row] = idb_timestamp(row);
        const col_rel_logical_col_t logical = {
            WIRELOG_COMPOUND_KIND_INLINE, 1u, 1u
        };
        if (col_rel_apply_compound_schema(target, &logical, 1u) != 0)
            return;
    }
    idb_target_columns = target->columns;
    idb_target_view = target->view_generation;
    idb_target_storage = target->storage_generation;
    if (idb_failure_mode == 7)
        idb_set_budget(sess);
#ifdef WL_TEST_ALLOC_WRAP
    if (idb_failure_mode == 6)
        fail_calloc_size = sizeof(col_rel_t);
#endif
    idb_hook_rc = 0;
}

static void
idb_consolidation_boundary(wl_col_session_t *sess, col_rel_t *target,
    col_rel_t *candidate, unsigned boundary)
{
    if ((idb_failure_mode == 0 && boundary == 2)
        || (idb_failure_mode == 1 && boundary == 3)
        || (idb_failure_mode == 10 && boundary == 1)) {
        idb_held = idb_failure_mode == 0 ? target : candidate;
        idb_hook_rc = col_rel_source_reader_acquire(idb_held, &idb_reader);
    } else if (idb_failure_mode == 2 && boundary == 2) {
        wl_columnar_relation_touch_replacement(target);
        idb_target_view = target->view_generation;
        idb_target_storage = target->storage_generation;
    } else if (idb_failure_mode == 3 && boundary == 1) {
        idb_set_budget(sess);
#ifdef WL_TEST_ALLOC_WRAP
    } else if ((idb_failure_mode == 4 && boundary == 1)
        || (idb_failure_mode == 5 && boundary == 2)) {
        fail_next_alloc = true;
#endif
    } else {
        return;
    }
    wl_columnar_eval_delta_test_consolidation_boundary = NULL;
}

extern void (*wl_columnar_eval_test_before_final_normalize)(
    wl_col_session_t *, col_rel_t *);

static unsigned final_normalize_mode;
static bool final_normalize_hit;
static int final_normalize_hook_rc;
static col_rel_t *final_normalize_target, *final_normalize_alias;
static wl_columnar_source_access_reader_t final_normalize_reader;
static uint64_t final_normalize_view, final_normalize_storage;
static int64_t **final_normalize_columns;
static col_delta_timestamp_t final_normalize_timestamps[3];
static int64_t final_normalize_values[3];
static col_frontier_2d_t final_normalize_frontier, final_normalize_rule;
static uint32_t final_normalize_iterations;

static bool later_completion_hit;
static col_rel_t *later_completion_target;
static wl_columnar_source_access_reader_t later_completion_reader;

static void
inject_later_completion_refusal(wl_col_session_t *coord, col_rel_t *target)
{
    if (later_completion_hit || strcmp(target->name, "later") != 0)
        return;
    later_completion_hit = true;
    later_completion_target = target;
    wl_columnar_eval_test_before_final_normalize = NULL;
    (void)col_rel_source_reader_acquire(target, &later_completion_reader);
    (void)coord;
}

/* Finish a pending completion, or evaluate, with the chosen public verb. */
static int
completion_finish(wl_session_t *session, bool finish_with_step,
    uint64_t *tuple_count)
{
    return finish_with_step ? wl_session_step(session)
           : wl_session_snapshot(session, count_tuple_only, tuple_count);
}

/* Same rows in the same order in each named one-column relation, and the same
 * snapshot rows.  plain_error_compare_bags stops at 16 rows. */
static const char *
completion_sessions_match(wl_session_t *actual, wl_session_t *reference,
    const char *const *names, unsigned name_count)
{
    static tuple_collector_t actual_rows, reference_rows;
    wl_col_session_t *actual_sess = COL_SESSION(actual);
    wl_col_session_t *reference_sess = COL_SESSION(reference);

    for (unsigned i = 0; i < name_count; i++) {
        col_rel_t *a = session_find_rel(actual_sess, names[i]);
        col_rel_t *b = session_find_rel(reference_sess, names[i]);
        if (!a || !b || a->ncols != 1 || b->ncols != 1)
            return "completion compare: relation shape";
        if (a->nrows != b->nrows
            || (a->nrows > 0 && memcmp(a->columns[0], b->columns[0],
            a->nrows * sizeof(int64_t)) != 0)) {
            printf(" (%s: %u rows vs %u)", names[i], a->nrows, b->nrows);
            return "completion compare: relation differs from the reference";
        }
    }
    memset(&actual_rows, 0, sizeof(actual_rows));
    memset(&reference_rows, 0, sizeof(reference_rows));
    if (wl_session_snapshot(actual, collect_tuple, &actual_rows) != 0
        || wl_session_snapshot(reference, collect_tuple, &reference_rows) != 0)
        return "completion compare: snapshot";
    if (actual_rows.count >= MAX_DELTAS
        || actual_rows.count != reference_rows.count)
        return "completion compare: snapshot row count";
    for (int i = 0; i < actual_rows.count; i++) {
        if (!has_tuple(&reference_rows, actual_rows.relations[i],
            actual_rows.rows[i], actual_rows.ncols[i]))
            return "completion compare: snapshot row missing from the reference";
    }
    return NULL;
}

/* After a recovered completion: compare with a session that never failed,
 * then insert 99 into both, evaluate both with the same verb, and compare. */
static const char *
completion_check_reference(wl_session_t *session, wl_plan_t *plan,
    uint32_t workers, const int64_t *values, const int64_t *later_values,
    uint32_t later_count, bool finish_with_step, const char *const *names,
    unsigned name_count)
{
    static const int64_t extra = 99;
    wl_session_t *reference = NULL;
    uint64_t tuple_count = 0;
    const char *failure = NULL;

    if (wl_session_create(wl_backend_columnar(), plan, workers, &reference)
        != 0)
        return "completion reference session";
    if (wl_session_insert(reference, "input", values, 65536, 1) != 0
        || (later_count > 0 && wl_session_insert(reference, "later_input",
        later_values, later_count, 1) != 0)
        || wl_session_step(reference) != 0) {
        failure = "completion reference evaluation";
        goto done;
    }
    failure = completion_sessions_match(session, reference, names, name_count);
    if (failure)
        goto done;
    if (wl_session_insert(session, "input", &extra, 1, 1) != 0) {
        failure = "insert after recovery";
        goto done;
    }
    if (wl_session_insert(reference, "input", &extra, 1, 1) != 0) {
        failure = "completion reference insert";
        goto done;
    }
    if (completion_finish(session, finish_with_step, &tuple_count) != 0) {
        failure = "evaluation after recovery";
        goto done;
    }
    if (completion_finish(reference, finish_with_step, &tuple_count) != 0) {
        failure = "completion reference second evaluation";
        goto done;
    }
    failure = completion_sessions_match(session, reference, names, name_count);
done:
    wl_session_destroy(reference);
    return failure;
}

/* Exact one-column contents of a relation. */
static bool
completion_rows_equal(wl_session_t *session, const char *name,
    const int64_t *expected, uint32_t count)
{
    col_rel_t *rel = session_find_rel(COL_SESSION(session), name);
    return rel && rel->ncols == 1 && rel->nrows == count
           && memcmp(rel->columns[0], expected, count * sizeof(int64_t)) == 0;
}

static void
test_later_stratum_completion_retry(uint32_t workers, bool finish_with_step)
{
    TEST("plain STEP later-stratum completion resumes without replay");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t first_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_op_t later_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t first = { .name = "output", .delta_name = "$d$output",
                                 .ops = first_ops, .op_count = 4 };
    wl_plan_relation_t later = { .name = "later", .delta_name = "$d$later",
                                 .ops = later_ops, .op_count = 4 };
    wl_plan_stratum_t strata[] = {
        { .relations = &first, .relation_count = 1, .is_recursive = false },
        { .relations = &later, .relation_count = 1, .is_recursive = false }
    };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = strata, .stratum_count = 2,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    uint64_t tuple_count = 0;
    uint64_t delta_count = 0;
    wl_columnar_source_access_reader_t compaction_reader = { 0 };
    const char *failure = NULL;
#define LATER_CHECK(c, m) do { if (!(c)) { failure = (m); goto later_cleanup; \
                               } } while (0)
    later_completion_hit = false;
    later_completion_target = NULL;
    memset(&later_completion_reader, 0, sizeof(later_completion_reader));
    LATER_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "later session");
    values = malloc(65536 * sizeof(*values));
    LATER_CHECK(values, "later values");
    for (uint32_t i = 0; i < 65536; i++)
        values[i] = i & 1 ? 42 : 7;
    LATER_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "later input");
    wl_columnar_eval_test_before_final_normalize =
        inject_later_completion_refusal;
    int later_rc = wl_session_step(session);
    LATER_CHECK(later_rc == EBUSY && later_completion_hit, "later refusal");
    int64_t blocked = 9;
    LATER_CHECK(wl_session_insert(session, "input", &blocked, 1, 1) == EBUSY,
        "later mutation guard");
    LATER_CHECK(wl_session_snapshot(session, count_tuple_only, &tuple_count)
        == EBUSY && tuple_count == 0, "later repeated refusal");
    LATER_CHECK(col_rel_source_reader_release(&later_completion_reader) == 0,
        "later release");
    wl_col_session_t *pre_retry_coord = COL_SESSION(session);
    col_rel_t *pre_retry_output = session_find_rel(pre_retry_coord, "output");
    LATER_CHECK(pre_retry_output
        && col_rel_source_reader_acquire(pre_retry_output,
        &compaction_reader) == 0, "later compaction refusal setup");
    tuple_count = 0;
    wl_session_set_delta_cb(session, count_delta_tuple_only, &delta_count);
    LATER_CHECK(wl_session_snapshot(session, count_tuple_only, &tuple_count)
        == EBUSY && tuple_count == 0,
        "later compaction refusal");
    LATER_CHECK(COL_SESSION(session)->plain_step_completion_pending
        && !COL_SESSION(session)->plain_step_completion_active,
        "later compaction retry remains bounded");
    LATER_CHECK(col_rel_source_reader_release(&compaction_reader) == 0,
        "later compaction release");
    tuple_count = 0;
    LATER_CHECK(completion_finish(session, finish_with_step, &tuple_count)
        == 0,
        "later callback-enabled retry");
    LATER_CHECK(!COL_SESSION(session)->plain_step_completion_pending
        && !COL_SESSION(session)->plain_step_completion_active,
        "later callback retry cleared completion");
    LATER_CHECK(tuple_count == (finish_with_step ? 0u : 4u),
        "later exact callback count");
    LATER_CHECK(delta_count == 0, "later callback emitted no deferred deltas");
    wl_session_set_delta_cb(session, NULL, NULL);
    tuple_count = 0;
    wl_col_session_t *later_coord = COL_SESSION(session);
    col_rel_t *later_output = session_find_rel(later_coord, "output");
    col_rel_t *later_relation = session_find_rel(later_coord, "later");
    LATER_CHECK(later_output && later_relation
        && later_output->nrows == 2 && later_relation->nrows == 2,
        "later exact stored rows");
    LATER_CHECK(later_output->columns[0][0] == 7
        && later_output->columns[0][1] == 42
        && later_relation->columns[0][0] == 7
        && later_relation->columns[0][1] == 42,
        "later exact stored values");
    {
        static const char *const names[] = { "input", "output", "later" };
        static const int64_t after_insert[] = { 7, 42, 99 };
        failure = completion_check_reference(session, &plan, workers, values,
                NULL, 0, finish_with_step, names, 3);
        if (failure)
            goto later_cleanup;
        LATER_CHECK(completion_rows_equal(session, "output", after_insert, 3)
            && completion_rows_equal(session, "later", after_insert, 3),
            "later rows after the insert");
    }
later_cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
    if (later_completion_reader.owner)
        (void)col_rel_source_reader_release(&later_completion_reader);
    if (compaction_reader.owner)
        (void)col_rel_source_reader_release(&compaction_reader);
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef LATER_CHECK
}

static void
inject_final_normalization(wl_col_session_t *coord, col_rel_t *target)
{
    if (final_normalize_hit || coord->coordinator ||
        strcmp(target->name, "output") != 0)
        return;
    final_normalize_hit = true;
    wl_columnar_eval_test_before_final_normalize = NULL;
    final_normalize_hook_rc = EINVAL;
    final_normalize_target = target;
    if (coord->tdd_workers_count != 0 || target->nrows < 2)
        return;
    /* Set a controlled duplicate/provenance oracle at the publication
     * boundary, after internal worker dependencies have retired. */
    if (col_rel_enable_timestamps(target) != 0)
        return;
    int64_t low = 7, high = 42;
    if (target->nrows > 2) {
        /* Specialized merging can still have one pair per worker. */
        if (wl_columnar_eval_delta_consolidate(target, coord) != 0)
            return;
    }
    if (target->nrows != 2 || col_rel_set(target, 0, 0, low) != 0 ||
        col_rel_set(target, 1, 0, high) != 0)
        return;
    target->timestamps[0] = idb_timestamp(0);
    target->timestamps[1] = idb_timestamp(1);
    if (col_rel_append_row(target, &low) != 0)
        return;
    target->timestamps[2] = idb_timestamp(2);
    final_normalize_columns = target->columns;
    final_normalize_view = target->view_generation;
    final_normalize_storage = target->storage_generation;
    final_normalize_frontier = coord->frontiers[0];
    final_normalize_rule = coord->rule_frontiers[0];
    final_normalize_iterations = coord->total_iterations;
    memcpy(final_normalize_timestamps, target->timestamps,
        sizeof(final_normalize_timestamps));
    for (unsigned row = 0; row < 3; row++)
        final_normalize_values[row] = target->columns[0][row];
    if (final_normalize_mode == 1 || final_normalize_mode == 2) {
        final_normalize_alias = col_rel_new_like("external_alias", target);
        if (!final_normalize_alias ||
            col_rel_install_shared_view(final_normalize_alias, target) != 0)
            return;
    }
    if (final_normalize_mode <= 1)
        final_normalize_hook_rc = col_rel_source_reader_acquire(
            final_normalize_mode ? final_normalize_alias : target,
            &final_normalize_reader);
    else
        final_normalize_hook_rc = 0;
#ifdef WL_TEST_ALLOC_WRAP
    if (final_normalize_mode == 3)
        fail_next_alloc = true;
#endif
    if (final_normalize_mode == 4)
        idb_set_budget(coord);
}

extern int (*wl_columnar_eval_test_global_publication)(wl_col_session_t *,
    uint32_t, unsigned);
static unsigned global_publication_mode, global_publication_relation;
static bool global_publication_hit;
static int global_publication_hook_rc;
static col_rel_t *global_publication_held, *global_publication_alias;
static wl_columnar_source_access_reader_t global_publication_reader;
static uint64_t global_publication_view, global_publication_storage;
static uint32_t global_publication_rows;
static wl_atomic_u64 global_publication_workers;

static void
global_publication_worker(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    if (worker->tdd_outbound_only_active && worker->diff_operators_active)
        record_actual_worker(&global_publication_workers, worker->worker_id);
}

static int
global_publication_boundary(wl_col_session_t *coord, uint32_t ri,
    unsigned phase)
{
    if (global_publication_hit || ri != global_publication_relation)
        return 0;
    unsigned wanted = global_publication_mode == 9 ? 6
        : global_publication_mode == 4 ? 0
        : global_publication_mode == 5 ? 1
        : global_publication_mode == 6 ? 3
        : global_publication_mode == 7 ? 4 : 1;
    if (phase != wanted)
        return 0;
    global_publication_hit = true;
    global_publication_hook_rc = 0;
    if (global_publication_mode == 0)
        return 0;
    if (global_publication_mode == 8) {
        idb_set_budget(coord);
        return 0;
    }
    if (global_publication_mode == 6 || global_publication_mode == 7)
        return ENOMEM;
#ifdef WL_TEST_ALLOC_WRAP
    if (global_publication_mode == 4 || global_publication_mode == 5
        || global_publication_mode == 9) {
        fail_next_alloc = true;
        return 0;
    }
#endif
    const char *name = ri == 0 ? "output" : "relay";
    col_rel_t *target = session_find_rel(coord, name);
    if (global_publication_mode == 3)
        target = session_find_rel(&coord->tdd_workers[coord->tdd_workers_count -
                1],
                name);
    if (global_publication_mode == 2) {
        global_publication_alias = col_rel_new_like("external", target);
        if (!global_publication_alias) return ENOMEM;
        int rc = col_rel_install_shared_view(global_publication_alias, target);
        if (rc != 0) return rc;
        target = global_publication_alias;
    }
    global_publication_held = target;
    global_publication_rows = target->nrows;
    global_publication_view = target->view_generation;
    global_publication_storage = target->storage_generation;
    global_publication_hook_rc = col_rel_source_reader_acquire(target,
            &global_publication_reader);
    return global_publication_hook_rc;
}

static void
test_global_read_publication(uint32_t workers, unsigned initial,
    unsigned mode, uint32_t target_relation, bool later)
{
    TEST("global-read publication: ownership, prefix failure and exact retry");
    uint32_t key = 0, projection[] = { 0, 1 };
    const char *keys[] = { "col1" };
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t output_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN, .right_relation = "input", .left_keys = keys,
          .right_keys = keys, .key_count = 1, .project_indices = projection,
          .project_count = 2 },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_op_t relay_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE,
          .relation_name = later ? "output" : "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t relations[] = {
        { .name = "output", .delta_name = "$d$output", .ops = output_ops,
          .op_count = 5 },
        { .name = "relay", .delta_name = "$d$relay", .ops = relay_ops,
          .op_count = 3 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *unowned = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    int64_t *values = NULL;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    global_publication_mode = mode;
    global_publication_relation = target_relation;
    global_publication_hit = false;
    global_publication_held = global_publication_alias = NULL;
    memset(&global_publication_reader, 0, sizeof(global_publication_reader));
    atomic_store_explicit(&global_publication_workers, 0, memory_order_relaxed);
#define GLOBAL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    GLOBAL_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "global session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    uint32_t input_rows = mode == 0 && initial == 0 ? 65536 : workers * 4096;
    values = malloc((size_t)input_rows * 2 * sizeof(*values));
    GLOBAL_CHECK(values, "global input allocation");
    for (uint32_t i = 0; i < input_rows * 2; i++) values[i] = 42;
    GLOBAL_CHECK(wl_session_insert(session, "input", values, input_rows,
        2) == 0,
        "global input");
    wirelog_column_type_t types[] = { WIRELOG_TYPE_INT64, WIRELOG_TYPE_INT64 };
    if (initial != 0) {
        for (uint32_t ri = 0; ri < 2; ri++) {
            unowned = col_rel_new_auto(relations[ri].name, 2);
            GLOBAL_CHECK(unowned && col_rel_set_column_types(unowned, types,
                2) == 0
                && col_rel_enable_timestamps(unowned) == 0,
                "global typed target");
            if (initial == 2) {
                int64_t seed[] = { 7, 7 };
                GLOBAL_CHECK(col_rel_append_row(unowned, seed) == 0,
                    "global populated seed");
                unowned->timestamps[0] = idb_timestamp(0);
            }
            GLOBAL_CHECK(session_add_rel(coord, unowned) == 0, "global target");
            unowned = NULL;
        }
    }
    wl_columnar_eval_test_outbound_after_plan = global_publication_worker;
    wl_columnar_eval_test_global_publication = global_publication_boundary;
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    idb_restore_budget(coord);
    GLOBAL_CHECK(global_publication_hit && global_publication_hook_rc == 0
        && atomic_load_explicit(&global_publication_workers,
        memory_order_relaxed) == (1u << workers) - 1,
        "actual global-read boundary and workers");
    if (mode != 0) {
        GLOBAL_CHECK(rc == (mode <= 3 ? EBUSY : mode == 8 ? ENOSPC : ENOMEM) &&
            tuples.count == 0,
            "global publication failure status or callbacks");
        GLOBAL_CHECK(coord->mem_channel_side_bytes == 0 &&
            coord->tdd_channel == NULL,
            "global failed channel ownership");
        if (mode <= 3) {
            for (unsigned retry = 0; retry < 2; retry++) {
                GLOBAL_CHECK(global_publication_held->nrows ==
                    global_publication_rows
                    && global_publication_held->view_generation ==
                    global_publication_view
                    && global_publication_held->storage_generation ==
                    global_publication_storage,
                    "held global relation changed");
                GLOBAL_CHECK(wl_session_snapshot(session, collect_tuple,
                    &tuples) == EBUSY
                    && tuples.count == 0, "repeated global refusal");
            }
            GLOBAL_CHECK(col_rel_source_reader_release(
                    &global_publication_reader) == 0,
                "global reader release");
            col_rel_destroy(global_publication_alias);
            global_publication_alias = NULL;
        }
        wl_columnar_eval_test_global_publication = NULL;
        GLOBAL_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0,
            "global exact public retry");
    } else GLOBAL_CHECK(rc == 0, "global healthy snapshot");
    /* A retry discards what the failed attempt left in a head, keeping only
     * host input.  These rows were planted with no input shadow (#2348). */
    const bool planted_survives = initial == 2 && mode == 0;
    unsigned expected = planted_survives ? 4 : 2;
    GLOBAL_CHECK(tuples.count == expected && coord->tdd_workers_count == 0,
        "global exact tuple count and teardown");
    for (uint32_t ri = 0; ri < 2; ri++) {
        col_rel_t *r = session_find_rel(coord, relations[ri].name);
        GLOBAL_CHECK(r && r->nrows == expected / 2 && r->ncols == 2
            && col_rel_get(r, r->nrows - 1, 0) == 42
            && col_rel_get(r, r->nrows - 1, 1) == 42,
            "global exact stored set");
        if (initial != 0)
            GLOBAL_CHECK(r->column_types &&
                r->column_types[0] == WIRELOG_TYPE_INT64
                && (mode != 0 || r->timestamps),
                "global metadata and timestamps");
        if (planted_survives)
            GLOBAL_CHECK(col_rel_get(r, 0, 0) == 7 && col_rel_get(r, 0, 1) == 7
                && r->timestamps[0].iteration == idb_timestamp(0).iteration,
                "global seed provenance");
    }
cleanup:
    wl_columnar_eval_test_global_publication = NULL;
    wl_columnar_eval_test_outbound_after_plan = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (session) idb_restore_budget(COL_SESSION(session));
    if (global_publication_reader.owner)
        (void)col_rel_source_reader_release(&global_publication_reader);
    col_rel_destroy(global_publication_alias);
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 &&
            !failure) failure = "global retained reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef GLOBAL_CHECK
}

extern bool (*wl_columnar_eval_test_outbound_head_growth)(wl_col_session_t *,
    uint32_t);
static wl_atomic_u64 outbound_growth_workers;
static wl_atomic_u64 outbound_growth_owner;

/* Report the head as grown on outbound workers only, and record which
 * workers asked and whether the round ran in owner mode. */
static bool
outbound_grow_head(wl_col_session_t *worker, uint32_t ri)
{
    (void)ri;
    record_actual_worker(&outbound_growth_workers, worker->worker_id);
    if (worker->coordinator && worker->coordinator->tdd_owner_lifetime)
        atomic_store_explicit(&outbound_growth_owner, 1,
            memory_order_relaxed);
    return worker->tdd_outbound_only_active;
}

/* Issue #1373: an outbound worker must not turn head growth into a second
 * delta for the same worker and relation: the coordinator would exchange
 * at most one of the two.  The worker now fails the stratum with EPROTO,
 * in global-read mode (join on col1) and in owner mode (join on col0). */
static void
test_outbound_head_growth_refused(uint32_t workers, bool owner)
{
    TEST(owner ? "owner-mode outbound head growth is refused with EPROTO"
                : "global-read outbound head growth is refused with EPROTO");
    uint32_t key = 0, projection[] = { 0, 1 };
    const char *keys[] = { owner ? "col0" : "col1" };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t output_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN, .right_relation = "input", .left_keys = keys,
          .right_keys = keys, .key_count = 1, .project_indices = projection,
          .project_count = 2 },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t relations[] = {
        { .name = "output", .delta_name = "$d$output", .ops = output_ops,
          .op_count = 5 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    atomic_store_explicit(&outbound_growth_workers, 0, memory_order_relaxed);
    atomic_store_explicit(&outbound_growth_owner, 0, memory_order_relaxed);
#define GROWTH_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    GROWTH_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "growth session");
    uint32_t input_rows = workers * 4096;
    values = malloc((size_t)input_rows * 2 * sizeof(*values));
    GROWTH_CHECK(values, "growth input allocation");
    for (uint32_t i = 0; i < input_rows * 2; i++) values[i] = 42;
    GROWTH_CHECK(wl_session_insert(session, "input", values, input_rows,
        2) == 0, "growth input");
    wl_columnar_eval_test_outbound_head_growth = outbound_grow_head;
    /* The audit records the refusal only with the stratum profile on; the
     * value set before is restored after the snapshot. */
    const char *old_profile = getenv("WIRELOG_TDD_STRATUM_PROFILE");
    char *saved_profile = old_profile ? strdup(old_profile) : NULL;
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_STRATUM_PROFILE", "1");
#else
    (void)setenv("WIRELOG_TDD_STRATUM_PROFILE", "1", 1);
#endif
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_STRATUM_PROFILE",
        saved_profile ? saved_profile : "");
#else
    if (saved_profile)
        (void)setenv("WIRELOG_TDD_STRATUM_PROFILE", saved_profile, 1);
    else
        (void)unsetenv("WIRELOG_TDD_STRATUM_PROFILE");
#endif
    free(saved_profile);
    wl_columnar_eval_test_outbound_head_growth = NULL;
    wl_col_session_t *coord = COL_SESSION(session);
    GROWTH_CHECK(atomic_load_explicit(&outbound_growth_workers,
        memory_order_relaxed) == (UINT64_C(1) << workers) - 1,
        "every outbound worker reached the check");
    GROWTH_CHECK((atomic_load_explicit(&outbound_growth_owner,
        memory_order_relaxed) != 0) == owner, "the intended mode ran");
    GROWTH_CHECK(rc == EPROTO, "head growth fails the stratum with EPROTO");
    GROWTH_CHECK(tuples.count == 0, "no tuple is delivered");
    GROWTH_CHECK(COL_SESSION(session)->tdd_audit.refusal
        && strcmp(COL_SESSION(session)->tdd_audit.refusal,
        "outbound_growth") == 0, "the audit names the refusal");
    GROWTH_CHECK(coord->tdd_workers_count == 0 && coord->tdd_channel == NULL
        && coord->mem_channel_side_bytes == 0,
        "workers and the channel are torn down after the refusal");
cleanup:
    wl_columnar_eval_test_outbound_head_growth = NULL;
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef GROWTH_CHECK
}

/* Issue #2092: a nonrecursive stratum `pre` completes ahead of the
 * global-read stratum, which then reads it and fails.  The retry clears
 * `pre` before re-deriving it, so it holds exactly one copy of `input`. */
static void
test_global_read_prefix_retry(uint32_t workers, unsigned mode)
{
    TEST("global-read failure after a completed stratum: exact prefix retry");
    uint32_t key = 0, projection[] = { 0, 1 };
    const char *keys[] = { "col1" };
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t pre_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    wl_plan_op_t output_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_JOIN, .right_relation = "pre", .left_keys = keys,
          .right_keys = keys, .key_count = 1, .project_indices = projection,
          .project_count = 2 },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "pre" },
        { .op = WL_PLAN_OP_CONCAT },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_op_t relay_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "pre" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t pre_relation[] = {
        { .name = "pre", .delta_name = "$d$pre", .ops = pre_ops,
          .op_count = 1 }
    };
    wl_plan_relation_t relations[] = {
        { .name = "output", .delta_name = "$d$output", .ops = output_ops,
          .op_count = 5 },
        { .name = "relay", .delta_name = "$d$relay", .ops = relay_ops,
          .op_count = 3 }
    };
    wl_plan_stratum_t strata[] = {
        { .relations = pre_relation, .relation_count = 1,
          .is_recursive = false },
        { .relations = relations, .relation_count = 2, .is_recursive = true }
    };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = strata, .stratum_count = 2,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    int64_t *values = NULL;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    global_publication_mode = mode;
    global_publication_relation = 0;
    global_publication_hit = false;
    global_publication_held = global_publication_alias = NULL;
    memset(&global_publication_reader, 0, sizeof(global_publication_reader));
    atomic_store_explicit(&global_publication_workers, 0, memory_order_relaxed);
#define PREFIX_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PREFIX_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "prefix session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    uint32_t input_rows = workers * 4096;
    values = malloc((size_t)input_rows * 2 * sizeof(*values));
    PREFIX_CHECK(values, "prefix input allocation");
    for (uint32_t i = 0; i < input_rows * 2; i++) values[i] = 42;
    PREFIX_CHECK(wl_session_insert(session, "input", values, input_rows,
        2) == 0, "prefix input");
    wl_columnar_eval_test_global_publication = global_publication_boundary;
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
    PREFIX_CHECK(global_publication_hit && global_publication_hook_rc == 0,
        "prefix global-read boundary");
    PREFIX_CHECK(rc == (mode <= 3 ? EBUSY : ENOMEM) && tuples.count == 0,
        "prefix failure status or callbacks");
    /* `pre` completed; mode 3 also leaves the failed stratum's workers
     * retained across the retry's clear. */
    PREFIX_CHECK(coord->uncommitted_strata_extent == 2
        && coord->tdd_workers_count == (mode == 3 ? workers : 0),
        "prefix completed stratum or retained workers");
    if (mode <= 3) {
        PREFIX_CHECK(col_rel_source_reader_release(
                &global_publication_reader) == 0, "prefix reader release");
        col_rel_destroy(global_publication_alias);
        global_publication_alias = NULL;
    }
    wl_columnar_eval_test_global_publication = NULL;
    PREFIX_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0,
        "prefix public retry");
    col_rel_t *pre = session_find_rel(coord, "pre");
    PREFIX_CHECK(pre && pre->nrows == input_rows, "prefix exact rows");
    for (uint32_t ri = 0; ri < 2; ri++) {
        col_rel_t *r = session_find_rel(coord, relations[ri].name);
        PREFIX_CHECK(r && r->nrows == 1 && col_rel_get(r, 0, 0) == 42
            && col_rel_get(r, 0, 1) == 42, "prefix exact global rows");
    }
    PREFIX_CHECK(coord->tdd_workers_count == 0, "prefix teardown");
cleanup:
    wl_columnar_eval_test_global_publication = NULL;
    if (global_publication_reader.owner)
        (void)col_rel_source_reader_release(&global_publication_reader);
    col_rel_destroy(global_publication_alias);
    global_publication_alias = NULL;
    free(values);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 && !failure)
            failure = "prefix retained reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef PREFIX_CHECK
}

extern void (*wl_columnar_eval_test_nonrec_worker)(wl_col_session_t *,
    eval_stack_t *, eval_entry_t *, int *);
extern int (*wl_columnar_eval_test_nonrec_boundary)(wl_col_session_t *,
    unsigned, uint32_t, col_rel_t *);
static unsigned specialized_mode, specialized_worker;
static const char *specialized_target_name;
static wl_atomic_u64 specialized_workers;
static bool specialized_injected;
static int specialized_hook_rc;
static wl_columnar_source_access_reader_t specialized_reader;
static col_rel_t *specialized_alias, *specialized_held;
static eval_entry_t *specialized_entry;
static col_arr_entry_t specialized_arrangement;
static bool specialized_arrangement_captured;
static wl_columnar_eval_stack_cleanup_frame_t *specialized_active;

static void
specialized_worker_boundary(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result, int *rc)
{
    record_actual_worker(&specialized_workers, worker->worker_id);
    /* FILTER loses upstream timestamps (#1715). Stamp this owned post-plan
     * fixture explicitly to test only the new staging/publication boundary.
     * VARIABLE-only cases below preserve real input timestamps end to end. */
    if (*rc == 0 && result->owned && result->rel && specialized_mode != 16) {
        *rc = col_rel_enable_timestamps(result->rel);
        if (*rc == 0)
            for (uint32_t row = 0; row < result->rel->nrows; row++)
                result->rel->timestamps[row] = idb_timestamp(worker->worker_id);


    }

    if (worker->worker_id != specialized_worker || specialized_injected
        || specialized_mode < 3 ||
        (specialized_mode > 8 && specialized_mode < 21)
        || specialized_mode == 23)
        return;
    specialized_injected = true;
    specialized_hook_rc = 0;
    if (specialized_mode == 8) {
        *rc = ENOMEM; return;
    }
    if (!result->rel) {
        specialized_hook_rc = EINVAL; return;
    }
    if (specialized_mode == 3) {
        col_rel_t *heap = NULL;
        specialized_hook_rc = col_rel_deep_copy(result->rel, &heap, NULL);
        if (specialized_hook_rc != 0) return;
        specialized_hook_rc = eval_entry_dispose(result);
        if (specialized_hook_rc != 0) {
            col_rel_destroy(heap); return;
        }
        result->rel = heap; result->owned = true;
    } else if (specialized_mode == 22) {
        col_rel_t *arena = col_rel_pool_new_auto(worker->delta_pool,
                worker->eval_arena, "arena_result", result->rel->ncols);
        if (!arena) {
            specialized_hook_rc = ENOMEM; return;
        }
        specialized_hook_rc = col_rel_enable_timestamps(arena);
        if (specialized_hook_rc == 0)
            specialized_hook_rc = col_rel_append_all(arena, result->rel,
                    worker->eval_arena);
        if (specialized_hook_rc == 0)
            specialized_hook_rc = eval_entry_dispose(result);
        if (specialized_hook_rc != 0) {
            col_rel_destroy(arena); return;
        }
        result->rel = arena; result->owned = true;
    } else if (specialized_mode >= 4 && specialized_mode <= 6) {
        col_rel_t *lower = specialized_mode == 4 ? col_rel_new_auto("lower", 1)
            : col_rel_pool_new_auto(worker->delta_pool,
                specialized_mode == 6 ? worker->eval_arena : NULL, "lower", 1);
        int64_t value = 42;
        if (!lower || col_rel_append_row(lower, &value) != 0
            || eval_stack_push(stack, lower, true) != 0) {
            col_rel_destroy(lower); specialized_hook_rc = ENOMEM; return;
        }
        result = &stack->items[stack->top - 1];
    } else if (specialized_mode == 7) {
        specialized_hook_rc = eval_entry_dispose(result);
        if (specialized_hook_rc != 0) return;
        result->rel = session_find_rel(worker, "$nonrec$input");
        result->owned = false;
    }
    /* The specialized whitelist excludes CONCAT. These synthetic boundaries
     * exercise entry metadata ownership without claiming a native CONCAT path. */
    result->seg_boundaries = malloc(3 * sizeof(uint32_t));
    if (!result->seg_boundaries) {
        specialized_hook_rc = ENOMEM; return;
    }
    result->seg_count = 2;
    result->seg_boundaries[0] = 0;
    result->seg_boundaries[1] = result->rel->nrows;
    result->seg_boundaries[2] = result->rel->nrows;
    specialized_entry = result;
    specialized_held = result->rel;
    specialized_hook_rc =
        col_rel_source_reader_acquire_transferable(result->rel,
            &specialized_reader);
}

static int
specialized_publication_boundary(wl_col_session_t *coord, unsigned phase,
    uint32_t worker, col_rel_t *candidate)
{
    if (specialized_injected) return 0;
    unsigned wanted = specialized_mode == 9 || specialized_mode == 13 ? 0
        : specialized_mode == 10 || specialized_mode == 23 ? 3
        : specialized_mode == 11 || specialized_mode == 15 ? 4
        : specialized_mode == 14 || specialized_mode == 19 ? 1 : 5;
    if (phase != wanted) return 0;
    if (specialized_mode == 0 ||
        (specialized_mode >= 3 && specialized_mode <= 8)
        || specialized_mode == 16 || specialized_mode == 17 ||
        specialized_mode == 18)
        return 0;
    if (specialized_mode == 14 && worker != 1) return 0;
    if (specialized_mode == 19 && worker != specialized_worker) return 0;
    specialized_injected = true;
    specialized_hook_rc = 0;
    if (specialized_mode == 14) return ENOMEM;
    if (specialized_mode == 19)
        return wl_columnar_eval_stack_cleanup_begin(&coord->tdd_workers[worker],
                   &specialized_active);
    if (specialized_mode == 13 || specialized_mode == 15
        || specialized_mode == 23) {
        idb_set_budget(coord); return 0;
    }
#ifdef WL_TEST_ALLOC_WRAP
    if (specialized_mode >= 9 && specialized_mode <= 12) {
        fail_next_alloc = true; return 0;
    }
#endif
    col_rel_t *target = specialized_mode == 20 ? candidate
        : session_find_rel(coord, specialized_target_name
            ? specialized_target_name : "output");
    if (specialized_mode == 1 || specialized_mode == 2) {
        uint32_t key = 0;
        if (!col_session_get_arrangement(&coord->base, "output", &key, 1))
            return ENOMEM;
        specialized_arrangement = coord->arr_entries[0];
        specialized_arrangement_captured = true;
    }

    if (specialized_mode == 2) {
        specialized_alias = col_rel_new_like("external", target);
        if (!specialized_alias) return ENOMEM;
        int rc = col_rel_install_shared_view(specialized_alias, target);
        if (rc != 0) return rc;
        target = specialized_alias;
    }
    specialized_held = target;
    specialized_hook_rc = col_rel_source_reader_acquire(target,
            &specialized_reader);
    return specialized_hook_rc;
}

static void
specialized_set_threshold(const char *value)
{
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER",
        value ? value : "");
#else
    if (value)
        (void)setenv("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER", value, 1);
    else
        (void)unsetenv("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER");
#endif
}

static void
inject_prefix_completion_refusal(wl_col_session_t *coord, col_rel_t *target)
{
    if (later_completion_hit || strcmp(target->name, "output") != 0)
        return;
    later_completion_hit = true;
    later_completion_target = target;
    wl_columnar_eval_test_before_final_normalize = NULL;
    (void)col_rel_source_reader_acquire(target, &later_completion_reader);
    (void)coord;
}

static void
test_mixed_completion_specialized_retry(uint32_t workers,
    bool finish_with_step)
{
    TEST("mixed plain completion and specialized refusal retry");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_t first_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE }
    };
    wl_plan_op_t later_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "later_input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE }
    };
    wl_plan_relation_t first = { .name = "output", .delta_name = "$d$output",
                                 .ops = first_ops, .op_count = 3 };
    wl_plan_relation_t later = { .name = "later", .delta_name = "$d$later",
                                 .ops = later_ops, .op_count = 3 };
    wl_plan_stratum_t strata[] = {
        { .relations = &first, .relation_count = 1, .is_recursive = false },
        { .relations = &later, .relation_count = 1, .is_recursive = false }
    };
    const char *edb[] = { "input", "later_input" };
    wl_plan_t plan = { .strata = strata, .stratum_count = 2,
                       .edb_relations = edb, .edb_count = 2 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    int64_t *values = NULL, *later_values = NULL;
    tuple_collector_t tuples = { 0 };
    uint64_t prefix_rows = 0, prefix_view = 0, prefix_storage = 0;
    col_frontier_2d_t prefix_frontier;
    const char *failure = NULL;
    const char *old_env = getenv("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER");
    char *saved_env = old_env ? strdup(old_env) : NULL;
    specialized_set_threshold("64");
    later_completion_hit = false;
    later_completion_target = NULL;
    memset(&later_completion_reader, 0, sizeof(later_completion_reader));
    specialized_mode = 20;
    specialized_target_name = "later";
    specialized_worker = workers - 1;
    specialized_injected = false;
    specialized_hook_rc = 0;
    specialized_active = NULL;
    memset(&specialized_reader, 0, sizeof(specialized_reader));
    atomic_store_explicit(&specialized_workers, 0, memory_order_relaxed);
#define MIXED_CHECK(c, m) do { if (!(c)) { failure = (m); goto mixed_cleanup; \
                               } } while (0)
    MIXED_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "mixed session");
    values = malloc(65536 * sizeof(*values));
    later_values = malloc((size_t)workers * 64 * sizeof(*later_values));
    MIXED_CHECK(values && later_values, "mixed inputs");
    for (uint32_t i = 0; i < 65536; i++) values[i] = i & 1 ? 42 : 7;
    for (uint32_t i = 0; i < workers * 64; i++) later_values[i] = 42;
    MIXED_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "mixed first input");
    MIXED_CHECK(wl_session_insert(session, "later_input", later_values,
        workers * 64, 1) == 0, "mixed later input");
    wl_columnar_eval_test_before_final_normalize =
        inject_prefix_completion_refusal;
    MIXED_CHECK(wl_session_step(session) == EBUSY && later_completion_hit,
        "mixed plain completion refusal");
    MIXED_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && tuples.count == 0, "mixed repeated plain refusal");
    MIXED_CHECK(col_rel_source_reader_release(&later_completion_reader) == 0,
        "mixed plain release");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    wl_columnar_eval_test_nonrec_worker = specialized_worker_boundary;
    wl_columnar_eval_test_nonrec_boundary = specialized_publication_boundary;
    memset(&tuples, 0, sizeof(tuples));
    MIXED_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && tuples.count == 0 && specialized_injected
        && specialized_hook_rc == 0
        && atomic_load_explicit(&specialized_workers,
        memory_order_relaxed) == (1u << workers) - 1,
        "mixed specialized refusal");
    col_rel_t *output = session_find_rel(coord, "output");
    MIXED_CHECK(output, "mixed prefix target");
    prefix_rows = output->nrows;
    prefix_view = output->view_generation;
    prefix_storage = output->storage_generation;
    prefix_frontier = coord->frontiers[0];
    MIXED_CHECK(wl_session_step(session) == EBUSY && tuples.count == 0,
        "mixed repeated specialized refusal");
    MIXED_CHECK(output->nrows == prefix_rows
        && output->view_generation == prefix_view
        && output->storage_generation == prefix_storage
        && memcmp(&coord->frontiers[0], &prefix_frontier,
        sizeof(prefix_frontier)) == 0,
        "mixed prefix changed");
    MIXED_CHECK(col_rel_source_reader_release(&specialized_reader) == 0,
        "mixed specialized release");
    MIXED_CHECK(specialized_active == NULL
        || wl_columnar_eval_stack_cleanup_finish(&specialized_active) == 0,
        "mixed specialized cleanup");
    specialized_active = NULL;
    memset(&tuples, 0, sizeof(tuples));
    MIXED_CHECK(!finish_with_step || wl_session_step(session) == 0,
        "mixed STEP retry");
    MIXED_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0,
        "mixed SNAPSHOT retry");
    MIXED_CHECK(atomic_load_explicit(&specialized_workers,
        memory_order_relaxed) == (1u << workers) - 1,
        "mixed specialized workers");
    output = session_find_rel(coord, "output");
    col_rel_t *later_output = session_find_rel(coord, "later");
    MIXED_CHECK(output && output->nrows == prefix_rows && output->nrows == 2
        && output->columns[0][0] == 7 && output->columns[0][1] == 42
        && later_output && later_output->nrows == 1
        && later_output->columns[0][0] == 42
        && memcmp(&coord->frontiers[0], &prefix_frontier,
        sizeof(prefix_frontier)) == 0
        && coord->cleanup_pending == false &&
        coord->cleanup_reserved_bytes == 0,
        "mixed exact result");
    MIXED_CHECK(tuples.count == 3
        && has_tuple(&tuples, "output", (int64_t[]){ 7 }, 1)
        && has_tuple(&tuples, "output", (int64_t[]){ 42 }, 1)
        && has_tuple(&tuples, "later", (int64_t[]){ 42 }, 1),
        "mixed callback rows");
    uint64_t callback_rows = tuples.count;
    memset(&tuples, 0, sizeof(tuples));
    MIXED_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == callback_rows
        && has_tuple(&tuples, "output", (int64_t[]){ 7 }, 1)
        && has_tuple(&tuples, "output", (int64_t[]){ 42 }, 1)
        && has_tuple(&tuples, "later", (int64_t[]){ 42 }, 1),
        "mixed duplicate callback");
    {
        static const char *const names[] = { "input", "later_input", "output",
                                             "later" };
        static const int64_t output_after[] = { 7, 42, 99 };
        static const int64_t later_after[] = { 42 };
        wl_columnar_eval_test_nonrec_worker = NULL;
        wl_columnar_eval_test_nonrec_boundary = NULL;
        failure = completion_check_reference(session, &plan, workers, values,
                later_values, workers * 64, finish_with_step, names, 4);
        if (failure)
            goto mixed_cleanup;
        MIXED_CHECK(completion_rows_equal(session, "output", output_after, 3)
            && completion_rows_equal(session, "later", later_after, 1),
            "mixed rows after the insert");
    }
mixed_cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
    wl_columnar_eval_test_nonrec_worker = NULL;
    wl_columnar_eval_test_nonrec_boundary = NULL;
    specialized_target_name = NULL;
    if (later_completion_reader.owner)
        (void)col_rel_source_reader_release(&later_completion_reader);
    if (specialized_reader.owner)
        (void)col_rel_source_reader_release(&specialized_reader);
    if (specialized_active)
        (void)wl_columnar_eval_stack_cleanup_finish(&specialized_active);
    free(values); free(later_values);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 && !failure)
            failure = "mixed reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (saved_env) {
        specialized_set_threshold(saved_env); free(saved_env);
    }else specialized_set_threshold(NULL);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef MIXED_CHECK
}

/* A finalization that fails with the same non-EBUSY code on every retry keeps
 * the cursor and keeps input refused (#2329). */
enum {
    COMPLETION_FAIL_BUDGET = 0,
    COMPLETION_FAIL_ALLOC = 1
};
enum {
    COMPLETION_EXIT_STEP = 0,
    COMPLETION_EXIT_SNAPSHOT = 1,
    COMPLETION_EXIT_DESTROY = 2
};

static unsigned completion_fail_mode;
static unsigned completion_fail_hits;
/* Only worker 0 writes this; the caller reads it after the join. */
static unsigned completion_dispatch_hits;

static void
count_completion_dispatch(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    if (worker->coordinator && worker->worker_id == 0)
        completion_dispatch_hits++;
}

static void
inject_repeated_finalize_failure(wl_col_session_t *coord, col_rel_t *target)
{
    if (coord->coordinator || strcmp(target->name, "later") != 0)
        return;
    completion_fail_hits++;
    if (completion_fail_mode == COMPLETION_FAIL_BUDGET) {
        /* Once: a second call would save the denied limit as the original. */
        if (!idb_budget_changed)
            idb_set_budget(coord);
#ifdef WL_TEST_ALLOC_WRAP
    } else {
        /* One-shot, so every attempt arms it again. */
        fail_next_alloc = true;
#endif
    }
}

static void
test_completion_repeated_failure(uint32_t workers, unsigned mode,
    unsigned exit_kind)
{
    TEST("W>=2 repeated non-EBUSY finalization keeps the cursor and input "
        "refused");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t first = { .name = "output", .delta_name = "$d$output",
                                 .ops = ops, .op_count = 4 };
    wl_plan_relation_t later = { .name = "later", .delta_name = "$d$later",
                                 .ops = ops, .op_count = 4 };
    wl_plan_stratum_t strata[] = {
        { .relations = &first, .relation_count = 1, .is_recursive = false },
        { .relations = &later, .relation_count = 1, .is_recursive = false }
    };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = strata, .stratum_count = 2,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
    const int expected_rc = mode == COMPLETION_FAIL_BUDGET ? ENOSPC : ENOMEM;
    const bool expected_denied = mode == COMPLETION_FAIL_BUDGET;
#define REPEAT_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                            goto repeat_cleanup; \
                                } } while (0)
    completion_fail_mode = mode;
    completion_fail_hits = 0;
    completion_dispatch_hits = 0;
    idb_budget_changed = false;
    REPEAT_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "repeat session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    values = malloc(65536 * sizeof(*values));
    REPEAT_CHECK(values, "repeat values");
    for (uint32_t i = 0; i < 65536; i++)
        values[i] = i & 1 ? 42 : 7;
    REPEAT_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "repeat input");
    wl_columnar_eval_test_before_final_normalize =
        inject_repeated_finalize_failure;
    /* Stays installed through recovery so a re-dispatch would be counted. */
    wl_columnar_eval_serial_test_after_plan = count_completion_dispatch;
    REPEAT_CHECK(wl_session_step(session) == expected_rc
        && completion_fail_hits == 1, "repeat first refusal");
    const unsigned dispatches = completion_dispatch_hits;
    REPEAT_CHECK(dispatches != 0, "repeat workers were dispatched");
    REPEAT_CHECK(coord->plain_step_completion_pending
        && !coord->plain_step_completion_active
        && coord->plain_step_completion_stratum == 1
        && coord->plain_step_completion_phase
        == WL_COLUMNAR_PLAIN_STEP_COMPLETION_FINALIZE_NONREC
        && coord->plain_step_completion_relation == 0
        && coord->plain_step_completion_workers_retired
        && coord->tdd_workers_count == 0,
        "repeat cursor after the first refusal");
    col_rel_t *target = session_find_rel(coord, "later");
    col_rel_t *input = session_find_rel(coord, "input");
    REPEAT_CHECK(target && input, "repeat relations");
    const uint32_t target_rows = target->nrows;
    const uint32_t input_rows = input->nrows;
    int64_t *const *const target_columns = (int64_t *const *)target->columns;
    const uint64_t target_view = target->view_generation;
    const uint64_t target_storage = target->storage_generation;
    const col_frontier_2d_t frontier = coord->frontiers[1];
    const col_frontier_2d_t rule_frontier = coord->rule_frontiers[1];
    const uint32_t iterations = coord->total_iterations;
    for (unsigned attempt = 0; attempt < 4; attempt++) {
        const unsigned hits = completion_fail_hits;
        uint64_t tuple_count = 0;
        int64_t blocked = 9;
        REPEAT_CHECK(completion_finish(session, attempt % 2 == 0, &tuple_count)
            == expected_rc && tuple_count == 0,
            "repeat retry returns the same code and no rows");
        REPEAT_CHECK(completion_fail_hits == hits + 1,
            "repeat retry reaches the same finalization");
        REPEAT_CHECK(completion_dispatch_hits == dispatches,
            "repeat retry re-dispatched");
#ifdef WL_TEST_ALLOC_WRAP
        REPEAT_CHECK(!fail_next_alloc, "repeat allocation failure consumed");
#endif
        /* Before the insert: the public insert clears the denial. */
        REPEAT_CHECK(wl_session_budget_denied(session) == expected_denied,
            "repeat budget denial flag");
        REPEAT_CHECK(coord->plain_step_completion_pending
            && !coord->plain_step_completion_active
            && coord->plain_step_completion_stratum == 1
            && coord->plain_step_completion_phase
            == WL_COLUMNAR_PLAIN_STEP_COMPLETION_FINALIZE_NONREC
            && coord->plain_step_completion_relation == 0,
            "repeat cursor unchanged by a retry");
        REPEAT_CHECK(session_find_rel(coord, "later") == target
            && target->nrows == target_rows
            && (int64_t *const *)target->columns == target_columns
            && target->view_generation == target_view
            && target->storage_generation == target_storage
            && memcmp(&coord->frontiers[1], &frontier, sizeof(frontier)) == 0
            && memcmp(&coord->rule_frontiers[1], &rule_frontier,
            sizeof(rule_frontier)) == 0
            && coord->total_iterations == iterations,
            "repeat retry changed the target");
        if (attempt < 2) {
            REPEAT_CHECK(wl_session_insert(session, "input", &blocked, 1, 1)
                == EBUSY && wl_session_remove(session, "input", &values[0], 1,
                1) == EBUSY && input->nrows == input_rows,
                "repeat input stays refused");
        } else {
            /* A zero-row call succeeds and changes no row, but it is still an
             * input call. */
            REPEAT_CHECK((attempt == 2 ? wl_session_insert(session, "input",
                &blocked, 0, 1) : wl_session_remove(session, "input",
                &values[0], 0, 1)) == 0 && input->nrows == input_rows
                && coord->plain_step_completion_pending,
                "repeat zero-row input");
        }
        REPEAT_CHECK(!wl_session_budget_denied(session),
            "repeat input call clears the denial flag");
        REPEAT_CHECK(col_session_insert_incremental(session, "input", &blocked,
            1, 1) == EBUSY && input->nrows == input_rows,
            "repeat incremental insert stays refused");
        wirelog_compound_arg_t compound_arg = { WIRELOG_TYPE_INT64, 42 };
        uint64_t compound_handle = 123;
        REPEAT_CHECK(wl_session_make_compound(session, "guard", 1,
            &compound_arg, &compound_handle) == EBUSY
            && compound_handle == WIRELOG_COMPOUND_HANDLE_NULL,
            "repeat compound stays refused");
    }
    wl_columnar_eval_test_before_final_normalize = NULL;
    idb_restore_budget(coord);
    if (exit_kind == COMPLETION_EXIT_DESTROY)
        goto repeat_cleanup;
    {
        static const char *const names[] = { "input", "output", "later" };
        static const int64_t after_insert[] = { 7, 42, 99 };
        const bool finish_with_step = exit_kind == COMPLETION_EXIT_STEP;
        uint64_t tuple_count = 0;
        REPEAT_CHECK(completion_finish(session, finish_with_step, &tuple_count)
            == 0 && !coord->plain_step_completion_pending
            && !coord->plain_step_completion_active,
            "repeat recovery clears the cursor");
        REPEAT_CHECK(completion_dispatch_hits == dispatches,
            "repeat recovery re-dispatched");
        wl_columnar_eval_serial_test_after_plan = NULL;
        failure = completion_check_reference(session, &plan, workers, values,
                NULL, 0, finish_with_step, names, 3);
        if (failure)
            goto repeat_cleanup;
        REPEAT_CHECK(completion_rows_equal(session, "output", after_insert, 3)
            && completion_rows_equal(session, "later", after_insert, 3),
            "repeat rows after the insert");
    }
repeat_cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (session)
        idb_restore_budget(COL_SESSION(session));
    free(values);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 && !failure)
            failure = "repeat reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef REPEAT_CHECK
}

/* A reader on a worker relation refuses worker retirement after the merge.
 * The cursor stays at the retirement step, and retries re-dispatch nothing
 * (#2329).  Only worker 0 writes these; the caller reads them after the join. */
static wl_columnar_source_access_reader_t completion_retire_reader;
static unsigned completion_retire_hits;
static int completion_retire_rc;

static void
hold_worker_input_reader(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    (void)result;
    if (!worker->coordinator || worker->worker_id != 0)
        return;
    if (completion_retire_hits++ == 0)
        completion_retire_rc = col_rel_source_reader_acquire_transferable(
            session_find_rel(worker, "input"), &completion_retire_reader);
}

static void
test_completion_retirement_refusal(uint32_t workers, unsigned exit_kind)
{
    TEST("W>=2 refused worker retirement keeps the cursor without re-dispatch");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 4 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = false };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
#define RETIRE_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                            goto retire_cleanup; \
                                } } while (0)
    memset(&completion_retire_reader, 0, sizeof(completion_retire_reader));
    completion_retire_hits = 0;
    completion_retire_rc = EINVAL;
    RETIRE_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "retire session");
    wl_col_session_t *coord = COL_SESSION(session);
    values = malloc(65536 * sizeof(*values));
    RETIRE_CHECK(values, "retire values");
    for (uint32_t i = 0; i < 65536; i++)
        values[i] = i & 1 ? 42 : 7;
    RETIRE_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "retire input");
    /* Stays installed through recovery so a re-dispatch would be counted. */
    wl_columnar_eval_serial_test_after_plan = hold_worker_input_reader;
    RETIRE_CHECK(wl_session_step(session) == EBUSY
        && completion_retire_hits == 1 && completion_retire_rc == 0,
        "retire first refusal");
    RETIRE_CHECK(coord->plain_step_completion_pending
        && !coord->plain_step_completion_active
        && coord->plain_step_completion_phase
        == WL_COLUMNAR_PLAIN_STEP_COMPLETION_FINALIZE_NONREC
        && !coord->plain_step_completion_workers_retired
        && coord->tdd_workers_count == workers,
        "retire cursor after the first refusal");
    col_rel_t *target = session_find_rel(coord, "output");
    RETIRE_CHECK(target, "retire relation");
    const uint32_t target_rows = target->nrows;
    int64_t *const *const target_columns = (int64_t *const *)target->columns;
    const uint64_t target_view = target->view_generation;
    const uint64_t target_storage = target->storage_generation;
    for (unsigned attempt = 0; attempt < 4; attempt++) {
        uint64_t tuple_count = 0;
        int64_t blocked = 9;
        RETIRE_CHECK(completion_finish(session, attempt % 2 == 0, &tuple_count)
            == EBUSY && tuple_count == 0, "retire retry refused");
        RETIRE_CHECK(completion_retire_hits == 1, "retire retry re-dispatched");
        RETIRE_CHECK(coord->plain_step_completion_pending
            && !coord->plain_step_completion_active
            && coord->plain_step_completion_phase
            == WL_COLUMNAR_PLAIN_STEP_COMPLETION_FINALIZE_NONREC,
            "retire cursor unchanged by a retry");
        RETIRE_CHECK(session_find_rel(coord, "output") == target
            && target->nrows == target_rows
            && (int64_t *const *)target->columns == target_columns
            && target->view_generation == target_view
            && target->storage_generation == target_storage,
            "retire retry changed the target");
        RETIRE_CHECK(wl_session_insert(session, "input", &blocked, 1, 1)
            == EBUSY && wl_session_remove(session, "input", &values[0], 1, 1)
            == EBUSY, "retire input stays refused");
    }
    RETIRE_CHECK(col_rel_source_reader_release(&completion_retire_reader) == 0,
        "retire reader release");
    if (exit_kind == COMPLETION_EXIT_DESTROY)
        goto retire_cleanup;
    {
        static const char *const names[] = { "input", "output" };
        static const int64_t after_insert[] = { 7, 42, 99 };
        const bool finish_with_step = exit_kind == COMPLETION_EXIT_STEP;
        uint64_t tuple_count = 0;
        RETIRE_CHECK(completion_finish(session, finish_with_step, &tuple_count)
            == 0 && !coord->plain_step_completion_pending
            && !coord->plain_step_completion_active
            && coord->tdd_workers_count == 0,
            "retire recovery clears the cursor and retires the workers");
        RETIRE_CHECK(completion_retire_hits == 1,
            "retire recovery re-dispatched");
        wl_columnar_eval_serial_test_after_plan = NULL;
        failure = completion_check_reference(session, &plan, workers, values,
                NULL, 0, finish_with_step, names, 2);
        if (failure)
            goto retire_cleanup;
        RETIRE_CHECK(completion_rows_equal(session, "output", after_insert, 3),
            "retire rows after the insert");
    }
retire_cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    /* Destroy aborts while a reader still blocks worker retirement. */
    if (completion_retire_reader.owner)
        (void)col_rel_source_reader_release(&completion_retire_reader);
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef RETIRE_CHECK
}

static void
test_specialized_publication(uint32_t workers, unsigned initial, unsigned mode,
    bool baseline)
{
    TEST("specialized nonrecursive: persistent owners and atomic publication");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, mode == 17 ? 0 : 1 };
    if (mode == 18) predicate[0] = WL_PLAN_EXPR_EXTENSION_CALL;
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = mode == 16 ? 1 : 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    col_rel_t *unowned = NULL, *target = NULL;
    tuple_collector_t tuples = { 0 };
    int64_t *values = NULL;
    const char *failure = NULL;
    const char *old_env = getenv("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER");
    char *saved_env = old_env ? malloc(strlen(old_env) + 1) : NULL;
    if (saved_env) memcpy(saved_env, old_env, strlen(old_env) + 1);
    specialized_set_threshold(baseline ? "32768" : "64");
    specialized_mode = mode;
    specialized_target_name = NULL;
    specialized_worker = workers - 1;
    specialized_injected = false;
    specialized_hook_rc = 0;
    specialized_alias = specialized_held = NULL;
    specialized_entry = NULL;
    specialized_arrangement_captured = false;
    specialized_active = NULL;
    memset(&specialized_reader, 0, sizeof(specialized_reader));
    atomic_store_explicit(&specialized_workers, 0, memory_order_relaxed);
#define SPECIAL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    SPECIAL_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "specialized session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    uint32_t count = workers * (baseline ? 32768 : 64);
    values = malloc((size_t)count * sizeof(*values));
    SPECIAL_CHECK(values, "specialized input allocation");
    for (uint32_t row = 0; row < count; row++) values[row] = 42;
    SPECIAL_CHECK(wl_session_insert(session, "input", values, count, 1) == 0,
        "specialized input");
    col_rel_t *input = session_find_rel(coord, "input");
    wirelog_column_type_t type = WIRELOG_TYPE_INT64;
    SPECIAL_CHECK(col_rel_set_column_types(input, &type, 1) == 0
        && col_rel_enable_timestamps(input) == 0,
        "specialized source metadata");
    for (uint32_t row = 0; row < count;
        row++) input->timestamps[row] = idb_timestamp(row);
    if (initial) {
        unowned = col_rel_new_like("output", input);
        SPECIAL_CHECK(unowned && col_rel_enable_timestamps(unowned) == 0,
            "specialized initial target");
        if (initial == 2) {
            int64_t seed = 7;
            SPECIAL_CHECK(col_rel_append_row(unowned, &seed) == 0,
                "specialized seed");
            unowned->timestamps[0] = idb_timestamp(0);
        }
        SPECIAL_CHECK(session_add_rel(coord, unowned) == 0,
            "specialized register");
        target = unowned; unowned = NULL;
    }
    uint64_t view = target ? target->view_generation : 0;
    uint64_t storage = target ? target->storage_generation : 0;
    int64_t **columns = target ? target->columns : NULL;
    wl_columnar_eval_test_nonrec_worker = specialized_worker_boundary;
    wl_columnar_eval_test_nonrec_boundary = specialized_publication_boundary;
    int rc = wl_session_snapshot(session, collect_tuple, &tuples);
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    idb_restore_budget(coord);
    bool healthy = mode == 0 || mode == 16 || mode == 17;
    if (mode != 9 && mode != 13 && mode != 14 && mode != 19)
        SPECIAL_CHECK(atomic_load_explicit(&specialized_workers,
            memory_order_relaxed) == (1u << workers) - 1,
            "actual specialized workers");
    SPECIAL_CHECK(specialized_hook_rc == 0, "specialized test seam");
    if (!healthy) {
        int expected = (mode <= 7 || mode == 19 || mode == 20 ||
            (mode >= 21 && mode <= 22)) ? EBUSY
            : mode == 13 || mode == 15 || mode == 23 ? ENOSPC : ENOMEM;
        bool expected_status = mode == 18
            ? coord->extension_expr_status
            == WL_COLUMNAR_EXPR_EXTENSION_MALFORMED
            : rc == expected;
        SPECIAL_CHECK(rc != 0 && expected_status && tuples.count == 0,
            "specialized refusal code or callbacks");
        if (mode == 23)
            SPECIAL_CHECK(coord->memory_budget_denied,
                "constructor denial retained at coordinator");
        if (target)
            SPECIAL_CHECK(target == session_find_rel(coord, "output")
                && target->nrows == (initial == 2 ? 1u : 0u)
                && target->columns == columns && target->view_generation == view
                && target->storage_generation == storage,
                "specialized refused target changed");
        if (mode <= 7 || mode == 19 || mode == 20
            || (mode >= 21 && mode <= 22)) {
            for (unsigned retry = 0; retry < 2; retry++) {
                SPECIAL_CHECK(wl_session_snapshot(session, collect_tuple,
                    &tuples) == EBUSY
                    && tuples.count == 0, "specialized repeated refusal");
                if (specialized_arrangement_captured)
                    SPECIAL_CHECK(memcmp(&specialized_arrangement,
                        &coord->arr_entries[0],
                        sizeof(specialized_arrangement)) == 0,
                        "specialized refused arrangement changed");
                if ((mode >= 3 && mode <= 6)
                    || (mode >= 21 && mode <= 22))
                    SPECIAL_CHECK(specialized_entry->rel == specialized_held
                        && specialized_entry->seg_count == 2
                        && specialized_entry->seg_boundaries
                        && col_rel_get(specialized_held, 0, 0) == 42,
                        "specialized retained descriptor or segments");
            }
        }
        if (specialized_reader.owner)
            SPECIAL_CHECK(col_rel_source_reader_release(&specialized_reader) ==
                0,
                "specialized release reader");
        if (specialized_active)
            SPECIAL_CHECK(wl_columnar_eval_stack_cleanup_finish(
                    &specialized_active) == 0,
                "specialized active guard release");
        col_rel_destroy(specialized_alias); specialized_alias = NULL;
        wl_columnar_eval_test_nonrec_boundary = NULL;
        if (mode != 23)
            predicate[0] = WL_PLAN_EXPR_BOOL;
        SPECIAL_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0,
            "specialized public retry");
    } else SPECIAL_CHECK(rc == 0, "specialized healthy evaluation");
    target = session_find_rel(coord, "output");
    /* A retry discards what the failed attempt left in a head, keeping only
     * host input.  These rows were planted with no input shadow (#2348). */
    const bool planted_survives = initial == 2 && healthy;
    uint32_t expected_rows = mode == 16 ? count + (initial == 2)
        : mode == 17 ? (initial == 2) : planted_survives ? 2u : 1u;
    SPECIAL_CHECK(target && target->nrows == expected_rows &&
        coord->tdd_workers_count == 0
        && !coord->cleanup_pending && coord->cleanup_reserved_bytes == 0,
        "specialized exact result or ownership");
    if (expected_rows && mode != 16 && mode != 17) {
        SPECIAL_CHECK(target->column_types && target->timestamps
            && col_rel_get(target, target->nrows - 1, 0) == 42
            && target->timestamps[target->nrows - 1].iteration == 10,
            "specialized metadata or provenance");
    }
    if (mode == 16) {
        SPECIAL_CHECK(target->timestamps, "VARIABLE timestamp mode");
        for (uint32_t row = 0; row < count; row++) {
            col_delta_timestamp_t expected = idb_timestamp(row);
            SPECIAL_CHECK(memcmp(&target->timestamps[row + (initial == 2)],
                &expected, sizeof(expected)) == 0,
                "VARIABLE complete signed row provenance");
        }
    }
    if (mode != 16) {
        memset(&tuples, 0, sizeof(tuples));
        SPECIAL_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
            && tuples.count == expected_rows && target->nrows == expected_rows,
            "specialized repeated exact snapshot");
    }
cleanup:
    wl_columnar_eval_test_nonrec_worker = NULL;
    wl_columnar_eval_test_nonrec_boundary = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (session) idb_restore_budget(COL_SESSION(session));
    if (specialized_reader.owner)
        (void)col_rel_source_reader_release(&specialized_reader);
    if (specialized_active)
        (void)wl_columnar_eval_stack_cleanup_finish(&specialized_active);
    col_rel_destroy(specialized_alias);
    col_rel_destroy(unowned);
    free(values);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 &&
            !failure) failure = "specialized reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (saved_env) {
        specialized_set_threshold(saved_env);
        free(saved_env);
    }else specialized_set_threshold(NULL);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef SPECIAL_CHECK
}

/* #2160: the multiworker nonrecursive path merges the head's rows and each
 * worker part into a fresh final->rel after phase boundary 3.  A governor
 * refusal of any of those growths must report ENOSPC with the session's
 * denial flag.  The test-only phase 6 observes final->rel after a failed
 * merge while it is still alive; its row count and timestamp column name
 * the call that failed. */
enum {
    MERGE_STAGE_CREATE = 0, /* final->rel never existed (mapped already) */
    MERGE_STAGE_ENABLE_TIMESTAMPS,
    MERGE_STAGE_TARGET,
    MERGE_STAGE_PART0,
    MERGE_STAGE_PART1,
    MERGE_STAGE_PASSED,
    MERGE_STAGE_UNKNOWN
};
static uint64_t merge_denial_headroom;
static uint32_t merge_denial_target_rows, merge_denial_part_rows;
static bool merge_denial_armed;
static unsigned merge_denial_stage;
static bool merge_denial_pending;
static bool merge_denial_fault;
static bool merge_denial_flag_after;

static int
merge_denial_boundary(wl_col_session_t *coord, unsigned phase,
    uint32_t worker, col_rel_t *candidate)
{
    (void)worker;
    if (phase == 3 && !merge_denial_armed) {
        merge_denial_armed = true;
        /* In fault mode the next governed timestamp calloc on this thread
         * fails: an allocator failure in the merge, not a budget refusal. */
        if (merge_denial_fault) {
            wl_columnar_relation_test_fail_next_governed_timestamp_alloc();
            return 0;
        }
        idb_set_budget(coord);
        wl_columnar_memory_governor_t *budget =
            wl_columnar_memory_governor_ref_get(coord->memory_governor);
        atomic_store_explicit(&budget->usable_bytes,
            wl_columnar_memory_reserved(budget) + merge_denial_headroom,
            memory_order_relaxed);
    } else if (phase == 4 && merge_denial_armed) {
        merge_denial_stage = MERGE_STAGE_PASSED;
        idb_restore_budget(coord);
    } else if (phase == 6 && merge_denial_armed) {
        uint32_t t = merge_denial_target_rows, p = merge_denial_part_rows;
        merge_denial_pending = candidate->memory_budget_denial_pending;
        merge_denial_stage = !candidate->timestamps
            ? MERGE_STAGE_ENABLE_TIMESTAMPS
            : t && candidate->nrows == 0 ? MERGE_STAGE_TARGET
            : candidate->nrows == t ? MERGE_STAGE_PART0
            : candidate->nrows == t + p ? MERGE_STAGE_PART1
            : MERGE_STAGE_UNKNOWN;
    }
    return 0;
}

/* One step of a fresh two-worker session whose merge runs with @headroom
 * bytes above the reservation at phase 3.  @target_rows head rows are
 * registered first, with timestamps unless @target_plain.  On a refusal
 * with @check set, every postcondition of a budget denial is asserted and
 * a retry with the budget restored must publish the complete union. */
static const char *
merge_denial_run(uint32_t target_rows, bool target_plain, uint64_t headroom,
    bool check, unsigned *stage, int *step_rc)
{
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    const uint32_t workers = 2, part_rows = 64, count = workers * part_rows;
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    col_rel_t *seed_rel = NULL;
    int64_t values[2 * 64];
    const char *failure = NULL;
#define MERGE_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                           goto merge_cleanup; } } while (0)
    merge_denial_headroom = headroom;
    merge_denial_target_rows = target_rows;
    merge_denial_part_rows = part_rows;
    merge_denial_armed = false;
    merge_denial_stage = MERGE_STAGE_CREATE;
    merge_denial_pending = false;
    MERGE_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "merge session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    for (uint32_t row = 0; row < count; row++) values[row] = 1000 + row;
    MERGE_CHECK(wl_session_insert(session, "input", values, count, 1) == 0,
        "merge input");
    col_rel_t *input = session_find_rel(coord, "input");
    wirelog_column_type_t type = WIRELOG_TYPE_INT64;
    MERGE_CHECK(input && col_rel_set_column_types(input, &type, 1) == 0
        && col_rel_enable_timestamps(input) == 0, "merge input metadata");
    for (uint32_t row = 0; row < count; row++)
        input->timestamps[row] = idb_timestamp(row);
    seed_rel = col_rel_new_like("output", input);
    MERGE_CHECK(seed_rel, "merge target");
    for (uint32_t row = 0; row < target_rows; row++) {
        int64_t seed = 7 + (int64_t)row;
        MERGE_CHECK(col_rel_append_row(seed_rel, &seed) == 0, "merge seed");
    }
    /* col_rel_new_like does not copy the timestamp column. */
    MERGE_CHECK(!seed_rel->timestamps, "merge target copied timestamps");
    if (!target_plain) {
        MERGE_CHECK(col_rel_enable_timestamps(seed_rel) == 0
            && seed_rel->timestamps, "merge target timestamps");
        for (uint32_t row = 0; row < target_rows; row++)
            seed_rel->timestamps[row] = idb_timestamp(0);
    }
    MERGE_CHECK(session_add_rel(coord, seed_rel) == 0, "merge register");
    col_rel_t *target = seed_rel;
    seed_rel = NULL;
    uint64_t view = target->view_generation;
    uint64_t storage = target->storage_generation;
    wl_columnar_eval_test_nonrec_boundary = merge_denial_boundary;
    int rc = wl_session_step(session);
    wl_columnar_eval_test_nonrec_boundary = NULL;
    idb_restore_budget(coord);
    *stage = merge_denial_stage;
    *step_rc = rc;
    merge_denial_flag_after = wl_columnar_session_budget_denied(coord);
    if (!check || merge_denial_stage == MERGE_STAGE_PASSED)
        goto merge_cleanup;
    bool denied = wl_columnar_session_budget_denied(coord);
    MERGE_CHECK(rc == ENOSPC, "merge refusal is not ENOSPC");
    MERGE_CHECK(merge_denial_pending, "merge refusal was not the governor's");
    MERGE_CHECK(coord->memory_budget_denied && denied,
        "merge refusal lost the denial flag");
    MERGE_CHECK(wl_facade_session_error_code_with_budget(rc,
        coord->extension_expr_status, denied) == WIRELOG_ERR_MEMORY_BUDGET,
        "merge refusal public code");
    MERGE_CHECK(target == session_find_rel(coord, "output")
        && target->nrows == target_rows
        && target->view_generation == view
        && target->storage_generation == storage,
        "merge refusal changed the head");
    MERGE_CHECK(coord->tdd_workers_count == 0 && !coord->cleanup_pending
        && coord->cleanup_reserved_bytes == 0, "merge refusal ownership");
    wl_columnar_session_budget_denial_clear(coord);
    MERGE_CHECK(wl_session_step(session) == 0, "merge retry");
    target = session_find_rel(coord, "output");
    /* The retry discards the planted head rows, which have no input shadow
     * (#2348). */
    MERGE_CHECK(target && target->nrows == count
        && !coord->memory_budget_denied, "merge retry result");
merge_cleanup:
    wl_columnar_eval_test_nonrec_boundary = NULL;
    if (session) idb_restore_budget(COL_SESSION(session));
    col_rel_destroy(seed_rel);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 && !failure)
            failure = "merge reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    return failure;
#undef MERGE_CHECK
}

/* Bisects for a headroom at which the merge stops at @stage or earlier
 * while one byte more takes it further, and checks that run, which must
 * stop exactly at @stage.  The bracket is searched, never assumed:
 * headroom 0 refuses the creation of final->rel, and doubling finds one
 * at which the merge completes. */
static const char *
merge_denial_case(uint32_t target_rows, bool target_plain, unsigned stage)
{
    unsigned got = 0;
    int rc = 0;
    const char *failure = NULL;
    uint64_t lo = 0, hi = 4096;
    if ((failure = merge_denial_run(target_rows, target_plain, lo, false,
        &got, &rc)))
        return failure;
    if (got != MERGE_STAGE_CREATE || rc != ENOSPC)
        return "headroom 0 did not refuse final->rel";
    for (;;) {
        if ((failure = merge_denial_run(target_rows, target_plain, hi, false,
            &got, &rc)))
            return failure;
        if (got == MERGE_STAGE_PASSED)
            break;
        if (hi >= (UINT64_C(1) << 30))
            return "merge never completed";
        hi *= 2;
    }
    while (hi - lo > 1) {
        uint64_t mid = lo + (hi - lo) / 2;
        if ((failure = merge_denial_run(target_rows, target_plain, mid, false,
            &got, &rc)))
            return failure;
        if (got == MERGE_STAGE_UNKNOWN)
            return "merge refusal stage not recognised";
        if (got > stage)
            hi = mid;
        else
            lo = mid;
    }
    if ((failure = merge_denial_run(target_rows, target_plain, lo, true,
        &got, &rc)))
        return failure;
    return got == stage ? NULL : "merge stage never refused alone";
}

static void
test_nonrec_merge_budget_denial(void)
{
    TEST("nonrec TDD merge: refused growth reports a budget denial (#2160)");
    const char *old_env = getenv("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER");
    char *saved_env = old_env ? malloc(strlen(old_env) + 1) : NULL;
    if (saved_env) memcpy(saved_env, old_env, strlen(old_env) + 1);
    specialized_set_threshold("64");
    const char *failure =
        merge_denial_case(1, true, MERGE_STAGE_ENABLE_TIMESTAMPS);
    if (!failure)
        failure = merge_denial_case(200, false, MERGE_STAGE_TARGET);
    if (!failure)
        failure = merge_denial_case(1, false, MERGE_STAGE_PART0);
    if (!failure)
        failure = merge_denial_case(1, false, MERGE_STAGE_PART1);
    if (saved_env) {
        specialized_set_threshold(saved_env); free(saved_env);
    } else specialized_set_threshold(NULL);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}

static void
test_nonrec_merge_allocation_failure(void)
{
    TEST("nonrec TDD merge: allocation failure is not a budget denial");
    const char *old_env = getenv("WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER");
    char *saved_env = old_env ? malloc(strlen(old_env) + 1) : NULL;
    if (saved_env) memcpy(saved_env, old_env, strlen(old_env) + 1);
    specialized_set_threshold("64");
    unsigned got = 0;
    int rc = 0;
    /* A plain head makes the merge enable timestamps on final->rel; that
     * calloc fails with no budget set, leaving final->rel alive. */
    merge_denial_fault = true;
    const char *failure = merge_denial_run(1, true, 0, false, &got, &rc);
    merge_denial_fault = false;
    bool fault_left =
        wl_columnar_relation_test_governed_timestamp_alloc_pending();
    if (!failure && fault_left)
        failure = "merge allocation fault was never consumed";
    if (!failure && (got != MERGE_STAGE_ENABLE_TIMESTAMPS || rc != ENOMEM
        || merge_denial_pending || merge_denial_flag_after
        || wl_facade_session_error_code_with_budget(rc, 0, false)
        != WIRELOG_ERR_MEMORY))
        failure = "merge allocation failure reported as a denial";
    if (saved_env) {
        specialized_set_threshold(saved_env); free(saved_env);
    } else specialized_set_threshold(NULL);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}

static void
test_final_normalization(uint32_t workers, unsigned route, unsigned mode)
{
    TEST("TDD final normalization: checked ownership, provenance and retry");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = route == 0 ? WL_PLAN_OP_EXCHANGE : WL_PLAN_OP_CONSOLIDATE,
          .opaque_data = route == 0 ? &exchange : NULL },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = route == 1 ? 4 : 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1,
                                  .is_recursive = route == 0 };
    uint8_t later_predicate[] = { WL_PLAN_EXPR_BOOL, 0 };
    wl_plan_op_t later_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "output" },
        { .op = WL_PLAN_OP_FILTER,
          .filter_expr = { later_predicate, sizeof(later_predicate) } },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t later = { .name = "later", .delta_name = "$d$later",
                                 .ops = later_ops, .op_count = 3 };
    wl_plan_stratum_t later_stratum = { .relations = &later,
                                        .relation_count = 1,
                                        .is_recursive = false };
    wl_plan_stratum_t strata[] = { stratum, later_stratum };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = strata,
                       .stratum_count = route == 1 ? 2 : 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    int64_t *values = NULL;
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
    final_normalize_mode = mode;
    final_normalize_hit = false;
    final_normalize_target = final_normalize_alias = NULL;
    idb_budget_changed = false;
    memset(&final_normalize_reader, 0, sizeof(final_normalize_reader));
#define FINAL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    FINAL_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "final session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    uint32_t count = route == 2 ? workers * 32768 : 65536;
    values = malloc((size_t)count * sizeof(*values));
    FINAL_CHECK(values, "final input");
    for (uint32_t row = 0; row < count; row++)
        values[row] = row % 2 ? 42 : 7;
    FINAL_CHECK(wl_session_insert(session, "input", values, count, 1) == 0,
        "final insert");
    wl_columnar_eval_test_before_final_normalize = inject_final_normalization;
    int rc = route == 0 ? wl_session_snapshot(session, collect_tuple, &tuples)
        : route == 1 ? wl_session_step(session)
        : wl_columnar_eval_nonrec_relation_parallel(&output, coord, false);
    idb_restore_budget(coord);
    FINAL_CHECK(final_normalize_hit && final_normalize_hook_rc == 0
        && coord->tdd_workers_cap >= workers && coord->tdd_workers_count == 0,
        "final route or worker retirement");
    if (mode != 5) {
        FINAL_CHECK(rc == (mode <= 2 ? EBUSY : mode == 3 ? ENOMEM : ENOSPC)
            && tuples.count == 0 && final_normalize_target->nrows == 3
            && final_normalize_target->columns == final_normalize_columns
            && final_normalize_target->view_generation == final_normalize_view
            && final_normalize_target->storage_generation ==
            final_normalize_storage
            && memcmp(final_normalize_target->timestamps,
            final_normalize_timestamps, sizeof(final_normalize_timestamps)) == 0
            && memcmp(final_normalize_target->columns[0],
            final_normalize_values, sizeof(final_normalize_values)) == 0,
            "failed finalization changed target");
        FINAL_CHECK(coord->total_iterations == final_normalize_iterations
            && memcmp(&coord->frontiers[0], &final_normalize_frontier,
            sizeof(final_normalize_frontier)) == 0
            && memcmp(&coord->rule_frontiers[0], &final_normalize_rule,
            sizeof(final_normalize_rule)) == 0,
            "failed finalization recorded convergence");
        if (mode <= 2) {
            for (unsigned attempt = 0; attempt < 2; attempt++)
                FINAL_CHECK(wl_columnar_eval_delta_consolidate(
                        final_normalize_target, coord) == EBUSY
                    && final_normalize_target->view_generation ==
                    final_normalize_view
                    && final_normalize_target->nrows == 3,
                    "repeated normalization refusal");
            if (route == 1) {
                int64_t blocked_input = 7;
                FINAL_CHECK(wl_session_insert(session, "input",
                    &blocked_input, 1, 1) == EBUSY,
                    "pending completion blocks input mutation");
                delta_collector_t blocked_deltas = { 0 };
                wl_session_set_delta_cb(session, collect_delta,
                    &blocked_deltas);
                FINAL_CHECK(wl_session_remove(session, "input",
                    &blocked_input, 1, 1) == EBUSY,
                    "pending completion blocks incremental removal");
                wl_session_set_delta_cb(session, NULL, NULL);
            }
            if (final_normalize_reader.owner)
                FINAL_CHECK(col_rel_source_reader_release(
                        &final_normalize_reader)
                    == 0, "final release reader");
            col_rel_destroy(final_normalize_alias);
            final_normalize_alias = NULL;
        }
        if (route == 1 && mode <= 2) {
            memset(&tuples, 0, sizeof(tuples));
            FINAL_CHECK(wl_session_snapshot(session, collect_tuple, &tuples)
                == 0 && tuples.count == 2
                && has_tuple(&tuples, "output", (int64_t[]){ 7 }, 1)
                && has_tuple(&tuples, "output", (int64_t[]){ 42 }, 1),
                "mixed STEP to SNAPSHOT recovery");
        } else {
            FINAL_CHECK(wl_columnar_eval_delta_consolidate(
                    final_normalize_target,
                    coord) == 0, "final direct recovery");
        }
    } else {
        FINAL_CHECK(rc == 0, "final successful normalization");
    }
    FINAL_CHECK(final_normalize_target->nrows == 2
        && final_normalize_target->columns[0][0] == 7
        && final_normalize_target->columns[0][1] == 42
        && memcmp(final_normalize_target->timestamps,
        final_normalize_timestamps,
        2 * sizeof(*final_normalize_timestamps)) == 0,
        "duplicate normalization lost row provenance");
    if (route == 1 && mode != 5)
        FINAL_CHECK(wl_session_step(session) == 0,
            "nonrecursive final step retry");
    /* #1711 tracks earlier specialized merge publication with existing
     * outputs; this route validates its final normalization boundary. */
    if (route != 2 && (mode != 5 || route != 0)) {
        memset(&tuples, 0, sizeof(tuples));
        int retry_rc = wl_session_snapshot(session, collect_tuple, &tuples);
        FINAL_CHECK(retry_rc == 0 && tuples.count == 2
            && has_tuple(&tuples, "output", (int64_t[]){ 7 }, 1)
            && has_tuple(&tuples, "output", (int64_t[]){ 42 }, 1),
            "final exact public retry");
    }
cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (session)
        idb_restore_budget(COL_SESSION(session));
    if (final_normalize_reader.owner)
        (void)col_rel_source_reader_release(&final_normalize_reader);
    col_rel_destroy(final_normalize_alias);
    final_normalize_alias = NULL;
    free(values);
    wl_session_destroy(session);
    if (governor) {
        if (wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor)) != 0)
            failure = "finalization leaked governor reservation";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef FINAL_CHECK
}

static void
test_idb_consolidation(unsigned mode, bool timestamped)
{
    TEST("IDB consolidation: checked failure, provenance and exact retry");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t output = { .name = "output", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t values[] = { 300, -2, 300, 1 };
    int64_t sorted[] = { -2, 1, 300 };
    uint32_t representatives[] = { 1, 3, 0 };
    if (mode == 9) {
        double floats[] = { -0.0, -2.5, 0.0, 1.5 };
        double expected[] = { -2.5, 0.0, 1.5 };
        memcpy(values, floats, sizeof(values));
        memcpy(sorted, expected, sizeof(sorted));
        representatives[1] = 0;
        representatives[2] = 3;
    }
#define IDB_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    idb_failure_mode = mode;
    idb_timestamped = timestamped;
    idb_hook_rc = EINVAL;
    idb_budget_changed = false;
    idb_held = NULL;
    memset(&idb_reader, 0, sizeof(idb_reader));
    IDB_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1, &session) == 0,
        "create");
    sess = COL_SESSION(session);
    governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    if (mode == 9) {
        wirelog_column_type_t type = WIRELOG_TYPE_FLOAT;
        col_rel_t *input = session_find_rel(sess, "input");
        IDB_CHECK(col_rel_set_schema(input, 1, NULL) == 0
            && col_rel_set_column_types(input, &type, 1) == 0,
            "float input type");
    }
    IDB_CHECK(wl_session_insert(session, "input", values, 4, 1) == 0, "insert");
    wl_columnar_eval_delta_test_after_eval = idb_after_eval;
    wl_columnar_eval_delta_test_consolidation_boundary =
        idb_consolidation_boundary;
    int rc = wl_session_step(session);
    idb_restore_budget(sess);
    col_rel_t *target = session_find_rel(sess, "output");
    if (mode < 8 || mode == 10) {
        int expected = mode <= 2 ||
            mode == 10 ? EBUSY : (mode == 3 || mode == 7)
            ? ENOSPC : ENOMEM;
        IDB_CHECK(rc == expected && idb_hook_rc == 0 && deltas.count == 0
            && target && target->nrows == 4
            && target->columns == idb_target_columns
            && target->view_generation == idb_target_view
            && target->storage_generation == idb_target_storage,
            "failure changed target or hid error");
        for (uint32_t row = 0; row < 4; row++) {
            IDB_CHECK(col_rel_get(target, row, 0) == values[row],
                "target rows changed on refusal");
            if (timestamped) {
                col_delta_timestamp_t expected_ts = idb_timestamp(row);
                IDB_CHECK(memcmp(target->timestamps + row, &expected_ts,
                    sizeof(expected_ts)) == 0, "failure timestamp change");
            }
        }
        if (mode <= 1 || mode == 10) {
            IDB_CHECK(idb_reader.owner && (mode == 0
                || sess->cleanup_pending_count == 1), "retained owner");
            if (mode == 10) {
                IDB_CHECK(idb_held->nrows == 4, "held candidate geometry");
                for (uint32_t row = 0; row < 4; row++) {
                    col_delta_timestamp_t expected_ts = idb_timestamp(row);
                    IDB_CHECK(col_rel_get(idb_held, row, 0) == values[row]
                        && memcmp(idb_held->timestamps + row, &expected_ts,
                        sizeof(expected_ts)) == 0,
                        "reader observed normalization mutation");
                }
            }
            uint64_t retained = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor));
            for (unsigned retry = 0; retry < 2; retry++)
                IDB_CHECK(wl_session_step(session) == EBUSY
                    && deltas.count == 0 &&
                    target->columns == idb_target_columns
                    && wl_columnar_memory_reserved(
                        wl_columnar_memory_governor_ref_get(governor)) ==
                    retained,
                    "repeated refusal changed ownership");
            IDB_CHECK(col_rel_source_reader_release(&idb_reader) == 0,
                "release held reader");
        }
        idb_failure_mode = 8;
        wl_columnar_eval_delta_test_consolidation_boundary = NULL;
        rc = wl_session_step(session);
    }
    IDB_CHECK(rc == 0 && idb_hook_rc == 0 && target->nrows == 3
        && deltas.count == 3 && !sess->cleanup_pending && !sess->delta_observer,
        "exact completion");
    for (uint32_t row = 0; row < 3; row++) {
        int64_t value = sorted[row];
        IDB_CHECK(col_rel_get(target, row, 0) == value
            && has_delta(&deltas, "output", &value, 1, +1), "sorted set");
        if (timestamped) {
            col_delta_timestamp_t expected_ts =
                idb_timestamp(representatives[row]);
            IDB_CHECK(target->timestamps && memcmp(target->timestamps + row,
                &expected_ts, sizeof(expected_ts)) == 0,
                "row provenance lost or duplicate multiplicity summed");
        }
    }
    IDB_CHECK(!timestamped ||
        (target->compound_kind == WIRELOG_COMPOUND_KIND_INLINE
        && target->compound_count == 1 && target->compound_arity_map
        && target->compound_arity_map[0] == 1), "compound metadata lost");
    deltas.count = 0;
    IDB_CHECK(wl_session_step(session) == 0 && deltas.count == 0,
        "duplicate notifications");
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    wl_columnar_eval_delta_test_consolidation_boundary = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
    fail_calloc_size = 0;
#endif
    if (idb_reader.owner)
        (void)col_rel_source_reader_release(&idb_reader);
    if (sess)
        idb_restore_budget(sess);
    wl_session_destroy(session);
    if (governor) {
        if (wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) != 0)
            failure = "consolidation reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef IDB_CHECK
}

/* #2161: wl_columnar_eval_delta_consolidate builds a private $consol
 * candidate from the head and publishes it with prepare_replacement.  A
 * governor refusal at each stage these tests reach must report ENOSPC with
 * the session's denial flag.  The consolidation boundary hook names the
 * stage reached: 0 after the candidate exists (before the append), 1 after
 * the append, 2 after normalization, 3 after prepare_replacement. */
enum {
    CONSOL_ARM_BUDGET = 0,
    CONSOL_ARM_FAULT, /* fail the next malloc (Linux allocation wrap) */
    CONSOL_ARM_RESIZE, /* fail the next relation resize (every platform) */
};
#define CONSOL_ROWS 128u /* above COL_REL_INIT_CAP: the append must grow */
static unsigned consol_arm_at, consol_arm_kind;
static uint64_t consol_headroom;
static int consol_stage;
static bool consol_timestamped, consol_stale, consol_armed;
static bool consol_ts_applied;

static void
consol_arm(wl_col_session_t *sess)
{
    consol_armed = true;
    if (consol_arm_kind == CONSOL_ARM_RESIZE) {
        wl_columnar_relation_test_fail_next_prepare_resize();
        return;
    }
    if (consol_arm_kind == CONSOL_ARM_FAULT) {
#ifdef WL_TEST_ALLOC_WRAP
        fail_next_alloc = true;
#endif
        return;
    }
    idb_set_budget(sess);
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    atomic_store_explicit(&budget->usable_bytes,
        wl_columnar_memory_reserved(budget) + consol_headroom,
        memory_order_relaxed);
}

static void
consol_after_eval(wl_col_session_t *sess)
{
    col_rel_t *target = session_find_rel(sess, "output");
    if (!target || target->nrows != CONSOL_ROWS)
        return;
    if (consol_timestamped && col_rel_enable_timestamps(target) == 0
        && target->timestamps) {
        for (uint32_t row = 0; row < target->nrows; row++)
            target->timestamps[row] = idb_timestamp(row);
        consol_ts_applied = true;
    }
    /* Evidence of an earlier refusal that this step must not reuse. */
    if (consol_stale)
        target->memory_budget_denial_pending = true;
}

static void
consol_boundary(wl_col_session_t *sess, col_rel_t *target,
    col_rel_t *candidate, unsigned boundary)
{
    (void)candidate;
    if (strcmp(target->name, "output") != 0)
        return;
    if ((int)boundary > consol_stage)
        consol_stage = (int)boundary;
    if (boundary == consol_arm_at && !consol_armed)
        consol_arm(sess);
}

/* One step of a fresh serial session.  With @check, every postcondition of
 * the expected outcome is asserted: a budget refusal (ENOSPC, the session
 * flag, WIRELOG_ERR_MEMORY_BUDGET, an untouched head and an exact retry) or
 * an allocator fault (ENOMEM, no flag, WIRELOG_ERR_MEMORY). */
static const char *
consol_run(unsigned arm_at, unsigned kind, uint64_t headroom, bool check,
    int *stage)
{
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t output = { .name = "output", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    delta_collector_t deltas = { 0 };
    int64_t values[CONSOL_ROWS];
    const char *failure = NULL;
#define CONSOL_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                            goto consol_cleanup; } } while (0)
    /* One duplicate, so publication has work to do. */
    for (uint32_t row = 0; row < CONSOL_ROWS; row++)
        values[row] = 5000 - (int64_t)(row % (CONSOL_ROWS - 1));
    consol_arm_at = arm_at;
    consol_arm_kind = kind;
    consol_headroom = headroom;
    consol_stage = -1;
    consol_armed = false;
    consol_ts_applied = false;
    idb_budget_changed = false;
    CONSOL_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "consol session");
    wl_col_session_t *sess = COL_SESSION(session);
    governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    CONSOL_CHECK(wl_session_insert(session, "input", values, CONSOL_ROWS,
        1) == 0, "consol insert");
    wl_columnar_eval_delta_test_after_eval = consol_after_eval;
    wl_columnar_eval_delta_test_consolidation_boundary = consol_boundary;
    int rc = wl_session_step(session);
    wl_columnar_eval_delta_test_after_eval = NULL;
    wl_columnar_eval_delta_test_consolidation_boundary = NULL;
    idb_restore_budget(sess);
    *stage = consol_stage;
    if (!check)
        goto consol_cleanup;
    CONSOL_CHECK(consol_armed && consol_stage == (int)arm_at,
        "consol refusal outside the armed stage");
    CONSOL_CHECK(consol_ts_applied == consol_timestamped,
        "consol head timestamps not as requested");
    col_rel_t *target = session_find_rel(sess, "output");
    bool denied = wl_columnar_session_budget_denied(sess);
    int code = wl_facade_session_error_code_with_budget(rc,
            sess->extension_expr_status, denied);
    CONSOL_CHECK(target && target->nrows == CONSOL_ROWS && deltas.count == 0,
        "consol refusal changed the head");
    if (kind != CONSOL_ARM_BUDGET) {
#ifdef WL_TEST_ALLOC_WRAP
        CONSOL_CHECK(!fail_next_alloc, "consol fault never consumed");
#endif
        CONSOL_CHECK(!wl_columnar_relation_test_fail_prepare_resize,
            "consol resize fault never consumed");
        CONSOL_CHECK(rc == ENOMEM, "consol fault is not ENOMEM");
        CONSOL_CHECK(!sess->memory_budget_denied,
            "consol fault set the denial flag");
        CONSOL_CHECK(code == WIRELOG_ERR_MEMORY, "consol fault public code");
        CONSOL_CHECK(target->memory_budget_denial_pending == consol_stale,
            "consol fault changed the head's evidence");
        goto consol_cleanup;
    }
    CONSOL_CHECK(rc == ENOSPC, "consol refusal is not ENOSPC");
    CONSOL_CHECK(sess->memory_budget_denied && denied,
        "consol refusal lost the denial flag");
    CONSOL_CHECK(code == WIRELOG_ERR_MEMORY_BUDGET,
        "consol refusal public code");
    /* A refused prepare_replacement leaves its evidence on the head. */
    CONSOL_CHECK(arm_at != 2 || target->memory_budget_denial_pending,
        "consol refusal dropped the head's evidence");
    CONSOL_CHECK(!sess->cleanup_pending && sess->cleanup_reserved_bytes == 0,
        "consol refusal ownership");
    wl_columnar_session_budget_denial_clear(sess);
    CONSOL_CHECK(wl_session_step(session) == 0
        && target == session_find_rel(sess, "output")
        && target->nrows == CONSOL_ROWS - 1
        && !sess->memory_budget_denied, "consol retry");
consol_cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    wl_columnar_eval_delta_test_consolidation_boundary = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    wl_columnar_relation_test_fail_prepare_resize = false;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 && !failure)
            failure = "consol reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    return failure;
#undef CONSOL_CHECK
}

/* Arms a zero-headroom budget at @arm_at, which must stop the step before
 * the next boundary, then bisects for a headroom that still stops there
 * while one byte more passes it, and checks both runs.  The bracket is
 * searched, never assumed. */
static const char *
consol_budget_case(unsigned arm_at)
{
    const char *failure;
    int stage = -1;
    uint64_t lo = 0, hi = 64;
    if ((failure = consol_run(arm_at, CONSOL_ARM_BUDGET, lo, true, &stage)))
        return failure;
    for (;;) {
        if ((failure = consol_run(arm_at, CONSOL_ARM_BUDGET, hi, false,
            &stage)))
            return failure;
        if (stage > (int)arm_at)
            break;
        if (hi >= (UINT64_C(1) << 30))
            return "consol stage never passed";
        hi *= 2;
    }
    while (hi - lo > 1) {
        uint64_t mid = lo + (hi - lo) / 2;
        if ((failure = consol_run(arm_at, CONSOL_ARM_BUDGET, mid, false,
            &stage)))
            return failure;
        if (stage > (int)arm_at)
            hi = mid;
        else
            lo = mid;
    }
    return consol_run(arm_at, CONSOL_ARM_BUDGET, lo, true, &stage);
}

static void
test_consolidate_budget_denial(unsigned arm_at, bool timestamped)
{
    TEST("IDB consolidation: refused stage reports a budget denial (#2161)");
    consol_timestamped = timestamped;
    consol_stale = false;
    const char *failure = consol_budget_case(arm_at);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}

/* An allocator fault with the candidate alive stays ENOMEM without the
 * flag; these cases guard against mapping a non-budget failure.  @kind
 * picks the fault: a failed relation resize reaches the append on every
 * platform; the allocation wrap, Linux only, also reaches
 * prepare_replacement.  With @stale, earlier evidence on the head must
 * neither turn the fault into a budget denial nor be lost. */
static void
test_consolidate_allocation_fault(unsigned arm_at, unsigned kind,
    bool timestamped, bool stale)
{
    TEST("IDB consolidation: allocator fault is not a budget denial (#2161)");
    int stage = -1;
    consol_timestamped = timestamped;
    consol_stale = stale;
    const char *failure = consol_run(arm_at, kind, 0, true, &stage);
    consol_stale = false;
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}

static bool idb_small_invalid;
static int idb_small_hook_rc;
static void
idb_small_after_eval(wl_col_session_t *sess)
{
    col_rel_t *target = session_find_rel(sess, "output");
    idb_small_hook_rc = EINVAL;
    if (!target || target->nrows > 1)
        return;
    target->sorted_nrows = 0;
    target->run_count = 0;
    if (idb_small_invalid) {
        wirelog_column_type_t type = WIRELOG_TYPE_FLOAT;
        if (target->nrows != 1 || col_rel_set_column_types(target, NULL, 1) != 0
            || col_rel_set_column_types(target, &type, 1) != 0)
            return;
        target->columns[0][0] = (int64_t)UINT64_C(0x7ff0000000000000);
    }
    idb_small_hook_rc = col_rel_source_reader_acquire(target, &idb_reader);
}

static void
test_idb_small_input(bool empty, bool invalid)
{
    TEST(
        "IDB consolidation: zero/one-row validation does not mutate held metadata");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t output = { .name = "output", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    const char *failure = NULL;
    delta_collector_t deltas = { 0 };
    int64_t value = 42;
#define SMALL_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&idb_reader, 0, sizeof(idb_reader));
    idb_small_invalid = invalid;
    idb_small_hook_rc = EINVAL;
    SMALL_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    if (!empty)
        SMALL_CHECK(wl_session_insert(session, "input", &value, 1, 1) == 0,
            "insert");
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    wl_columnar_eval_delta_test_after_eval = idb_small_after_eval;
    int rc = col_stratum_step_with_delta(&stratum, COL_SESSION(session), 0);
    col_rel_t *target = session_find_rel(COL_SESSION(session), "output");
    SMALL_CHECK(rc == (invalid ? EINVAL : 0) && idb_small_hook_rc == 0
        && target && target->sorted_nrows == 0 && target->run_count == 0
        && deltas.count == (invalid || empty ? 0 : 1),
        "small input skipped validation or mutated held metadata");
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    if (idb_reader.owner)
        (void)col_rel_source_reader_release(&idb_reader);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef SMALL_CHECK
}

static unsigned observer_boundary_mode, observer_boundary_calls;
static wl_columnar_source_access_reader_t observer_compaction_reader;

static void
observer_inject_boundary(wl_col_session_t *sess, unsigned boundary)
{
    if (boundary != (observer_boundary_mode == 0 ? 1u : 2u))
        return;
    wl_columnar_eval_delta_test_observer_boundary = NULL;
    observer_boundary_calls++;
    if (observer_boundary_mode == 0) {
        (void)col_rel_source_reader_acquire(session_find_rel(sess, "input"),
            &observer_compaction_reader);
    }
#ifdef WL_TEST_ALLOC_WRAP
    else if (observer_boundary_mode == 1) {
        fail_next_alloc = true;
    }
#endif
    else if (observer_boundary_mode == 2) {
        wl_columnar_memory_governor_t *budget =
            wl_columnar_memory_governor_ref_get(sess->memory_governor);
        budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
        atomic_store_explicit(&budget->usable_bytes,
            wl_columnar_memory_reserved(budget), memory_order_relaxed);
    }
}

static unsigned observer_retire_credit, observer_retire_calls;
static wl_columnar_memory_reservation_t *observer_retire_token;
static const void *observer_retire_identity;

static void
observer_refuse_retire_credit(wl_col_session_t *sess, unsigned credit,
    wl_columnar_memory_reservation_t *token)
{
    (void)sess;
    if (credit != observer_retire_credit || observer_retire_calls
        || (atomic_load_explicit(&token->state, memory_order_acquire)
        != WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        && atomic_load_explicit(&token->state, memory_order_acquire)
        != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED))
        return;
    observer_retire_calls++;
    observer_retire_token = token;
    observer_retire_identity = token->identity;
    token->identity = NULL;
}

static void
test_observer_retirement_credit(unsigned credit)
{
    TEST("observer retirement: credit refusal retains authority for retry");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relation = { .name = "A", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define RETIRE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    observer_retire_credit = credit;
    observer_retire_calls = 0;
    observer_retire_token = NULL;
    observer_retire_identity = NULL;
    RETIRE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    RETIRE_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline step");
    deltas.count = 0;
    RETIRE_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "insert second row");
    wl_columnar_eval_delta_test_before_retire_credit =
        observer_refuse_retire_credit;
    RETIRE_CHECK(wl_session_step(session) == EINVAL,
        "credit identity refusal was not returned");
    wl_columnar_eval_delta_test_before_retire_credit = NULL;
    RETIRE_CHECK(observer_retire_calls == 1 && observer_retire_token
        && observer_retire_identity == observer_retire_token
        && observer_retire_token->identity == NULL
        && atomic_load_explicit(&observer_retire_token->state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED,
        "refused token authority was not retained");
    RETIRE_CHECK(sess->delta_observer_retirement
        == WL_COLUMNAR_EVAL_DELTA_OBSERVER_RETIRE_COMPLETED_STEP
        && sess->delta_observer_reserved_bytes >= observer_retire_token->bytes
        && deltas.count == 1,
        "completed step state was lost after retirement refusal");
    observer_retire_token->identity = observer_retire_identity;
    serial_scope_hook_calls = 0;
    wl_columnar_eval_serial_test_after_plan = count_serial_scope_hook;
    RETIRE_CHECK(wl_session_step(session) == 0
        && serial_scope_hook_calls == 0 && deltas.count == 1
        && !sess->delta_observer && sess->delta_observer_reserved_bytes == 0
        && sess->delta_observer_retirement
        == WL_COLUMNAR_EVAL_DELTA_OBSERVER_RETIRE_NONE
        && atomic_load_explicit(&sess->delta_observer_retirement_metadata.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY,
        "retirement retry reevaluated or left authority behind");
    observer_retire_token = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
    RETIRE_CHECK(has_delta(&deltas, "A", &two, 1, +1),
        "completed step callback was not preserved");
cleanup:
    wl_columnar_eval_delta_test_before_retire_credit = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (observer_retire_token && observer_retire_token->identity == NULL)
        observer_retire_token->identity = observer_retire_identity;
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef RETIRE_CHECK
}

static void
test_observer_begin_abort_retirement(void)
{
    TEST(
        "observer retirement: begin abort preserves initiating error and retries");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relation = { .name = "A", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
#define BEGIN_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    observer_retire_credit = WL_COLUMNAR_EVAL_DELTA_OBSERVER_CREDIT_METADATA;
    observer_retire_calls = 0;
    observer_retire_token = NULL;
    observer_retire_identity = NULL;
    BEGIN_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    relation.name = NULL;
    wl_columnar_eval_delta_test_before_retire_credit =
        observer_refuse_retire_credit;
    BEGIN_CHECK(wl_columnar_eval_delta_observer_begin(sess, UINT64_MAX)
        == EINVAL, "observer begin did not preserve its initiating error");
    wl_columnar_eval_delta_test_before_retire_credit = NULL;
    BEGIN_CHECK(observer_retire_calls == 1 && !sess->delta_observer
        && sess->delta_observer_retirement
        == WL_COLUMNAR_EVAL_DELTA_OBSERVER_RETIRE_BEGIN_ABORT
        && observer_retire_token == &sess->delta_observer_retirement_metadata
        && observer_retire_token->identity == NULL,
        "begin-abort metadata authority was not retained");
    observer_retire_token->identity = observer_retire_identity;
    relation.name = "A";
    BEGIN_CHECK(wl_session_step(session) == 0 && !sess->delta_observer
        && sess->delta_observer_retirement
        == WL_COLUMNAR_EVAL_DELTA_OBSERVER_RETIRE_NONE
        && sess->delta_observer_reserved_bytes == 0,
        "next step did not retire begin-abort state before evaluation");
    observer_retire_token = NULL;
cleanup:
    wl_columnar_eval_delta_test_before_retire_credit = NULL;
    if (observer_retire_token && observer_retire_token->identity == NULL)
        observer_retire_token->identity = observer_retire_identity;
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef BEGIN_CHECK
}

static void
test_observer_completion_retry(unsigned mode, bool cancel)
{
    TEST(
        "observer: completion retry does not repeat evaluation or lose baseline");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relation = { .name = "A", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
    int retry_rc = -1;
#define COMPLETE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&observer_compaction_reader, 0, sizeof(observer_compaction_reader));
    COMPLETE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "create");
    sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    COMPLETE_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline");
    deltas.count = 0;
    COMPLETE_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "insert");
    wl_columnar_memory_governor_t *budget =
        wl_columnar_memory_governor_ref_get(sess->memory_governor);
    uint64_t saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    wl_columnar_memory_mode_t saved_mode = budget->mode;
    observer_boundary_mode = mode;
    observer_boundary_calls = 0;
    wl_columnar_eval_delta_test_observer_boundary = observer_inject_boundary;
    int rc = wl_session_step(session);
    budget->mode = saved_mode;
    atomic_store_explicit(&budget->usable_bytes, saved_limit,
        memory_order_relaxed);
    COMPLETE_CHECK(rc == (mode == 0 ? EBUSY : mode == 1 ? ENOMEM : ENOSPC)
        && observer_boundary_calls == 1 && sess->delta_observer
        && wl_columnar_eval_delta_observer_evaluated(sess)
        && !wl_columnar_eval_delta_observer_active(sess) && deltas.count == 0,
        "completion failure lost evaluated phase");
    uint64_t bytes = sess->delta_observer_reserved_bytes;
    if (mode == 0)
        COMPLETE_CHECK(wl_session_step(session) == EBUSY
            && sess->delta_observer_reserved_bytes == bytes &&
            deltas.count == 0,
            "repeated compaction refusal lost phase");
    if (cancel)
        wl_session_set_delta_cb(session, NULL, NULL);
    if (observer_compaction_reader.owner)
        COMPLETE_CHECK(col_rel_source_reader_release(
                &observer_compaction_reader) == 0,
            "compaction reader release");
    serial_scope_hook_calls = 0;
    wl_columnar_eval_serial_test_after_plan = count_serial_scope_hook;
    retry_rc = wl_session_step(session);
    COMPLETE_CHECK(retry_rc == 0 && serial_scope_hook_calls == 0
        && !sess->delta_observer && sess->delta_observer_reserved_bytes == 0
        && session_find_rel(sess, "A")->nrows == 2
        && deltas.count == (cancel ? 0 : 1)
        && (cancel || has_delta(&deltas, "A", &two, 1, +1)),
        "completion retry reevaluated or changed delivery");
cleanup:
    wl_columnar_eval_delta_test_observer_boundary = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (observer_compaction_reader.owner)
        (void)col_rel_source_reader_release(&observer_compaction_reader);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef COMPLETE_CHECK
}

#ifdef WL_TEST_ALLOC_WRAP
static void
test_observer_capture_failure(unsigned mode)
{
    TEST("observer: baseline allocation failure leaves evaluation unstarted");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relations[] = {
        { .name = "A", .ops = &op, .op_count = 1 },
        { .name = "B", .ops = &op, .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define BASE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    BASE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "create");
    sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    BASE_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0
        && wl_session_insert(session, "input", &two, 1, 1) == 0, "baseline");
    deltas.count = 0;
    col_rel_t *a = session_find_rel(sess, "A"),
        *b = session_find_rel(sess, "B");
    int64_t **a_columns = a->columns, **b_columns = b->columns;
    uint64_t a_generation = a->view_generation,
        b_generation = b->view_generation;
    uint64_t before = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    for (unsigned retry = 0; retry < 2; retry++) {
        if (mode == 0)
            fail_next_alloc = true;
        else {
            fail_malloc_size = sizeof(int64_t);
            fail_malloc_matches_to_skip = mode - 1;
        }
        int rc = wl_session_step(session);
        BASE_CHECK(rc == ENOMEM && !fail_next_alloc && fail_malloc_size == 0
            && !sess->delta_observer && !sess->delta_rollback
            && a->columns == a_columns && b->columns == b_columns
            && a->view_generation == a_generation &&
            b->view_generation == b_generation
            && a->nrows == 1 && b->nrows == 1 && deltas.count == 0
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                sess->memory_governor)) == before,
            "capture failure changed baseline or admission");
    }
    BASE_CHECK(wl_session_step(session) == 0 && deltas.count == 2
        && has_delta(&deltas, "A", &two, 1, +1)
        && has_delta(&deltas, "B", &two, 1, +1), "capture retry oracle");
cleanup:
    fail_next_alloc = false;
    fail_malloc_size = 0;
    fail_malloc_matches_to_skip = 0;
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef BASE_CHECK
}
#endif

typedef struct {
    wl_session_t *session;
    delta_collector_t first, remaining;
    unsigned mode;
    bool guards_ok;
} observer_callback_context_t;

static void
observer_mutating_callback(const char *name, const int64_t *row,
    uint32_t ncols, int32_t diff, void *opaque)
{
    observer_callback_context_t *context = opaque;
    collect_delta(name, row, ncols, diff, &context->first);
    wl_col_session_t *sess = COL_SESSION(context->session);
    uint32_t epoch = sess->outer_epoch, nrels = sess->nrels;
    int64_t value = 42;
    tuple_collector_t tuples = { 0 };
    wirelog_compound_arg_t arg = { WIRELOG_TYPE_INT64, 1 };
    uint64_t handle = 123;
    context->guards_ok = wl_session_step(context->session) == EBUSY
        && wl_session_snapshot(context->session, collect_tuple,
            &tuples) == EBUSY
        && wl_session_insert(context->session, "input", &value, 1, 1) == EBUSY
        && wl_session_remove(context->session, "input", &value, 1, 1) == EBUSY
        && wl_session_make_compound(context->session, "callback", 1, &arg,
            &handle) == EBUSY && handle == WIRELOG_COMPOUND_HANDLE_NULL
        && sess->outer_epoch == epoch && sess->nrels == nrels;
    if (context->mode != 0)
        wl_session_set_delta_cb(context->session, NULL, NULL);
    if (context->mode != 1)
        wl_session_set_delta_cb(context->session, collect_delta,
            &context->remaining);
}

static void
test_observer_callback_binding(unsigned mode, bool direct)
{
    TEST(
        "observer: callback replacement/cancellation protects active batch storage");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relation = { .name = "A", .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    observer_callback_context_t context = { .mode = mode };
    const char *failure = NULL;
    int64_t values[] = { 1, 2, 3 }, later = 4;
#define CALLBACK_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    CALLBACK_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "create");
    context.session = session;
    wl_session_set_delta_cb(session, observer_mutating_callback, &context);
    CALLBACK_CHECK(wl_session_insert(session, "input", values, 3, 1) == 0,
        "insert");
    int rc = direct ? col_stratum_step_with_delta(&stratum,
            COL_SESSION(session), 0)
        : wl_session_step(session);
    CALLBACK_CHECK(rc == 0 && context.guards_ok && context.first.count == 1
        && context.remaining.count == (mode == 0 ? 2 : 0)
        && !COL_SESSION(session)->delta_publish_active
        && !COL_SESSION(session)->delta_observer,
        "binding or reentry contract");
    if (!direct) {
        context.remaining.count = 0;
        wl_session_set_delta_cb(session, collect_delta, &context.remaining);
        CALLBACK_CHECK(wl_session_insert(session, "input", &later, 1, 1) == 0
            && wl_session_step(session) == 0 && context.remaining.count == 1
            && has_delta(&context.remaining, "A", &later, 1, +1),
            "next transaction binding");
    }
cleanup:
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef CALLBACK_CHECK
}

static void
test_observer_logical_identity(unsigned mode)
{
    TEST(
        "observer: logical names survive absence, replacement and arity changes");
    wl_plan_relation_t outputs[] = { { .name = "A" }, { .name = "A" },
                                     { .name = "B" } };
    wl_plan_stratum_t strata[] = {
        { .relations = outputs, .relation_count = 1 },
        { .relations = outputs + 1, .relation_count = 2 }
    };
    wl_plan_t plan = { .strata = strata, .stratum_count = 2 };
    wl_session_t *session = NULL;
    col_rel_t *owned = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t old = 7, replacement[] = { 9, 11 };
#define IDENTITY_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    IDENTITY_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    col_rel_t *a = session_find_rel(sess, "A");
    if (a)
        IDENTITY_CHECK(session_remove_rel(sess, "A") == 0,
            "remove placeholder");
    owned = col_rel_new_auto("A", 1);
    IDENTITY_CHECK(owned && col_rel_append_row(owned, &old) == 0
        && session_add_rel(sess, owned) == 0, "old output");
    owned = NULL;
    IDENTITY_CHECK(wl_columnar_eval_delta_observer_begin(sess, 3) == 0,
        "baseline capture");
    IDENTITY_CHECK(session_remove_rel(sess, "A") == 0, "replace descriptor");
    if (mode != 0) {
        owned = col_rel_new_auto("A", mode == 2 ? 2 : 1);
        IDENTITY_CHECK(owned && col_rel_append_row(owned, replacement) == 0
            && session_add_rel(sess, owned) == 0, "new output");
        owned = NULL;
    }
    /* B was absent or empty at capture and becomes populated afterwards. */
    if (session_find_rel(sess, "B"))
        IDENTITY_CHECK(session_remove_rel(sess, "B") == 0, "remove empty B");
    owned = col_rel_new_auto("B", 1);
    IDENTITY_CHECK(owned && col_rel_append_row(owned, &old) == 0
        && session_add_rel(sess, owned) == 0, "new B");
    owned = NULL;
    IDENTITY_CHECK(wl_columnar_eval_delta_observer_prepare(sess) == 0,
        "prepare difference");
    wl_columnar_eval_delta_observer_publish(sess);
    IDENTITY_CHECK(deltas.count == (mode ? 3 : 2)
        && has_delta(&deltas, "A", &old, 1, -1)
        && has_delta(&deltas, "B", &old, 1, +1)
        && (!mode || has_delta(&deltas, "A", replacement,
        mode == 2 ? 2 : 1, +1)), "logical signed set oracle");
    IDENTITY_CHECK(wl_columnar_eval_delta_observer_finish(sess) == 0,
        "finish");
cleanup:
    if (owned)
        col_rel_destroy(owned);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef IDENTITY_CHECK
}

typedef struct {
    wl_compound_arena_t *arena;
    uint64_t handle;
    delta_collector_t deltas;
    bool live;
} observer_compound_context_t;

static void
observer_compound_callback(const char *name, const int64_t *row,
    uint32_t ncols, int32_t diff, void *opaque)
{
    observer_compound_context_t *context = opaque;
    if (diff < 0 && ncols == 1 && (uint64_t)row[0] == context->handle)
        context->live = wl_compound_arena_lookup(context->arena,
                context->handle, NULL) != NULL;
    collect_delta(name, row, ncols, diff, &context->deltas);
}

static void
test_observer_compound_removal(void)
{
    TEST("observer: removed compound handle survives failed step and delivery");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_CONCAT }
    };
    wl_plan_relation_t outputs[] = {
        { .name = "A", .ops = ops, .op_count = 3 },
        { .name = "B", .ops = ops, .op_count = 3 }
    };
    wl_plan_stratum_t stratum = { .relations = outputs, .relation_count = 2 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    observer_compound_context_t context = { 0 };
    const char *failure = NULL;
#define HANDLE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    HANDLE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    wl_col_session_t *sess = COL_SESSION(session);
    context.arena = sess->compound_arena;
    context.handle = wl_compound_arena_alloc(context.arena, 16);
    HANDLE_CHECK(context.handle != 0, "compound allocate");
    wl_compound_arena_freeze(context.arena);
    int64_t initial[] = { (int64_t)context.handle, 42 };
    wl_session_set_delta_cb(session, observer_compound_callback, &context);
    HANDLE_CHECK(wl_session_insert(session, "input", initial, 2, 1) == 0
        && wl_session_step(session) == 0, "initial step");
    wl_compound_arena_unfreeze(context.arena);
    context.deltas.count = 0;
    HANDLE_CHECK(wl_session_remove(session, "input", initial, 1, 1) == 0,
        "remove handle row");
    observer_seen_plans = 0;
    wl_columnar_eval_serial_test_after_plan = observer_hold_second_result;
    HANDLE_CHECK(wl_session_step(session) == EBUSY && sess->delta_observer
        && context.deltas.count == 0, "failed step");
    HANDLE_CHECK(wl_compound_arena_retain(context.arena, context.handle, -1)
        == 0, "drop multiplicity");
    uint32_t epoch = context.arena->current_epoch;
    (void)wl_compound_arena_gc_epoch_boundary(context.arena);
    HANDLE_CHECK(context.arena->current_epoch == epoch
        && wl_compound_arena_lookup(context.arena, context.handle, NULL)
        && wl_session_step(session) == EBUSY, "hold through retry");
    HANDLE_CHECK(col_rel_source_reader_release(&observer_result_reader) == 0,
        "release reader");
    HANDLE_CHECK(wl_session_step(session) == 0 && context.live
        && context.deltas.count == 2
        && has_delta(&context.deltas, "A", initial, 1, -1)
        && has_delta(&context.deltas, "B", initial, 1, -1),
        "removed handle live through delivery");
    (void)wl_compound_arena_gc_epoch_boundary(context.arena);
    HANDLE_CHECK(context.arena->current_epoch > epoch, "GC resumes");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    if (observer_result_reader.owner)
        (void)col_rel_source_reader_release(&observer_result_reader);
    if (context.arena)
        wl_compound_arena_unfreeze(context.arena);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef HANDLE_CHECK
}

static void
test_pending_cleanup_synchronous_destroy(void)
{
    TEST("session: synchronous destroy retries released cleanup");
    wl_plan_t plan = { 0 };
    wl_session_t *session = NULL;
    if (wl_session_create(wl_backend_columnar(), &plan, 1, &session) != 0) {
        FAIL("create");
        return;
    }
    wl_col_session_t *sess = COL_SESSION(session);
    wl_columnar_memory_governor_ref_t *governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    col_rel_t *held = col_rel_new_auto("destroy-held", 1);
    wl_columnar_source_access_reader_t reader = { 0 };
    if (!held || col_rel_source_reader_acquire(held, &reader) != 0
        || wl_columnar_eval_stack_cleanup_begin(sess, &frame) != 0) {
        if (reader.owner)
            (void)col_rel_source_reader_release(&reader);
        col_rel_destroy(held);
        wl_session_destroy(session);
        wl_columnar_memory_governor_ref_release(governor);
        FAIL("frame fixture");
        return;
    }
    eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(frame);
    result->rel = held;
    result->owned = true;
    int finish_rc = wl_columnar_eval_stack_cleanup_finish(&frame);
    int release_rc = col_rel_source_reader_release(&reader);
    wl_session_destroy(session);
    uint64_t remaining = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    wl_columnar_memory_governor_ref_release(governor);
    if (finish_rc != EBUSY || release_rc != 0 || remaining != 0) {
        FAIL("synchronous destroy abandoned cleanup ownership");
        return;
    }
    PASS();
}

#ifdef WL_TEST_ALLOC_WRAP
static void
test_delta_snapshot_capture_failure(unsigned skip)
{
    TEST(skip ==
        0 ? "delta step: first snapshot allocation preserves prior state"
        : "delta step: later snapshot allocation preserves all prior state");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relations[] = {
        { .name = "a", .ops = &op, .op_count = 1 },
        { .name = "empty" },
        { .name = "b", .ops = &op, .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 3 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    col_rel_t *unowned = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define CAPTURE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    CAPTURE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "create");
    sess = COL_SESSION(session);
    unowned = col_rel_new_auto("empty", 1);
    CAPTURE_CHECK(unowned && session_add_rel(sess, unowned) == 0,
        "empty sibling");
    unowned = NULL;
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    CAPTURE_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0 && deltas.count == 2
        && has_delta(&deltas, "a", &one, 1, +1)
        && has_delta(&deltas, "b", &one, 1, +1), "baseline oracle");
    deltas.count = 0;
    CAPTURE_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "next input");
    struct {
        col_rel_t *rel;
        int64_t **columns;
        uint32_t nrows, ncols, capacity, sorted_nrows;
        uint64_t identity, view, storage;
    } prior[3];
    for (uint32_t i = 0; i < 3; i++) {
        col_rel_t *r = session_find_rel(sess, relations[i].name);
        CAPTURE_CHECK(r, "prior relation missing");
        prior[i].rel = r;
        prior[i].columns = r->columns;
        prior[i].nrows = r->nrows;
        prior[i].ncols = r->ncols;
        prior[i].capacity = r->capacity;
        prior[i].sorted_nrows = r->sorted_nrows;
        prior[i].identity = r->relation_identity;
        prior[i].view = r->view_generation;
        prior[i].storage = r->storage_generation;
    }
    uint32_t epoch = sess->outer_epoch;
    const char *inserted = sess->last_inserted_relation;
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    for (unsigned attempt = 0; attempt < 2; attempt++) {
        /* Both populated IDBs have one int64 cell. The empty sibling has no
         * flat allocation. Skipping one match proves capture of a succeeded
         * before allocation of b was rejected. */
        fail_malloc_size = sizeof(int64_t);
        fail_malloc_matches_to_skip = skip;
        fail_malloc_match_count = 0;
        int rc = wl_session_step(session);
        bool fault_fired = fail_malloc_size == 0
            && fail_malloc_matches_to_skip == 0
            && fail_malloc_match_count == skip + 1;
        fail_malloc_size = 0;
        fail_malloc_matches_to_skip = 0;
        CAPTURE_CHECK(fault_fired, "intended snapshot allocation did not fail");
        CAPTURE_CHECK(rc == ENOMEM, "snapshot allocation failure ignored");
        for (uint32_t i = 0; i < 3; i++) {
            col_rel_t *r = session_find_rel(sess, relations[i].name);
            CAPTURE_CHECK(r == prior[i].rel && r->columns == prior[i].columns
                && r->nrows == prior[i].nrows && r->ncols == prior[i].ncols
                && r->capacity == prior[i].capacity
                && r->sorted_nrows == prior[i].sorted_nrows
                && r->relation_identity == prior[i].identity
                && r->view_generation == prior[i].view
                && r->storage_generation == prior[i].storage
                && (i == 1 || r->columns[0][0] == one),
                "failed capture changed prior relation");
        }
        CAPTURE_CHECK(deltas.count == 0 && !sess->delta_event_transaction
            && sess->delta_event_count == 0 && sess->pending_input_change
            && sess->last_inserted_relation == inserted &&
            sess->outer_epoch == epoch
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                sess->memory_governor)) == reserved,
            "failed capture published or consumed pending state");
    }
    CAPTURE_CHECK(wl_session_step(session) == 0 && deltas.count == 2
        && has_delta(&deltas, "a", &two, 1, +1)
        && has_delta(&deltas, "b", &two, 1, +1), "retry delta oracle");
    for (uint32_t i = 0; i < 3; i++) {
        col_rel_t *r = session_find_rel(sess, relations[i].name);
        CAPTURE_CHECK(r && (i == 1 ? r->nrows == 0
            : r->nrows == 2 && r->columns[0][0] == one
            && r->columns[0][1] == two), "retry relation oracle");
    }
    deltas.count = 0;
    CAPTURE_CHECK(wl_session_step(session) == 0 && deltas.count == 0,
        "unchanged step repeated callbacks");
cleanup:
    fail_malloc_size = 0;
    fail_malloc_matches_to_skip = 0;
    fail_malloc_match_count = 0;
    col_rel_destroy(unowned);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef CAPTURE_CHECK
}
#endif

#ifdef WL_SESSION_TEST_HOOKS
static wl_columnar_source_access_reader_t rollback_frame_reader;
static wl_columnar_source_access_reader_t rollback_idb_reader;
static int rollback_hook_rc;
static bool rollback_hook_replace;
static bool rollback_hook_shared;

static void
inject_rollback_refusal(wl_col_session_t *sess)
{
    wl_columnar_eval_delta_test_after_eval = NULL;
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    col_rel_t *held = col_rel_new_auto("rollback-held", 1);
    col_rel_t *target = session_find_rel(sess, "a");
    rollback_hook_rc = EINVAL;
    sess->rotation_ops->gc_epoch_boundary(sess);
    if (!held || !target)
        goto fail;
    if (rollback_hook_replace) {
        int64_t replacement_row = 99;
        col_rel_t *replacement = col_rel_new_auto("a", 1);
        if (!replacement || col_rel_append_row(replacement,
            &replacement_row) != 0
            || session_add_rel(sess, replacement) != 0) {
            col_rel_destroy(replacement);
            goto fail;
        }
        target = replacement;
    }
    if (rollback_hook_shared
        && wl_columnar_session_install_shared_view(sess, target,
        session_find_rel(sess, "input")) != 0)
        goto fail;
    rollback_hook_rc = wl_columnar_eval_stack_cleanup_begin(sess, &frame);
    if (rollback_hook_rc != 0)
        goto fail;
    eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(frame);
    result->rel = held;
    result->owned = true;
    held = NULL;
    if (col_rel_source_reader_acquire(result->rel, &rollback_frame_reader) != 0
        || col_rel_source_reader_acquire(target, &rollback_idb_reader) != 0)
        goto fail;
    rollback_hook_rc = wl_columnar_eval_stack_cleanup_finish(&frame);
    return;
fail:
    if (frame)
        (void)wl_columnar_eval_stack_cleanup_finish(&frame);
    col_rel_destroy(held);
}

static bool heads_final_at_hook;
static bool heads_final_hook_fired;

static void
capture_heads_final(wl_col_session_t *sess)
{
    heads_final_hook_fired = true;
    heads_final_at_hook = sess->eval_stratum_heads_final;
}

/* col_eval_stratum must report whether it reached its completion point, so a
 * caller can tell an emptied head from one the stratum never got to.  The
 * two are otherwise indistinguishable: both sit at the post-detach generation
 * pair, because the paths that produce nothing never touch the head. */
static void
test_eval_stratum_heads_final(bool fail_eval, bool recursive)
{
    TEST(recursive
        ? (fail_eval
            ? "heads_final: a recursive stratum that fails leaves it clear"
            : "heads_final: a recursive stratum that completes sets it")
        : (fail_eval
            ? "heads_final: a stratum that fails leaves the flag clear"
            : "heads_final: a stratum that completes sets the flag"));
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "missing" }
    };
    /* delta_name is required by the recursive branch and unused by the
     * non-recursive one. */
    wl_plan_relation_t relation = { .name = "a", .delta_name = "$d$a",
                                    .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
    /* The recursive branch reaches its completion point at a different site,
     * after aggregate canonicalization.  U3 propagates from there, so that
     * site needs its own coverage rather than inheriting the non-recursive
     * one. */
    stratum.is_recursive = recursive;
#define HEADS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    heads_final_at_hook = false;
    heads_final_hook_fired = false;
    HEADS_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    /* Without a delta callback the step takes the fast path straight to
     * col_eval_stratum and never enters col_stratum_step_with_delta, which is
     * where the flag is consumed. */
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    HEADS_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline");
    HEADS_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "pending insertion");

    /* op_count 2 references a relation the plan never registers, so the
     * evaluator returns before its completion point -- from the rule loop on
     * the non-recursive branch, from the fixpoint loop on the recursive one.
     * Mutating a plan the session is already holding works only because the
     * session borrows it rather than copying it. */
    if (fail_eval)
        relation.op_count = 2;
    wl_columnar_eval_delta_test_after_eval = capture_heads_final;
    int step_rc = wl_session_step(session);
    wl_columnar_eval_delta_test_after_eval = NULL;

    HEADS_CHECK(heads_final_hook_fired, "hook did not fire");
    if (fail_eval) {
        HEADS_CHECK(step_rc != 0, "expected the stratum to fail");
        /* The flag must be clear here.  Setting it at the top of the
         * non-recursive branch instead of after its rule loop would report
         * true on this path, and the caller would skip a restore the heads
         * still need. */
        HEADS_CHECK(!heads_final_at_hook, "flag set on a failed stratum");
    } else {
        HEADS_CHECK(step_rc == 0, "expected the stratum to complete");
        HEADS_CHECK(heads_final_at_hook, "flag clear on a completed stratum");
    }
    /* Read after the step returns, which the field contract calls out as
     * unsupported; asserted here only to show the flag does not leak a true
     * past a failure.  Not a pattern to copy. */
    HEADS_CHECK(!sess->eval_stratum_heads_final
        || step_rc == 0, "flag outlives a failed evaluation");
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    relation.op_count = 1;
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef HEADS_CHECK
}

/* The recursive completion point sits below aggregate canonicalization, which
 * is the last step there that can fail.  A write placed above it would report
 * heads final after a failed canonicalization, and the caller would skip a
 * restore the heads still need.  group_by_count 2 makes that step return
 * EINVAL after the rule loop has already succeeded. */
static void
test_heads_final_recursive_agg_failure(void)
{
    TEST("heads_final: a failed aggregate canonicalization leaves it clear");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    wl_plan_relation_t relation = { .name = "a", .delta_name = "$d$a",
                                    .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define AGGF_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    heads_final_at_hook = false;
    heads_final_hook_fired = false;
    AGGF_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    AGGF_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline");
    AGGF_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "pending insertion");
    /* Two rows matter: canonicalization returns 0 early below two, so the
     * second insert above is what lets the group_by_count check be reached
     * at all. */
    relation.recursive_agg.has_spec = true;
    relation.recursive_agg.group_by_count = 2;
    wl_columnar_eval_delta_test_after_eval = capture_heads_final;
    int step_rc = wl_session_step(session);
    wl_columnar_eval_delta_test_after_eval = NULL;
    AGGF_CHECK(heads_final_hook_fired, "hook did not fire");
    AGGF_CHECK(step_rc != 0, "canonicalization did not fail");
    AGGF_CHECK(!heads_final_at_hook,
        "flag set after a failed canonicalization");
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    relation.recursive_agg.has_spec = false;
    relation.recursive_agg.group_by_count = 0;
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef AGGF_CHECK
}

static wl_columnar_source_access_reader_t heads_skip_reader;
static int heads_skip_hook_rc;

/* Capture the flag, then leave a refusing cleanup frame behind so
 * col_stratum_step_with_delta converts a SUCCESSFUL evaluation into EBUSY at
 * its cleanup_pending check.  That is the shape where the heads are final and
 * the pre-step snapshot must not be restored over them. */
static void
inject_heads_final_refusal(wl_col_session_t *sess)
{
    wl_columnar_eval_delta_test_after_eval = NULL;
    heads_final_hook_fired = true;
    heads_final_at_hook = sess->eval_stratum_heads_final;
    heads_skip_hook_rc = EINVAL;
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    col_rel_t *held = col_rel_new_auto("heads-held", 1);
    if (!held)
        return;
    if (wl_columnar_eval_stack_cleanup_begin(sess, &frame) != 0) {
        col_rel_destroy(held);
        return;
    }
    eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(frame);
    result->rel = held;
    result->owned = true;
    if (col_rel_source_reader_acquire(held, &heads_skip_reader) != 0) {
        (void)wl_columnar_eval_stack_cleanup_finish(&frame);
        return;
    }
    heads_skip_hook_rc = wl_columnar_eval_stack_cleanup_finish(&frame);
}

/* A retraction empties the head to zero rows.  restore_flat declines a
 * populated head, so that empty head is the one and only case where a
 * rollback can put back rows the step correctly removed. */
static void
test_heads_final_skips_restore(void)
{
    TEST("heads_final: a completed retraction is not un-retracted by rollback");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    wl_plan_relation_t relation = { .name = "a", .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1;
#define SKIP_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&heads_skip_reader, 0, sizeof(heads_skip_reader));
    heads_final_at_hook = false;
    heads_final_hook_fired = false;
    heads_skip_hook_rc = EINVAL;
    SKIP_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    SKIP_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline");
    col_rel_t *target = session_find_rel(sess, "a");
    SKIP_CHECK(target && target->nrows == 1, "baseline head");

    /* Retract the only input row, so the stratum empties "a" to zero. */
    SKIP_CHECK(wl_session_remove(session, "input", &one, 1, 1) == 0,
        "retraction");
    deltas.count = 0;
    wl_columnar_eval_delta_test_after_eval = inject_heads_final_refusal;
    int step_rc = wl_session_step(session);
    SKIP_CHECK(heads_final_hook_fired, "hook did not fire");
    SKIP_CHECK(heads_skip_hook_rc == EBUSY, "frame did not refuse");
    SKIP_CHECK(step_rc == EBUSY, "step did not surface the refusal");
    /* The evaluation itself completed, so the flag is set even though the
     * step returns non-zero. */
    SKIP_CHECK(heads_final_at_hook, "flag clear after a completed stratum");
    /* The record's retained flag is file-local to eval_delta.c; the
    * observable consequence below is the assertion that matters. */
    SKIP_CHECK(sess->delta_rollback, "no rollback record to retain");

    /* Release the reader and let the retained cleanup drain.  The rollback
     * must discard without putting the retracted row back. */
    SKIP_CHECK(col_rel_source_reader_release(&heads_skip_reader) == 0,
        "reader release");
    SKIP_CHECK(wl_columnar_session_cleanup_ready(sess) == 0, "cleanup ready");
    target = session_find_rel(sess, "a");
    SKIP_CHECK(!sess->delta_rollback, "rollback record not discarded");
    SKIP_CHECK(sess->delta_rollback_reserved_bytes == 0, "reservation leaked");
    SKIP_CHECK(!target || target->nrows == 0,
        "rollback resurrected the retracted row");
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    if (heads_skip_reader.owner)
        (void)col_rel_source_reader_release(&heads_skip_reader);
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef SKIP_CHECK
}

/* ------------------------------------------------------------------
 * #1661 U3: a refused terminal delta removal propagates out of
 * col_eval_stratum.
 *
 * The seam is the frontier vtable.  record_rule_convergence fires in the
 * unconditional loop below the fixpoint loop and above both the completion
 * point and the terminal removal, so a delta registered from there is the
 * only one the epilogue sees -- the loop's own per-sub-pass removals have
 * already cleared the real ones.  The same shim counts arena rotations, so
 * the teardown assertion pins where the teardown runs rather than depending
 * on where this fixture happens to converge.
 * ------------------------------------------------------------------ */
static col_frontier_ops_t u3_ops;
static bool u3_inject;
static bool u3_inject_second;
static bool u3_injected;
static bool u3_second_present;
static const col_frontier_ops_t *u3_saved_frontier_ops;
static const col_rotation_ops_t *u3_saved_rotation_ops;
static wl_columnar_source_access_reader_t u3_held;
/* The per-sub-pass epilogue resets the pool and rotates the arena before the
 * convergence break, so by the terminal epilogue both are already clean and no
 * state assertion can tell whether the terminal teardown ran -- comparing
 * delta_pool->slot_used across refused calls is 0 == 0.  Count the rotations
 * instead and latch the count at the convergence record, which is a
 * production call site below the stride loop, so exactly one rotation -- the
 * teardown -- follows.  That pins the teardown's position rather than its
 * effect, and measures production rather than the instrumentation. */
static col_rotation_ops_t u3_rot_ops;
static unsigned u3_rotations;
static unsigned u3_rotations_at_convergence;

static void
u3_record_rule_convergence(void *arg, uint32_t rule_id, uint32_t outer_epoch,
    uint32_t iteration)
{
    wl_col_session_t *sess = (wl_col_session_t *)arg;

    if (u3_inject && !u3_injected) {
        u3_injected = true;
        /* Empty: eval_serial.c dereferences delta->timestamps[row]
         * unconditionally when delta->nrows > 0, and a hand-built relation
         * has no timestamp array. */
        col_rel_t *da = col_rel_new_auto("$d$a", 1);
        if (da && session_add_rel(sess, da) == 0)
            (void)col_rel_source_reader_acquire(da, &u3_held);
        if (u3_inject_second) {
            col_rel_t *db = col_rel_new_auto("$d$b", 1);
            if (db && session_add_rel(sess, db) == 0)
                u3_second_present =
                    session_find_rel(sess, "$d$b") != NULL;
        }
    }
    /* Latch here rather than in a hook of our own: this fires after the
     * stride loop and after every per-sub-pass rotation, so exactly one
     * rotation -- the terminal teardown -- follows.  Anchoring on a
     * production call site makes the assertion measure the teardown instead
     * of measuring the instrumentation.  Delegate so the real frontier is
     * still recorded. */
    u3_rotations_at_convergence = u3_rotations;
    u3_saved_frontier_ops->record_rule_convergence(arg, rule_id, outer_epoch,
        iteration);
}

static void
u3_rotate_eval_arena(struct wl_col_session_t *sess)
{
    u3_rotations++;
    u3_saved_rotation_ops->rotate_eval_arena(sess);
}

static void
u3_install_shim(wl_col_session_t *sess)
{
    u3_saved_frontier_ops = sess->frontier_ops;
    u3_ops = *sess->frontier_ops;
    u3_ops.record_rule_convergence = u3_record_rule_convergence;
    sess->frontier_ops = &u3_ops;
    /* Copy from the session's own vtable and restore that exact pointer:
     * WIRELOG_ROTATION=pinned selects a different one, and the suite sets
     * that variable elsewhere. */
    u3_saved_rotation_ops = sess->rotation_ops;
    u3_rot_ops = *sess->rotation_ops;
    u3_rot_ops.rotate_eval_arena = u3_rotate_eval_arena;
    sess->rotation_ops = &u3_rot_ops;
}

static void
test_terminal_removal_propagates(void)
{
    TEST(
        "terminal removal: a refused delta propagates and the retry converges");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    wl_plan_relation_t relation = { .name = "a", .delta_name = "$d$a",
                                    .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define TRP_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&u3_held, 0, sizeof(u3_held));
    u3_inject = true; u3_inject_second = false; u3_injected = false;
    u3_rotations = 0; u3_rotations_at_convergence = 0;
    /* One worker: frontier_ops is copied bitwise into worker sessions, so a
     * wider pool would leak the shim and race the inject-once guard. */
    TRP_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    u3_install_shim(sess);
    TRP_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0,
        "seed input");

    TRP_CHECK(col_eval_stratum(&stratum, sess, 0) == EBUSY,
        "refusal did not propagate");
    TRP_CHECK(u3_injected, "shim never fired");
    TRP_CHECK(session_find_rel(sess, "$d$a") != NULL,
        "refusal lost the registry owner");
    /* Read after return is outside the field contract; asserted only to show
     * the refusal does not clear it. */
    TRP_CHECK(sess->eval_stratum_heads_final,
        "refusal cleared the completion flag");

    /* The teardown must stay reachable on the refusal path: exactly one arena
     * rotation after the convergence record.  Returning above it would leave
     * pool and arena usage growing on every retry. */
    TRP_CHECK(u3_rotations == u3_rotations_at_convergence + 1,
        "refusal path skipped the allocator teardown");
    for (int attempt = 0; attempt < 2; attempt++) {
        unsigned before = u3_rotations;
        TRP_CHECK(col_eval_stratum(&stratum, sess, 0) == EBUSY,
            "repeat refusal changed its verdict");
        TRP_CHECK(u3_rotations > before
            && u3_rotations == u3_rotations_at_convergence + 1,
            "repeat refusal skipped the allocator teardown");
    }

    /* Retry with no insert first, as a retry-idempotence guard.  It is not
     * evidence about the frontier: epoch_init_stratum rewrites a recorded
     * iteration of 0 back to UINT32_MAX at the top of every recursive call
     * and this fixture converges at 0, so the stratum skip predicate never
     * fires here whatever the epoch.  It leaves rule_frontiers alone, so the
     * rule predicate does fire from effective iteration 1 -- which is why
     * this retry exercises a partially skipped stride and still reaches the
     * sweep.  Why no reset is needed is structural and lives at the
     * sweep. */
    TRP_CHECK(col_rel_source_reader_release(&u3_held) == 0, "release");
    u3_inject = false;
    TRP_CHECK(col_eval_stratum(&stratum, sess, 0) == 0,
        "same-epoch retry did not clear");
    TRP_CHECK(session_find_rel(sess, "$d$a") == NULL,
        "same-epoch retry left the delta registered");
    TRP_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "second input");
    TRP_CHECK(col_eval_stratum(&stratum, sess, 0) == 0, "retry did not clear");
    TRP_CHECK(session_find_rel(sess, "$d$a") == NULL,
        "retry left the delta registered");
    col_rel_t *head = session_find_rel(sess, "a");
    TRP_CHECK(head && head->nrows == 2, "retry did not derive both rows");
cleanup:
    u3_inject = false;
    if (u3_held.owner)
        (void)col_rel_source_reader_release(&u3_held);
    if (sess) {
        if (u3_saved_frontier_ops)
            sess->frontier_ops = u3_saved_frontier_ops;
        if (u3_saved_rotation_ops)
            sess->rotation_ops = u3_saved_rotation_ops;
    }
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef TRP_CHECK
}

static void
test_terminal_removal_enoent_is_not_a_failure(void)
{
    TEST("terminal removal: ENOENT does not fail the stratum");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    wl_plan_relation_t relation = { .name = "a", .delta_name = "$d$a",
                                    .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    const char *failure = NULL;
    int64_t one = 1;
#define TRE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    u3_inject = false; u3_inject_second = false; u3_injected = false;
    TRE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    u3_install_shim(sess);
    TRE_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0, "seed");
    TRE_CHECK(col_eval_stratum(&stratum, sess, 0) == 0,
        "ENOENT was treated as a failure");
cleanup:
    if (sess) {
        if (u3_saved_frontier_ops)
            sess->frontier_ops = u3_saved_frontier_ops;
        if (u3_saved_rotation_ops)
            sess->rotation_ops = u3_saved_rotation_ops;
    }
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef TRE_CHECK
}

static void
test_terminal_removal_sweeps_past_refusal(void)
{
    TEST("terminal removal: a refusal does not abandon the rest of the sweep");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" }
    };
    /* "a" must be relations[0]: if the refused relation came second the sweep
     * would remove $d$b before ever reaching the refusal. */
    wl_plan_relation_t relations[] = {
        { .name = "a", .delta_name = "$d$a", .ops = ops, .op_count = 1 },
        { .name = "b", .delta_name = "$d$b", .ops = ops, .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2,
                                  .is_recursive = true };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    const char *failure = NULL;
    int64_t one = 1;
#define TRS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&u3_held, 0, sizeof(u3_held));
    u3_inject = true; u3_inject_second = true; u3_injected = false;
    u3_second_present = false;
    TRS_CHECK(strcmp(relations[0].name, "a") == 0,
        "fixture order changed; the refused relation must be first");
    TRS_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    u3_install_shim(sess);
    TRS_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0, "seed");
    TRS_CHECK(col_eval_stratum(&stratum, sess, 0) == EBUSY, "no refusal");
    /* Without this the next assertion is satisfied by a relation that was
     * never registered, which proves nothing about the sweep. */
    TRS_CHECK(u3_second_present, "the second delta was never registered");
    TRS_CHECK(session_find_rel(sess, "$d$a") != NULL, "refused owner lost");
    TRS_CHECK(session_find_rel(sess, "$d$b") == NULL,
        "sweep stopped at the first refusal");
cleanup:
    u3_inject = false; u3_inject_second = false;
    if (u3_held.owner)
        (void)col_rel_source_reader_release(&u3_held);
    if (sess) {
        if (u3_saved_frontier_ops)
            sess->frontier_ops = u3_saved_frontier_ops;
        if (u3_saved_rotation_ops)
            sess->rotation_ops = u3_saved_rotation_ops;
    }
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef TRS_CHECK
}

static void
test_persistent_delta_rollback(bool destroy_pending)
{
    TEST(destroy_pending ?
        "delta rollback: pending teardown needs no allocation"
        : "delta rollback: new frame and restore refusal retain prior state");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "missing" }
    };
    wl_plan_relation_t relation = { .name = "a", .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define ROLLBACK_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    memset(&rollback_frame_reader, 0, sizeof(rollback_frame_reader));
    memset(&rollback_idb_reader, 0, sizeof(rollback_idb_reader));
    ROLLBACK_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    if (!sess->compound_arena)
        sess->compound_arena = wl_compound_arena_create(7, 16, 4);
    ROLLBACK_CHECK(sess->compound_arena, "compound arena");
    uint64_t handle = wl_compound_arena_alloc(sess->compound_arena, 8);
    ROLLBACK_CHECK(handle != 0, "compound handle");
    one = (int64_t)handle;
    wl_compound_arena_freeze(sess->compound_arena);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    ROLLBACK_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0 && deltas.count == 1, "baseline");
    wl_compound_arena_unfreeze(sess->compound_arena);
    col_rel_t *target = session_find_rel(sess, "a");
    uint64_t identity = target->relation_identity;
    ROLLBACK_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "pending insertion");
    deltas.count = 0;
    relation.op_count = 2;
    wl_columnar_eval_delta_test_after_eval = inject_rollback_refusal;
    int step_rc = wl_session_step(session);
    ROLLBACK_CHECK(step_rc == EBUSY && rollback_hook_rc == EBUSY,
        "new evaluator cleanup refusal");
    ROLLBACK_CHECK(sess->delta_rollback &&
        sess->delta_rollback_reserved_bytes > 0
        && sess->cleanup_pending && target->columns == NULL
        && target->nrows == 0 && target->relation_identity == identity
        && deltas.count == 0 && sess->pending_input_change,
        "rollback ownership or callback state");
    uint64_t retained = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    ROLLBACK_CHECK(wl_session_step(session) == EBUSY
        && wl_session_step(session) == EBUSY
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            governor)) == retained,
        "repeated frame refusal");
    ROLLBACK_CHECK(col_rel_source_reader_release(&rollback_frame_reader) == 0,
        "release frame reader");
    ROLLBACK_CHECK(wl_session_step(session) == EBUSY && !sess->cleanup_pending
        && sess->delta_rollback && !target->columns,
        "restore must respect descriptor reader");
    uint32_t epoch = sess->compound_arena->current_epoch;
    ROLLBACK_CHECK(wl_compound_arena_retain(sess->compound_arena, handle,
        -1) == 0
        && wl_compound_arena_alloc(sess->compound_arena, 8192) != 0,
        "compound mutation while rollback retained");
    (void)wl_compound_arena_gc_epoch_boundary(sess->compound_arena);
    ROLLBACK_CHECK(sess->compound_arena->current_epoch == epoch
        && wl_compound_arena_lookup(sess->compound_arena, handle, NULL),
        "compound backup handle reclaimed");
    ROLLBACK_CHECK(col_rel_source_reader_release(&rollback_idb_reader) == 0,
        "release IDB reader");
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = true;
    if (!destroy_pending) {
        ROLLBACK_CHECK(wl_session_step(session) == ENOMEM && !fail_next_alloc
            && sess->delta_rollback && !target->columns && deltas.count == 0,
            "restoration allocation failure lost backup");
    }
#endif
    if (!destroy_pending) {
        relation.op_count = 1;
        ROLLBACK_CHECK(wl_session_step(session) == 0 && !sess->delta_rollback
            && sess->delta_rollback_reserved_bytes == 0 && target->nrows == 2
            && deltas.count == 1 && has_delta(&deltas, "a", &two, 1, +1),
            "exact retry after retained restore");
        deltas.count = 0;
        ROLLBACK_CHECK(wl_session_step(session) == 0 && deltas.count == 0,
            "duplicate callbacks after retry");
    }
    wl_session_destroy(session);
    session = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    ROLLBACK_CHECK(!destroy_pending || fail_next_alloc,
        "pending teardown attempted restoration allocation");
    fail_next_alloc = false;
#endif
    ROLLBACK_CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == 0,
        "reservation leak");
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (rollback_frame_reader.owner)
        (void)col_rel_source_reader_release(&rollback_frame_reader);
    if (rollback_idb_reader.owner)
        (void)col_rel_source_reader_release(&rollback_idb_reader);
    wl_session_destroy(session);
    if (governor)
        wl_columnar_memory_governor_ref_release(governor);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef ROLLBACK_CHECK
}
#endif

static void
test_delta_alias_rollback(bool hold_second)
{
    TEST(hold_second ? "delta rollback: alias prefix recovers on reader refusal"
        : "delta rollback: sibling aliases detach without owner write exclusion");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t relations[] = {
        { .name = "a", .ops = &op, .op_count = 1 },
        { .name = "b", .ops = &op, .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    col_rel_t *unowned = NULL;
    wl_columnar_source_access_reader_t reader = { 0 };
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define ALIAS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    ALIAS_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "create");
    sess = COL_SESSION(session);
    uint32_t no_request_epoch = sess->compound_arena->current_epoch;
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    ALIAS_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0 && deltas.count == 2, "baseline");
    ALIAS_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "pending insertion");
    wl_columnar_memory_governor_t *budget
        = wl_columnar_memory_governor_ref_get(sess->memory_governor);
    uint64_t saved_limit = atomic_load_explicit(&budget->usable_bytes,
            memory_order_relaxed);
    wl_columnar_memory_mode_t saved_mode = budget->mode;
    uint64_t before_reserved = wl_columnar_memory_reserved(budget);
    int64_t **before_a = session_find_rel(sess, "a")->columns;
    int64_t **before_b = session_find_rel(sess, "b")->columns;
    deltas.count = 0;
    wl_columnar_eval_stack_cleanup_frame_t *outer = NULL;
    int begin_rc = wl_columnar_eval_stack_cleanup_begin(sess, &outer);
    int nested_rc = begin_rc == 0 ? wl_session_step(session) : begin_rc;
    int finish_rc =
        outer ? wl_columnar_eval_stack_cleanup_finish(&outer) : EINVAL;
    ALIAS_CHECK(begin_rc == 0 && nested_rc == EBUSY && finish_rc == 0
        && !sess->delta_rollback && deltas.count == 0
        && session_find_rel(sess, "a")->columns == before_a
        && session_find_rel(sess, "b")->columns == before_b,
        "active-frame delta entry published or mutated");
    budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    atomic_store_explicit(&budget->usable_bytes, before_reserved,
        memory_order_relaxed);
    int denial_rc = wl_session_step(session);
    int repeat_denial_rc = wl_session_step(session);
    atomic_store_explicit(&budget->usable_bytes, saved_limit,
        memory_order_relaxed);
    budget->mode = saved_mode;
    ALIAS_CHECK(denial_rc == ENOSPC && repeat_denial_rc == ENOSPC
        && !sess->delta_rollback && deltas.count == 0
        && wl_columnar_memory_reserved(budget) == before_reserved
        && session_find_rel(sess, "a")->columns == before_a
        && session_find_rel(sess, "b")->columns == before_b,
        "capture budget denial changed prior state");
    unowned = col_rel_new_auto("alias-owner", 1);
    ALIAS_CHECK(unowned && col_rel_append_row(unowned, &one) == 0
        && session_add_rel(sess, unowned) == 0, "alias owner");
    col_rel_t *owner = unowned;
    unowned = NULL;
    col_rel_t *a = session_find_rel(sess, "a");
    col_rel_t *b = session_find_rel(sess, "b");
    ALIAS_CHECK(wl_columnar_session_install_shared_view(sess, a, owner) == 0
        && wl_columnar_session_install_shared_view(sess, b, owner) == 0,
        "sibling aliases");
    int64_t **owner_columns = owner->columns;
    deltas.count = 0;
    if (hold_second) {
        int64_t **b_columns = b->columns;
        uint64_t b_generation = b->view_generation;
        ALIAS_CHECK(col_rel_source_reader_acquire(b, &reader) == 0,
            "alias reader");
        ALIAS_CHECK(wl_session_step(session) == EBUSY && deltas.count == 0
            && sess->pending_input_change && b->columns == b_columns
            && b->view_generation == b_generation && b->storage_owner == owner
            && a->storage_owner == a && a->nrows == 1 && col_rel_get(a, 0,
            0) == one
            && owner->columns == owner_columns && owner->nrows == 1
            && col_rel_storage_alias_borrow_count(owner) == 1,
            "prefix restoration or reader stability");
        ALIAS_CHECK(col_rel_source_reader_release(&reader) == 0,
            "release alias reader");
    }
    int alias_rc = wl_session_step(session);
    ALIAS_CHECK(alias_rc == 0 && deltas.count == 2
        && has_delta(&deltas, "a", &two, 1, +1)
        && has_delta(&deltas, "b", &two, 1, +1)
        && a->storage_owner == a && b->storage_owner == b
        && a->nrows == 2 && b->nrows == 2
        && col_rel_storage_alias_borrow_count(owner) == 0
        && owner->nrows == 1 && col_rel_get(owner, 0, 0) == one
        && !sess->delta_rollback && !sess->source_leases,
        "alias exact retry or owner corruption");
    ALIAS_CHECK(sess->compound_arena->current_epoch == no_request_epoch,
        "nonrecursive evaluation invented a frontier request");
cleanup:
    if (reader.owner)
        (void)col_rel_source_reader_release(&reader);
    col_rel_destroy(unowned);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef ALIAS_CHECK
}

#ifdef WL_SESSION_TEST_HOOKS
static void
test_delta_rollback_preserves_progress(bool replace, bool shared)
{
    TEST(shared ?
        "delta rollback: populated shared-view progress retains its lease"
        : replace ? "delta rollback: replacement identity is never overwritten"
        : "delta rollback: populated partial results are preserved");
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "missing" }
    };
    wl_plan_relation_t relation = { .name = "a", .ops = ops, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define PROGRESS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    PROGRESS_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "create");
    wl_col_session_t *sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    PROGRESS_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline");
    uint64_t old_identity = session_find_rel(sess, "a")->relation_identity;
    PROGRESS_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "pending input");
    deltas.count = 0;
    relation.op_count = replace ? 2 : 1;
    rollback_hook_replace = replace;
    rollback_hook_shared = shared;
    wl_columnar_eval_delta_test_after_eval = inject_rollback_refusal;
    PROGRESS_CHECK(wl_session_step(session) == EBUSY &&
        rollback_hook_rc == EBUSY
        && deltas.count == 0 && sess->delta_rollback, "pending boundary");
    col_rel_t *target = session_find_rel(sess, "a");
    int64_t **columns = target->columns;
    uint64_t generation = target->view_generation;
    PROGRESS_CHECK(target->nrows == (replace ? 1u : 2u)
        && (target->relation_identity != old_identity) == replace,
        "fixture progress or replacement");
    PROGRESS_CHECK(col_rel_source_reader_release(&rollback_frame_reader) == 0
        && col_rel_source_reader_release(&rollback_idb_reader) == 0,
        "release readers");
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = true;
#endif
    PROGRESS_CHECK(wl_columnar_session_cleanup_ready(sess) == 0
        && !sess->delta_rollback && !sess->cleanup_pending
        && target->columns == columns && target->view_generation == generation
        && target->nrows == (replace ? 1u : 2u)
        && col_rel_get(target, 0, 0) == (replace ? 99 : one)
        && deltas.count == 0 && sess->pending_input_change,
        "rollback overwrote newer state");
    PROGRESS_CHECK(!shared ||
        (target->storage_owner != target && sess->source_leases),
        "populated shared-view lease retired");
#ifdef WL_TEST_ALLOC_WRAP
    PROGRESS_CHECK(fail_next_alloc, "unnecessary restoration allocation");
#endif
cleanup:
    wl_columnar_eval_delta_test_after_eval = NULL;
    rollback_hook_replace = false;
    rollback_hook_shared = false;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (rollback_frame_reader.owner)
        (void)col_rel_source_reader_release(&rollback_frame_reader);
    if (rollback_idb_reader.owner)
        (void)col_rel_source_reader_release(&rollback_idb_reader);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef PROGRESS_CHECK
}

/* An incomplete stratum must roll every detached head back to the same
 * pre-step snapshot.  If the first relation publishes new rows before a
 * later relation fails, restoring only empty heads leaves a hybrid state that
 * is neither retryable old state nor a published new state. */
static void
test_delta_rollback_restores_incomplete_heads(bool empty_baseline)
{
    TEST(empty_baseline
        ? "delta rollback: incomplete evaluation restores empty heads"
        : "delta rollback: incomplete evaluation restores populated heads");
    wl_plan_op_t input_op = {
        .op = WL_PLAN_OP_VARIABLE, .relation_name = "input"
    };
    wl_plan_op_t bad_ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "missing" }
    };
    wl_plan_relation_t relations[] = {
        { .name = "a", .ops = &input_op, .op_count = 1 },
        { .name = "b", .ops = bad_ops, .op_count = 1 }
    };
    wl_plan_stratum_t stratum = { .relations = relations,
                                  .relation_count = 2 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define INCOMPLETE_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    INCOMPLETE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "create");
    sess = COL_SESSION(session);
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    INCOMPLETE_CHECK(wl_session_insert(session, "input", &one, 1, 1) == 0
        && wl_session_step(session) == 0, "baseline");
    INCOMPLETE_CHECK(session_find_rel(sess, "a")->nrows == 1
        && session_find_rel(sess, "b")->nrows == 1, "baseline heads");
    if (empty_baseline) {
        INCOMPLETE_CHECK(wl_session_remove(session, "input", &one, 1, 1)
            == 0 && wl_session_step(session) == 0, "empty baseline");
        INCOMPLETE_CHECK(session_find_rel(sess, "a")->nrows == 0
            && session_find_rel(sess, "b")->nrows == 0,
            "baseline heads not empty");
    }
    INCOMPLETE_CHECK(wl_session_insert(session, "input", &two, 1, 1) == 0,
        "pending input");
    deltas.count = 0;

    /* The second relation fails after the first has already been evaluated. */
    relations[1].op_count = 2;
    int step_rc = wl_session_step(session);
    INCOMPLETE_CHECK(step_rc != 0, "incomplete stratum did not fail");
    col_rel_t *a = session_find_rel(sess, "a");
    col_rel_t *b = session_find_rel(sess, "b");
    INCOMPLETE_CHECK(a && b
        && (empty_baseline
            ? (a->nrows == 0 && b->nrows == 0)
            : (a->nrows == 1 && b->nrows == 1
        && col_rel_get(a, 0, 0) == one
        && col_rel_get(b, 0, 0) == one)),
        "rollback left hybrid heads");
    INCOMPLETE_CHECK(!sess->delta_rollback && deltas.count == 0,
        "rollback state or events leaked");

    relations[1].op_count = 1;
    INCOMPLETE_CHECK(wl_session_step(session) == 0, "retry failed");
    INCOMPLETE_CHECK(a->nrows == (empty_baseline ? 1u : 2u)
        && b->nrows == (empty_baseline ? 1u : 2u)
        && col_rel_get(a, empty_baseline ? 0 : 1, 0) == two
        && col_rel_get(b, empty_baseline ? 0 : 1, 0) == two
        && count_deltas(&deltas, "a", +1) == 1
        && count_deltas(&deltas, "b", +1) == 1,
        "retry did not publish both heads");
cleanup:
    if (session)
        wl_session_destroy(session);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef INCOMPLETE_CHECK
}
#endif

static void
test_delta_rollback_timestamp_charge(void)
{
    TEST("delta rollback: retained timestamp charge follows physical lifetime");
    wl_mem_ledger_t ledger;
    wl_mem_ledger_snapshot_t snapshot;
    wl_mem_ledger_init(&ledger, 0);
    col_rel_t *rel = col_rel_new_auto("timestamp-rollback", 1);
    const char *failure = NULL;
    int64_t one = 1, two = 2;
#define TIMESTAMP_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    TIMESTAMP_CHECK(rel && col_rel_append_row(rel, &one) == 0
        && col_rel_enable_timestamps(rel) == 0, "fixture");
    rel->mem_ledger = &ledger;
    col_rel_ledger_reconcile(rel, 0);
    uint64_t timestamp_bytes = rel->ledger_ts_bytes;
    col_delta_timestamp_t *timestamps = rel->timestamps;
    TIMESTAMP_CHECK(timestamp_bytes > sizeof(col_delta_timestamp_t),
        "spare capacity");
    TIMESTAMP_CHECK(wl_columnar_relation_delta_detach(rel,
        rel->relation_identity) == 0,
        "detach");
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    TIMESTAMP_CHECK(rel->timestamps == timestamps &&
        rel->ledger_ts_bytes == timestamp_bytes
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP] == timestamp_bytes
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_RELATION] == 0,
        "detachment prematurely credited timestamp storage");
    TIMESTAMP_CHECK(wl_columnar_relation_delta_restore_flat(rel,
        rel->relation_identity, &one, 1, 1) == 0, "restore");
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    TIMESTAMP_CHECK(rel->timestamps == timestamps &&
        rel->ledger_ts_bytes == timestamp_bytes
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP] == timestamp_bytes
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_RELATION] == sizeof(int64_t),
        "restore charged logical timestamp capacity");
    TIMESTAMP_CHECK(col_rel_append_row(rel, &two) == 0,
        "timestamp replacement growth");
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    TIMESTAMP_CHECK(snapshot.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP]
        == (uint64_t)rel->capacity * sizeof(col_delta_timestamp_t),
        "replacement timestamp charge");
cleanup:
    col_rel_destroy(rel);
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    if (!failure && snapshot.current_bytes != 0)
        failure = "ledger leak";
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef TIMESTAMP_CHECK
}

/* A failed attempt can regrow a head from empty, leaving a timestamp array
 * shorter than the committed rows a rollback restores.  The restore drops it
 * rather than refuse every retry (#2348). */
static void
test_delta_rollback_short_timestamps(bool overwrite)
{
    TEST(overwrite ? "delta rollback: overwrite drops a short timestamp array"
        : "delta rollback: restore drops a short timestamp array");
    wl_mem_ledger_t ledger;
    wl_mem_ledger_snapshot_t snapshot;
    wl_mem_ledger_init(&ledger, 0);
    col_rel_t *rel = col_rel_new_auto("short-timestamp-rollback", 1);
    const char *failure = NULL;
    int64_t *rows = NULL;
    int64_t one = 1;
    int rc;
#define SHORT_TS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    SHORT_TS_CHECK(rel && col_rel_append_row(rel, &one) == 0
        && col_rel_enable_timestamps(rel) == 0 && rel->timestamps,
        "fixture");
    rel->mem_ledger = &ledger;
    col_rel_ledger_reconcile(rel, 0);
    const uint32_t nrows = rel->timestamp_capacity + 5u;
    rows = malloc(sizeof(*rows) * nrows);
    SHORT_TS_CHECK(rows, "rows");
    for (uint32_t i = 0; i < nrows; i++)
        rows[i] = (int64_t)i;
    SHORT_TS_CHECK(wl_columnar_relation_delta_detach(rel,
        rel->relation_identity) == 0, "detach");
    if (overwrite)
        rc = wl_columnar_relation_delta_restore_flat_overwrite(rel,
                rel->relation_identity, rows, nrows, 1);
    else
        rc = wl_columnar_relation_delta_restore_flat(rel,
                rel->relation_identity, rows, nrows, 1);
    SHORT_TS_CHECK(rc == 0, "restore refused");
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    SHORT_TS_CHECK(rel->nrows == nrows && !rel->timestamps
        && rel->timestamp_capacity == 0 && rel->ledger_ts_bytes == 0
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP] == 0,
        "short timestamp array kept or still charged");
    SHORT_TS_CHECK(col_rel_get(rel, nrows - 1, 0) == (int64_t)nrows - 1,
        "restored rows");
cleanup:
    free(rows);
    col_rel_destroy(rel);
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    if (!failure && snapshot.current_bytes != 0)
        failure = "ledger leak";
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef SHORT_TS_CHECK
}

/* The zero-width form of the case above: a zero-column head restores only a
 * row count, and a timestamp array shorter than it is dropped the same way
 * (#2231). */
static void
test_delta_rollback_short_timestamps_zero_width(bool overwrite)
{
    TEST(overwrite
        ? "delta rollback: zero-width overwrite drops a short timestamp array"
        : "delta rollback: zero-width restore drops a short timestamp array");
    wl_mem_ledger_t ledger;
    wl_mem_ledger_snapshot_t snapshot;
    wl_mem_ledger_init(&ledger, 0);
    col_rel_t *rel = col_rel_new_auto("short-timestamp-rollback-nullary", 0);
    const char *failure = NULL;
    int rc;
#define SHORT_TS_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    /* A new relation has capacity, so it can hold a timestamp array before
     * it holds a row. */
    SHORT_TS_CHECK(rel && col_rel_enable_timestamps(rel) == 0
        && rel->timestamps, "fixture");
    rel->mem_ledger = &ledger;
    col_rel_ledger_reconcile(rel, 0);
    const uint32_t nrows = rel->timestamp_capacity + 5u;
    SHORT_TS_CHECK(wl_columnar_relation_delta_detach(rel,
        rel->relation_identity) == 0, "detach");
    if (overwrite)
        rc = wl_columnar_relation_delta_restore_flat_overwrite(rel,
                rel->relation_identity, NULL, nrows, 0);
    else
        rc = wl_columnar_relation_delta_restore_flat(rel,
                rel->relation_identity, NULL, nrows, 0);
    SHORT_TS_CHECK(rc == 0, "restore refused");
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    SHORT_TS_CHECK(rel->nrows == nrows && !rel->timestamps
        && rel->timestamp_capacity == 0 && rel->ledger_ts_bytes == 0
        && snapshot.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP] == 0,
        "short timestamp array kept or still charged");
cleanup:
    col_rel_destroy(rel);
    wl_mem_ledger_snapshot(&ledger, &snapshot);
    if (!failure && snapshot.current_bytes != 0)
        failure = "ledger leak";
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef SHORT_TS_CHECK
}

static void
test_delta_rollback_frontier_gc(bool pinned)
{
    TEST(pinned ?
        "delta rollback: pinned strategy resumes requested frontier GC"
        : "delta rollback: standard strategy resumes requested frontier GC");
    wl_plan_t *plan = build_plan(
        ".decl edge(x: int32, y: int32)\n"
        ".decl path(x: int32, y: int32)\n"
        "path(x, y) :- edge(x, y).\n"
        "path(x, z) :- path(x, y), edge(y, z).\n");
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    wl_arena_compound_arena_gc_hold_t external = { 0 };
    delta_collector_t deltas = { 0 };
    const char *failure = NULL;
#define GC_CHECK(condition, message) \
        do { if (!(condition)) { failure = message; goto cleanup; } } while (0)
    GC_CHECK(plan && wl_session_create(wl_backend_columnar(), plan, 1,
        &session) == 0,
        "create");
    sess = COL_SESSION(session);
    sess->rotation_ops =
        pinned ? &col_rotation_pinned_ops : &col_rotation_standard_ops;
    wl_session_set_delta_cb(session, collect_delta, &deltas);
    for (int64_t i = 0; i < 5; i++) {
        int64_t edge[] = { i, i + 1 };
        uint32_t epoch = sess->compound_arena->current_epoch;
        if (i == 2)
            wl_compound_arena_freeze(sess->compound_arena);
        if (i == 3)
            GC_CHECK(wl_arena_compound_arena_gc_hold_acquire(
                    sess->compound_arena,
                    &external) == 0, "external hold");
        deltas.count = 0;
        GC_CHECK(wl_session_insert(session, "edge", edge, 1, 2) == 0
            && wl_session_step(session) == 0 &&
            deltas.count == (uint32_t)(i + 1),
            "recursive exact delta");
        GC_CHECK(sess->compound_arena->current_epoch
            == epoch + ((i == 2 || i == 3) ? 0u : 1u),
            "deferred frontier progress or skip");
        if (i == 2)
            wl_compound_arena_unfreeze(sess->compound_arena);
        if (external.arena) {
            GC_CHECK(wl_arena_compound_arena_gc_hold_release(&external) == 0
                && sess->compound_arena->current_epoch == epoch,
                "external release implicitly collected");
        }
    }
cleanup:
    if (external.arena)
        (void)wl_arena_compound_arena_gc_hold_release(&external);
    if (sess)
        wl_compound_arena_unfreeze(sess->compound_arena);
    wl_session_destroy(session);
    wl_plan_free(plan);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef GC_CHECK
}

#ifdef WL_TEST_ALLOC_WRAP
static void
test_filter_timestamp_allocation_failure_retry(void)
{
    TEST("FILTER timestamp allocation failure retains held input for retry");
    col_rel_t *input = col_rel_new_auto("filter-fault", 1);
    delta_pool_t *pool = NULL;
    wl_col_session_t sess = { 0 };
    eval_stack_t stack;
    wl_plan_op_t op = { 0 };
    wl_columnar_source_access_reader_t reader = { 0 };
    bool reader_active = false;
    bool input_owned = true;
    const char *failure = NULL;
    int64_t value = 7;
    eval_stack_init(&stack);

    if (!input || col_rel_enable_timestamps(input) != 0
        || col_rel_append_row(input, &value) != 0) {
        failure = "fixture setup";
        goto cleanup;
    }
    input->timestamps[0] = (col_delta_timestamp_t){
        .iteration = 71, .stratum = 72, .worker = 73, .multiplicity = -5
    };
    if (col_rel_source_reader_acquire(input, &reader) != 0) {
        failure = "reader acquire";
        goto cleanup;
    }
    reader_active = true;
    pool = delta_pool_create(4, sizeof(col_rel_t), 4096);
    if (!pool) {
        failure = "pool setup";
        goto cleanup;
    }
    sess.delta_pool = pool;
    if (eval_stack_push(&stack, input, true) != 0) {
        failure = "stack push";
        goto cleanup;
    }
    input_owned = false;
    fail_calloc_size = input->capacity * sizeof(col_delta_timestamp_t);
    int rc = wl_columnar_filter_op(&op, &stack, &sess);
    if (fail_calloc_size != 0 || rc != EBUSY || stack.top != 1) {
        failure = "timestamp fault did not yield EBUSY/retention";
        goto cleanup;
    }
    eval_entry_t retained = eval_stack_pop(&stack);
    if (retained.rel != input || !retained.owned
        || eval_stack_push(&stack, retained.rel, retained.owned) != 0) {
        failure = "retained input ownership";
        goto cleanup;
    }
    if (col_rel_source_reader_release(&reader) != 0) {
        failure = "reader release";
        goto cleanup;
    }
    reader_active = false;
    rc = wl_columnar_filter_op(&op, &stack, &sess);
    if (rc != 0 || stack.top != 1) {
        failure = "retry execution";
        goto cleanup;
    }
    eval_entry_t result = eval_stack_pop(&stack);
    if (!result.rel->timestamps || result.rel->nrows != 1
        || result.rel->timestamps[0].iteration != 71
        || result.rel->timestamps[0].stratum != 72
        || result.rel->timestamps[0].worker != 73
        || result.rel->timestamps[0].multiplicity != -5)
        failure = "retry timestamp provenance";
    if (result.owned)
        col_rel_destroy(result.rel);
cleanup:
    fail_next_alloc = false;
    fail_calloc_size = 0;
    if (reader_active)
        (void)col_rel_source_reader_release(&reader);
    while (stack.top > 0) {
        eval_entry_t leftover = eval_stack_pop(&stack);
        if (leftover.owned)
            col_rel_destroy(leftover.rel);
    }
    if (input_owned)
        col_rel_destroy(input);
    if (pool)
        delta_pool_destroy(pool);
    if (failure) {
        FAIL(failure ? failure :
            "FILTER allocation failure did not retain and retry input");
        return;
    }
    PASS();
}

static void
test_filter_timestamp_allocation_failure_without_reader(void)
{
    TEST("FILTER timestamp allocation failure returns ENOMEM without a reader");
    col_rel_t *input = col_rel_new_auto("filter-fault-clean", 1);
    delta_pool_t *pool = NULL;
    wl_col_session_t sess = { 0 };
    eval_stack_t stack;
    wl_plan_op_t op = { 0 };
    const char *failure = NULL;
    bool input_owned = true;
    int64_t value = 7;
    eval_stack_init(&stack);
    if (!input || col_rel_enable_timestamps(input) != 0
        || col_rel_append_row(input, &value) != 0) {
        failure = "fixture setup";
        goto cleanup;
    }
    pool = delta_pool_create(4, sizeof(col_rel_t), 4096);
    if (!pool || eval_stack_push(&stack, input, true) != 0) {
        failure = "pool setup";
        goto cleanup;
    }
    sess.delta_pool = pool;
    fail_calloc_size = input->capacity * sizeof(col_delta_timestamp_t);
    input_owned = false;
    int rc = wl_columnar_filter_op(&op, &stack, &sess);
    if (rc != ENOMEM || fail_calloc_size != 0 || stack.top != 0)
        failure = "unheld allocation denial did not dispose input";
cleanup:
    fail_next_alloc = false;
    fail_calloc_size = 0;
    while (stack.top > 0) {
        eval_entry_t leftover = eval_stack_pop(&stack);
        if (leftover.owned)
            col_rel_destroy(leftover.rel);
    }
    if (input_owned)
        col_rel_destroy(input);
    if (pool)
        delta_pool_destroy(pool);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}
#endif

static void
test_filter_timestamp_pool_and_heap_routes(void)
{
    TEST("FILTER timestamp pool and heap routes preserve records");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_t op = { .filter_expr = { predicate, sizeof(predicate) } };
    int64_t values[] = { 7, 42 };
    col_rel_t *input = col_rel_new_auto("filter-routes", 1);
    delta_pool_t *pool = NULL;
    wl_col_session_t sess = { 0 };
    eval_stack_t stack;
    const char *failure = NULL;
    eval_stack_init(&stack);
    if (!input || col_rel_enable_timestamps(input) != 0) {
        failure = "route fixture";
        goto cleanup;
    }
    for (uint32_t i = 0; i < 2; i++) {
        if (col_rel_append_row(input, &values[i]) != 0) {
            failure = "route input";
            goto cleanup;
        }
        input->timestamps[i] = (col_delta_timestamp_t){
            .iteration = 10 + i, .stratum = 20 + i,
            .worker = 30 + i, .multiplicity = i ? -2 : 3
        };
    }
    pool = delta_pool_create(4, sizeof(col_rel_t), 4096);
    if (!pool) {
        failure = "route pool";
        goto cleanup;
    }
    sess.delta_pool = pool;
    if (eval_stack_push(&stack, input, false) != 0
        || wl_columnar_filter_op(&op, &stack, &sess) != 0
        || stack.top != 1) {
        failure = "pool route";
        goto cleanup;
    }
    eval_entry_t pooled = eval_stack_pop(&stack);
    if (!pooled.rel || !pooled.rel->pool_owned || pooled.rel->nrows != 2
        || !pooled.rel->timestamps
        || pooled.rel->columns[0][0] != 7
        || pooled.rel->columns[0][1] != 42
        || memcmp(pooled.rel->timestamps, input->timestamps,
        2 * sizeof(*input->timestamps)) != 0) {
        failure = "pool provenance";
        if (pooled.owned) col_rel_destroy(pooled.rel);
        goto cleanup;
    }
    col_rel_destroy(pooled.rel);
    while (pool->slot_used < pool->slot_cap)
        if (!delta_pool_alloc_slot(pool)) {
            failure = "pool exhaustion setup";
            goto cleanup;
        }
    if (eval_stack_push(&stack, input, false) != 0
        || wl_columnar_filter_op(&op, &stack, &sess) != 0
        || stack.top != 1) {
        failure = "heap route";
        goto cleanup;
    }
    eval_entry_t heap = eval_stack_pop(&stack);
    if (!heap.rel || heap.rel->pool_owned || heap.rel->nrows != 2
        || !heap.rel->timestamps
        || heap.rel->columns[0][0] != 7
        || heap.rel->columns[0][1] != 42
        || memcmp(heap.rel->timestamps, input->timestamps,
        2 * sizeof(*input->timestamps)) != 0){
        failure = "heap provenance";
    }
    if (heap.owned) col_rel_destroy(heap.rel);
cleanup:
    while (stack.top > 0) {
        eval_entry_t leftover = eval_stack_pop(&stack);
        if (leftover.owned) col_rel_destroy(leftover.rel);
    }
    if (pool) delta_pool_destroy(pool);
    col_rel_destroy(input);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}

/* Capture producer results before serial publication. The parent consumes only
 * these independent buffers after the real workqueue barrier (#1736). */
typedef struct {
    unsigned calls;
    bool valid;
    uint32_t count;
    int64_t keys[16];
    int64_t selected[16];
    col_delta_timestamp_t timestamps[16];
} filter_worker_capture_t;
static filter_worker_capture_t filter_worker_capture[8];
static wl_col_session_t *filter_worker_coordinator;
static uint32_t filter_worker_count;
static wl_atomic_u64 filter_worker_bits;

static col_delta_timestamp_t
filter_worker_timestamp(uint32_t key)
{
    return (col_delta_timestamp_t){ .iteration = 100 + key,
                                    .stratum = 200 + key, .worker = 300 + key,
                                    .multiplicity = key % 4 == 1 ? -3 : 5 };
}

static void
capture_filter_worker(wl_col_session_t *worker, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    if (worker->coordinator != filter_worker_coordinator
        || worker->worker_id >= filter_worker_count)
        return;
    uint32_t w = worker->worker_id;
    filter_worker_capture_t *capture = &filter_worker_capture[w];
    capture->calls++;
    record_actual_worker(&filter_worker_bits, w);
    col_rel_t *input = session_find_rel(worker, "input");
    capture->valid = result->rel && result->owned && input
        && result->rel != input && result->rel->ncols == 2
        && result->rel->nrows == 16 && result->rel->timestamps
        && strcmp(result->rel->name, "$filter") == 0;
    if (!capture->valid)
        return;
    capture->count = result->rel->nrows;
    for (uint32_t r = 0; r < capture->count; r++) {
        capture->keys[r] = col_rel_get(result->rel, r, 0);
        capture->selected[r] = col_rel_get(result->rel, r, 1);
        capture->timestamps[r] = result->rel->timestamps[r];
    }
}

static void
test_filter_worker_provenance(uint32_t count)
{
    TEST("actual W2/W8 FILTER producers preserve complete signed provenance");
    uint8_t expr[32];
    uint32_t size = 0;
    expr[size++] = WL_PLAN_EXPR_VAR;
    expr[size++] = 4; expr[size++] = 0;
    memcpy(expr + size, "col1", 4); size += 4;
    expr[size++] = WL_PLAN_EXPR_CONST_INT;
    int64_t zero = 0;
    memcpy(expr + size, &zero, sizeof(zero)); size += sizeof(zero);
    expr[size++] = WL_PLAN_EXPR_CMP_GT;
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { expr, size } }
    };
    wl_plan_relation_t relation = { .name = "output", .ops = ops,
                                    .op_count = 2 };
    wl_plan_stratum_t stratum = { .relations = &relation, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *workers = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    col_rel_t *unowned = NULL;
    uint32_t initialized = 0;
    const char *failure = NULL;
#define FILTER_WORKER_CHECK(c, m) do { if (!(c)) { failure = (m); goto cleanup; \
                                       } } while (0)
    memset(filter_worker_capture, 0, sizeof(filter_worker_capture));
    atomic_store_explicit(&filter_worker_bits, 0, memory_order_relaxed);
    FILTER_WORKER_CHECK(wl_session_create(wl_backend_columnar(), &plan, count,
        &session) == 0, "worker provenance session");
    wl_col_session_t *coord = COL_SESSION(session);
    governor = coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    FILTER_WORKER_CHECK(wl_columnar_session_ensure_workqueue(coord, count) == 0,
        "worker provenance workqueue");
    workers = calloc(count, sizeof(*workers));
    FILTER_WORKER_CHECK(workers, "worker provenance cohort");
    for (uint32_t w = 0; w < count; w++) {
        FILTER_WORKER_CHECK(col_worker_session_create(coord, w, NULL, 0,
            &workers[w]) == 0, "worker provenance create");
        initialized++;
        workers[w].frontier_ops->reset_rule_frontier(&workers[w], 0,
            workers[w].outer_epoch);
        unowned = col_rel_new_auto("input", 2);
        FILTER_WORKER_CHECK(unowned && col_rel_enable_timestamps(unowned) == 0,
            "worker provenance input");
        for (uint32_t r = 0; r < 32; r++) {
            uint32_t key = w * 100 + r;
            int64_t row[] = { key, r % 2 ? 1 : -1 };
            FILTER_WORKER_CHECK(col_rel_append_row(unowned, row) == 0,
                "worker provenance append");
            unowned->timestamps[r] = filter_worker_timestamp(key);
        }
        FILTER_WORKER_CHECK(session_add_rel(&workers[w], unowned) == 0,
            "worker provenance registration");
        unowned = NULL;
    }
    filter_worker_coordinator = coord;
    filter_worker_count = count;
    wl_columnar_eval_serial_test_after_plan = capture_filter_worker;
    int rc = col_eval_stratum_multiworker(&stratum, coord, 0, workers, count);
    wl_columnar_eval_serial_test_after_plan = NULL;
    FILTER_WORKER_CHECK(rc == 0, "worker provenance evaluation");
    FILTER_WORKER_CHECK(atomic_load_explicit(&filter_worker_bits,
        memory_order_relaxed) == (UINT64_C(1) << count) - 1,
        "every actual worker dispatched");
    for (uint32_t w = 0; w < count; w++) {
        filter_worker_capture_t *capture = &filter_worker_capture[w];
        FILTER_WORKER_CHECK(capture->valid && capture->calls == 1
            && capture->count == 16, "one FILTER producer per worker");
        for (uint32_t r = 0; r < 16; r++) {
            uint32_t key = w * 100 + 2 * r + 1;
            col_delta_timestamp_t expected = filter_worker_timestamp(key);
            col_delta_timestamp_t actual = capture->timestamps[r];
            FILTER_WORKER_CHECK(capture->keys[r] == key
                && capture->selected[r] == 1
                && actual.iteration == expected.iteration
                && actual.stratum == expected.stratum
                && actual.worker == expected.worker
                && actual.multiplicity == expected.multiplicity,
                "consumer exact row and complete signed provenance");
        }
        FILTER_WORKER_CHECK(!workers[w].cleanup_active
            && !workers[w].cleanup_pending
            && workers[w].cleanup_reserved_bytes == 0,
            "worker frame balance");
    }
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
    filter_worker_coordinator = NULL;
    for (uint32_t w = 0; w < initialized; w++)
        if (col_worker_session_destroy(&workers[w]) != 0 && !failure)
            failure = "worker provenance checked teardown";
    free(workers);
    col_rel_destroy(unowned);
    wl_session_destroy(session);
    if (governor) {
        if (reserved_on(governor) != 0 && !failure)
            failure = "worker provenance reservation leak";
        wl_columnar_memory_governor_ref_release(governor);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef FILTER_WORKER_CHECK
}

#ifdef WL_SESSION_TEST_HOOKS
static wl_columnar_source_access_reader_t kfusion_refusal_reader;
static wl_columnar_source_access_reader_t kfusion_arena_reader;
static bool kfusion_refusal_hook_hit;
static col_rel_t *kfusion_refusal_source;
static delta_pool_t *kfusion_retained_worker_pool;
static unsigned kfusion_submit_calls;
static wl_col_session_t *kfusion_parent_session;
static bool kfusion_registered_during_submit;
static wl_columnar_memory_reservation_t *kfusion_retained_reservation;
/* #2129: a filter-cache array token owned by a branch whose cleanup is
 * refused and retried.  The pass that completes cleanup must return it to
 * the governor. */
static bool kfusion_branch_array_token_attached;
static uintptr_t kfusion_refusal_token_identity;
static uintptr_t kfusion_arena_token_identity;
static bool kfusion_arena_owned_observed;
static bool kfusion_alias_dependency_mode;
static bool kfusion_alias_dependency_hit;

static int
kfusion_fail_second_submit(wl_work_queue_t *wq, void (*work_fn)(void *ctx),
    void *ctx)
{
    kfusion_submit_calls++;
    if (kfusion_submit_calls == 2) {
        kfusion_registered_during_submit = kfusion_parent_session
            && kfusion_parent_session->kfusion_pending_cohort != NULL;
        return ENOMEM;
    }
    return wl_workqueue_submit(wq, work_fn, ctx);
}

static void
kfusion_inject_mixed_cleanup_refusal(wl_col_session_t *sess,
    eval_stack_t *stack, col_rel_t **results, uint32_t result_count)
{
    if (kfusion_alias_dependency_mode) {
        if (kfusion_alias_dependency_hit || result_count == 0
            || !results[0] || !sess->delta_pool)
            return;
        col_rel_t *owner = col_rel_new_like("kfusion-alias-owner",
                results[0]);
        col_rel_t *alias = col_rel_new_auto("kfusion-alias-result",
                results[0]->ncols);
        int owner_rc = owner ? col_rel_append_all(owner, results[0], NULL)
                             : ENOMEM;
        int alias_rc = owner_rc == 0 && alias
            ? col_rel_install_shared_view(alias, owner) : ENOMEM;
        if (!owner || !alias || owner_rc != 0 || alias_rc != 0) {
            if (owner)
                (void)col_rel_destroy_checked(owner);
            if (alias)
                (void)col_rel_destroy_checked(alias);
            return;
        }
        if (eval_stack_push(stack, owner, true) != 0) {
            (void)col_rel_destroy_checked(alias);
            (void)col_rel_destroy_checked(owner);
            return;
        }
        if (col_rel_destroy_checked(results[0]) != 0) {
            (void)eval_stack_drain(stack);
            (void)col_rel_destroy_checked(alias);
            return;
        }
        results[0] = alias;
        kfusion_alias_dependency_hit = true;
        return;
    }
    if (kfusion_refusal_hook_hit || !sess->memory_governor)
        return;
    col_rel_t *source = kfusion_refusal_source;
    if (!source || !sess->delta_pool)
        return;
    kfusion_retained_worker_pool = sess->delta_pool;
    col_rel_t *heap = wl_columnar_relation_new_like_governed(
        "kfusion-governed", source, sess->memory_governor);
    if (!heap || col_rel_append_all(heap, source, NULL) != 0) {
        if (heap)
            col_rel_destroy(heap);
        return;
    }
    col_rel_t *held = col_rel_pool_new_auto(sess->delta_pool, NULL,
            "kfusion-cohort-held", 1);
    col_rel_t *arena_held = col_rel_pool_new_auto(sess->delta_pool,
            sess->eval_arena, "kfusion-arena-held", 1);
    if (!held || col_rel_append_row(held, (int64_t[]){ 99 }) != 0
        || col_rel_source_reader_acquire_transferable(held,
        &kfusion_refusal_reader) != 0
        || !arena_held
        || !arena_held->arena_owned
        || col_rel_append_row(arena_held, (int64_t[]){ 100 }) != 0
        || col_rel_source_reader_acquire_transferable(arena_held,
        &kfusion_arena_reader) != 0) {
        if (held)
            (void)col_rel_destroy_checked(held);
        if (arena_held)
            (void)col_rel_destroy_checked(arena_held);
        col_rel_destroy(heap);
        return;
    }
    kfusion_refusal_token_identity = kfusion_refusal_reader.identity;
    kfusion_arena_token_identity = kfusion_arena_reader.identity;
    kfusion_arena_owned_observed = arena_held->arena_owned;
    if (eval_stack_push(stack, heap, true) != 0
        || eval_stack_push(stack, arena_held, true) != 0
        || eval_stack_push(stack, held, true) != 0) {
        (void)col_rel_source_reader_release(&kfusion_refusal_reader);
        (void)col_rel_source_reader_release(&kfusion_arena_reader);
        (void)col_rel_destroy_checked(held);
        (void)col_rel_destroy_checked(arena_held);
        (void)col_rel_destroy_checked(heap);
        return;
    }
    kfusion_retained_reservation = &heap->retained_reservation;
    if (!sess->filt_cache_array_reservation) {
        wl_columnar_memory_reservation_t *token = (
            wl_columnar_memory_reservation_t *)malloc(sizeof(*token));
        if (token) {
            wl_columnar_memory_reservation_init(token);
            if (wl_columnar_memory_reserve_checked(
                    wl_columnar_memory_governor_ref_get(
                        sess->memory_governor), 64, token)
                == WL_COLUMNAR_MEMORY_ADMISSION_OK) {
                sess->filt_cache_array_reservation = token;
                kfusion_branch_array_token_attached = true;
            } else {
                free(token);
            }
        }
    }
    kfusion_refusal_hook_hit = true;
#ifdef WL_TEST_ALLOC_WRAP
    fail_calloc_size = sizeof(wl_columnar_retained_eval_entry_t);
#endif
}

static void
test_kfusion_retained_pool_entry_retry(void)
{
    TEST("K-Fusion retains a busy pool entry for retry");
    const char *failure = NULL;
#define KRETAIN_CHECK(c, m) \
        do { if (!(c)) { failure = (m); goto kfusion_retained_cleanup; \
             } } while (0)
    wl_col_session_t sess;
    memset(&sess, 0, sizeof(sess));
    sess.delta_pool = delta_pool_create(8, sizeof(col_rel_t), 4096);
    KRETAIN_CHECK(sess.delta_pool != NULL, "pool allocation failed");

    col_rel_t *rel = col_rel_pool_new_auto(sess.delta_pool, NULL,
            "kfusion-held", 1);
    KRETAIN_CHECK(rel != NULL, "pool relation allocation failed");
    KRETAIN_CHECK(col_rel_append_row(rel, (int64_t[]){ 7 }) == 0,
        "pool relation append failed");
    wl_columnar_source_access_reader_t reader = { 0 };
    KRETAIN_CHECK(col_rel_source_reader_acquire(rel, &reader) == 0,
        "pool reader acquire failed");

    eval_entry_t entry = {
        .rel = rel,
        .owned = true,
        .kind = WL_COLUMNAR_EVAL_ENTRY_RELATION,
    };
    KRETAIN_CHECK(wl_columnar_session_retain_eval_entry(&sess, &entry) == 0,
        "retaining pool entry failed");
    KRETAIN_CHECK(entry.rel == NULL && sess.retained_eval_entry_count == 1,
        "retained entry ownership was not transferred");
    KRETAIN_CHECK(wl_columnar_session_retry_retained_eval_entries(&sess) ==
        EBUSY,
        "held pool entry should refuse cleanup");
    KRETAIN_CHECK(sess.retained_eval_entry_count == 1,
        "busy entry was lost during retry");
    KRETAIN_CHECK(col_rel_source_reader_release(&reader) == 0,
        "pool reader release failed");
    KRETAIN_CHECK(wl_columnar_session_retry_retained_eval_entries(&sess) == 0,
        "released pool entry did not retry");
    KRETAIN_CHECK(sess.retained_eval_entry_count == 0,
        "released pool entry remained retained");

kfusion_retained_cleanup:
    if (reader.owner)
        (void)col_rel_source_reader_release(&reader);
    (void)wl_columnar_session_retry_retained_eval_entries(&sess);
    delta_pool_destroy(sess.delta_pool);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef KRETAIN_CHECK
}

/* A real peer owns the parent ledger gate while the actual K-Fusion
 * construction seam copies the numeric snapshot into a distinct branch. */
static wl_atomic_u64 wl_columnar_session_clone_peer_ready;
static wl_atomic_u64 wl_columnar_session_clone_peer_release;
static wl_thread_t wl_columnar_session_clone_peer;
static bool wl_columnar_session_clone_peer_started;
static bool wl_columnar_session_clone_failed;
static unsigned wl_columnar_session_clone_count;
static wl_mem_ledger_snapshot_t wl_columnar_session_clone_parent_before;

static void *
wl_columnar_session_clone_hold_parent(void *arg)
{
    wl_mem_ledger_t *ledger = arg;
    uint64_t expected = 0;
    while (!atomic_compare_exchange_weak_explicit(&ledger->writer_gate,
        &expected, 1, memory_order_acquire, memory_order_relaxed))
        expected = 0;
    atomic_store_explicit(&wl_columnar_session_clone_peer_ready, 1,
        memory_order_release);
    while (!atomic_load_explicit(&wl_columnar_session_clone_peer_release,
        memory_order_acquire)) {
    }
    atomic_store_explicit(&ledger->writer_gate, 0, memory_order_release);
    return NULL;
}

static void
wl_columnar_session_clone_witness(wl_col_session_t *parent,
    wl_col_session_t *child, bool before)
{
    if (before) {
        atomic_store_explicit(&wl_columnar_session_clone_peer_ready, 0,
            memory_order_relaxed);
        atomic_store_explicit(&wl_columnar_session_clone_peer_release, 0,
            memory_order_relaxed);
        wl_columnar_session_clone_peer_started = wl_thread_create(
            &wl_columnar_session_clone_peer,
            wl_columnar_session_clone_hold_parent, &parent->mem_ledger) == 0;
        if (!wl_columnar_session_clone_peer_started) {
            wl_columnar_session_clone_failed = true;
            return;
        }
        while (!atomic_load_explicit(&wl_columnar_session_clone_peer_ready,
            memory_order_acquire)) {
        }
        wl_mem_ledger_snapshot(&parent->mem_ledger,
            &wl_columnar_session_clone_parent_before);
        return;
    }
    if (!wl_columnar_session_clone_peer_started)
        return;
    wl_mem_ledger_snapshot_t copy, parent_after;
    wl_mem_ledger_snapshot(&child->mem_ledger, &copy);
    if (memcmp(&copy, &wl_columnar_session_clone_parent_before, sizeof(copy))
        || atomic_load_explicit(&child->mem_ledger.writer_gate,
        memory_order_acquire) || child->mem_ledger.next_reclaimer_handle)
        wl_columnar_session_clone_failed = true;
    for (unsigned i = 0; i < WL_MEM_LEDGER_MAX_RECLAIMERS; i++)
        if (child->mem_ledger.reclaimers[i].active)
            wl_columnar_session_clone_failed = true;
    /* Child accounting completes while the original peer still owns parent. */
    wl_mem_ledger_alloc(&child->mem_ledger, WL_MEM_SUBSYS_CACHE, 17);
    wl_mem_ledger_free(&child->mem_ledger, WL_MEM_SUBSYS_CACHE, 17);
    wl_mem_ledger_snapshot(&parent->mem_ledger, &parent_after);
    if (memcmp(&parent_after, &wl_columnar_session_clone_parent_before,
        sizeof(parent_after))
        || atomic_load_explicit(&parent->mem_ledger.writer_gate,
        memory_order_acquire) != 1)
        wl_columnar_session_clone_failed = true;
    atomic_store_explicit(&wl_columnar_session_clone_peer_release, 1,
        memory_order_release);
    if (wl_thread_join(&wl_columnar_session_clone_peer))
        wl_columnar_session_clone_failed = true;
    wl_columnar_session_clone_peer_started = false;
    wl_columnar_session_clone_count++;
}

static void
test_kfusion_parallel_cohort_refusal_retry(void)
{
    TEST("parallel K-Fusion retains mixed worker state across refusal");
    const char *failure = NULL;
#define KCOHORT_CHECK(c, m) \
        do { if (!(c)) { failure = (m); goto kfusion_cohort_cleanup; \
             } } while (0)
    wl_col_session_t sess = { 0 };
    wl_plan_op_t branches[4][2] = { 0 };
    wl_plan_op_t *branch_ptrs[4];
    uint32_t branch_counts[4] = { 2, 2, 2, 2 };
    wl_plan_op_k_fusion_t meta = { 4, branch_ptrs, branch_counts };
    wl_plan_op_t op = { 0 };
    eval_stack_t stack;
    wl_columnar_memory_resolution_t resolution = { 0 };
    wl_columnar_memory_governor_ref_t *governor = NULL;
    uint64_t pending_charge = 0;
    uint64_t baseline_charge = 0;
    col_rel_t *input = col_rel_new_auto("input", 1);
    KCOHORT_CHECK(input != NULL, "input allocation failed");
    KCOHORT_CHECK(col_rel_append_row(input, (int64_t[]){ 7 }) == 0,
        "input append failed");
    sess.num_workers = 4;
    sess.callback_configured_workers = 4;
    sess.callback_active_workers = 1;
    sess.callback_parallel_execution = false;
    /* K-Fusion allocates a minimum 4 MiB pool per active worker. */
    resolution.budget_bytes = 256u * 1024u * 1024u;
    resolution.usable_bytes = 256u * 1024u * 1024u;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    governor = wl_columnar_memory_governor_ref_create(&resolution);
    KCOHORT_CHECK(governor != NULL, "governor allocation failed");
    sess.memory_governor = governor;
    sess.compound_arena = wl_compound_arena_create(73, 16, 4);
    KCOHORT_CHECK(sess.compound_arena != NULL,
        "compound arena allocation failed");
    sess.delta_pool = delta_pool_create(32, sizeof(col_rel_t), 16384);
    KCOHORT_CHECK(sess.delta_pool != NULL, "delta pool allocation failed");
    KCOHORT_CHECK(session_add_rel(&sess, input) == 0,
        "input registration failed");
    baseline_charge = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    for (uint32_t i = 0; i < 4; i++) {
        branches[i][0].op = WL_PLAN_OP_VARIABLE;
        branches[i][0].relation_name = "input";
        branches[i][0].delta_mode = WL_DELTA_FORCE_FULL;
        branches[i][1].op = WL_PLAN_OP_CONSOLIDATE;
        branch_ptrs[i] = branches[i];
    }
    op.op = WL_PLAN_OP_K_FUSION;
    op.relation_name = "out";
    op.opaque_data = &meta;
    eval_stack_init(&stack);
    kfusion_refusal_hook_hit = false;
    kfusion_alias_dependency_mode = false;
    kfusion_alias_dependency_hit = false;
    kfusion_retained_reservation = NULL;
    kfusion_branch_array_token_attached = false;
    kfusion_refusal_token_identity = 0;
    kfusion_arena_token_identity = 0;
    kfusion_arena_owned_observed = false;
    kfusion_refusal_source = input;
    kfusion_retained_worker_pool = NULL;
    memset(&kfusion_refusal_reader, 0, sizeof(kfusion_refusal_reader));
    memset(&kfusion_arena_reader, 0, sizeof(kfusion_arena_reader));
#ifdef WL_TEST_ALLOC_WRAP
    fail_calloc_size = 0;
#endif
    wl_columnar_kfusion_test_before_cleanup =
        kfusion_inject_mixed_cleanup_refusal;
    kfusion_submit_calls = 0;
    kfusion_parent_session = &sess;
    kfusion_registered_during_submit = false;
    wl_columnar_kfusion_test_submit = kfusion_fail_second_submit;
    wl_columnar_session_clone_failed = false;
    wl_columnar_session_clone_count = 0;
    wl_columnar_kfusion_test_clone = wl_columnar_session_clone_witness;
    int rc = col_op_k_fusion(&op, &stack, &sess);
    wl_columnar_kfusion_test_clone = NULL;
    wl_columnar_kfusion_test_before_cleanup = NULL;
    wl_columnar_kfusion_test_submit = NULL;
    kfusion_parent_session = NULL;
    kfusion_refusal_source = NULL;
    KCOHORT_CHECK(!wl_columnar_session_clone_failed
        && wl_columnar_session_clone_count == 2,
        "actual branch clone inherited peer writer authority");
    KCOHORT_CHECK(rc == EBUSY, "busy worker cleanup was not retained");
    KCOHORT_CHECK(sess.kfusion_pending_cohort != NULL,
        "pending cohort ownership was not retained");
    KCOHORT_CHECK(stack.top == 0,
        "merged output was published before worker cleanup");
    KCOHORT_CHECK(kfusion_refusal_hook_hit,
        "mixed heap/pool cleanup entries were not installed");
    KCOHORT_CHECK(kfusion_branch_array_token_attached,
        "branch filter-cache array token was not installed");
    KCOHORT_CHECK(kfusion_retained_worker_pool != NULL,
        "worker delta pool was not retained with the cohort");
    KCOHORT_CHECK(kfusion_submit_calls == 2,
        "partial submission path was not exercised");
    KCOHORT_CHECK(kfusion_registered_during_submit,
        "cohort was not registered before worker submission");
    KCOHORT_CHECK(atomic_load_explicit(&sess.compound_arena->access_gate,
        memory_order_acquire) == 2,
        "submitted worker borrow was not retained across refusal");
    KCOHORT_CHECK(kfusion_arena_reader.owner != NULL,
        "arena-backed blocker was not installed");
    KCOHORT_CHECK(kfusion_arena_owned_observed,
        "arena-backed blocker did not own arena storage");
    KCOHORT_CHECK(kfusion_refusal_token_identity
        == (uintptr_t)&kfusion_refusal_reader
        && kfusion_arena_token_identity == (uintptr_t)&kfusion_arena_reader,
        "reader token identities changed during cohort retention");
    KCOHORT_CHECK(kfusion_retained_reservation != NULL
        && atomic_load_explicit(&kfusion_retained_reservation->state,
        memory_order_acquire)
        == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED
        && kfusion_retained_reservation->bytes > 0,
        "governed heap reservation token was not retained");
    pending_charge = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    KCOHORT_CHECK(pending_charge > 0,
        "governed heap reservation was released before retry");
#ifdef WL_TEST_ALLOC_WRAP
    KCOHORT_CHECK(fail_calloc_size == sizeof(wl_columnar_retained_eval_entry_t),
        "retention unexpectedly allocated a fallback node");
#endif
    KCOHORT_CHECK(wl_columnar_kfusion_retry_pending(&sess) == EBUSY,
        "first repeated refusal did not preserve the cohort");
    KCOHORT_CHECK(wl_columnar_kfusion_retry_pending(&sess) == EBUSY,
        "second repeated refusal did not preserve the cohort");
    KCOHORT_CHECK(wl_columnar_session_cleanup_ready(&sess) == EBUSY,
        "session readiness gate ignored a pending cohort");
    KCOHORT_CHECK(sess.kfusion_pending_cohort != NULL,
        "repeated refusal lost cohort ownership");
    KCOHORT_CHECK(atomic_load_explicit(&sess.compound_arena->access_gate,
        memory_order_acquire) == 2,
        "compound arena borrow was released during repeated refusal");
    KCOHORT_CHECK(kfusion_retained_worker_pool->slot_used > 0,
        "worker pool storage was released during repeated refusal");
    KCOHORT_CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == pending_charge,
        "repeated refusal changed the exact governor charge");
#ifdef WL_TEST_ALLOC_WRAP
    KCOHORT_CHECK(fail_calloc_size == sizeof(wl_columnar_retained_eval_entry_t),
        "repeated refusal attempted retained-node allocation");
    fail_calloc_size = 0;
#endif
    KCOHORT_CHECK(col_rel_source_reader_release(&kfusion_refusal_reader) == 0,
        "reader release failed");
    KCOHORT_CHECK(wl_columnar_kfusion_retry_pending(&sess) == EBUSY,
        "arena-backed relation should still refuse after pool release");
    KCOHORT_CHECK(kfusion_retained_worker_pool->slot_used > 0,
        "worker allocator was released while arena relation remained busy");
    KCOHORT_CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == pending_charge,
        "arena refusal changed the exact governor charge");
    KCOHORT_CHECK(col_rel_source_reader_release(&kfusion_arena_reader) == 0,
        "arena reader release failed");
    KCOHORT_CHECK(wl_columnar_session_cleanup_ready(&sess) == 0,
        "public cleanup-ready retry failed");
    kfusion_retained_worker_pool = NULL;
    KCOHORT_CHECK(atomic_load_explicit(&sess.compound_arena->access_gate,
        memory_order_acquire) == 0,
        "compound arena borrow remained after cleanup");
    KCOHORT_CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == baseline_charge,
        "governed heap reservation leaked after retry");
    KCOHORT_CHECK(sess.kfusion_pending_cohort == NULL,
        "cohort remained pending after cleanup");

    /* A subsequent operation must evaluate afresh and publish one healthy
     * merged result. The alias fixture proves that result cleanup can release
     * an owner which refused from its worker stack in the same pass. */
    kfusion_alias_dependency_mode = true;
    kfusion_alias_dependency_hit = false;
    wl_columnar_kfusion_test_before_cleanup =
        kfusion_inject_mixed_cleanup_refusal;
    int reevaluate_rc = col_op_k_fusion(&op, &stack, &sess);
    wl_columnar_kfusion_test_before_cleanup = NULL;
    kfusion_alias_dependency_mode = false;
    KCOHORT_CHECK(reevaluate_rc == 0 && stack.top == 1,
        "fresh K-Fusion evaluation did not publish its merged result");
    KCOHORT_CHECK(kfusion_alias_dependency_hit,
        "result-owner alias dependency was not exercised");
    KCOHORT_CHECK(stack.items[0].rel->nrows == 1
        && col_rel_get(stack.items[0].rel, 0, 0) == 7,
        "fresh merged output was incomplete or duplicated");
    KCOHORT_CHECK(eval_stack_drain(&stack) == 0,
        "fresh merged result cleanup failed");

kfusion_cohort_cleanup:
    wl_columnar_kfusion_test_clone = NULL;
    wl_columnar_kfusion_test_before_cleanup = NULL;
    wl_columnar_kfusion_test_submit = NULL;
    kfusion_parent_session = NULL;
    kfusion_refusal_source = NULL;
    kfusion_retained_worker_pool = NULL;
    if (kfusion_refusal_reader.owner)
        (void)col_rel_source_reader_release(&kfusion_refusal_reader);
    if (kfusion_arena_reader.owner)
        (void)col_rel_source_reader_release(&kfusion_arena_reader);
    if (sess.kfusion_pending_cohort)
        (void)wl_columnar_kfusion_retry_pending(&sess);
    if (sess.wq)
        wl_workqueue_destroy(sess.wq);
    if (sess.compound_arena)
        (void)wl_compound_arena_free_checked(sess.compound_arena);
    if (sess.delta_pool) {
        (void)col_rel_pool_destroy_aliases_checked(sess.delta_pool, 0,
            sess.delta_pool->slot_used);
        (void)col_rel_pool_destroy_roots_checked(sess.delta_pool, 0,
            sess.delta_pool->slot_used);
        delta_pool_destroy(sess.delta_pool);
    }
    session_rel_free_hash(&sess);
    free(sess.rels);
    if (atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        (void)wl_columnar_memory_rollback(&sess.rels_reservation);
    if (input)
        col_rel_destroy(input);
    if (governor)
        wl_columnar_memory_governor_ref_release(governor);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef KCOHORT_CHECK
}

/* #2261: a sorted-arrangement probe that branch 0 still holds when cleanup
 * starts.  Cleanup must refuse instead of freeing the pinned entry, and the
 * pass after the probe is released must free the branch's entries. */
static col_rel_t *kfusion_sarr_source;
static col_sorted_arrangement_probe_t kfusion_sarr_probe;
static int kfusion_sarr_acquire_rc;
static uint32_t kfusion_sarr_count_seen;
static uint32_t kfusion_sarr_pins_seen;

static int
kfusion_sarr_inline_submit(wl_work_queue_t *wq, void (*work_fn)(void *ctx),
    void *ctx)
{
    (void)wq;
    work_fn(ctx);
    return 0;
}

static void
kfusion_sarr_pin_before_cleanup(wl_col_session_t *sess, eval_stack_t *stack,
    col_rel_t **results, uint32_t result_count)
{
    (void)stack;
    (void)results;
    (void)result_count;
    kfusion_sarr_acquire_rc = col_session_acquire_sorted_arrangement_probe(
        (wl_session_t *)sess, kfusion_sarr_source, 0, &kfusion_sarr_probe);
    /* Read here: on a cleanup that does not refuse, the branch session is
     * freed before col_op_k_fusion returns. */
    kfusion_sarr_count_seen = sess->sarr_count;
    kfusion_sarr_pins_seen = sess->sarr_active_pins;
}

static void
test_kfusion_cohort_refuses_pinned_sorted_arrangement(void)
{
    TEST("K-Fusion cleanup refuses a pinned branch sorted arrangement");
    const char *failure = NULL;
#define KSARR_CHECK(c, m) \
        do { if (!(c)) { failure = (m); goto kfusion_sarr_cleanup; \
             } } while (0)
    wl_col_session_t sess = { 0 };
    wl_plan_op_t branches[4][2] = { 0 };
    wl_plan_op_t *branch_ptrs[4];
    uint32_t branch_counts[4] = { 2, 2, 2, 2 };
    wl_plan_op_k_fusion_t meta = { 4, branch_ptrs, branch_counts };
    wl_plan_op_t op = { 0 };
    eval_stack_t stack;
    int rc;
    col_rel_t *input = col_rel_new_auto("input", 1);
    eval_stack_init(&stack);
    memset(&kfusion_sarr_probe, 0, sizeof(kfusion_sarr_probe));
    kfusion_sarr_acquire_rc = -1;
    kfusion_sarr_count_seen = 0;
    kfusion_sarr_pins_seen = 0;
    KSARR_CHECK(input != NULL, "input allocation failed");
    KSARR_CHECK(col_rel_append_row(input, (int64_t[]){ 7 }) == 0,
        "input append failed");
    sess.num_workers = 4;
    sess.callback_configured_workers = 4;
    sess.callback_active_workers = 1;
    sess.delta_pool = delta_pool_create(32, sizeof(col_rel_t), 16384);
    KSARR_CHECK(sess.delta_pool != NULL, "delta pool allocation failed");
    KSARR_CHECK(session_add_rel(&sess, input) == 0,
        "input registration failed");
    for (uint32_t i = 0; i < 4; i++) {
        branches[i][0].op = WL_PLAN_OP_VARIABLE;
        branches[i][0].relation_name = "input";
        branches[i][0].delta_mode = WL_DELTA_FORCE_FULL;
        branches[i][1].op = WL_PLAN_OP_CONSOLIDATE;
        branch_ptrs[i] = branches[i];
    }
    op.op = WL_PLAN_OP_K_FUSION;
    op.relation_name = "out";
    op.opaque_data = &meta;
    kfusion_sarr_source = input;
    wl_columnar_kfusion_test_submit = kfusion_sarr_inline_submit;
    wl_columnar_kfusion_test_before_cleanup = kfusion_sarr_pin_before_cleanup;
    rc = col_op_k_fusion(&op, &stack, &sess);
    wl_columnar_kfusion_test_submit = NULL;
    wl_columnar_kfusion_test_before_cleanup = NULL;
    KSARR_CHECK(kfusion_sarr_acquire_rc == 0,
        "branch sorted-arrangement probe was not acquired");
    KSARR_CHECK(kfusion_sarr_count_seen == 1 && kfusion_sarr_pins_seen == 1,
        "branch did not own exactly one pinned sorted arrangement");
    KSARR_CHECK(rc == EBUSY && sess.kfusion_pending_cohort != NULL,
        "cleanup freed a cohort with a pinned sorted arrangement");
    KSARR_CHECK(wl_columnar_kfusion_retry_pending(&sess) == EBUSY
        && sess.kfusion_pending_cohort != NULL,
        "retry freed a cohort with a pinned sorted arrangement");
    KSARR_CHECK(col_sorted_arrangement_probe_release(&kfusion_sarr_probe)
        == 0, "branch sorted-arrangement probe release failed");
    KSARR_CHECK(wl_columnar_kfusion_retry_pending(&sess) == 0
        && sess.kfusion_pending_cohort == NULL,
        "retry after the probe release did not complete cleanup");
    KSARR_CHECK(eval_stack_drain(&stack) == 0,
        "merged result cleanup failed");

kfusion_sarr_cleanup:
    wl_columnar_kfusion_test_submit = NULL;
    wl_columnar_kfusion_test_before_cleanup = NULL;
    kfusion_sarr_source = NULL;
    if (kfusion_sarr_probe.active) {
        /* The probe's session is the branch: release through it only while
         * the cohort still exists. */
        if (sess.kfusion_pending_cohort)
            (void)col_sorted_arrangement_probe_release(&kfusion_sarr_probe);
        else if (kfusion_sarr_probe.source_reader.owner)
            (void)col_rel_source_reader_release(
                &kfusion_sarr_probe.source_reader);
        memset(&kfusion_sarr_probe, 0, sizeof(kfusion_sarr_probe));
    }
    if (sess.kfusion_pending_cohort)
        (void)wl_columnar_kfusion_retry_pending(&sess);
    (void)eval_stack_drain(&stack);
    if (sess.wq)
        wl_workqueue_destroy(sess.wq);
    if (sess.delta_pool) {
        (void)col_rel_pool_destroy_aliases_checked(sess.delta_pool, 0,
            sess.delta_pool->slot_used);
        (void)col_rel_pool_destroy_roots_checked(sess.delta_pool, 0,
            sess.delta_pool->slot_used);
        delta_pool_destroy(sess.delta_pool);
    }
    session_rel_free_hash(&sess);
    free(sess.rels);
    if (atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        (void)wl_columnar_memory_rollback(&sess.rels_reservation);
    if (input)
        col_rel_destroy(input);
    if (failure) {
        FAIL(failure);
        return;
    }
    PASS();
#undef KSARR_CHECK
}

static bool map_dispose_hook_hit;
static wl_columnar_source_access_reader_t map_dispose_reader;

static void
map_dispose_refusal_hook(eval_stack_t *stack, eval_entry_t *entry)
{
    col_rel_t *heap = NULL;
    (void)stack;
    if (map_dispose_hook_hit || !entry->owned || !entry->rel)
        return;
    if (col_rel_deep_copy(entry->rel, &heap, NULL) != 0)
        return;
    col_rel_destroy(entry->rel);
    entry->rel = heap;
    map_dispose_hook_hit = true;
    (void)col_rel_source_reader_acquire(entry->rel, &map_dispose_reader);
}

static void
test_map_input_cleanup_retry(void)
{
    TEST("MAP retains reader-busy input for exact retry");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t project[] = { 0 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_MAP, .project_count = 1,
          .project_indices = project }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t values[] = { 7, 42 };
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
#define MAP_CHECK(c, m) do { if (!(c)) { failure = (m); goto map_cleanup; \
                             } } while (0)
    map_dispose_hook_hit = false;
    memset(&map_dispose_reader, 0, sizeof(map_dispose_reader));
#ifdef WL_SESSION_TEST_HOOKS
    wl_columnar_ops_test_before_map_dispose = map_dispose_refusal_hook;
#endif
    MAP_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1, &session) == 0,
        "MAP session");
    MAP_CHECK(wl_session_insert(session, "input", values, 2, 1) == 0,
        "MAP input");
    MAP_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && tuples.count == 0 && map_dispose_hook_hit,
        "MAP refusal");
    MAP_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && tuples.count == 0, "MAP repeated refusal");
    MAP_CHECK(col_rel_source_reader_release(&map_dispose_reader) == 0,
        "MAP reader release");
    memset(&tuples, 0, sizeof(tuples));
    MAP_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == 2
        && has_tuple(&tuples, "output", (int64_t[]){ 7 }, 1)
        && has_tuple(&tuples, "output", (int64_t[]){ 42 }, 1),
        "MAP retry");
map_cleanup:
#ifdef WL_SESSION_TEST_HOOKS
    wl_columnar_ops_test_before_map_dispose = NULL;
#endif
    if (map_dispose_reader.owner)
        (void)col_rel_source_reader_release(&map_dispose_reader);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef MAP_CHECK
}
#endif

static void
test_map_entry_storage_modes(void)
{
    TEST("MAP preserves heap/pool/arena entries and lower metadata");
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output" };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1 };
    wl_plan_op_t map_op = { .op = WL_PLAN_OP_MAP, .project_count = 1 };
    wl_session_t *session = NULL;
    const char *failure = NULL;
    eval_stack_t stack;
    eval_stack_init(&stack);
    wl_columnar_source_access_reader_t active_reader = { 0 };
    col_rel_t *unstacked_input = NULL;
    col_rel_t *unowned_cleanup = NULL;
#define STORAGE_CHECK(c, m) \
        do { if (!(c)) { failure = (m); goto map_storage_cleanup; } } while (0)
    STORAGE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "MAP storage session");
    wl_col_session_t *coord = COL_SESSION(session);
    for (unsigned mode = 0; mode < 3; mode++) {
        eval_stack_init(&stack);
        memset(&active_reader, 0, sizeof(active_reader));
        unstacked_input = NULL;
        col_rel_t *input = mode == 0 ? col_rel_new_auto("heap", 1)
            : col_rel_pool_new_auto(coord->delta_pool,
                mode == 2 ? coord->eval_arena : NULL, "owned", 1);
        STORAGE_CHECK(input, "MAP storage relation");
        unstacked_input = input;
        int64_t value = 42;
        STORAGE_CHECK(col_rel_append_row(input, &value) == 0,
            "MAP storage rows");
        for (unsigned lower_idx = 0; lower_idx < COL_STACK_MAX - 1;
            lower_idx++) {
            col_rel_t *lower = col_rel_new_auto("lower", 1);
            int64_t lower_value = (int64_t)lower_idx;
            STORAGE_CHECK(lower, "MAP storage lower relation");
            if (col_rel_append_row(lower, &lower_value) != 0
                || eval_stack_push(&stack, lower, true) != 0) {
                col_rel_destroy(lower);
                failure = "MAP storage stack";
                goto map_storage_cleanup;
            }
            if (lower_idx == 0) {
                stack.items[0].seg_boundaries =
                    malloc(2 * sizeof(uint32_t));
                STORAGE_CHECK(stack.items[0].seg_boundaries,
                    "MAP lower metadata");
                stack.items[0].seg_count = 1;
                stack.items[0].seg_boundaries[0] = 0;
                stack.items[0].seg_boundaries[1] = 1;
            }
        }
        STORAGE_CHECK(eval_stack_push(&stack, input, true) == 0,
            "MAP storage input stack");
        unstacked_input = NULL;
        stack.items[COL_STACK_MAX - 1].seg_boundaries =
            malloc(3 * sizeof(uint32_t));
        STORAGE_CHECK(stack.items[COL_STACK_MAX - 1].seg_boundaries,
            "MAP input metadata");
        stack.items[COL_STACK_MAX - 1].seg_count = 2;
        stack.items[COL_STACK_MAX - 1].seg_boundaries[0] = 0;
        stack.items[COL_STACK_MAX - 1].seg_boundaries[1] = 1;
        stack.items[COL_STACK_MAX - 1].seg_boundaries[2] = 1;
        uint32_t *input_segments =
            stack.items[COL_STACK_MAX - 1].seg_boundaries;
        uint32_t *lower_segments = stack.items[0].seg_boundaries;
        STORAGE_CHECK(col_rel_source_reader_acquire(input, &active_reader) == 0,
            "MAP storage reader");
        col_rel_t *held = input;
        STORAGE_CHECK(col_op_map(&map_op, &stack, coord) == EBUSY
            && stack.top == COL_STACK_MAX &&
            stack.items[COL_STACK_MAX - 1].rel == held
            && stack.items[COL_STACK_MAX - 1].seg_boundaries == input_segments
            && stack.items[COL_STACK_MAX - 1].seg_count == 2
            && stack.items[COL_STACK_MAX - 1].seg_boundaries[1] == 1
            && stack.items[0].seg_boundaries == lower_segments,
            "MAP storage refusal");
        STORAGE_CHECK(col_op_map(&map_op, &stack, coord) == EBUSY
            && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel == held
            && stack.items[COL_STACK_MAX - 1].seg_boundaries == input_segments,
            "MAP storage repeated refusal");
        STORAGE_CHECK(col_rel_source_reader_release(&active_reader) == 0,
            "MAP storage release");
        STORAGE_CHECK(col_op_map(&map_op, &stack, coord) == 0
            && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel != held
            && stack.items[COL_STACK_MAX - 1].rel->nrows == 1
            && col_rel_get(stack.items[COL_STACK_MAX - 1].rel, 0, 0) == 42,
            "MAP storage retry");
        STORAGE_CHECK(eval_stack_drain(&stack) == 0, "MAP storage drain");
    }
    eval_stack_init(&stack);
    col_rel_t *borrowed = col_rel_new_auto("borrowed", 1);
    STORAGE_CHECK(borrowed, "MAP borrowed relation");
    unowned_cleanup = borrowed;
    int64_t borrowed_value = 99;
    STORAGE_CHECK(col_rel_append_row(borrowed, &borrowed_value) == 0
        && eval_stack_push(&stack, borrowed, false) == 0,
        "MAP borrowed stack");
    stack.items[0].seg_boundaries = malloc(2 * sizeof(uint32_t));
    STORAGE_CHECK(stack.items[0].seg_boundaries, "MAP borrowed metadata");
    stack.items[0].seg_count = 1;
    stack.items[0].seg_boundaries[0] = 0;
    stack.items[0].seg_boundaries[1] = 1;
    STORAGE_CHECK(col_rel_source_reader_acquire(borrowed, &active_reader) == 0,
        "MAP borrowed reader");
    STORAGE_CHECK(col_op_map(&map_op, &stack, coord) == 0
        && stack.top == 1 && stack.items[0].rel->nrows == 1
        && col_rel_get(stack.items[0].rel, 0, 0) == 99,
        "MAP borrowed cleanup");
    STORAGE_CHECK(col_rel_source_reader_release(&active_reader) == 0,
        "MAP borrowed release");
    col_rel_destroy(borrowed);
    unowned_cleanup = NULL;
    STORAGE_CHECK(eval_stack_drain(&stack) == 0, "MAP borrowed drain");
    eval_stack_init(&stack);
    col_rel_t *error_input = col_rel_new_auto("error_input", 1);
    STORAGE_CHECK(error_input, "MAP error relation");
    unstacked_input = error_input;
    int64_t error_value = 11;
    STORAGE_CHECK(col_rel_append_row(error_input, &error_value) == 0
        && eval_stack_push(&stack, error_input, true) == 0,
        "MAP error stack");
    unstacked_input = NULL;
    uint8_t bad_expr[] = { WL_PLAN_EXPR_EXTENSION_CALL, 0 };
    wl_plan_expr_buffer_t map_expr = { bad_expr, sizeof(bad_expr) };
    wl_plan_op_t error_op = { .op = WL_PLAN_OP_MAP, .project_count = 1,
                              .map_exprs = &map_expr, .map_expr_count = 1 };
    STORAGE_CHECK(col_rel_source_reader_acquire(error_input,
        &active_reader) == 0,
        "MAP error reader");
    STORAGE_CHECK(col_op_map(&error_op, &stack, coord) == EBUSY
        && stack.top == 1 && stack.items[0].rel == error_input,
        "MAP error refusal precedence");
    STORAGE_CHECK(col_rel_source_reader_release(&active_reader) == 0,
        "MAP error release");
    STORAGE_CHECK(col_op_map(&error_op, &stack, coord)
        == WL_COLUMNAR_EXPR_EXTENSION_MALFORMED && stack.top == 0,
        "MAP error retry");
#ifdef WL_SESSION_TEST_HOOKS
    eval_stack_init(&stack);
    col_rel_t *alloc_input = col_rel_new_auto("alloc_input", 1);
    STORAGE_CHECK(alloc_input, "MAP allocation relation");
    unstacked_input = alloc_input;
    STORAGE_CHECK(col_rel_append_row(alloc_input, &error_value) == 0
        && eval_stack_push(&stack, alloc_input, true) == 0,
        "MAP allocation stack");
    unstacked_input = NULL;
    STORAGE_CHECK(col_rel_source_reader_acquire(alloc_input,
        &active_reader) == 0, "MAP allocation reader");
    wl_columnar_ops_test_map_fail_output_alloc = true;
    wl_plan_op_t alloc_op = { .op = WL_PLAN_OP_MAP, .project_count = 1 };
    STORAGE_CHECK(col_op_map(&alloc_op, &stack, coord) == EBUSY
        && stack.top == 1 && stack.items[0].rel == alloc_input,
        "MAP allocation refusal precedence");
    STORAGE_CHECK(col_rel_source_reader_release(&active_reader) == 0,
        "MAP allocation release");
    STORAGE_CHECK(col_op_map(&alloc_op, &stack, coord) == ENOMEM
        && stack.top == 0, "MAP allocation retry");
    wl_columnar_ops_test_map_fail_output_alloc = false;
#endif
map_storage_cleanup:
#ifdef WL_SESSION_TEST_HOOKS
    wl_columnar_ops_test_map_fail_output_alloc = false;
#endif
    if (active_reader.owner)
        (void)col_rel_source_reader_release(&active_reader);
    (void)eval_stack_drain(&stack);
    if (unstacked_input)
        col_rel_destroy(unstacked_input);
    if (unowned_cleanup)
        col_rel_destroy(unowned_cleanup);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef STORAGE_CHECK
}

#ifdef WL_SESSION_TEST_HOOKS
static bool reduce_dispose_hook_hit;
static wl_columnar_source_access_reader_t reduce_dispose_reader;

static void
reduce_dispose_refusal_hook(eval_stack_t *stack, eval_entry_t *entry)
{
    col_rel_t *heap = NULL;
    (void)stack;
    if (reduce_dispose_hook_hit || !entry->owned || !entry->rel)
        return;
    if (col_rel_deep_copy(entry->rel, &heap, NULL) != 0)
        return;
    col_rel_destroy(entry->rel);
    entry->rel = heap;
    reduce_dispose_hook_hit = true;
    (void)col_rel_source_reader_acquire(entry->rel, &reduce_dispose_reader);
}

static void
test_reduce_input_cleanup_retry(void)
{
    TEST("REDUCE retains reader-busy input for exact retry");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_REDUCE, .aggregate_index = 0,
          .agg_fn = WIRELOG_AGG_COUNT }
    };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = ops, .op_count = 3 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t values[] = { 7, 42 };
    tuple_collector_t tuples = { 0 };
    const char *failure = NULL;
#define REDUCE_CHECK(c, m) \
        do { if (!(c)) { failure = (m); goto reduce_cleanup; } } while (0)
    reduce_dispose_hook_hit = false;
    memset(&reduce_dispose_reader, 0, sizeof(reduce_dispose_reader));
    wl_columnar_ops_test_before_reduce_dispose = reduce_dispose_refusal_hook;
    REDUCE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0,
        "REDUCE session");
    REDUCE_CHECK(wl_session_insert(session, "input", values, 2, 1) == 0,
        "REDUCE input");
    REDUCE_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && tuples.count == 0 && reduce_dispose_hook_hit,
        "REDUCE refusal");
    REDUCE_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == EBUSY
        && tuples.count == 0, "REDUCE repeated refusal");
    REDUCE_CHECK(col_rel_source_reader_release(&reduce_dispose_reader) == 0,
        "REDUCE reader release");
    memset(&tuples, 0, sizeof(tuples));
    REDUCE_CHECK(wl_session_snapshot(session, collect_tuple, &tuples) == 0
        && tuples.count == 1 && has_tuple(&tuples, "output",
        (int64_t[]){ 2 }, 1), "REDUCE retry");
reduce_cleanup:
    wl_columnar_ops_test_before_reduce_dispose = NULL;
    if (reduce_dispose_reader.owner)
        (void)col_rel_source_reader_release(&reduce_dispose_reader);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef REDUCE_CHECK
}

static void
test_reduce_entry_storage_modes(void)
{
    TEST("REDUCE preserves heap/pool/arena entries and error precedence");
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output" };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1 };
    wl_plan_op_t reduce_op = { .op = WL_PLAN_OP_REDUCE,
                               .aggregate_index = 0,
                               .agg_fn = WIRELOG_AGG_COUNT };
    wl_session_t *session = NULL;
    const char *failure = NULL;
    eval_stack_t stack;
    eval_stack_init(&stack);
    wl_columnar_source_access_reader_t reader = { 0 };
    col_rel_t *unstacked = NULL, *unowned = NULL;
#define REDUCE_STORAGE_CHECK(c, m) \
        do { if (!(c)) { failure = (m); goto reduce_storage_cleanup; \
             } } while (0)
    REDUCE_STORAGE_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "REDUCE storage session");
    wl_col_session_t *coord = COL_SESSION(session);
    for (unsigned mode = 0; mode < 3; mode++) {
        eval_stack_init(&stack);
        memset(&reader, 0, sizeof(reader));
        unstacked = NULL;
        col_rel_t *input = mode == 0 ? col_rel_new_auto("heap", 1)
            : col_rel_pool_new_auto(coord->delta_pool,
                mode == 2 ? coord->eval_arena : NULL, "owned", 1);
        REDUCE_STORAGE_CHECK(input, "REDUCE storage relation");
        unstacked = input;
        int64_t value = 42;
        REDUCE_STORAGE_CHECK(col_rel_append_row(input, &value) == 0,
            "REDUCE storage row");
        for (unsigned lower_idx = 0; lower_idx < COL_STACK_MAX - 1;
            lower_idx++) {
            col_rel_t *lower = col_rel_new_auto("lower", 1);
            int64_t lower_value = (int64_t)lower_idx;
            REDUCE_STORAGE_CHECK(lower, "REDUCE lower relation");
            if (col_rel_append_row(lower, &lower_value) != 0
                || eval_stack_push(&stack, lower, true) != 0) {
                col_rel_destroy(lower);
                failure = "REDUCE lower stack";
                goto reduce_storage_cleanup;
            }
            if (lower_idx == 0) {
                stack.items[0].seg_boundaries =
                    malloc(2 * sizeof(uint32_t));
                REDUCE_STORAGE_CHECK(stack.items[0].seg_boundaries,
                    "REDUCE lower metadata");
                stack.items[0].seg_count = 1;
                stack.items[0].seg_boundaries[0] = 0;
                stack.items[0].seg_boundaries[1] = 1;
            }
        }
        REDUCE_STORAGE_CHECK(eval_stack_push(&stack, input, true) == 0,
            "REDUCE input stack");
        unstacked = NULL;
        stack.items[COL_STACK_MAX - 1].seg_boundaries =
            malloc(3 * sizeof(uint32_t));
        REDUCE_STORAGE_CHECK(stack.items[COL_STACK_MAX - 1].seg_boundaries,
            "REDUCE input metadata");
        stack.items[COL_STACK_MAX - 1].seg_count = 2;
        stack.items[COL_STACK_MAX - 1].seg_boundaries[0] = 0;
        stack.items[COL_STACK_MAX - 1].seg_boundaries[1] = 1;
        stack.items[COL_STACK_MAX - 1].seg_boundaries[2] = 1;
        uint32_t *input_segments = stack.items[COL_STACK_MAX -
                1].seg_boundaries;
        REDUCE_STORAGE_CHECK(col_rel_source_reader_acquire(input, &reader) == 0,
            "REDUCE storage reader");
        col_rel_t *held = input;
        REDUCE_STORAGE_CHECK(col_op_reduce(&reduce_op, &stack, coord) == EBUSY
            && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel == held
            && stack.items[COL_STACK_MAX - 1].seg_boundaries == input_segments,
            "REDUCE storage refusal");
        REDUCE_STORAGE_CHECK(col_op_reduce(&reduce_op, &stack, coord) == EBUSY
            && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel == held,
            "REDUCE storage repeated refusal");
        REDUCE_STORAGE_CHECK(col_rel_source_reader_release(&reader) == 0,
            "REDUCE storage release");
        REDUCE_STORAGE_CHECK(col_op_reduce(&reduce_op, &stack, coord) == 0
            && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel != held
            && col_rel_get(stack.items[COL_STACK_MAX - 1].rel, 0, 0) == 1,
            "REDUCE storage retry");
        REDUCE_STORAGE_CHECK(eval_stack_drain(&stack) == 0,
            "REDUCE storage drain");
    }
    eval_stack_init(&stack);
    col_rel_t *borrowed = col_rel_new_auto("borrowed", 1);
    REDUCE_STORAGE_CHECK(borrowed, "REDUCE borrowed relation");
    unowned = borrowed;
    int64_t borrowed_value = 99;
    REDUCE_STORAGE_CHECK(col_rel_append_row(borrowed, &borrowed_value) == 0
        && eval_stack_push(&stack, borrowed, false) == 0,
        "REDUCE borrowed stack");
    stack.items[0].seg_boundaries = malloc(2 * sizeof(uint32_t));
    REDUCE_STORAGE_CHECK(stack.items[0].seg_boundaries,
        "REDUCE borrowed metadata");
    stack.items[0].seg_count = 1;
    stack.items[0].seg_boundaries[0] = 0;
    stack.items[0].seg_boundaries[1] = 1;
    REDUCE_STORAGE_CHECK(col_rel_source_reader_acquire(borrowed, &reader) == 0,
        "REDUCE borrowed reader");
    REDUCE_STORAGE_CHECK(col_op_reduce(&reduce_op, &stack, coord) == 0
        && stack.top == 1 && col_rel_get(stack.items[0].rel, 0, 0) == 1,
        "REDUCE borrowed cleanup");
    REDUCE_STORAGE_CHECK(col_rel_source_reader_release(&reader) == 0,
        "REDUCE borrowed release");
    col_rel_destroy(borrowed);
    unowned = NULL;
    REDUCE_STORAGE_CHECK(eval_stack_drain(&stack) == 0,
        "REDUCE borrowed drain");
    eval_stack_init(&stack);
    col_rel_t *error_input = col_rel_new_auto("error", 1);
    REDUCE_STORAGE_CHECK(error_input, "REDUCE error relation");
    unstacked = error_input;
    REDUCE_STORAGE_CHECK(col_rel_append_row(error_input, &borrowed_value) == 0
        && eval_stack_push(&stack, error_input, true) == 0,
        "REDUCE error stack");
    unstacked = NULL;
    uint8_t bad_expr[] = { WL_PLAN_EXPR_EXTENSION_CALL, 0 };
    wl_plan_expr_buffer_t expr = { bad_expr, sizeof(bad_expr) };
    wl_plan_op_t error_op = reduce_op;
    error_op.agg_fn = WIRELOG_AGG_SUM;
    error_op.agg_expr = expr;
    REDUCE_STORAGE_CHECK(col_rel_source_reader_acquire(error_input,
        &reader) == 0,
        "REDUCE error reader");
    REDUCE_STORAGE_CHECK(col_op_reduce(&error_op, &stack, coord) == EBUSY
        && stack.top == 1, "REDUCE error refusal");
    REDUCE_STORAGE_CHECK(col_rel_source_reader_release(&reader) == 0,
        "REDUCE error release");
    int reduce_error_rc = col_op_reduce(&error_op, &stack, coord);
    REDUCE_STORAGE_CHECK(reduce_error_rc
        == ERANGE && stack.top == 0,
        "REDUCE error retry");
#ifdef WL_SESSION_TEST_HOOKS
    eval_stack_init(&stack);
    col_rel_t *alloc_input = col_rel_new_auto("alloc", 1);
    REDUCE_STORAGE_CHECK(alloc_input, "REDUCE allocation relation");
    unstacked = alloc_input;
    REDUCE_STORAGE_CHECK(col_rel_append_row(alloc_input, &borrowed_value) == 0
        && eval_stack_push(&stack, alloc_input, true) == 0,
        "REDUCE allocation stack");
    unstacked = NULL;
    REDUCE_STORAGE_CHECK(col_rel_source_reader_acquire(alloc_input,
        &reader) == 0,
        "REDUCE allocation reader");
    wl_columnar_ops_test_reduce_fail_output_alloc = true;
    REDUCE_STORAGE_CHECK(col_op_reduce(&reduce_op, &stack, coord) == EBUSY
        && stack.top == 1, "REDUCE allocation refusal");
    REDUCE_STORAGE_CHECK(col_rel_source_reader_release(&reader) == 0,
        "REDUCE allocation release");
    REDUCE_STORAGE_CHECK(col_op_reduce(&reduce_op, &stack, coord) == ENOMEM
        && stack.top == 0, "REDUCE allocation retry");
#endif
reduce_storage_cleanup:
#ifdef WL_SESSION_TEST_HOOKS
    wl_columnar_ops_test_reduce_fail_output_alloc = false;
#endif
    if (reader.owner)
        (void)col_rel_source_reader_release(&reader);
    (void)eval_stack_drain(&stack);
    if (unstacked)
        col_rel_destroy(unstacked);
    if (unowned)
        col_rel_destroy(unowned);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef REDUCE_STORAGE_CHECK
}
#endif

static wl_atomic_u64 promotion_worker_mask;
static wl_atomic_u64 promotion_worker_error;

/* Observe the actual worker result before publication, and attach a governed
 * timestamp allocation to model the managed FILTER caller migration. */
static void
make_worker_filter_result_governed(wl_col_session_t *sess,
    eval_stack_t *stack, eval_entry_t *result)
{
    (void)stack;
    if (!sess->coordinator || !result->rel || !result->owned)
        return;
    if (!result->rel->pool_owned
        || col_rel_attach_memory_governor(result->rel,
        sess->memory_governor) != 0
        || col_rel_enable_timestamps(result->rel) != 0
        || result->rel->retained_reserved_bytes == 0)
        atomic_store_explicit(&promotion_worker_error, 1, memory_order_release);
    record_actual_worker(&promotion_worker_mask, sess->worker_id);
}

static void
test_governed_worker_filter_publication(uint32_t workers)
{
    atomic_store_explicit(&promotion_worker_mask, 0, memory_order_release);
    atomic_store_explicit(&promotion_worker_error, 0, memory_order_release);
    wl_columnar_eval_serial_test_after_plan =
        make_worker_filter_result_governed;
    test_final_normalization(workers, 1, 5);
    wl_columnar_eval_serial_test_after_plan = NULL;
    TEST("actual governed worker FILTER publication route");
    if (atomic_load_explicit(&promotion_worker_error, memory_order_acquire) != 0
        || atomic_load_explicit(&promotion_worker_mask, memory_order_acquire)
        != ((UINT64_C(1) << workers) - 1)) {
        FAIL("governed worker publication witness");
        return;
    }
    PASS();
}

static void
test_governed_pool_publication(unsigned mode)
{
    TEST("governed pool publication transfers and restores token ownership");
    const char *failure = NULL;
    wl_columnar_memory_governor_ref_t *ref = enforcing_governor(1u << 20);
    delta_pool_t *pool = NULL;
    col_rel_t *source = col_rel_new_auto("source", 1), *candidate = NULL;
    col_rel_t *old = NULL;
    wl_col_session_t sess = { 0 };
    wl_columnar_source_access_reader_t reader = { 0 };
    bool held = false, published = false;
#define PROMOTE_CHECK(c, m) do { if (!(c)) { failure = m; goto cleanup; \
                                 } } while (0)
    PROMOTE_CHECK(ref && source, "setup");
    const col_rel_logical_col_t logical = {
        WIRELOG_COMPOUND_KIND_SIDE, 2u, 1u
    };
    PROMOTE_CHECK(col_rel_apply_compound_schema(source, &logical, 1u) == 0,
        "compound source setup");
    pool = delta_pool_create_managed(2, sizeof(col_rel_t), 64,
            wl_columnar_memory_governor_ref_get(ref));
    PROMOTE_CHECK(pool, "managed pool");
    candidate = wl_columnar_relation_pool_new_like_governed(pool, "output",
            source, ref);
    int64_t row = 42;
    PROMOTE_CHECK(candidate && candidate->pool_owned
        && col_rel_append_row(candidate, &row) == 0
        && col_rel_enable_timestamps(candidate) == 0, "governed result");
    candidate->timestamps[0] = (col_delta_timestamp_t){
        .iteration = 11, .stratum = 12, .worker = 13, .multiplicity = -3
    };
    uint64_t bytes = candidate->retained_reserved_bytes;
    uint64_t metadata_bytes = candidate->metadata_reserved_bytes;
    uint64_t pool_name_bytes = candidate->pool_name_reserved_bytes;
    uint32_t *map = candidate->compound_arity_map;
    uint64_t reserved = reserved_on(ref);
    uint64_t identity = candidate->relation_identity;
    int64_t **columns = candidate->columns;
    col_delta_timestamp_t *timestamps = candidate->timestamps;
    if (mode == 1) {
        old = col_rel_new_auto("output", 1);
        PROMOTE_CHECK(old && session_add_rel(&sess, old) == 0,
            "old registration");
        PROMOTE_CHECK(col_rel_source_reader_acquire(old, &reader) == 0,
            "old reader");
        held = true;
    }
#ifdef WL_TEST_ALLOC_WRAP
    if (mode == 2) fail_calloc_size = sizeof(col_rel_t);
    if (mode == 3) fail_malloc_size = 16 * sizeof(col_rel_t *);
#endif
    if (mode == 4)
        atomic_store_explicit(&candidate->retained_reservation.state,
            WL_COLUMNAR_MEMORY_RESERVATION_REPLACING, memory_order_release);
    int rc = session_add_rel(&sess, candidate);
    if (mode == 4)
        atomic_store_explicit(&candidate->retained_reservation.state,
            WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED, memory_order_release);
    if (mode != 0) {
        PROMOTE_CHECK(rc == ((mode == 1 || mode == 4) ? EBUSY : ENOMEM),
            "publication failure");
#ifdef WL_TEST_ALLOC_WRAP
        PROMOTE_CHECK(fail_calloc_size == 0 && fail_malloc_size == 0,
            "fault hit");
#endif
        PROMOTE_CHECK(candidate->pool_owned && candidate->columns == columns
            && candidate->timestamps == timestamps
            && candidate->compound_arity_map == map
            && candidate->compound_arity_len == 1
            && candidate->metadata_reserved_bytes == metadata_bytes
            && candidate->pool_name_reserved_bytes == pool_name_bytes
            && candidate->pool_name_reservation.bytes == pool_name_bytes
            && atomic_load_explicit(
                &candidate->pool_name_reservation.owner_bits,
                memory_order_acquire) == (uintptr_t)candidate
            && atomic_load_explicit(&candidate->metadata_reservation.owner_bits,
            memory_order_acquire) == (uintptr_t)candidate
            && candidate->relation_identity == identity
            && candidate->retained_reserved_bytes == bytes
            && candidate->retained_reservation.identity ==
            &candidate->retained_reservation
            && atomic_load_explicit(&candidate->retained_reservation.owner_bits,
            memory_order_acquire) == (uintptr_t)candidate
            && candidate->retained_reservation.bytes == bytes
            && reserved_on(ref) == reserved,
            "rollback retains owner and charge");
        if (held) {
            PROMOTE_CHECK(session_add_rel(&sess, candidate) == EBUSY
                && reserved_on(ref) == reserved, "repeated refusal");
            PROMOTE_CHECK(col_rel_source_reader_release(&reader) == 0,
                "release");
            held = false;
        }
        rc = session_add_rel(&sess, candidate);
    }
    PROMOTE_CHECK(rc == 0, "publication retry");
    published = true;
    col_rel_t *result = session_find_rel(&sess, "output");
    PROMOTE_CHECK(result && result != candidate && !result->pool_owned
        && result->memory_governor == ref && result->columns == columns
        && result->timestamps == timestamps &&
        result->compound_arity_map == map
        && result->compound_arity_len == 1
        && result->metadata_reserved_bytes == metadata_bytes
        && atomic_load_explicit(&result->metadata_reservation.owner_bits,
        memory_order_acquire) == (uintptr_t)result
        && result->relation_identity == identity
        && result->retained_reservation.identity ==
        &result->retained_reservation
        && atomic_load_explicit(&result->retained_reservation.owner_bits,
        memory_order_acquire) == (uintptr_t)result
        && result->retained_reserved_bytes == bytes
        && result->descriptor_reserved_bytes > 0
        && result->pool_name_reserved_bytes == 0
        && reserved_on(ref) == reserved + result->descriptor_reserved_bytes
        - pool_name_bytes
        && candidate->memory_governor == NULL
        && candidate->retained_reserved_bytes == 0
        && result->timestamps[0].multiplicity == -3,
        "heap owns unchanged payload and token");
cleanup:
#ifdef WL_TEST_ALLOC_WRAP
    fail_calloc_size = fail_malloc_size = 0;
#endif
    if (held) (void)col_rel_source_reader_release(&reader);
    if (!published) col_rel_destroy(candidate);
    for (uint32_t i = 0; i < sess.nrels; i++) col_rel_destroy(sess.rels[i]);
    free(sess.rels);
    if (atomic_load_explicit(&sess.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        (void)wl_columnar_memory_rollback(&sess.rels_reservation);
    session_rel_free_hash(&sess);
    col_rel_destroy(source);
    delta_pool_destroy(pool);
    if (ref) {
        if (reserved_on(ref) != 0) failure = "reservation leak";
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef PROMOTE_CHECK
}

static void
test_ungoverned_pool_payload_promotion(void)
{
    TEST("ungoverned pool payload promotion admits exact image and rolls back");
    const char *failure = NULL;
    const char *name = "pool-payload";
    wl_columnar_memory_governor_ref_t *ref = enforcing_governor(1u << 20);
    delta_pool_t *pool = delta_pool_create(2, sizeof(col_rel_t), 4096);
    wl_col_session_t sess = { 0 };
    col_rel_t *source = pool ? col_rel_pool_new_auto(pool, NULL, name,
            1) : NULL;
    col_rel_t *candidate = NULL;
    wl_columnar_source_access_reader_t reader = { 0 };
    bool reader_held = false, published = false;
#define POOL_PAYLOAD_CHECK(c, m) do { if (!(c)) { failure = m; goto cleanup; } \
} while (0)
    POOL_PAYLOAD_CHECK(ref && source && source->pool_owned, "setup");
    sess.memory_governor = ref;
    sess.rel_cap = 1;
    sess.rels = calloc(1, sizeof(*sess.rels));
    POOL_PAYLOAD_CHECK(sess.rels, "registry allocation");
    wl_columnar_memory_reservation_init(&sess.rels_reservation);
    POOL_PAYLOAD_CHECK(wl_columnar_memory_reserve_checked(
            wl_columnar_memory_governor_ref_get(ref), sizeof(*sess.rels),
            &sess.rels_reservation) == WL_COLUMNAR_MEMORY_ADMISSION_OK
        && wl_columnar_memory_commit(&sess.rels_reservation, &sess),
        "registry admission");
    for (int64_t i = 0; i < 513; i++)
        POOL_PAYLOAD_CHECK(col_rel_append_row(source, &i) == 0,
            "populate pool payload");
    POOL_PAYLOAD_CHECK(source->capacity == 1024 && !source->row_scratch,
        "physical source shape");
    source->nrows = 1;
    source->dedup_slots = calloc(4u, sizeof(uint64_t));
    POOL_PAYLOAD_CHECK(source->dedup_slots, "pool dedup setup");
    source->dedup_slots[1] = 1u;
    source->dedup_cap = 4;
    source->dedup_count = 1;
    uint64_t *source_dedup = source->dedup_slots;
    uint64_t physical = 0;
    POOL_PAYLOAD_CHECK(col_rel_retained_live_bytes(source, &physical),
        "source payload shape");
    uint64_t expected_payload = physical + sizeof(int64_t);
    uint64_t baseline = reserved_on(ref);
    uint64_t exact = baseline + sizeof(col_rel_t) + strlen(name) + 1u
        + test_auto_metadata_bytes(1) + expected_payload
        + 4u * sizeof(uint64_t);
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    int64_t **columns = source->columns;
    atomic_store_explicit(&governor->usable_bytes, exact - 1u,
        memory_order_release);
    POOL_PAYLOAD_CHECK(session_add_rel(&sess, source) == ENOSPC
        && source->columns == columns && source->row_scratch == NULL
        && source->memory_governor == NULL
        && source->retained_reserved_bytes == 0
        && source->dedup_slots == source_dedup
        && source->dedup_reserved_bytes == 0
        && !source->memory_budget_denial_pending
        && reserved_on(ref) == baseline,
        "one-byte payload denial restores pool source");
    atomic_store_explicit(&governor->usable_bytes, exact,
        memory_order_release);
    POOL_PAYLOAD_CHECK(session_add_rel(&sess, source) == 0,
        "exact payload retry");
    published = true;
    col_rel_t *heap = session_find_rel(&sess, name);
    POOL_PAYLOAD_CHECK(heap && heap != source && heap->columns == columns
        && heap->row_scratch && heap->retained_reserved_bytes
        == expected_payload && heap->retained_reservation.bytes
        == expected_payload && reserved_on(ref) == exact,
        "published heap owns exact payload");
    POOL_PAYLOAD_CHECK(heap->dedup_slots == source_dedup
        && heap->dedup_reserved_bytes == 4u * sizeof(uint64_t),
        "promoted heap owns transferred dedup token");
    atomic_store_explicit(&governor->usable_bytes, 1u << 20,
        memory_order_release);
    POOL_PAYLOAD_CHECK(col_rel_compact(heap) == 0 && heap->capacity < 1024
        && heap->retained_reserved_bytes < expected_payload,
        "promoted heap compacts with admitted payload");
    candidate = col_rel_pool_new_auto(pool, NULL, name, 1);
    POOL_PAYLOAD_CHECK(candidate && candidate->pool_owned,
        "duplicate pool candidate");
    int64_t value = 7;
    POOL_PAYLOAD_CHECK(col_rel_append_row(candidate, &value) == 0,
        "duplicate payload");
    int64_t **candidate_columns = candidate->columns;
    candidate->dedup_slots = calloc(4u, sizeof(uint64_t));
    POOL_PAYLOAD_CHECK(candidate->dedup_slots, "duplicate dedup setup");
    candidate->dedup_slots[1] = 1u;
    candidate->dedup_cap = 4;
    candidate->dedup_count = 1;
    uint64_t *candidate_dedup = candidate->dedup_slots;
    uint64_t before = reserved_on(ref);
    POOL_PAYLOAD_CHECK(col_rel_source_reader_acquire(heap, &reader) == 0,
        "hold incumbent reader");
    reader_held = true;
    POOL_PAYLOAD_CHECK(session_add_rel(&sess, candidate) == EBUSY
        && candidate->columns == candidate_columns
        && candidate->memory_governor == NULL
        && candidate->retained_reserved_bytes == 0
        && candidate->dedup_slots == candidate_dedup
        && candidate->dedup_reserved_bytes == 0
        && candidate->row_scratch == NULL
        && reserved_on(ref) == before,
        "duplicate refusal restores ungoverned pool payload");
cleanup:
    if (reader_held) (void)col_rel_source_reader_release(&reader);
    if (!published) col_rel_destroy(source);
    col_rel_destroy(candidate);
    for (uint32_t i = 0; i < sess.nrels; i++) col_rel_destroy(sess.rels[i]);
    session_rel_free_hash(&sess);
    free(sess.rels);
    if (sess.rels_reservation.bytes)
        (void)wl_columnar_memory_release(&sess.rels_reservation);
    delta_pool_destroy(pool);
    if (ref) {
        if (!failure && reserved_on(ref) != 0) failure = "payload leak";
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (failure) FAIL(failure); else PASS();
#undef POOL_PAYLOAD_CHECK
}

static void
test_filter_governed_admission(unsigned route, bool timestamped,
    unsigned phase, bool session_governor)
{
    TEST("FILTER managed allocation and held-input retry");
    const char *failure = NULL;
    wl_columnar_memory_governor_ref_t *ref = enforcing_governor(1u << 20);
    wl_columnar_memory_governor_ref_t *other = enforcing_governor(1u << 20);
    wl_col_session_t sess = { 0 };
    col_rel_t *input = col_rel_new_auto("filter-managed", 1);
    col_rel_t *occupied = NULL;
    delta_pool_t *pool = NULL;
    eval_stack_t stack;
    wl_columnar_source_access_reader_t reader = { 0 };
    bool held = false, local_owner = true;
    eval_stack_init(&stack);
#define FILTER_CHECK(c, msg) do { if (!(c)) { failure = msg; goto cleanup; \
                                  } } while (0)
    FILTER_CHECK(ref && other && input, "setup");
    wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(ref);
    for (uint32_t i = 0; i < COL_REL_INIT_CAP + 1; i++) {
        int64_t value = i + 1;
        FILTER_CHECK(col_rel_append_row(input, &value) == 0, "input rows");
    }
    if (timestamped) {
        FILTER_CHECK(col_rel_enable_timestamps(input) == 0, "input timestamps");
        for (uint32_t i = 0; i < input->nrows; i++)
            input->timestamps[i] = (col_delta_timestamp_t){
                .iteration = i + 10, .stratum = i + 20, .worker = i + 30,
                .multiplicity = i % 2 ? -3 : 5
            };
    }
    FILTER_CHECK(col_rel_attach_memory_governor(input,
        session_governor ? other : ref) == 0, "source governor");
    sess.memory_governor = session_governor ? ref : NULL;
    if (route) {
        pool = delta_pool_create_managed(8, sizeof(col_rel_t), 64, g);
        FILTER_CHECK(pool, "managed pool");
        if (route == 2) {
            /* Consume real slab slots, retaining only the last descriptor:
             * earlier empty descriptors are destroyed before the next alloc. */
            while (pool->slot_used < pool->slot_cap) {
                col_rel_destroy(occupied);
                occupied = col_rel_pool_new_like(pool, "occupied", input);
                FILTER_CHECK(occupied && occupied->pool_owned,
                    "pool exhaustion");
            }
        }
    }
    sess.delta_pool = pool;
    uint64_t baseline = reserved_on(ref);
    uint64_t payload = (uint64_t)COL_REL_INIT_CAP * sizeof(int64_t);
    uint64_t ts = (uint64_t)COL_REL_INIT_CAP * sizeof(col_delta_timestamp_t);
    uint64_t allowance = phase == 0 ? 0 : payload;
    if (phase >= 2 && timestamped) allowance += ts;
    if (phase == 3) allowance = 1u << 19;
    atomic_store_explicit(&g->usable_bytes, baseline + allowance,
        memory_order_release);
    FILTER_CHECK(col_rel_source_reader_acquire(input, &reader) == 0, "reader");
    held = true;
    FILTER_CHECK(eval_stack_push(&stack, input, true) == 0, "push");
    local_owner = false;
    stack.items[0].seg_boundaries = malloc(2 * sizeof(uint32_t));
    FILTER_CHECK(stack.items[0].seg_boundaries, "segments");
    stack.items[0].seg_boundaries[0] = 0;
    stack.items[0].seg_boundaries[1] = input->nrows;
    stack.items[0].seg_count = 1;
    uint32_t *segments = stack.items[0].seg_boundaries;
    uint64_t generation = input->view_generation;
    uint8_t expr[] = { WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '0',
                       WL_PLAN_EXPR_CONST_INT, 0, 0, 0, 0, 0, 0, 0, 0,
                       WL_PLAN_EXPR_CMP_GT };
    wl_plan_op_t op = { .op = WL_PLAN_OP_FILTER,
                        .filter_expr = { expr, sizeof(expr) } };
    for (unsigned attempt = 0; attempt < 2; attempt++) {
        FILTER_CHECK(wl_columnar_filter_op(&op, &stack, &sess) == EBUSY,
            "held input cleanup must refuse");
        FILTER_CHECK(stack.top == 1 && stack.items[0].rel == input
            && stack.items[0].owned && stack.items[0].seg_boundaries == segments
            && input->view_generation == generation,
            "refusal preserves input and segments");
        FILTER_CHECK(reserved_on(ref) == baseline, "private output released");
    }
    FILTER_CHECK(col_rel_source_reader_release(&reader) == 0, "release");
    held = false;
    atomic_store_explicit(&g->usable_bytes, 1u << 20, memory_order_release);
    FILTER_CHECK(wl_columnar_filter_op(&op, &stack, &sess) == 0,
        "retry succeeds");
    input = NULL;
    FILTER_CHECK(stack.top == 1 && stack.items[0].rel->memory_governor == ref,
        "effective governor on output");
    col_rel_t *out = stack.items[0].rel;
    FILTER_CHECK(out->pool_owned == (route == 1)
        && out->nrows == COL_REL_INIT_CAP + 1, "route and row count");
    for (uint32_t i = 0; i < out->nrows; i++) {
        FILTER_CHECK(out->columns[0][i] == i + 1, "exact rows");
        if (timestamped)
            FILTER_CHECK(out->timestamps &&
                out->timestamps[i].iteration == i + 10
                && out->timestamps[i].stratum == i + 20
                && out->timestamps[i].worker == i + 30
                && out->timestamps[i].multiplicity == (i % 2 ? -3 : 5),
                "exact timestamp record");
    }
cleanup:
    if (held) (void)col_rel_source_reader_release(&reader);
    (void)eval_stack_drain(&stack);
    if (local_owner) col_rel_destroy(input);
    col_rel_destroy(occupied);
    delta_pool_destroy(pool);
    if (ref) {
        if (reserved_on(ref) != 0) failure = "reservation leak";
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (other) {
        if (reserved_on(other) != 0) failure = "source governor leak";
        wl_columnar_memory_governor_ref_release(other);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef FILTER_CHECK
}

static unsigned serial_clone_denial;
static wl_atomic_u64 serial_clone_workers;
static wl_atomic_u64 serial_clone_bad_result;

static void
observe_serial_borrowed_clone(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    if (!result->rel || result->owned
        || result->rel != session_find_rel(sess, "input"))
        atomic_store_explicit(&serial_clone_bad_result, 1,
            memory_order_release);
    if (sess->coordinator) {
        record_actual_worker(&serial_clone_workers, sess->worker_id);
        return;
    }
    if (serial_clone_denial) {
        idb_set_budget(sess); /* Frame is already admitted; target clone is next. */
        if (serial_clone_denial == 2) {
            wl_columnar_memory_governor_t *g =
                wl_columnar_memory_governor_ref_get(sess->memory_governor);
            atomic_store_explicit(&g->usable_bytes,
                reserved_on(sess->memory_governor)
                + strlen("output") + 1u + test_auto_metadata_bytes(1)
                + (uint64_t)COL_REL_INIT_CAP * sizeof(int64_t)
                + sizeof(int64_t *) + sizeof(int64_t),
                memory_order_release);
        }
    }
}

static void
test_serial_borrowed_clone_admission(uint32_t workers, unsigned denial,
    unsigned pool_route, bool source_fallback)
{
    TEST("serial borrowed publication retains governor and retries admission");
    wl_plan_op_t op = { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" };
    wl_plan_relation_t output = { .name = "output", .delta_name = "$d$output",
                                  .ops = &op, .op_count = 1 };
    wl_plan_stratum_t stratum = { .relations = &output, .relation_count = 1 };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    int64_t *rows = NULL;
    wl_columnar_memory_governor_ref_t *source_ref = NULL;
    col_rel_t *unowned = NULL;
    delta_pool_t *saved_pool = NULL;
    bool pool_detached = false;
    wl_columnar_source_access_writer_t writer = { 0 };
    bool writer_held = false;
    const char *failure = NULL;
#define CLONE_CHECK(c, m) do { if (!(c)) { failure = m; goto cleanup; \
                               } } while (0)
    CLONE_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "session");
    wl_col_session_t *sess = COL_SESSION(session);
    ref = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(ref);
    uint32_t count = workers == 1 ? COL_REL_INIT_CAP + 1 : 65536;
    rows = malloc((size_t)count * sizeof(*rows));
    CLONE_CHECK(rows, "rows");
    for (uint32_t i = 0; i < count; i++) rows[i] = 42;
    if (workers == 1) {
        source_ref = enforcing_governor(1u << 20);
        unowned = col_rel_new_auto("input", 1);
        CLONE_CHECK(source_ref && unowned, "independent source governor");
        for (uint32_t i = 0; i < count; i++)
            CLONE_CHECK(col_rel_append_row(unowned, &rows[i]) == 0,
                "source rows");
        CLONE_CHECK(col_rel_attach_memory_governor(unowned, source_ref) == 0
            && session_add_rel(sess, unowned) == 0, "source registration");
        unowned = NULL;
    } else
        CLONE_CHECK(wl_session_insert(session, "input", rows, count, 1) == 0,
            "input");

    col_rel_t *input = session_find_rel(sess, "input");
    int64_t **columns = input->columns;
    uint64_t generation = input->view_generation;
    if (pool_route == 1) {
        saved_pool = sess->delta_pool;
        sess->delta_pool = NULL;
        pool_detached = true;
    } else if (pool_route == 2) {
        CLONE_CHECK(sess->delta_pool, "pool exists");
        while (sess->delta_pool->slot_used < sess->delta_pool->slot_cap) {
            col_rel_t *filler = col_rel_pool_new_like(sess->delta_pool, "fill",
                    input);
            bool pooled = filler && filler->pool_owned;
            col_rel_destroy(filler);
            CLONE_CHECK(pooled, "real pool exhaustion");
        }
    }
    uint64_t baseline = reserved_on(ref);

    serial_clone_denial = denial;
    atomic_store_explicit(&serial_clone_workers, 0, memory_order_release);
    atomic_store_explicit(&serial_clone_bad_result, 0, memory_order_release);
    wl_columnar_eval_serial_test_after_plan = observe_serial_borrowed_clone;
    if (denial) {
        for (unsigned attempt = 0; attempt < 2; attempt++) {
            int rc = wl_columnar_eval_serial_framed_relation(&output, sess,
                    false, NULL);
            idb_restore_budget(sess);
            CLONE_CHECK(rc == (denial == 1 ? ENOSPC : ENOMEM)
                && !session_find_rel(sess, "output")
                && input->columns == columns &&
                input->view_generation == generation
                && input->nrows == count && !sess->cleanup_active
                && !sess->cleanup_pending && reserved_on(ref) == baseline,
                "clone or growth refusal preserves source and frame ownership");
        }
    }
    serial_clone_denial = 0;
    if (workers == 1) {
        CLONE_CHECK(col_rel_source_writer_acquire(input, &writer) == 0,
            "source writer");
        writer_held = true;
        CLONE_CHECK(wl_columnar_eval_serial_framed_relation(&output, sess,
            false, NULL) == EBUSY
            && !session_find_rel(sess,
            "output") && reserved_on(ref) == baseline,
            "source writer refuses metadata snapshot");
        CLONE_CHECK(wl_columnar_source_access_writer_release(&writer) == 0,
            "writer release");
        writer_held = false;
        if (source_fallback) sess->memory_governor = NULL;
    }
    int rc
        = workers == 1
        ? wl_columnar_eval_serial_framed_relation(&output, sess, false, NULL)
        : wl_session_step(session);
    wl_columnar_eval_serial_test_after_plan = NULL;
    CLONE_CHECK(rc == 0 && atomic_load_explicit(&serial_clone_bad_result,
        memory_order_acquire) == 0, "borrowed route and retry");
    col_rel_t *published = session_find_rel(sess, "output");
    CLONE_CHECK(published && published->nrows == (workers == 1 ? count : 1)
        && published->columns[0][0] == 42, "exact publication rows");
    if (workers == 1)
        CLONE_CHECK(published->memory_governor ==
            (source_fallback ? source_ref : ref)
            && published->retained_reserved_bytes > 0,
            "published clone remains governed");
    else
        CLONE_CHECK(atomic_load_explicit(&serial_clone_workers,
            memory_order_acquire) == ((UINT64_C(1) << workers) - 1),
            "actual worker borrowed-plan dispatch");
    if (workers == 1)
        for (uint32_t i = 0; i < count; i++)
            CLONE_CHECK(published->columns[0][i] == rows[i],
                "all published rows");
cleanup:
    if (writer_held) (void)wl_columnar_source_access_writer_release(&writer);
    if (session) {
        COL_SESSION(session)->memory_governor = ref;
        if (pool_detached) COL_SESSION(session)->delta_pool = saved_pool;
    }
    col_rel_destroy(unowned);
    wl_columnar_eval_serial_test_after_plan = NULL;
    serial_clone_denial = 0;
    if (session) idb_restore_budget(COL_SESSION(session));
    free(rows);
    wl_session_destroy(session);
    if (ref) {
        if (reserved_on(ref) != 0) failure = "clone reservation leak";
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (source_ref) {
        if (reserved_on(source_ref) !=
            0) failure = "source governor reservation leak";
        wl_columnar_memory_governor_ref_release(source_ref);
    }
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef CLONE_CHECK
}

static void
test_operator_null_session_guards(void)
{
    wl_plan_op_t op = { 0 };
    eval_stack_t stack;
    col_rel_t marker = { 0 };

    TEST("operators reject null session without consuming stack input");
    eval_stack_init(&stack);
    if (eval_stack_push(&stack, &marker, false) != 0) {
        FAIL("stack setup");
        return;
    }
    if (col_op_map(&op, &stack, NULL) != EINVAL
        || col_op_reduce(&op, &stack, NULL) != EINVAL
        || col_op_lftj(&op, &stack, NULL) != EINVAL
        || stack.top != 1 || stack.items[0].rel != &marker) {
        FAIL("null session changed the input stack");
        return;
    }
    eval_stack_drain(&stack);
    if (col_op_map(&op, &stack, NULL) != EINVAL
        || col_op_reduce(&op, &stack, NULL) != EINVAL
        || col_op_lftj(&op, &stack, NULL) != EINVAL
        || stack.top != 0) {
        FAIL("null session changed an empty stack");
        return;
    }
    PASS();
}

#ifdef WL_SESSION_TEST_HOOKS
static int retraction_eval_mode;

static int
test_retraction_eval(const wl_plan_stratum_t *sp, wl_col_session_t *sess,
    uint32_t stratum_idx)
{
    (void)stratum_idx;
    if (retraction_eval_mode == 5) {
        col_rel_t *first = session_find_rel(sess, sp->relations[0].name);
        col_rel_t *wide = session_find_rel(sess, sp->relations[1].name);
        int64_t first_row = 2;
        int64_t wide_row[COL_STACK_MAX + 1u] = { 7 };
        return first && wide && first->base_nrows == 0
               && wide->base_nrows == 0
               && col_rel_append_row(first, &first_row) == 0
               && col_rel_append_row(wide, wide_row) == 0
            ? 0 : ENOMEM;
    }
    if (retraction_eval_mode == 4) {
        col_rel_t *untimestamped = session_find_rel(sess,
                sp->relations[1].name);
        int64_t candidate = 7;
        return untimestamped
               && col_rel_append_row(untimestamped, &candidate) == 0
               && col_rel_append_row(untimestamped, &candidate) == 0
            ? 0 : ENOMEM;
    }
    col_rel_t *r = session_find_rel(sess, sp->relations[0].name);
    int64_t candidate = 2;
    if (r && r->base_nrows != 0)
        return EINVAL;
    if (retraction_eval_mode == 2)
        return 0;
    if (!r || col_rel_append_row(r, &candidate) != 0)
        return ENOMEM;
    if (r->timestamps)
        r->timestamps[r->nrows - 1u].iteration = 99;
    if (retraction_eval_mode == 3) {
        candidate = 1;
        if (col_rel_append_row(r, &candidate) != 0)
            return ENOMEM;
        if (r->timestamps)
            r->timestamps[r->nrows - 1u].iteration = 88;
    }
    if (retraction_eval_mode == 1) {
        if (col_rel_reserve_merge_grid(r, COL_REL_INIT_CAP) != 0)
            return ENOMEM;
        return ENOMEM;
    }
    return 0;
}

static void
test_governed_retraction_transaction(void)
{
    wl_plan_relation_t relations[] = {
        { .name = "retract-first" }, { .name = "retract-second" }
    };
    wl_plan_stratum_t stratum = {
        .relations = relations, .relation_count = 2
    };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1 };
    wl_session_t *session = NULL;
    wl_col_session_t *sess = NULL;
    col_rel_t *first = NULL, *second = NULL;
    wl_columnar_memory_governor_t *governor = NULL;
    wl_columnar_source_access_reader_t held = { 0 };
    bool first_registered = false, second_registered = false;
    const char *failure = NULL;
    uint64_t baseline = 0;
    const uint64_t grid = sizeof(int64_t *)
        + (uint64_t)COL_REL_INIT_CAP * sizeof(int64_t);
    const uint64_t timestamp = (uint64_t)COL_REL_INIT_CAP
        * sizeof(col_delta_timestamp_t);
    const uint64_t incoming = 2u * grid + timestamp;
    int64_t row;
#define RETRACT_CHECK(c, m) do { if (!(c)) { failure = (m); goto cleanup; \
                                 } } while (0)
    TEST("governed retraction stages both images and restores timestamps");
    RETRACT_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "session create");
    sess = COL_SESSION(session);
    governor = wl_columnar_memory_governor_ref_get(sess->memory_governor);
    first = col_rel_new_auto(relations[0].name, 1);
    second = col_rel_new_auto(relations[1].name, 1);
    RETRACT_CHECK(first && second, "relation create");
    for (int64_t value = 1; value <= 3; value++)
        RETRACT_CHECK(col_rel_append_row(first, &value) == 0,
            "first rows");
    row = 7;
    RETRACT_CHECK(col_rel_append_row(second, &row) == 0
        && col_rel_enable_timestamps(first) == 0,
        "second row and timestamps");
    first->timestamps[0].iteration = 11;
    first->timestamps[1].iteration = 22;
    first->timestamps[2].iteration = 33;
    first->base_nrows = 2;
    second->base_nrows = 1;
    RETRACT_CHECK(col_rel_attach_memory_governor(first,
        sess->memory_governor) == 0
        && col_rel_attach_memory_governor(second,
        sess->memory_governor) == 0,
        "governed attach");
    RETRACT_CHECK(session_add_rel(sess, first) == 0,
        "first relation registration");
    first_registered = true;
    RETRACT_CHECK(session_add_rel(sess, second) == 0,
        "second relation registration");
    second_registered = true;
    baseline = wl_columnar_memory_reserved(governor);
    int64_t **first_columns = first->columns;
    int64_t **second_columns = second->columns;
    col_delta_timestamp_t *first_timestamps = first->timestamps;
    uint64_t first_generation = first->view_generation;
    uint64_t second_generation = second->view_generation;
    wl_columnar_eval_delta_test_retraction_eval = test_retraction_eval;
    atomic_store_explicit(&governor->usable_bytes,
        baseline + incoming - 1u, memory_order_release);
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == ENOSPC
        && wl_columnar_memory_reserved(governor) == baseline
        && first->columns == first_columns
        && second->columns == second_columns
        && first->timestamps == first_timestamps
        && first->view_generation == first_generation
        && second->view_generation == second_generation
        && !first->retract_backup_columns
        && !second->retract_backup_columns,
        "one-byte prepare denial preserves both relations");
    atomic_store_explicit(&governor->usable_bytes, baseline + incoming,
        memory_order_release);
    RETRACT_CHECK(col_rel_source_reader_acquire(second, &held) == 0,
        "hold second reader");
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == EBUSY
        && wl_columnar_memory_reserved(governor) == baseline
        && first->columns == first_columns,
        "busy second preflight rolls back first stage");
    RETRACT_CHECK(col_rel_source_reader_release(&held) == 0,
        "release second reader");
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = (size_t)COL_REL_INIT_CAP * sizeof(int64_t);
    fail_malloc_matches_to_skip = 1;
    atomic_store_explicit(&governor->usable_bytes, baseline + incoming,
        memory_order_release);
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == ENOMEM
        && wl_columnar_memory_reserved(governor) == baseline
        && first->columns == first_columns
        && second->columns == second_columns
        && first->timestamps == first_timestamps
        && first->view_generation == first_generation
        && second->view_generation == second_generation,
        "second staged allocation failure rolls back both tokens");
    fail_malloc_size = 0;
    fail_malloc_matches_to_skip = 0;
#endif
    retraction_eval_mode = 2;
    int exact_rc = wl_columnar_eval_delta_test_retraction_step(&stratum,
            sess, 0);
    RETRACT_CHECK(exact_rc == 0
        && first->nrows == 3 && first->columns[0][0] == 1
        && first->columns[0][1] == 2
        && first->timestamps == first_timestamps
        && first->timestamps[0].iteration == 11
        && first->timestamps[1].iteration == 22
        && first->base_nrows == 2
        && second->base_nrows == 1
        && !first->retract_backup_columns
        && !first->retract_backup_timestamps
        && wl_columnar_memory_reserved(governor) == baseline,
        "exact prepare and empty evaluation restore");
    atomic_store_explicit(&governor->usable_bytes, 1024u * 1024u * 1024u,
        memory_order_release);
    retraction_eval_mode = 0;
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == 0
        && first->nrows == 2 && first->columns[0][0] == 1
        && first->columns[0][1] == 3
        && first->timestamps == first_timestamps
        && first->timestamps[0].iteration == 11
        && first->timestamps[1].iteration == 33
        && first->base_nrows == 1
        && second->base_nrows == 1
        && !first->retract_backup_columns
        && !first->retract_backup_timestamps
        && wl_columnar_memory_reserved(governor) == baseline,
        "timestamp-aligned removal releases staged image");
    retraction_eval_mode = 1;
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == ENOMEM
        && first->nrows == 2 && first->columns[0][1] == 3
        && first->timestamps == first_timestamps
        && !first->merge_columns && !first->retract_backup_columns
        && !first->retract_backup_timestamps
        && wl_columnar_memory_reserved(governor) == baseline,
        "evaluation failure frees active and merge payload before credit");
    retraction_eval_mode = 3;
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == 0
        && first->nrows == 1 && first->columns[0][0] == 3
        && first->timestamps[0].iteration == 33
        && first->base_nrows == 0
        && wl_columnar_memory_reserved(governor) == baseline,
        "timestamped candidate sort and repeated removal keep alignment");
    retraction_eval_mode = 4;
    RETRACT_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == 0 && second->nrows == 0
        && wl_columnar_memory_reserved(governor) == baseline,
        "untimestamped candidates consolidate before removal");
cleanup:
    wl_columnar_eval_delta_test_retraction_eval = NULL;
    retraction_eval_mode = 0;
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = 0;
    fail_malloc_matches_to_skip = 0;
#endif
    if (held.owner)
        (void)col_rel_source_reader_release(&held);
    if (session) {
        if (!first_registered)
            col_rel_destroy(first);
        if (!second_registered)
            col_rel_destroy(second);
        wl_session_destroy(session);
    } else {
        col_rel_destroy(first);
        col_rel_destroy(second);
    }
    if (failure) FAIL(failure);
    else PASS();
#undef RETRACT_CHECK
}

static void
test_retraction_row_buffer_failure_before_removal(void)
{
    wl_plan_relation_t relations[] = {
        { .name = "retract-narrow" }, { .name = "retract-wide" }
    };
    wl_plan_stratum_t stratum = {
        .relations = relations, .relation_count = 2
    };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1 };
    wl_session_t *session = NULL;
    col_rel_t *narrow = NULL, *wide = NULL;
    bool narrow_registered = false, wide_registered = false;
    const char *failure = NULL;
    int64_t wide_row[COL_STACK_MAX + 1u] = { 7 };
    int64_t row = 1;
#define ROW_FAIL_CHECK(c, m) do { if (!(c)) { failure = (m); goto cleanup; \
                                  } } while (0)
    TEST("retraction row buffer failure precedes every removal");
    ROW_FAIL_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0, "session create");
    wl_col_session_t *sess = COL_SESSION(session);
    narrow = col_rel_new_auto(relations[0].name, 1);
    wide = col_rel_new_auto(relations[1].name, COL_STACK_MAX + 1u);
    ROW_FAIL_CHECK(narrow && wide, "relation create");
    ROW_FAIL_CHECK(col_rel_append_row(narrow, &row) == 0,
        "narrow first row");
    row = 2;
    ROW_FAIL_CHECK(col_rel_append_row(narrow, &row) == 0
        && col_rel_append_row(wide, wide_row) == 0,
        "rows before retraction");
    narrow->base_nrows = 2;
    wide->base_nrows = 1;
    ROW_FAIL_CHECK(col_rel_attach_memory_governor(narrow,
        sess->memory_governor) == 0
        && col_rel_attach_memory_governor(wide,
        sess->memory_governor) == 0,
        "governor attach");
    ROW_FAIL_CHECK(session_add_rel(sess, narrow) == 0,
        "narrow registration");
    narrow_registered = true;
    ROW_FAIL_CHECK(session_add_rel(sess, wide) == 0,
        "wide registration");
    wide_registered = true;
    uint64_t baseline = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(sess->memory_governor));
    wl_columnar_eval_delta_test_retraction_eval = test_retraction_eval;
    retraction_eval_mode = 5;
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = sizeof(wide_row);
    fail_malloc_matches_to_skip = 1;
    ROW_FAIL_CHECK(wl_columnar_eval_delta_test_retraction_step(&stratum,
        sess, 0) == ENOMEM && fail_malloc_size == 0
        && narrow->nrows == 2 && narrow->columns[0][0] == 1
        && narrow->columns[0][1] == 2 && narrow->base_nrows == 2
        && wide->nrows == 1 && wide->columns[0][0] == 7
        && wide->base_nrows == 1
        && wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(sess->memory_governor))
        == baseline,
        "row buffer ENOMEM leaves both relations unchanged");
    fail_malloc_size = 0;
    fail_malloc_matches_to_skip = 0;
#endif
cleanup:
    wl_columnar_eval_delta_test_retraction_eval = NULL;
    retraction_eval_mode = 0;
#ifdef WL_TEST_ALLOC_WRAP
    fail_malloc_size = 0;
    fail_malloc_matches_to_skip = 0;
#endif
    if (session) {
        if (!narrow_registered) col_rel_destroy(narrow);
        if (!wide_registered) col_rel_destroy(wide);
        wl_session_destroy(session);
    } else {
        col_rel_destroy(narrow);
        col_rel_destroy(wide);
    }
    if (failure) FAIL(failure);
    else PASS();
#undef ROW_FAIL_CHECK
}
#endif

#ifdef WL_SESSION_TEST_HOOKS
static wl_columnar_source_access_reader_t plain_error_reader;
static unsigned plain_error_hook_count, plain_error_target_call;
static unsigned plain_error_action;
static bool plain_error_prefix_completed;
static int plain_error_hook_status;

static bool
plain_error_exact_prefix(const wl_col_session_t *sess, const char *name)
{
    col_rel_t *rel = session_find_rel((wl_col_session_t *)sess, name);
    return rel && rel->ncols == 1 && rel->nrows == 3
           && rel->columns[0][0] == 1 && rel->columns[0][1] == 2
           && rel->columns[0][2] == 3;
}

static void
plain_error_after_plan(wl_col_session_t *sess, eval_stack_t *stack,
    eval_entry_t *result)
{
    (void)stack;
    if (++plain_error_hook_count != plain_error_target_call)
        return;
    plain_error_prefix_completed = plain_error_exact_prefix(sess, "first");
    plain_error_hook_status = EINVAL;
    if (!result->owned || !result->rel)
        return;
    if (plain_error_action == 0) {
        plain_error_hook_status = col_rel_source_reader_acquire(result->rel,
                &plain_error_reader);
#ifdef WL_TEST_ALLOC_WRAP
    } else {
        /* The next real allocation is the checked result rename (initial
         * evaluation) or publication copy (a warmed session). */
        fail_next_alloc = true;
        plain_error_hook_status = 0;
#endif
    }
}

static void
plain_error_arm(unsigned call, unsigned action)
{
    plain_error_hook_count = 0;
    plain_error_target_call = call;
    plain_error_action = action;
    plain_error_prefix_completed = false;
    plain_error_hook_status = EINVAL;
    wl_columnar_eval_serial_test_after_plan = plain_error_after_plan;
}
static int
plain_error_value_compare(const void *a, const void *b)
{
    int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
    return (x > y) - (x < y);
}
static bool
plain_error_compare_bags(wl_col_session_t *actual, wl_col_session_t *reference)
{
    bool equal = actual->nrels == reference->nrels;
    for (uint32_t i = 0; i < actual->nrels; i++) {
        col_rel_t *a = actual->rels[i];
        col_rel_t *b = session_find_rel(reference, a->name);
        printf("\n  relation=%s actual_rows=%u reference_rows=%u actual_bag=",
            a->name, a->nrows, b ? b->nrows : 0);
        int64_t av[16], bv[16];
        if (!b || a->ncols != 1 || b->ncols != 1 || a->nrows > 16
            || b->nrows > 16) {
            equal = false;
            puts("invalid fixture relation");
            continue;
        }
        for (uint32_t r = 0; r < a->nrows; r++) av[r] = a->columns[0][r];
        for (uint32_t r = 0; r < b->nrows; r++) bv[r] = b->columns[0][r];
        qsort(av, a->nrows, sizeof(*av), plain_error_value_compare);
        qsort(bv, b->nrows, sizeof(*bv), plain_error_value_compare);
        for (uint32_t r = 0; r < a->nrows;
            r++) printf("%lld,", (long long)av[r]);
        printf(" reference_bag=");
        for (uint32_t r = 0; r < b->nrows;
            r++) printf("%lld,", (long long)bv[r]);
        puts("");
        if (a->nrows != b->nrows || (a->nrows == b->nrows
            && memcmp(av, bv, a->nrows * sizeof(*av)) != 0)) equal = false;
    }
    return equal;
}

/* mode: STEP, SNAPSHOT, repeated ENOMEM, first-stratum refusal, destruction,
 * or a third-stratum refusal after the resumed second stratum commits. */
static void
test_plain_step_ordinary_error(bool warmed, unsigned mode)
{
    TEST("callback-free W1 ordinary error resumes exact completed-prefix bags");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } }
    };
    wl_plan_relation_t relations[] = {
        { .name = "first", .ops = ops, .op_count = 2 },
        { .name = "second", .ops = ops, .op_count = 2 },
        { .name = "third", .ops = ops, .op_count = 2 }
    };
    wl_plan_stratum_t strata[] = {
        { .relations = &relations[0], .relation_count = 1,
          .is_recursive = false },
        { .relations = &relations[1], .relation_count = 1,
          .is_recursive = false },
        { .relations = &relations[2], .relation_count = 1,
          .is_recursive = false }
    };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = strata, .stratum_count = mode == 5 ? 3 : 2,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL, *reference = NULL;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    const char *failure = NULL;
#define PLAIN_ERROR_CHECK(c, m) do { if (!(c)) { failure = (m); goto cleanup; \
                                     } } while (0)
    int64_t seed[] = { 1, 2 }, inserted = 3, blocked = 4;
    PLAIN_ERROR_CHECK(wl_session_create(wl_backend_columnar(), &plan, 1,
        &session) == 0 && wl_session_create(wl_backend_columnar(), &plan, 1,
        &reference) == 0, "create independent sessions");
    wl_col_session_t *sess = COL_SESSION(session);
    governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    PLAIN_ERROR_CHECK(sess->num_workers == 1 && !session->evaluation_control
        && !sess->delta_cb && !sess->delta_observer,
        "no-control no-callback W1 preconditions");
    for (unsigned i = 0; i < 2; i++) {
        wl_session_t *s = i ? reference : session;
        PLAIN_ERROR_CHECK(wl_session_insert(s, "input", seed, 2, 1) == 0
            && (!warmed || wl_session_step(s) == 0)
            && wl_session_insert(s, "input", &inserted, 1, 1) == 0,
            "seed and optional baseline STEP");
    }
    PLAIN_ERROR_CHECK(sess->has_evaluated == warmed,
        "first STEP versus warmed-session precondition");
    plain_error_arm(mode == 3 ? 1 : 2, 0);
    int rc = wl_session_step(session);
    wl_columnar_eval_serial_test_after_plan = NULL;
    PLAIN_ERROR_CHECK(rc == EBUSY &&
        plain_error_hook_count == (mode == 3 ? 1 : 2)
        && plain_error_hook_status == 0,
        "real deterministic owned-result reader refusal");
    if (mode == 3) {
        PLAIN_ERROR_CHECK(!sess->plain_step_completion_pending
            && !sess->plain_step_completion_active,
            "failed first stratum creates no completed-prefix cursor");
    } else {
        PLAIN_ERROR_CHECK(plain_error_prefix_completed
            && plain_error_exact_prefix(sess, "first")
            && sess->plain_step_completion_pending
            && !sess->plain_step_completion_active
            && sess->plain_step_completion_stratum == 0
            && sess->plain_step_completion_phase
            == WL_COLUMNAR_PLAIN_STEP_COMPLETION_EVALUATE_REMAINING,
            "only fully completed first stratum is durable");
        PLAIN_ERROR_CHECK(wl_session_insert(session, "input", &blocked, 1,
            1) == EBUSY
            && wl_session_remove(session, "input", &seed[0], 1, 1) == EBUSY,
            "pending continuation excludes input mutations");
        PLAIN_ERROR_CHECK(wl_session_step(session) == EBUSY
            && plain_error_exact_prefix(sess, "first")
            && sess->plain_step_completion_stratum == 0
            && !sess->plain_step_completion_active,
            "repeated reader refusal preserves completed prefix");
    }
    PLAIN_ERROR_CHECK(col_rel_source_reader_release(&plain_error_reader) == 0,
        "release result reader on creator thread");
    if (mode == 4)
        goto destroy_pending;
#ifdef WL_TEST_ALLOC_WRAP
    if (mode == 2) {
        for (unsigned attempt = 0; attempt < 2; attempt++) {
            plain_error_arm(1, 1);
            rc = wl_session_step(session);
            wl_columnar_eval_serial_test_after_plan = NULL;
            PLAIN_ERROR_CHECK(rc == ENOMEM && plain_error_hook_count == 1
                && plain_error_hook_status == 0 && !fail_next_alloc
                && plain_error_exact_prefix(sess, "first")
                && sess->plain_step_completion_pending
                && sess->plain_step_completion_stratum == 0
                && !sess->plain_step_completion_active
                && !sess->memory_budget_denied,
                "real resumed ENOMEM preserves earlier cursor repeatedly");
        }
    }
#endif
    if (mode == 5) {
        plain_error_arm(2, 0);
        rc = wl_session_step(session);
        wl_columnar_eval_serial_test_after_plan = NULL;
        PLAIN_ERROR_CHECK(rc == EBUSY && plain_error_hook_count == 2
            && plain_error_hook_status == 0
            && plain_error_exact_prefix(sess, "first")
            && plain_error_exact_prefix(sess, "second")
            && sess->plain_step_completion_stratum == 1
            && sess->plain_step_completion_pending
            && !sess->plain_step_completion_active,
            "cursor advances only after resumed second stratum succeeds");
        PLAIN_ERROR_CHECK(wl_session_step(session) == EBUSY
            && sess->plain_step_completion_stratum == 1
            && plain_error_exact_prefix(sess, "first")
            && plain_error_exact_prefix(sess, "second"),
            "repeated third refusal never replays completed prefix");
        PLAIN_ERROR_CHECK(col_rel_source_reader_release(&plain_error_reader) ==
            0,
            "release third-stratum result reader");
    }
    plain_error_arm(UINT32_MAX, 0);
    if (mode == 1) {
        uint64_t emitted = 0;
        rc = wl_session_snapshot(session, count_tuple_only, &emitted);
        PLAIN_ERROR_CHECK(rc == 0 && emitted == 6,
            "SNAPSHOT drains cursor before emitting full relation bags");
    } else {
        rc = wl_session_step(session);
    }
    wl_columnar_eval_serial_test_after_plan = NULL;
    PLAIN_ERROR_CHECK(rc == 0
        && plain_error_hook_count == (mode == 3 ? 2 : 1)
        && !sess->plain_step_completion_pending
        && !sess->plain_step_completion_active,
        "retry evaluates only the unfinished suffix and clears cursor");
    PLAIN_ERROR_CHECK(wl_session_step(reference) == 0
        && plain_error_compare_bags(sess, COL_SESSION(reference)),
        "all relation bags equal independent uninterrupted reference");
    PLAIN_ERROR_CHECK(wl_session_step(session) == 0
        && plain_error_compare_bags(sess, COL_SESSION(reference)),
        "committed subsequent STEP is idempotent");
destroy_pending:
    wl_session_destroy(session);
    session = NULL;
    PLAIN_ERROR_CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)) == 0,
        "destroy releases completed-prefix and refused-result reservations");
cleanup:
    wl_columnar_eval_serial_test_after_plan = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (plain_error_reader.owner)
        (void)col_rel_source_reader_release(&plain_error_reader);
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_columnar_memory_governor_ref_release(governor);
    if (failure) FAIL(failure);
    else PASS();
#undef PLAIN_ERROR_CHECK
}
#endif

#ifdef WL_SESSION_TEST_HOOKS
/* #2240: before the worker consolidates its tail into the private image, it
 * requires the image's runs to end where the pass started.  Rows of the
 * prefix outside every run would otherwise be folded into one unsorted run
 * and could be published again.  Force the mismatch on every worker image
 * that takes the consolidation branch and check the worker refuses with
 * EINVAL, leaves its published relation as it was, and fails the step. */
#define RUN_GUARD_SLOTS 64
static struct {
    wl_mutex_t mutex;
    uint32_t forced;
    uint32_t refused;
    uint32_t other;
    uint32_t count;
    const col_rel_t *source[RUN_GUARD_SLOTS];
    uint32_t nrows[RUN_GUARD_SLOTS];
    uint64_t generation[RUN_GUARD_SLOTS];
} run_guard;

static int
run_guard_before_dedup(wl_col_session_t *sess, col_rel_t *r,
    col_rel_t *image, col_rel_t *delta)
{
    (void)sess;
    (void)delta;
    if (!image || image->dedup_slots || image->nrows == 0)
        return 0;
    wl_mutex_lock(&run_guard.mutex);
    if (run_guard.count < RUN_GUARD_SLOTS) {
        run_guard.source[run_guard.count] = r;
        run_guard.nrows[run_guard.count] = r->nrows;
        run_guard.generation[run_guard.count] = r->view_generation;
        run_guard.count++;
        if (image->run_count == 0)
            image->run_count = 1;
        /* The tail has rows, so the pass started below nrows. */
        image->run_ends[image->run_count - 1] = image->nrows;
        run_guard.forced++;
    }
    wl_mutex_unlock(&run_guard.mutex);
    return 0;
}

static void
run_guard_after_dedup(wl_col_session_t *sess, col_rel_t *r, int rc)
{
    (void)sess;
    wl_mutex_lock(&run_guard.mutex);
    for (uint32_t i = 0; i < run_guard.count; i++) {
        if (run_guard.source[i] != r)
            continue;
        if (rc == EINVAL && r->nrows == run_guard.nrows[i]
            && r->view_generation == run_guard.generation[i])
            run_guard.refused++;
        else
            run_guard.other++;
        run_guard.source[i] = NULL;
        break;
    }
    wl_mutex_unlock(&run_guard.mutex);
}

static void
test_worker_image_run_guard(void)
{
    static const int64_t chain[][2] = {
        { 1, 2 }, { 2, 3 }, { 3, 4 }, { 4, 5 }, { 5, 6 }, { 6, 7 }
    };
    const char *saved = getenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
    char saved_value[32] = "";
    wl_session_t *session = NULL;
    wl_plan_t *plan = NULL;
    int rc = 0;

    TEST("worker refuses an image whose runs end past the pass start");
    if (saved)
        snprintf(saved_value, sizeof(saved_value), "%s", saved);
    memset(&run_guard, 0, sizeof(run_guard));
    if (wl_mutex_init(&run_guard.mutex) != 0) {
        FAIL("guard probe mutex");
        return;
    }
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1");
#else
    (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1", 1);
#endif
    plan = build_plan(".decl e(x: int64, y: int64)\n"
            ".decl p(x: int64, y: int64)\n"
            "p(x,y) :- e(x,y).\n"
            "p(x,w) :- p(x,y), p(y,z), p(z,w).\n");
    rc = plan ? wl_session_create(wl_backend_columnar(), plan, 2, &session)
              : ENOMEM;
    for (size_t i = 0; rc == 0 && i < sizeof(chain) / sizeof(chain[0]); i++)
        rc = wl_session_insert(session, "e", chain[i], 1, 2);
    if (rc == 0) {
        wl_columnar_eval_test_before_worker_dedup = run_guard_before_dedup;
        wl_columnar_eval_test_after_worker_dedup = run_guard_after_dedup;
        rc = wl_session_step(session);
        wl_columnar_eval_test_before_worker_dedup = NULL;
        wl_columnar_eval_test_after_worker_dedup = NULL;
    } else {
        rc = -rc - 1000;
    }
    wl_mutex_lock(&run_guard.mutex);
    uint32_t forced = run_guard.forced;
    uint32_t refused = run_guard.refused;
    uint32_t other = run_guard.other;
    wl_mutex_unlock(&run_guard.mutex);
    if (session)
        wl_session_destroy(session);
    if (plan)
        wl_plan_free(plan);
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER",
        saved ? saved_value : "");
#else
    if (saved)
        (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", saved_value, 1);
    else
        (void)unsetenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
#endif
    wl_mutex_destroy(&run_guard.mutex);
    if (forced == 0) {
        FAIL("no worker image reached the consolidation branch");
    } else if (rc != EINVAL || refused != forced || other != 0) {
        printf(" (rc=%d forced=%u refused=%u other=%u)", rc, forced,
            refused, other);
        FAIL("worker consolidated an image whose runs disagree with the "
            "pass start");
    } else {
        PASS();
    }
}

/* A step that fails inside a recursive stratum's worker evaluation, before
 * the worker merge, arms no step-completion cursor (#2328).  Input must stay
 * open, and the next step must finish on the worker path with the same
 * relations as a session that never failed. */
static uint32_t recovery_worker_images;

static int
recovery_count_before_dedup(wl_col_session_t *sess, col_rel_t *r,
    col_rel_t *image, col_rel_t *delta)
{
    (void)sess;
    (void)r;
    (void)image;
    (void)delta;
    wl_mutex_lock(&run_guard.mutex);
    recovery_worker_images++;
    wl_mutex_unlock(&run_guard.mutex);
    return 0;
}

static int
recovery_tuple_compare(const void *a, const void *b)
{
    const int64_t *x = a, *y = b;
    for (unsigned i = 0; i < 3; i++)
        if (x[i] != y[i])
            return x[i] < y[i] ? -1 : 1;
    return 0;
}

/* Collect every snapshot row as (relation tag, col0, col1), sorted. */
static int
recovery_collect(wl_session_t *session, tuple_collector_t *c,
    int64_t (*out)[3], int *n)
{
    memset(c, 0, sizeof(*c));
    int rc = wl_session_snapshot(session, collect_tuple, c);
    if (rc != 0)
        return rc;
    if (c->count >= MAX_DELTAS)
        return E2BIG;
    for (int i = 0; i < c->count; i++) {
        if (c->ncols[i] != 2)
            return EINVAL;
        out[i][0] = strcmp(c->relations[i], "p") == 0 ? 1
            : strcmp(c->relations[i], "e") == 0 ? 0 : -1;
        if (out[i][0] < 0)
            return EINVAL;
        out[i][1] = c->rows[i][0];
        out[i][2] = c->rows[i][1];
    }
    qsort(out, (size_t)c->count, sizeof(out[0]), recovery_tuple_compare);
    *n = c->count;
    return 0;
}

static void
test_worker_failure_recovery(uint32_t workers)
{
    static const int64_t chain[][2] = {
        { 1, 2 }, { 2, 3 }, { 3, 4 }, { 4, 5 }, { 5, 6 }, { 6, 7 }
    };
    static const int64_t more[2] = { 7, 8 };
    static tuple_collector_t collector;
    static int64_t actual[MAX_DELTAS][3], expected[MAX_DELTAS][3];
    const char *saved = getenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
    char saved_value[32] = "";
    wl_session_t *session = NULL, *reference = NULL;
    wl_plan_t *plan = NULL;
    const char *failure = NULL;
    int nactual = 0, nexpected = 0;

    TEST("W>=2 worker failure before merge leaves input open and recovers");
    if (saved)
        snprintf(saved_value, sizeof(saved_value), "%s", saved);
    memset(&run_guard, 0, sizeof(run_guard));
    recovery_worker_images = 0;
    if (wl_mutex_init(&run_guard.mutex) != 0) {
        FAIL("recovery probe mutex");
        return;
    }
#define RECOVERY_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                              goto recovery_cleanup; \
                                  } } while (0)
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1");
#else
    (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1", 1);
#endif
    plan = build_plan(".decl e(x: int64, y: int64)\n"
            ".decl p(x: int64, y: int64)\n"
            "p(x,y) :- e(x,y).\n"
            "p(x,w) :- p(x,y), p(y,z), p(z,w).\n");
    RECOVERY_CHECK(plan, "recovery plan");
    RECOVERY_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0 && wl_session_create(wl_backend_columnar(), plan,
        workers, &reference) == 0, "recovery sessions");
    for (size_t i = 0; i < sizeof(chain) / sizeof(chain[0]); i++)
        RECOVERY_CHECK(wl_session_insert(session, "e", chain[i], 1, 2) == 0
            && wl_session_insert(reference, "e", chain[i], 1, 2) == 0,
            "recovery chain input");

    wl_columnar_eval_test_before_worker_dedup = run_guard_before_dedup;
    wl_columnar_eval_test_after_worker_dedup = run_guard_after_dedup;
    int rc = wl_session_step(session);
    wl_columnar_eval_test_before_worker_dedup = NULL;
    wl_columnar_eval_test_after_worker_dedup = NULL;
    RECOVERY_CHECK(rc == EINVAL && run_guard.forced > 0
        && run_guard.refused == run_guard.forced && run_guard.other == 0,
        "forced worker refusal fails the step");
    RECOVERY_CHECK(!COL_SESSION(session)->plain_step_completion_pending
        && !COL_SESSION(session)->plain_step_completion_active,
        "failure before the merge arms no completion cursor");

    RECOVERY_CHECK(wl_session_insert(session, "e", more, 1, 2) == 0
        && wl_session_insert(reference, "e", more, 1, 2) == 0,
        "insert after the failed step is accepted");
    wl_columnar_eval_test_before_worker_dedup = recovery_count_before_dedup;
    rc = wl_session_step(session);
    wl_columnar_eval_test_before_worker_dedup = NULL;
    RECOVERY_CHECK(rc == 0, "step after the failed step");
    RECOVERY_CHECK(recovery_worker_images > 0,
        "recovery step ran on the worker path");
    RECOVERY_CHECK(wl_session_step(reference) == 0, "reference step");

    RECOVERY_CHECK(recovery_collect(session, &collector, actual, &nactual)
        == 0, "recovered snapshot");
    RECOVERY_CHECK(recovery_collect(reference, &collector, expected,
        &nexpected) == 0, "reference snapshot");
    /* The snapshot emits p only: the 16 odd-length paths over nodes 1..8. */
    RECOVERY_CHECK(nexpected == 16, "reference row count");
    if (nactual != nexpected
        || memcmp(actual, expected, (size_t)nactual * sizeof(actual[0]))) {
        printf(" (recovered=%d reference=%d)", nactual, nexpected);
        failure = "recovered relations differ from the reference";
    }
recovery_cleanup:
    wl_columnar_eval_test_before_worker_dedup = NULL;
    wl_columnar_eval_test_after_worker_dedup = NULL;
    if (session)
        wl_session_destroy(session);
    if (reference)
        wl_session_destroy(reference);
    if (plan)
        wl_plan_free(plan);
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER",
        saved ? saved_value : "");
#else
    if (saved)
        (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", saved_value, 1);
    else
        (void)unsetenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
#endif
    wl_mutex_destroy(&run_guard.mutex);
    if (failure)
        FAIL(failure);
    else
        PASS();
#undef RECOVERY_CHECK
}
/* #2336: a failed final normalization owns a completed recursive result.
 * Keep it resumable, and do not let a retraction turn it into a new seed. */
static wl_col_session_t *recursive_finish_coord;
static unsigned recursive_finish_hits;
static uint32_t recursive_finish_iterations;
static col_frontier_2d_t recursive_finish_frontier;
static wl_atomic_u64 recursive_finish_dispatches;

static void
recursive_finish_refuse(wl_col_session_t *coord, col_rel_t *target)
{
    if (coord != recursive_finish_coord || !target
        || strcmp(target->name, "p") != 0)
        return;
    if (recursive_finish_hits++ == 0) {
        recursive_finish_iterations = coord->total_iterations;
        recursive_finish_frontier = coord->frontiers[0];
    }
    if (!idb_budget_changed)
        idb_set_budget(coord);
}

static int
recursive_finish_count_dispatch(wl_col_session_t *sess, col_rel_t *r,
    col_rel_t *image, col_rel_t *delta)
{
    (void)r;
    (void)image;
    (void)delta;
    if (sess->coordinator == recursive_finish_coord)
        atomic_fetch_add_explicit(&recursive_finish_dispatches, 1,
            memory_order_relaxed);
    return 0;
}

/* Exact independent oracle: these rules derive positive odd-length paths.
 * Removing (10,11) divides the chain; both p and its downstream copy z must
 * contain each surviving path exactly once, and no other tuple. */
static bool
recursive_finish_model(const tuple_collector_t *tuples, bool removed)
{
    bool seen[2][22][22] = { false };
    unsigned expected = 0;
    for (int i = 0; i < tuples->count; i++) {
        int rel = strcmp(tuples->relations[i], "p") == 0 ? 0
            : strcmp(tuples->relations[i], "z") == 0 ? 1 : -1;
        int64_t x = tuples->rows[i][0], y = tuples->rows[i][1];
        if (rel < 0 || tuples->ncols[i] != 2 || x < 1 || y > 21
            || x >= y || ((y - x) % 2) != 1
            || (removed && x <= 10 && y >= 11) || seen[rel][x][y])
            return false;
        seen[rel][x][y] = true;
    }
    for (unsigned rel = 0; rel < 2; rel++)
        for (unsigned x = 1; x <= 20; x++)
            for (unsigned y = x + 1; y <= 21; y++) {
                bool wanted = ((y - x) % 2) == 1
                    && !(removed && x <= 10 && y >= 11);
                if (wanted)
                    expected++;
                if (seen[rel][x][y] != wanted)
                    return false;
            }
    return expected == (removed ? 110u : 220u)
           && tuples->count == (int)expected;
}

static void
test_recursive_finalization_recovery(uint32_t workers, bool snapshot_retry,
    bool capped)
{
    TEST(
        "recursive finalization refusal blocks input and resumes before removal");
    const char *old = getenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
    char saved[64] = "";
    if (old)
        snprintf(saved, sizeof(saved), "%s", old);
    wl_session_t *session = NULL, *reference = NULL;
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wirelog_error_t parse_error;
    wl_columnar_memory_governor_ref_t *governor = NULL;
    static tuple_collector_t actual, expected;
    const char *failure = NULL;
    const int64_t removed[] = { 10, 11 }, extra[] = { 21, 22 };
    wl_columnar_eval_serial_test_iteration_limit = capped ? 1 : 0;
    recursive_finish_hits = 0;
    recursive_finish_coord = NULL;
    atomic_store_explicit(&recursive_finish_dispatches, 0,
        memory_order_relaxed);
    idb_budget_changed = false;
#define RECURSIVE_FINISH_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                                      goto \
                                                      recursive_finish_cleanup; \
                                          } } while (0)
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1");
#else
    (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1", 1);
#endif
    program = wirelog_parse_string(capped
        ? ".decl e(x: int64, y: int64)\n"
            ".decl p(x: int64, y: int64)\n"
            ".decl z(x: int64, y: int64)\n"
            "p(x,y) :- e(x,y).\n"
            "p(x,z) :- p(x,y), e(y,z).\n"
            "z(x,y) :- p(x,y).\n"
        : ".decl e(x: int64, y: int64)\n"
            ".decl p(x: int64, y: int64)\n"
            ".decl z(x: int64, y: int64)\n"
            "p(x,y) :- e(x,y).\n"
            "p(x,w) :- p(x,y), p(y,z), p(z,w).\n"
            "z(x,y) :- p(x,y).\n", &parse_error);
    RECURSIVE_FINISH_CHECK(program, "parse recursive program");
    wl_fusion_apply(program, NULL);
    wl_jpp_apply(program, NULL);
    wl_sip_apply(program, NULL);
    RECURSIVE_FINISH_CHECK(wl_plan_from_program(program, &plan) == 0,
        "build recursive plan");
    RECURSIVE_FINISH_CHECK(plan && plan->stratum_count == 2,
        "recursive and downstream strata");
    RECURSIVE_FINISH_CHECK(wl_session_create(wl_backend_columnar(), plan,
        workers, &session) == 0 && wl_session_create(wl_backend_columnar(),
        plan, workers, &reference) == 0, "recovery sessions");
    recursive_finish_coord = COL_SESSION(session);
    governor = recursive_finish_coord->memory_governor;
    wl_columnar_memory_governor_ref_retain(governor);
    for (int64_t i = 1; i <= 20; i++) {
        const int64_t row[] = { i, i + 1 };
        RECURSIVE_FINISH_CHECK(wl_session_insert(session, "e", row, 1, 2)
            == 0 && wl_session_insert(reference, "e", row, 1, 2) == 0,
            "chain input");
    }
    wl_columnar_eval_test_before_final_normalize = recursive_finish_refuse;
    int rc = wl_session_step(session);
    RECURSIVE_FINISH_CHECK(rc == ENOSPC && wl_session_budget_denied(session)
        && recursive_finish_hits == 1, "real governor refusal at finalization");
    RECURSIVE_FINISH_CHECK(recursive_finish_coord->plain_step_completion_pending
        && !recursive_finish_coord->plain_step_completion_active,
        "refused recursive finalization retains an idle cursor");
    col_rel_t *head = session_find_rel(recursive_finish_coord, "p");
    RECURSIVE_FINISH_CHECK(head &&
        (capped ? head->nrows > 1 : head->nrows == 110),
        "merged recursive result");
    const uint64_t view = head->view_generation,
        storage = head->storage_generation;
    wl_columnar_eval_test_before_worker_dedup = recursive_finish_count_dispatch;
    memset(&actual, 0, sizeof(actual));
    RECURSIVE_FINISH_CHECK(wl_session_snapshot(session, collect_tuple, &actual)
        == ENOSPC && actual.count == 0 && wl_session_step(session) == ENOSPC,
        "repeated STEP/SNAPSHOT refusal emits nothing");
    RECURSIVE_FINISH_CHECK(head->view_generation == view
        && head->storage_generation == storage
        && recursive_finish_coord->total_iterations ==
        recursive_finish_iterations
        && memcmp(&recursive_finish_coord->frontiers[0],
        &recursive_finish_frontier, sizeof(recursive_finish_frontier)) == 0,
        "refusal does not publish storage or convergence");
    idb_restore_budget(recursive_finish_coord);
    RECURSIVE_FINISH_CHECK(wl_session_remove(session, "e", removed, 1, 2)
        == EBUSY && wl_session_insert(session, "e", extra, 1, 2) == EBUSY,
        "restored budget does not reopen pending input");
    wl_columnar_eval_test_before_final_normalize = NULL;
    memset(&actual, 0, sizeof(actual));
    rc = snapshot_retry ? wl_session_snapshot(session, collect_tuple, &actual)
        : wl_session_step(session);
    RECURSIVE_FINISH_CHECK(rc == 0
        && !recursive_finish_coord->plain_step_completion_pending
        && !recursive_finish_coord->plain_step_completion_active
        && atomic_load_explicit(&recursive_finish_dispatches,
        memory_order_relaxed) == 0,
        "completion drains without recursive redispatch");
    wl_columnar_eval_test_before_worker_dedup = NULL;
    RECURSIVE_FINISH_CHECK(wl_session_step(reference) == 0,
        "never-failed reference");
    RECURSIVE_FINISH_CHECK(recursive_finish_coord->total_iterations
        == COL_SESSION(reference)->total_iterations,
        "convergence iterations counted exactly once");
    if (capped) {
        col_rel_t *downstream = session_find_rel(recursive_finish_coord, "z");
        RECURSIVE_FINISH_CHECK(
            recursive_finish_coord->eval_stratum_iteration_capped
            && recursive_finish_coord->total_iterations == 0
            && (!downstream || downstream->nrows == 0),
            "capped completion skips convergence and downstream evaluation");
        if (snapshot_retry) {
            RECURSIVE_FINISH_CHECK(actual.count == (int)head->nrows,
                "capped snapshot emits the partial recursive result");
            for (int i = 0; i < actual.count; i++)
                RECURSIVE_FINISH_CHECK(strcmp(actual.relations[i], "p") == 0,
                    "capped snapshot excludes downstream relation");
        }
        goto recursive_finish_cleanup;
    }
    if (!snapshot_retry)
        RECURSIVE_FINISH_CHECK(wl_session_snapshot(session, collect_tuple,
            &actual) == 0, "completed snapshot");
    memset(&expected, 0, sizeof(expected));
    RECURSIVE_FINISH_CHECK(wl_session_snapshot(reference, collect_tuple,
        &expected) == 0 && recursive_finish_model(&actual, false)
        && recursive_finish_model(&expected, false),
        "both complete models match every expected tuple");
    RECURSIVE_FINISH_CHECK(wl_session_remove(session, "e", removed, 1, 2)
        == 0 && wl_session_remove(reference, "e", removed, 1, 2) == 0
        && wl_session_step(session) == 0 && wl_session_step(reference) == 0,
        "remove and step after completion");
    memset(&actual, 0, sizeof(actual));
    memset(&expected, 0, sizeof(expected));
    RECURSIVE_FINISH_CHECK(wl_session_snapshot(session, collect_tuple, &actual)
        == 0 && wl_session_snapshot(reference, collect_tuple, &expected) == 0
        && recursive_finish_model(&actual, true)
        && recursive_finish_model(&expected, true),
        "removed edge and all paths crossing it disappear from both relations");
recursive_finish_cleanup:
    wl_columnar_eval_serial_test_iteration_limit = 0;
    wl_columnar_eval_test_before_final_normalize = NULL;
    wl_columnar_eval_test_before_worker_dedup = NULL;
    if (session) {
        idb_restore_budget(COL_SESSION(session));
        wl_session_destroy(session);
    }
    if (reference)
        wl_session_destroy(reference);
    wl_plan_free(plan);
    wirelog_program_free(program);
    if (governor) {
        if (wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)) != 0)
            failure = "recursive completion leaked a reservation";
        wl_columnar_memory_governor_ref_release(governor);
    }
    recursive_finish_coord = NULL;
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER", old ? saved : "");
#else
    if (old)
        (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", saved, 1);
    else
        (void)unsetenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
#endif
    if (failure) {
        printf(" (W=%u snapshot=%d)", workers, snapshot_retry);
        FAIL(failure);
    } else {
        PASS();
    }
#undef RECURSIVE_FINISH_CHECK
}
#endif

/* Programs for the failed-attempt tests (#2348).  They need the adaptive worker
 * choice to keep every worker, hence WIRELOG_TDD_MIN_ROWS_PER_WORKER=1. */
#define FAILED_ATTEMPT_DECLS \
        ".decl e(x: int64, y: int64)\n.decl p(x: int64, y: int64)\n" \
        "p(x,y) :- e(x,y).\n"
static const char failed_attempt_triple[] = FAILED_ATTEMPT_DECLS
    "p(x,w) :- p(x,y), p(y,z), p(z,w).\n";
static const char failed_attempt_binary[] = FAILED_ATTEMPT_DECLS
    "p(x,w) :- p(x,y), p(y,w).\n";

typedef struct {
    char value[64];
    bool saved;
} failed_attempt_env_t;

static void
failed_attempt_env_set(failed_attempt_env_t *env)
{
    const char *saved = getenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
    env->saved = saved != NULL;
    if (saved)
        snprintf(env->value, sizeof(env->value), "%s", saved);
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1");
#else
    (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1", 1);
#endif
}

/* Unset the knob instead, so a W>=2 step picks its workers the way a default
 * session does. */
static void
failed_attempt_env_clear(failed_attempt_env_t *env)
{
    const char *saved = getenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
    env->saved = saved != NULL;
    if (saved)
        snprintf(env->value, sizeof(env->value), "%s", saved);
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "");
#else
    (void)unsetenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
#endif
}

static void
failed_attempt_env_restore(const failed_attempt_env_t *env)
{
#ifdef _WIN32
    (void)_putenv_s("WIRELOG_TDD_MIN_ROWS_PER_WORKER",
        env->saved ? env->value : "");
#else
    if (env->saved)
        (void)setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", env->value, 1);
    else
        (void)unsetenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
#endif
}

static int
failed_attempt_insert_chain(wl_session_t *session, int64_t edges)
{
    for (int64_t i = 1; i <= edges; i++) {
        const int64_t row[2] = { i, i + 1 };
        int rc = wl_session_insert(session, "e", row, 1, 2);
        if (rc != 0)
            return rc;
    }
    return 0;
}

/* A budget that refuses the TDD channel reservation must fail the step, not
 * abort the process when the channel is released (#2348). */
static void
test_refused_channel_reservation(uint32_t workers, const char *program)
{
    TEST("refused TDD channel reservation returns an error");
    failed_attempt_env_t env;
    const char *failure = NULL;
    uint32_t refused = 0;
    failed_attempt_env_set(&env);
    wl_plan_t *plan = build_plan(program);
    if (!plan)
        failure = "plan";
    for (uint64_t slack = 8192; !failure && slack <= 43008; slack += 512) {
        wl_session_t *session = NULL;
        if (wl_session_create(wl_backend_columnar(), plan, workers, &session)
            != 0) {
            failure = "session";
            break;
        }
        wl_col_session_t *coord = COL_SESSION(session);
        wl_columnar_memory_governor_t *budget =
            wl_columnar_memory_governor_ref_get(coord->memory_governor);
        const uint64_t limit = atomic_load_explicit(&budget->usable_bytes,
                memory_order_relaxed);
        const wl_columnar_memory_mode_t mode = budget->mode;
        if (failed_attempt_insert_chain(session, 20) != 0)
            failure = "insert";
        budget->mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
        atomic_store_explicit(&budget->usable_bytes,
            wl_columnar_memory_reserved(budget) + slack, memory_order_relaxed);
        if (!failure && wl_session_step(session) != 0)
            refused++;
        budget->mode = mode;
        atomic_store_explicit(&budget->usable_bytes, limit,
            memory_order_relaxed);
        if (!failure && coord->tdd_channel_reservation.bytes != 0
            && !coord->tdd_workers_count)
            failure = "refused channel reservation still holds bytes";
        wl_session_destroy(session);
    }
    if (!failure && refused == 0)
        failure = "no budget in the scan refused the step";
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
}

/* Refuse the final normalization of one relation, once per attempt, on the
 * coordinator (#2348). */
static const char *failed_attempt_refuse_rel;
static unsigned failed_attempt_refuse_hits;

static void
failed_attempt_refuse_finalize(wl_col_session_t *coord, col_rel_t *target)
{
    if (coord->coordinator
        || strcmp(target->name, failed_attempt_refuse_rel) != 0)
        return;
    failed_attempt_refuse_hits++;
    if (!idb_budget_changed)
        idb_set_budget(coord);
}

/* Refuse on a later delta clone of `p`: the first evaluation is mid-fixpoint,
 * with rows in the head and no cursor.  Works at any worker count on the serial
 * path. */
static unsigned failed_attempt_clone_hits;

static void
failed_attempt_refuse_clone(wl_col_session_t *sess, col_rel_t *target)
{
    if (strcmp(target->name, "p") == 0 && ++failed_attempt_clone_hits == 3
        && !idb_budget_changed)
        idb_set_budget(sess);
}

/* Refuse mid-fixpoint: rows from earlier iterations are in the head (#2348). */
static void
failed_attempt_refuse_after_iteration(wl_col_session_t *coord,
    uint32_t iteration, bool before)
{
    if (!before && iteration == 1 && !idb_budget_changed)
        idb_set_budget(coord);
}

static uint64_t failed_attempt_ignored_rows;

static void
failed_attempt_count_row(const char *relation, const int64_t *row,
    uint32_t ncols, void *user)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (*(uint64_t *)user)++;
}

static int
failed_attempt_verb(wl_session_t *session, bool snapshot)
{
    return snapshot ? wl_session_snapshot(session, failed_attempt_count_row,
               &failed_attempt_ignored_rows) : wl_session_step(session);
}

static bool
failed_attempt_rel_contains(const col_rel_t *rel, int64_t x, int64_t y)
{
    for (uint32_t i = 0; i < rel->nrows; i++) {
        if (col_rel_get(rel, i, 0) == x && col_rel_get(rel, i, 1) == y)
            return true;
    }
    return false;
}

/* Same count of two-column rows in each named relation, and the same set in
 * both directions, so a duplicate cannot stand in for a lost row. */
static const char *
failed_attempt_models_match(wl_session_t *actual, wl_session_t *reference,
    const char *const *names, unsigned name_count)
{
    for (unsigned n = 0; n < name_count; n++) {
        const col_rel_t *a = session_find_rel(COL_SESSION(actual), names[n]);
        const col_rel_t *b = session_find_rel(COL_SESSION(reference), names[n]);
        if (!a || !b || a->ncols != 2 || b->ncols != 2)
            return "failed attempt compare: relation shape";
        if (a->nrows != b->nrows) {
            printf(" (%s: %u rows vs %u)", names[n], a->nrows, b->nrows);
            return "failed attempt compare: row count differs";
        }
        for (uint32_t i = 0; i < a->nrows; i++) {
            if (!failed_attempt_rel_contains(b, col_rel_get(a, i, 0),
                col_rel_get(a, i, 1))
                || !failed_attempt_rel_contains(a, col_rel_get(b, i, 0),
                col_rel_get(b, i, 1)))
                return "failed attempt compare: row sets differ";
        }
    }
    return NULL;
}

enum {
    FAILED_ATTEMPT_THEN_NOTHING = 0,
    FAILED_ATTEMPT_THEN_REMOVE = 1,
    FAILED_ATTEMPT_THEN_INSERT = 2
};

static int
failed_attempt_change_input(wl_session_t *session, unsigned change)
{
    static const int64_t edge[2] = { 10, 11 };
    static const int64_t extra[2] = { 21, 22 };
    return change == FAILED_ATTEMPT_THEN_REMOVE
           ? wl_session_remove(session, "e", edge, 1, 2)
           : change == FAILED_ATTEMPT_THEN_INSERT
           ? wl_session_insert(session, "e", extra, 1, 2) : 0;
}

static const char *
failed_attempt_check_reference(wl_session_t *session, wl_plan_t *plan,
    uint32_t workers, unsigned change, const char *const *names,
    unsigned name_count)
{
    wl_session_t *reference = NULL;
    const char *failure = NULL;
    if (wl_session_create(wl_backend_columnar(), plan, workers, &reference)
        != 0)
        return "failed attempt reference session";
    if (failed_attempt_insert_chain(reference, 20) != 0
        || failed_attempt_change_input(reference, change) != 0
        || wl_session_step(reference) != 0)
        failure = "failed attempt reference evaluation";
    else
        failure = failed_attempt_models_match(session, reference, names,
                name_count);
    wl_session_destroy(reference);
    return failure;
}

/* A refused recursive final normalization: a STEP keeps its merged result behind
 * a cursor and input stays refused until it completes.  A SNAPSHOT arms nothing,
 * so input stays open and the next evaluation must derive the model from the
 * current input alone (#2348). */
static void
test_failed_attempt_refused_finalize(uint32_t workers, const char *program,
    const char *refuse_rel, const char *const *names, unsigned name_count,
    bool fail_snapshot, bool recover_snapshot, unsigned change)
{
    TEST("failed recursive finalization re-derives from the current input");
    failed_attempt_env_t env;
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define ATTEMPT_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                             goto attempt_cleanup; \
                                 } } while (0)
    failed_attempt_env_set(&env);
    idb_budget_changed = false;
    failed_attempt_refuse_rel = refuse_rel;
    failed_attempt_refuse_hits = 0;
    wl_plan_t *plan = build_plan(program);
    ATTEMPT_CHECK(plan, "attempt plan");
    ATTEMPT_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "attempt session");
    wl_col_session_t *coord = COL_SESSION(session);
    ATTEMPT_CHECK(failed_attempt_insert_chain(session, 20) == 0,
        "attempt input");
    wl_columnar_eval_test_before_final_normalize =
        failed_attempt_refuse_finalize;
    int rc = failed_attempt_verb(session, fail_snapshot);
    wl_columnar_eval_test_before_final_normalize = NULL;
    idb_restore_budget(coord);
    ATTEMPT_CHECK(failed_attempt_refuse_hits != 0, "attempt reached the hook");
    ATTEMPT_CHECK(rc == ENOSPC && wl_session_budget_denied(session)
        && coord->plain_step_completion_pending == !fail_snapshot,
        "attempt refusal");
    if (!fail_snapshot) {
        ATTEMPT_CHECK(change == FAILED_ATTEMPT_THEN_NOTHING
            || failed_attempt_change_input(session, change) == EBUSY,
            "attempt input refused behind the cursor");
        ATTEMPT_CHECK(failed_attempt_verb(session, recover_snapshot) == 0,
            "attempt cursor recovery");
    }
    ATTEMPT_CHECK(failed_attempt_change_input(session, change) == 0,
        "attempt input open");
    ATTEMPT_CHECK(failed_attempt_verb(session, recover_snapshot) == 0,
        "attempt recovery");
    failure = failed_attempt_check_reference(session, plan, workers, change,
            names, name_count);
    if (failure)
        goto attempt_cleanup;
    ATTEMPT_CHECK(coord->uncommitted_strata_extent == 0,
        "attempt extent after the commit");
attempt_cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef ATTEMPT_CHECK
}

/* A reader on a worker relation refuses worker retirement in a recursive
 * stratum.  Only worker 0's relation is read; the caller reads these after the
 * join (#2348). */
static wl_columnar_source_access_reader_t failed_attempt_reader;
static int failed_attempt_reader_rc;

static void
failed_attempt_hold_worker_input(wl_col_session_t *coord, uint32_t iteration,
    bool before)
{
    (void)iteration;
    if (before || failed_attempt_reader.owner || coord->tdd_workers_count == 0)
        return;
    col_rel_t *worker_input = session_find_rel(&coord->tdd_workers[0], "e");
    failed_attempt_reader_rc = worker_input
        ? col_rel_source_reader_acquire(worker_input, &failed_attempt_reader)
        : ENOENT;
}

static void
test_failed_attempt_refused_retirement(uint32_t workers, const char *program,
    bool snapshot)
{
    TEST("failed recursive worker retirement recovers after the reader goes");
    static const char *const names[] = { "p" };
    failed_attempt_env_t env;
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define RETIRED_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                             goto retired_cleanup; \
                                 } } while (0)
    failed_attempt_env_set(&env);
    memset(&failed_attempt_reader, 0, sizeof(failed_attempt_reader));
    failed_attempt_reader_rc = EINVAL;
    wl_plan_t *plan = build_plan(program);
    RETIRED_CHECK(plan, "retired plan");
    RETIRED_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "retired session");
    wl_col_session_t *coord = COL_SESSION(session);
    RETIRED_CHECK(failed_attempt_insert_chain(session, 20) == 0,
        "retired input");
    wl_columnar_eval_test_subpass_boundary = failed_attempt_hold_worker_input;
    int rc = failed_attempt_verb(session, snapshot);
    wl_columnar_eval_test_subpass_boundary = NULL;
    RETIRED_CHECK(failed_attempt_reader_rc == 0, "retired reader");
    RETIRED_CHECK(rc == EBUSY
        && coord->plain_step_completion_pending == !snapshot
        && coord->tdd_workers_count == workers, "retired refusal");
    RETIRED_CHECK(failed_attempt_verb(session, snapshot) == EBUSY,
        "retired retry with the reader held");
    RETIRED_CHECK(col_rel_source_reader_release(&failed_attempt_reader) == 0,
        "retired reader release");
    /* Depending on the strategy, input can stay refused until a retry retires
     * the retained workers. */
    int remove_rc = failed_attempt_change_input(session,
            FAILED_ATTEMPT_THEN_REMOVE);
    if (remove_rc == EBUSY) {
        RETIRED_CHECK(failed_attempt_verb(session, snapshot) == 0,
            "retired retry that retires the workers");
        remove_rc = failed_attempt_change_input(session,
                FAILED_ATTEMPT_THEN_REMOVE);
    }
    RETIRED_CHECK(remove_rc == 0, "retired remove");
    RETIRED_CHECK(failed_attempt_verb(session, snapshot) == 0
        && coord->tdd_workers_count == 0, "retired recovery");
    failure = failed_attempt_check_reference(session, plan, workers,
            FAILED_ATTEMPT_THEN_REMOVE, names, 1);
retired_cleanup:
    wl_columnar_eval_test_subpass_boundary = NULL;
    if (failed_attempt_reader.owner)
        (void)col_rel_source_reader_release(&failed_attempt_reader);
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef RETIRED_CHECK
}

/* An earlier stratum armed the cursor, so input stays refused.  On recovery the
 * failed stratum's partial rows are discarded and it runs again (#2348). */
static void
test_failed_attempt_with_cursor(uint32_t workers)
{
    TEST("failed fixpoint after an armed cursor keeps input refused");
    static const char program[] =
        ".decl e(x: int64, y: int64)\n.decl q(x: int64, y: int64)\n"
        ".decl p(x: int64, y: int64)\nq(x,y) :- e(x,y).\np(x,y) :- q(x,y).\n"
        "p(x,w) :- p(x,y), p(y,w).\n";
    static const char *const names[] = { "q", "p" };
    static const int64_t edge[2] = { 10, 11 };
    failed_attempt_env_t env;
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define ARMED_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                           goto armed_cleanup; \
                               } } while (0)
    failed_attempt_env_set(&env);
    idb_budget_changed = false;
    wl_plan_t *plan = build_plan(program);
    ARMED_CHECK(plan, "armed plan");
    ARMED_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "armed session");
    wl_col_session_t *coord = COL_SESSION(session);
    ARMED_CHECK(failed_attempt_insert_chain(session, 20) == 0, "armed input");
    wl_columnar_eval_test_subpass_boundary =
        failed_attempt_refuse_after_iteration;
    ARMED_CHECK(wl_session_step(session) != 0, "armed refusal");
    wl_columnar_eval_test_subpass_boundary = NULL;
    idb_restore_budget(coord);
    ARMED_CHECK(coord->plain_step_completion_pending
        && coord->plain_step_completion_phase
        == WL_COLUMNAR_PLAIN_STEP_COMPLETION_EVALUATE_REMAINING
        && coord->plain_step_completion_stratum == 0, "armed cursor");
    ARMED_CHECK(wl_session_remove(session, "e", edge, 1, 2) == EBUSY,
        "armed input refused");
    ARMED_CHECK(wl_session_step(session) == 0
        && !coord->plain_step_completion_pending, "armed recovery");
    failure = failed_attempt_check_reference(session, plan, workers,
            FAILED_ATTEMPT_THEN_NOTHING, names, 2);
armed_cleanup:
    wl_columnar_eval_test_subpass_boundary = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef ARMED_CHECK
}

/* Host facts in a rule head survive the discard; one removed after the failure
 * stays gone (#2348). */
static void
test_failed_attempt_host_seed(uint32_t workers)
{
    TEST("failed recursive fixpoint keeps host facts in the rule head");
    static const char text[] =
        ".decl e(x: int64, y: int64)\n.decl p(x: int64, y: int64)\n"
        "p(100,101).\np(101,102).\np(x,y) :- e(x,y).\n"
        "p(x,w) :- p(x,y), p(y,w).\n";
    static const int64_t seed[2] = { 100, 101 };
    failed_attempt_env_t env;
    wl_session_t *session = NULL;
    wl_session_t *reference = NULL;
    wirelog_program_t *program = NULL;
    wl_plan_t *plan = NULL;
    const char *failure = NULL;
    static const char *const names[] = { "p" };
    wirelog_error_t error;
#define SEED_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                          goto seed_cleanup; \
                              } } while (0)
    failed_attempt_env_set(&env);
    idb_budget_changed = false;
    program = wirelog_parse_string(text, &error);
    SEED_CHECK(program && wl_plan_from_program(program, &plan) == 0,
        "seed plan");
    SEED_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0
        && wl_session_create(wl_backend_columnar(), plan, workers,
        &reference) == 0, "seed sessions");
    SEED_CHECK(wl_session_load_facts(session, program) == 0
        && wl_session_load_facts(reference, program) == 0, "seed facts");
    SEED_CHECK(failed_attempt_insert_chain(session, 20) == 0
        && failed_attempt_insert_chain(reference, 20) == 0, "seed input");
    wl_columnar_eval_test_subpass_boundary =
        failed_attempt_refuse_after_iteration;
    int rc = wl_session_step(session);
    wl_columnar_eval_test_subpass_boundary = NULL;
    idb_restore_budget(COL_SESSION(session));
    SEED_CHECK(rc != 0 && !COL_SESSION(session)->plain_step_completion_pending,
        "seed refusal");
    SEED_CHECK(wl_session_remove(session, "p", seed, 1, 2) == 0
        && wl_session_remove(reference, "p", seed, 1, 2) == 0, "seed remove");
    SEED_CHECK(wl_session_step(session) == 0 && wl_session_step(reference) == 0,
        "seed recovery");
    failure = failed_attempt_models_match(session, reference, names, 1);
seed_cleanup:
    wl_columnar_eval_test_subpass_boundary = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    wirelog_program_free(program);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef SEED_CHECK
}

typedef struct {
    uint64_t added;
    uint64_t removed;
} failed_attempt_events_t;

static void
failed_attempt_count_event(const char *relation, const int64_t *row,
    uint32_t ncols, int32_t diff, void *user)
{
    failed_attempt_events_t *events = user;
    (void)row;
    (void)ncols;
    if (strcmp(relation, "p") != 0)
        return;
    if (diff > 0)
        events->added++;
    else
        events->removed++;
}

/* Removals applied after the failed attempt, before or after installing the
 * callback. */
enum {
    FAILED_CALLBACK_REMOVE_EDGE = 1,
    FAILED_CALLBACK_REMOVE_HEAD_ROW = 2
};

static int
failed_callback_remove(wl_session_t *session, unsigned removals)
{
    static const int64_t row[2] = { 10, 11 };
    int rc = 0;
    if (removals & FAILED_CALLBACK_REMOVE_HEAD_ROW)
        rc = wl_session_remove(session, "p", row, 1, 2);
    if (rc == 0 && (removals & FAILED_CALLBACK_REMOVE_EDGE))
        rc = wl_session_remove(session, "e", row, 1, 2);
    return rc;
}

static void
failed_attempt_install_refusal(uint32_t workers)
{
    if (workers <= 1)
        wl_columnar_eval_serial_test_before_delta_clone =
            failed_attempt_refuse_clone;
    else
        wl_columnar_eval_test_subpass_boundary =
            failed_attempt_refuse_after_iteration;
}

static void
failed_attempt_clear_refusal(void)
{
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    wl_columnar_eval_test_subpass_boundary = NULL;
}

/* A delta callback installed after a failed first plain evaluation must report
 * the whole model, not take the failed attempt's rows as its baseline, and a
 * head row removed from that attempt was never published (#2348). */
static void
test_failed_attempt_then_callback(uint32_t workers, unsigned removals,
    bool remove_first)
{
    TEST("delta callback after a failed attempt reports the whole model");
    failed_attempt_env_t env;
    failed_attempt_events_t events = { 0 }, expected = { 0 };
    wl_session_t *session = NULL, *reference = NULL;
    const char *failure = NULL;
#define EVENT_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                           goto event_cleanup; \
                               } } while (0)
    failed_attempt_env_set(&env);
    idb_budget_changed = false;
    failed_attempt_clone_hits = 0;
    wl_plan_t *plan = build_plan(failed_attempt_binary);
    EVENT_CHECK(plan, "event plan");
    EVENT_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0 && wl_session_create(wl_backend_columnar(), plan,
        workers, &reference) == 0, "event sessions");
    EVENT_CHECK(failed_attempt_insert_chain(session, 20) == 0
        && failed_attempt_insert_chain(reference, 20) == 0, "event input");
    failed_attempt_install_refusal(workers);
    int rc = wl_session_step(session);
    failed_attempt_clear_refusal();
    idb_restore_budget(COL_SESSION(session));
    EVENT_CHECK(rc != 0 && !COL_SESSION(session)->plain_step_completion_pending,
        "event refusal");
    const col_rel_t *head = session_find_rel(COL_SESSION(session), "p");
    EVENT_CHECK(head && head->nrows > 0,
        "event failed attempt left no rows to mistake");
    if (removals && remove_first) {
        EVENT_CHECK(failed_callback_remove(session, removals) == 0,
            "event remove before the callback");
    }
    wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    wl_session_set_delta_cb(reference, failed_attempt_count_event, &expected);
    if (removals && !remove_first) {
        EVENT_CHECK(failed_callback_remove(session, removals) == 0,
            "event remove after the callback");
    }
    if (removals & FAILED_CALLBACK_REMOVE_EDGE) {
        /* Only the edge exists in a session that never derived the head row. */
        EVENT_CHECK(failed_callback_remove(reference,
            FAILED_CALLBACK_REMOVE_EDGE) == 0, "event reference remove");
    }
    EVENT_CHECK(wl_session_step(session) == 0
        && wl_session_step(reference) == 0, "event recovery");
    EVENT_CHECK(expected.added == (removals & FAILED_CALLBACK_REMOVE_EDGE
        ? 100u : 210u) && expected.removed == 0, "event reference stream");
    if (events.added != expected.added || events.removed != expected.removed) {
        printf(" (+%llu -%llu)", (unsigned long long)events.added,
            (unsigned long long)events.removed);
        failure = "event stream differs from the reference";
    }
event_cleanup:
    failed_attempt_clear_refusal();
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef EVENT_CHECK
}

/* After a later plain evaluation fails, the committed model is gone, so no
 * baseline can yield correct events.  The retry reports nothing, and the
 * callback observes from the next step (#2348). */
static void
test_failed_later_attempt_then_callback(uint32_t workers, bool remove_edge)
{
    TEST("delta callback after a failed later attempt starts at the next step");
    static const char *const names[] = { "p" };
    static const int64_t added[2] = { 21, 22 };
    static const int64_t next[2] = { 22, 23 };
    static const int64_t edge[2] = { 10, 11 };
    failed_attempt_env_t env;
    failed_attempt_events_t events = { 0 }, expected = { 0 };
    wl_session_t *session = NULL, *reference = NULL;
    const char *failure = NULL;
#define LATER_EVENT_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                                 goto later_event_cleanup; \
                                     } } while (0)
    failed_attempt_env_set(&env);
    idb_budget_changed = false;
    failed_attempt_clone_hits = 0;
    wl_plan_t *plan = build_plan(failed_attempt_binary);
    LATER_EVENT_CHECK(plan, "later event plan");
    LATER_EVENT_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0 && wl_session_create(wl_backend_columnar(), plan,
        workers, &reference) == 0, "later event sessions");
    LATER_EVENT_CHECK(failed_attempt_insert_chain(session, 20) == 0
        && failed_attempt_insert_chain(reference, 20) == 0
        && wl_session_step(session) == 0 && wl_session_step(reference) == 0,
        "later event commit");
    LATER_EVENT_CHECK(wl_session_insert(session, "e", added, 1, 2) == 0
        && wl_session_insert(reference, "e", added, 1, 2) == 0,
        "later event input");
    failed_attempt_install_refusal(workers);
    int rc = wl_session_step(session);
    failed_attempt_clear_refusal();
    idb_restore_budget(COL_SESSION(session));
    LATER_EVENT_CHECK(rc != 0
        && !COL_SESSION(session)->plain_step_completion_pending,
        "later event refusal");
    wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    if (remove_edge) {
        LATER_EVENT_CHECK(wl_session_remove(session, "e", edge, 1, 2) == 0
            && wl_session_remove(reference, "e", edge, 1, 2) == 0,
            "later event remove");
    }
    LATER_EVENT_CHECK(wl_session_step(session) == 0
        && wl_session_step(reference) == 0, "later event retry");
    LATER_EVENT_CHECK(events.added == 0 && events.removed == 0,
        "later event retry reported events");
    failure = failed_attempt_models_match(session, reference, names, 1);
    if (failure)
        goto later_event_cleanup;
    /* From here the callback sees exact changes from the committed model. */
    wl_session_set_delta_cb(reference, failed_attempt_count_event, &expected);
    LATER_EVENT_CHECK(wl_session_insert(session, "e", next, 1, 2) == 0
        && wl_session_insert(reference, "e", next, 1, 2) == 0
        && wl_session_step(session) == 0 && wl_session_step(reference) == 0,
        "later event next step");
    LATER_EVENT_CHECK(expected.added != 0, "later event reference stream");
    LATER_EVENT_CHECK(events.added == expected.added
        && events.removed == expected.removed,
        "later event next step differs from the reference");
    failure = failed_attempt_models_match(session, reference, names, 1);
later_event_cleanup:
    failed_attempt_clear_refusal();
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef LATER_EVENT_CHECK
}

/* Workers retained by a failed later evaluation can borrow a head that survived
 * its commit, which refuses the clear unless they retire first (#2348). */
static wl_columnar_source_access_reader_t failed_later_reader;

static void
failed_later_hold_worker_head(wl_col_session_t *coord, uint32_t iteration,
    bool before)
{
    /* Fail before the merge, so that no cursor keeps the attempt resumable. */
    failed_attempt_refuse_after_iteration(coord, iteration, before);
    if (before || failed_later_reader.owner || coord->tdd_workers_count == 0)
        return;
    col_rel_t *worker_head = session_find_rel(&coord->tdd_workers[0], "r");
    if (worker_head)
        (void)col_rel_source_reader_acquire(worker_head, &failed_later_reader);
}

static void
test_failed_later_attempt_retained_workers(uint32_t workers, bool snapshot)
{
    TEST("failed later evaluation retires retained workers before clearing");
    static const char program[] = FAILED_ATTEMPT_DECLS
        "p(x,w) :- p(x,y), p(y,w).\n.decl r(x: int64, y: int64)\n"
        "r(x,y) :- p(x,y).\n";
    static const char *const names[] = { "p", "r" };
    failed_attempt_env_t env;
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define RETAINED_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                              goto retained_cleanup; \
                                  } } while (0)
    failed_attempt_env_set(&env);
    memset(&failed_later_reader, 0, sizeof(failed_later_reader));
    wl_plan_t *plan = build_plan(program);
    RETAINED_CHECK(plan, "retained plan");
    RETAINED_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "retained session");
    wl_col_session_t *coord = COL_SESSION(session);
    RETAINED_CHECK(failed_attempt_insert_chain(session, 20) == 0
        && wl_session_step(session) == 0, "retained commit");
    RETAINED_CHECK(failed_attempt_change_input(session,
        FAILED_ATTEMPT_THEN_INSERT) == 0, "retained input");
    wl_columnar_eval_test_subpass_boundary = failed_later_hold_worker_head;
    int rc = wl_session_step(session);
    wl_columnar_eval_test_subpass_boundary = NULL;
    idb_restore_budget(coord);
    RETAINED_CHECK(failed_later_reader.owner && rc != 0
        && !coord->plain_step_completion_pending
        && coord->tdd_workers_count > 0, "retained refusal");
    RETAINED_CHECK(col_rel_source_reader_release(&failed_later_reader) == 0,
        "retained reader release");
    if (snapshot) {
        rc = wl_session_snapshot(session, failed_attempt_count_row,
                &failed_attempt_ignored_rows);
    } else {
        rc = wl_session_step(session);
    }
    RETAINED_CHECK(rc == 0 && coord->tdd_workers_count == 0,
        "retained recovery");
    failure = failed_attempt_check_reference(session, plan, workers,
            FAILED_ATTEMPT_THEN_INSERT, names, 2);
retained_cleanup:
    wl_columnar_eval_test_subpass_boundary = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    if (failed_later_reader.owner)
        (void)col_rel_source_reader_release(&failed_later_reader);
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef RETAINED_CHECK
}

#ifdef WL_TEST_ALLOC_WRAP
static void
failed_attempt_fail_alloc_after_iteration(wl_col_session_t *coord,
    uint32_t iteration, bool before)
{
    (void)coord;
    if (!before && iteration == 1)
        fail_next_alloc = true;
}
#endif

static void
test_failed_attempt_mid_fixpoint(uint32_t workers, const char *program,
    bool fail_alloc)
{
    TEST("failed recursive fixpoint re-derives from the current input");
    static const char *const names[] = { "p" };
    failed_attempt_env_t env;
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define MID_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                         goto mid_cleanup; \
                             } } while (0)
    failed_attempt_env_set(&env);
    idb_budget_changed = false;
    failed_attempt_clone_hits = 0;
    wl_plan_t *plan = build_plan(program);
    MID_CHECK(plan, "mid plan");
    MID_CHECK(wl_session_create(wl_backend_columnar(), plan, workers, &session)
        == 0, "mid session");
    wl_col_session_t *coord = COL_SESSION(session);
    MID_CHECK(failed_attempt_insert_chain(session, 20) == 0, "mid input");
    failed_attempt_install_refusal(workers);
#ifdef WL_TEST_ALLOC_WRAP
    if (fail_alloc)
        wl_columnar_eval_test_subpass_boundary =
            failed_attempt_fail_alloc_after_iteration;
#else
    (void)fail_alloc;
#endif
    int rc = wl_session_step(session);
    failed_attempt_clear_refusal();
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    idb_restore_budget(coord);
    MID_CHECK(rc != 0 && !coord->plain_step_completion_pending, "mid refusal");
    const col_rel_t *head = session_find_rel(coord, "p");
    MID_CHECK(head && head->nrows > 0, "mid failed attempt left no rows");
    int remove_rc = failed_attempt_change_input(session,
            FAILED_ATTEMPT_THEN_REMOVE);
    MID_CHECK(remove_rc == 0, "mid input stays open");
    MID_CHECK(wl_session_step(session) == 0, "mid recovery");
    failure = failed_attempt_check_reference(session, plan, workers,
            FAILED_ATTEMPT_THEN_REMOVE, names, 1);
mid_cleanup:
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    wl_columnar_eval_test_subpass_boundary = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef MID_CHECK
}

/* Per-relation counts of final normalizations on the coordinator (#2329). */
static const char *replay_refuse_rel;
static unsigned replay_counts[3];
static const char *const replay_names[3] = { "a", "b", "c" };
static unsigned replay_refuse_mode;

static void
replay_count_and_refuse(wl_col_session_t *coord, col_rel_t *target)
{
    if (coord->coordinator)
        return;
    for (unsigned i = 0; i < 3; i++) {
        if (strcmp(target->name, replay_names[i]) == 0)
            replay_counts[i]++;
    }
    if (strcmp(target->name, replay_refuse_rel) != 0)
        return;
#ifdef WL_TEST_ALLOC_WRAP
    if (replay_refuse_mode == COMPLETION_FAIL_ALLOC) {
        fail_next_alloc = true;
        return;
    }
#endif
    if (!idb_budget_changed)
        idb_set_budget(coord);
}

/* Two relations in one partitioned nonrecursive stratum, the second refused.
 * The first is not finalized again on any retry (#2329). */
static void
test_completion_no_finalize_replay(uint32_t workers)
{
    TEST("W>=2 retries do not finalize a finished relation again");
    uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    uint32_t key = 0;
    wl_plan_op_exchange_t exchange = { .num_workers = 1,
                                       .key_col_idxs = &key,
                                       .key_col_count = 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_VARIABLE, .relation_name = "input" },
        { .op = WL_PLAN_OP_FILTER, .filter_expr = { predicate, 2 } },
        { .op = WL_PLAN_OP_CONSOLIDATE },
        { .op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange }
    };
    wl_plan_relation_t relations[] = {
        { .name = "a", .delta_name = "$d$a", .ops = ops, .op_count = 4 },
        { .name = "b", .delta_name = "$d$b", .ops = ops, .op_count = 4 }
    };
    wl_plan_stratum_t stratum = { .relations = relations, .relation_count = 2,
                                  .is_recursive = false };
    const char *edb[] = { "input" };
    wl_plan_t plan = { .strata = &stratum, .stratum_count = 1,
                       .edb_relations = edb, .edb_count = 1 };
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    const char *failure = NULL;
#define NO_REPLAY_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                               goto no_replay_cleanup; \
                                   } } while (0)
    memset(replay_counts, 0, sizeof(replay_counts));
    replay_refuse_rel = "b";
    replay_refuse_mode = COMPLETION_FAIL_BUDGET;
    idb_budget_changed = false;
    NO_REPLAY_CHECK(wl_session_create(wl_backend_columnar(), &plan, workers,
        &session) == 0, "no-replay session");
    wl_col_session_t *coord = COL_SESSION(session);
    values = malloc(65536 * sizeof(*values));
    NO_REPLAY_CHECK(values, "no-replay values");
    for (uint32_t i = 0; i < 65536; i++)
        values[i] = i & 1 ? 42 : 7;
    NO_REPLAY_CHECK(wl_session_insert(session, "input", values, 65536, 1) == 0,
        "no-replay input");
    wl_columnar_eval_test_before_final_normalize = replay_count_and_refuse;
    NO_REPLAY_CHECK(wl_session_step(session) == ENOSPC
        && coord->plain_step_completion_pending
        && coord->plain_step_completion_relation == 1
        && replay_counts[0] == 1 && replay_counts[1] == 1, "no-replay refusal");
    for (unsigned retry = 0; retry < 3; retry++) {
        NO_REPLAY_CHECK(wl_session_step(session) == ENOSPC
            && replay_counts[0] == 1 && replay_counts[1] == retry + 2,
            "no-replay retry");
    }
    idb_restore_budget(coord);
    replay_refuse_rel = "none";
    NO_REPLAY_CHECK(wl_session_step(session) == 0 && replay_counts[0] == 1,
        "no-replay recovery");
    const col_rel_t *a = session_find_rel(coord, "a");
    const col_rel_t *b = session_find_rel(coord, "b");
    NO_REPLAY_CHECK(a && b && a->nrows == 2 && b->nrows == 2,
        "no-replay rows");
no_replay_cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    free(values);
    wl_session_destroy(session);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef NO_REPLAY_CHECK
}

static void
replay_refuse_in_fixpoint(wl_col_session_t *coord, uint32_t iteration,
    bool before)
{
    if (before || iteration != 1)
        return;
#ifdef WL_TEST_ALLOC_WRAP
    if (replay_refuse_mode == COMPLETION_FAIL_ALLOC) {
        fail_next_alloc = true;
        return;
    }
#endif
    if (!idb_budget_changed)
        idb_set_budget(coord);
}

/* The later stratum keeps failing with the same non-EBUSY code at W>=2, past an
 * armed cursor.  Earlier strata do not run again, input stays refused, and the
 * failed stratum runs again on each retry (#2329). */
static void
test_completion_later_stratum_repeats(uint32_t workers, unsigned mode)
{
    TEST("W>=2 repeated later-stratum failure keeps the prefix and the cursor");
    static const char program[] =
        ".decl e(x: int64, y: int64)\n.decl a(x: int64, y: int64)\n"
        ".decl b(x: int64, y: int64)\n.decl c(x: int64, y: int64)\n"
        "a(x,y) :- e(x,y).\nb(x,y) :- a(x,y).\nc(x,y) :- b(x,y).\n"
        "c(x,w) :- c(x,y), c(y,w).\n";
    static const char *const names[] = { "a", "b", "c" };
    static const int64_t edge[2] = { 10, 11 };
    const int expected_rc = mode == COMPLETION_FAIL_BUDGET ? ENOSPC : ENOMEM;
    failed_attempt_env_t env;
    wl_session_t *session = NULL, *reference = NULL;
    const char *failure = NULL;
#define LATER_REPEAT_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                                  goto later_repeat_cleanup; \
                                      } } while (0)
    failed_attempt_env_set(&env);
    memset(replay_counts, 0, sizeof(replay_counts));
    replay_refuse_rel = "none";
    replay_refuse_mode = mode;
    idb_budget_changed = false;
    wl_plan_t *plan = build_plan(program);
    LATER_REPEAT_CHECK(plan, "later repeat plan");
    LATER_REPEAT_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "later repeat session");
    wl_col_session_t *coord = COL_SESSION(session);
    LATER_REPEAT_CHECK(failed_attempt_insert_chain(session, 20) == 0,
        "later repeat input");
    wl_columnar_eval_test_before_final_normalize = replay_count_and_refuse;
    wl_columnar_eval_test_subpass_boundary = replay_refuse_in_fixpoint;
    LATER_REPEAT_CHECK(wl_session_step(session) == expected_rc,
        "later repeat first refusal");
    const uint32_t cursor_stratum = coord->plain_step_completion_stratum;
    LATER_REPEAT_CHECK(coord->plain_step_completion_pending
        && !coord->plain_step_completion_active
        && coord->plain_step_completion_phase
        == WL_COLUMNAR_PLAIN_STEP_COMPLETION_EVALUATE_REMAINING,
        "later repeat cursor");
    const unsigned first = replay_counts[0];
    const unsigned second = replay_counts[1];
    LATER_REPEAT_CHECK(first != 0, "later repeat counts");
    for (unsigned retry = 0; retry < 3; retry++) {
        LATER_REPEAT_CHECK(failed_attempt_verb(session, retry % 2 == 1)
            == expected_rc, "later repeat retry code");
        LATER_REPEAT_CHECK(replay_counts[0] == first
            && replay_counts[1] == second, "later repeat ran the prefix again");
        LATER_REPEAT_CHECK(coord->plain_step_completion_pending
            && !coord->plain_step_completion_active
            && coord->plain_step_completion_stratum == cursor_stratum,
            "later repeat cursor moved");
        LATER_REPEAT_CHECK(wl_session_remove(session, "e", edge, 1, 2) == EBUSY,
            "later repeat input stays refused");
    }
    wl_columnar_eval_test_before_final_normalize = NULL;
    wl_columnar_eval_test_subpass_boundary = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    idb_restore_budget(coord);
    LATER_REPEAT_CHECK(wl_session_step(session) == 0
        && !coord->plain_step_completion_pending, "later repeat recovery");
    failure = failed_attempt_check_reference(session, plan, workers,
            FAILED_ATTEMPT_THEN_NOTHING, names, 3);
later_repeat_cleanup:
    wl_columnar_eval_test_before_final_normalize = NULL;
    wl_columnar_eval_test_subpass_boundary = NULL;
#ifdef WL_TEST_ALLOC_WRAP
    fail_next_alloc = false;
#endif
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef LATER_REPEAT_CHECK
}

/* A callback installed while a cursor is pending reports nothing for the step
 * that resumes it and observes from the following step (#2348). */
static void
test_completion_cursor_then_callback(void)
{
    TEST("callback installed under a cursor starts at the next step");
    static const char program[] =
        ".decl e(x: int64, y: int64)\n.decl q(x: int64, y: int64)\n"
        ".decl p(x: int64, y: int64)\nq(x,y) :- e(x,y).\np(x,y) :- q(x,y).\n"
        "p(x,w) :- p(x,y), p(y,w).\n";
    static const int64_t edge[2] = { 21, 22 };
    failed_attempt_events_t events = { 0 };
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define CURSOR_CB_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                               goto cursor_cb_cleanup; \
                                   } } while (0)
    idb_budget_changed = false;
    failed_attempt_clone_hits = 0;
    wl_plan_t *plan = build_plan(program);
    CURSOR_CB_CHECK(plan, "cursor callback plan");
    CURSOR_CB_CHECK(wl_session_create(wl_backend_columnar(), plan, 1,
        &session) == 0, "cursor callback session");
    wl_col_session_t *coord = COL_SESSION(session);
    CURSOR_CB_CHECK(failed_attempt_insert_chain(session, 20) == 0,
        "cursor callback input");
    wl_columnar_eval_serial_test_before_delta_clone =
        failed_attempt_refuse_clone;
    int rc = wl_session_step(session);
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    idb_restore_budget(coord);
    CURSOR_CB_CHECK(rc != 0 && coord->plain_step_completion_pending,
        "cursor callback refusal");
    wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    CURSOR_CB_CHECK(wl_session_step(session) == 0
        && !coord->plain_step_completion_pending
        && events.added == 0 && events.removed == 0,
        "cursor callback resume reported events");
    const col_rel_t *p = session_find_rel(coord, "p");
    CURSOR_CB_CHECK(p && p->nrows == 210, "cursor callback model");
    CURSOR_CB_CHECK(wl_session_insert(session, "e", edge, 1, 2) == 0
        && wl_session_step(session) == 0, "cursor callback next step");
    p = session_find_rel(coord, "p");
    CURSOR_CB_CHECK(p && p->nrows == 231 && events.added == 21
        && events.removed == 0, "cursor callback next step events");
cursor_cb_cleanup:
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_plan_free(plan);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef CURSOR_CB_CHECK
}

/* A committed step whose clear fails after resetting the heads has lost the
 * committed model, so a callback installed before the retry reports nothing for
 * it and observes the next step exactly (#2348). */
static void
test_committed_clear_failure_then_callback(uint32_t workers)
{
    TEST("callback after a failed committed clear starts at the next step");
    static const char text[] =
        ".decl e(x: int64, y: int64)\n.decl p(x: int64, y: int64)\n"
        "p(100,101).\np(101,102).\np(x,y) :- e(x,y).\n"
        "p(x,w) :- p(x,y), p(y,w).\n";
    static const int64_t first[2] = { 21, 22 }, second[2] = { 22, 23 };
    static const char *const names[] = { "p" };
    failed_attempt_env_t env;
    failed_attempt_events_t events = { 0 };
    wl_session_t *session = NULL, *reference = NULL;
    wirelog_program_t *program = NULL;
    wl_plan_t *plan = NULL;
    const char *failure = NULL;
    wirelog_error_t error;
#define CLEAR_CB_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                              goto clear_cb_cleanup; \
                                  } } while (0)
    failed_attempt_env_set(&env);
    program = wirelog_parse_string(text, &error);
    CLEAR_CB_CHECK(program && wl_plan_from_program(program, &plan) == 0,
        "clear callback plan");
    CLEAR_CB_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0
        && wl_session_create(wl_backend_columnar(), plan, workers,
        &reference) == 0, "clear callback sessions");
    CLEAR_CB_CHECK(wl_session_load_facts(session, program) == 0
        && wl_session_load_facts(reference, program) == 0
        && failed_attempt_insert_chain(session, 20) == 0
        && failed_attempt_insert_chain(reference, 20) == 0
        && wl_session_step(session) == 0 && wl_session_step(reference) == 0,
        "clear callback commit");
    CLEAR_CB_CHECK(wl_session_insert(session, "e", first, 1, 2) == 0
        && wl_session_insert(reference, "e", first, 1, 2) == 0,
        "clear callback input");
    wl_columnar_session_test_fail_restore_seed = 1;
    int rc = wl_session_step(session);
    CLEAR_CB_CHECK(rc != 0 && wl_columnar_session_test_fail_restore_seed == 0,
        "clear callback refusal");
    wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    CLEAR_CB_CHECK(wl_session_step(session) == 0 && events.added == 0
        && events.removed == 0, "clear callback retry reported events");
    CLEAR_CB_CHECK(wl_session_step(reference) == 0, "clear callback reference");
    failure = failed_attempt_models_match(session, reference, names, 1);
    if (failure)
        goto clear_cb_cleanup;
    const col_rel_t *p = session_find_rel(COL_SESSION(reference), "p");
    CLEAR_CB_CHECK(p, "clear callback head");
    const uint32_t before = p->nrows;
    CLEAR_CB_CHECK(wl_session_insert(session, "e", second, 1, 2) == 0
        && wl_session_insert(reference, "e", second, 1, 2) == 0
        && wl_session_step(session) == 0 && wl_session_step(reference) == 0,
        "clear callback next step");
    p = session_find_rel(COL_SESSION(reference), "p");
    CLEAR_CB_CHECK(p && p->nrows > before
        && events.added == p->nrows - before && events.removed == 0,
        "clear callback next step events");
    failure = failed_attempt_models_match(session, reference, names, 1);
clear_cb_cleanup:
    wl_columnar_session_test_fail_restore_seed = 0;
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    wirelog_program_free(program);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef CLEAR_CB_CHECK
}

/* A committed step that stops at its iteration cap leaves no baseline, observed
 * or not.  An observer gives its baseline up, so input is accepted while the
 * session caps, and in both shapes the finishing step reports nothing and the
 * next one is exact (#2348). */
static void
test_capped_step_then_callback(uint32_t workers, bool observed)
{
    TEST("callback after a capped committed step starts at the next step");
    /* 0 needs a hundred rounds to reach 100; the others derive nothing. */
    static const char program[] =
        ".decl s(x: int64)\n.decl p(x: int64)\np(x) :- s(x).\n"
        "p(x + 1) :- p(x), x < 100.\n";
    static const int64_t base = 1000, first = 0, second = 200, third = -5;
    failed_attempt_env_t env;
    failed_attempt_events_t events = { 0 };
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define CAP_CB_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                            goto cap_cb_cleanup; \
                                } } while (0)
    failed_attempt_env_set(&env);
    wl_plan_t *plan = build_plan(program);
    CAP_CB_CHECK(plan, "cap callback plan");
    CAP_CB_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "cap callback session");
    wl_col_session_t *coord = COL_SESSION(session);
    if (observed)
        wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    CAP_CB_CHECK(wl_session_insert(session, "s", &base, 1, 1) == 0
        && wl_session_step(session) == 0, "cap callback commit");
    events = (failed_attempt_events_t){ 0 };
    CAP_CB_CHECK(wl_session_insert(session, "s", &first, 1, 1) == 0,
        "cap callback input");
    wl_columnar_eval_serial_test_iteration_limit = 1;
    CAP_CB_CHECK(wl_session_step(session) == 0
        && coord->eval_stratum_iteration_capped && events.added == 0
        && events.removed == 0, "cap callback capped step");
    wl_columnar_eval_serial_test_iteration_limit = 0;
    CAP_CB_CHECK(coord->delta_observer == NULL, "cap callback kept observer");
    if (!observed)
        wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    CAP_CB_CHECK(wl_session_insert(session, "s", &second, 1, 1) == 0,
        "cap callback input after the cap");
    CAP_CB_CHECK(wl_session_step(session) == 0
        && !coord->eval_stratum_iteration_capped && events.added == 0
        && events.removed == 0, "cap callback finishing step reported events");
    const col_rel_t *p = session_find_rel(coord, "p");
    CAP_CB_CHECK(p && p->nrows == 103, "cap callback model");
    CAP_CB_CHECK(wl_session_insert(session, "s", &third, 1, 1) == 0
        && wl_session_step(session) == 0, "cap callback next step");
    p = session_find_rel(coord, "p");
    CAP_CB_CHECK(p && p->nrows == 108 && events.added == 5
        && events.removed == 0, "cap callback next step events");
cap_cb_cleanup:
    wl_columnar_eval_serial_test_iteration_limit = 0;
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef CAP_CB_CHECK
}

/* An observed step detaches the head's columns but keeps its timestamp array.
 * A re-derivation whose first append outgrows that array must grow from no
 * column storage instead of refusing with EINVAL on every retry (#2348).  The
 * TDD worker knob stays unset so that W=2 reaches that append too. */
static void
test_observed_regrow_from_detached_head(uint32_t workers)
{
    TEST("observed step regrows a detached head past its timestamp array");
    static const char program[] =
        ".decl s(x: int64)\n.decl p(x: int64)\np(x) :- s(x).\n"
        "p(x + 1) :- p(x), x < 10.\n";
    static const int64_t base[] = { 9, 20 }, more[] = { 11, 12 }, last = 13;
    static const int64_t want[] = { 9, 10, 11, 12, 13, 20 };
    failed_attempt_env_t env;
    failed_attempt_events_t events = { 0 };
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define REGROW_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                            goto regrow_cleanup; \
                                } } while (0)
    failed_attempt_env_clear(&env);
    wl_plan_t *plan = build_plan(program);
    REGROW_CHECK(plan, "regrow plan");
    REGROW_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0, "regrow session");
    REGROW_CHECK(wl_session_insert(session, "s", base, 2, 1) == 0
        && wl_session_step(session) == 0, "regrow commit");
    wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    REGROW_CHECK(wl_session_insert(session, "s", more, 2, 1) == 0,
        "regrow input");
    REGROW_CHECK(wl_session_step(session) == 0, "regrow observed step");
    REGROW_CHECK(events.added == 2 && events.removed == 0,
        "regrow observed events");
    events = (failed_attempt_events_t){ 0 };
    REGROW_CHECK(wl_session_insert(session, "s", &last, 1, 1) == 0
        && wl_session_step(session) == 0 && events.added == 1
        && events.removed == 0, "regrow next step");
    const col_rel_t *p = session_find_rel(COL_SESSION(session), "p");
    REGROW_CHECK(p && p->nrows == sizeof(want) / sizeof(want[0]),
        "regrow row count");
    for (size_t i = 0; i < sizeof(want) / sizeof(want[0]); i++) {
        bool found = false;
        for (uint32_t r = 0; r < p->nrows && !found; r++)
            found = col_rel_get(p, r, 0) == want[i];
        REGROW_CHECK(found, "regrow model");
    }
regrow_cleanup:
    wl_session_destroy(session);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef REGROW_CHECK
}

/* An observed step that carries a removal and stops at its iteration cap gives
 * up the removal's retraction pre-seed together with its baseline.  Whatever
 * the host does next -- step again, snapshot, or add input first -- the model
 * then matches a session built from the final input (#2348).  Mode 0 steps
 * with input unchanged, 1 snapshots first, 2 inserts before stepping. */
static void
test_capped_removal_then_followup(uint32_t workers, unsigned mode)
{
    TEST("capped observed removal leaves no stale retraction seed");
    static const char program[] =
        ".decl s(x: int64)\n.decl p(x: int64)\np(x) :- s(x).\n"
        "p(x + 1) :- p(x), x < 100.\n";
    static const int64_t kept = 1000, removed = 50, added = 0, extra = -5;
    failed_attempt_env_t env;
    failed_attempt_events_t events = { 0 };
    wl_session_t *session = NULL, *reference = NULL;
    const char *failure = NULL;
#define CAP_RM_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                            goto cap_rm_cleanup; \
                                } } while (0)
    failed_attempt_env_set(&env);
    wl_plan_t *plan = build_plan(program);
    CAP_RM_CHECK(plan, "capped removal plan");
    CAP_RM_CHECK(wl_session_create(wl_backend_columnar(), plan, workers,
        &session) == 0 && wl_session_create(wl_backend_columnar(), plan,
        workers, &reference) == 0, "capped removal sessions");
    wl_col_session_t *coord = COL_SESSION(session);
    wl_session_set_delta_cb(session, failed_attempt_count_event, &events);
    CAP_RM_CHECK(wl_session_insert(session, "s", &kept, 1, 1) == 0
        && wl_session_insert(session, "s", &removed, 1, 1) == 0
        && wl_session_step(session) == 0, "capped removal commit");
    CAP_RM_CHECK(wl_session_remove(session, "s", &removed, 1, 1) == 0
        && wl_session_insert(session, "s", &added, 1, 1) == 0,
        "capped removal input");
    wl_columnar_eval_serial_test_iteration_limit = 1;
    int rc = wl_session_step(session);
    wl_columnar_eval_serial_test_iteration_limit = 0;
    CAP_RM_CHECK(rc == 0 && coord->eval_stratum_iteration_capped
        && coord->delta_observer == NULL, "capped removal capped step");
    if (mode == 2)
        CAP_RM_CHECK(wl_session_insert(session, "s", &extra, 1, 1) == 0,
            "capped removal input after the cap");
    CAP_RM_CHECK(failed_attempt_verb(session, mode == 1) == 0,
        "capped removal follow-up");
    CAP_RM_CHECK(!coord->eval_stratum_iteration_capped,
        "capped removal follow-up capped");
    CAP_RM_CHECK(wl_session_insert(reference, "s", &kept, 1, 1) == 0
        && wl_session_insert(reference, "s", &added, 1, 1) == 0
        && (mode != 2 || wl_session_insert(reference, "s", &extra, 1, 1) == 0)
        && wl_session_step(reference) == 0, "capped removal reference");
    const col_rel_t *a = session_find_rel(coord, "p");
    const col_rel_t *b = session_find_rel(COL_SESSION(reference), "p");
    CAP_RM_CHECK(a && b && a->nrows == b->nrows
        && b->nrows == (mode == 2 ? 107u : 102u), "capped removal row count");
    for (uint32_t i = 0; i < a->nrows; i++) {
        bool found = false;
        for (uint32_t j = 0; j < b->nrows && !found; j++)
            found = col_rel_get(a, i, 0) == col_rel_get(b, j, 0);
        CAP_RM_CHECK(found, "capped removal model differs");
    }
cap_rm_cleanup:
    wl_columnar_eval_serial_test_iteration_limit = 0;
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    failed_attempt_env_restore(&env);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef CAP_RM_CHECK
}

/* The W=1 analog: the second stratum keeps failing past the cursor that the
 * first stratum's commit armed (#2329). */
static void
test_completion_repeats_at_one_worker(void)
{
    TEST("W=1 repeated later-stratum failure keeps the prefix and the cursor");
    static const char program[] =
        ".decl e(x: int64, y: int64)\n.decl q(x: int64, y: int64)\n"
        ".decl p(x: int64, y: int64)\nq(x,y) :- e(x,y).\np(x,y) :- q(x,y).\n"
        "p(x,w) :- p(x,y), p(y,w).\n";
    static const char *const names[] = { "q", "p" };
    static const int64_t edge[2] = { 10, 11 };
    wl_session_t *session = NULL;
    const char *failure = NULL;
#define W1_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                        goto w1_cleanup; \
                            } } while (0)
    idb_budget_changed = false;
    failed_attempt_clone_hits = 0;
    wl_plan_t *plan = build_plan(program);
    W1_CHECK(plan, "w1 plan");
    W1_CHECK(wl_session_create(wl_backend_columnar(), plan, 1, &session) == 0,
        "w1 session");
    wl_col_session_t *coord = COL_SESSION(session);
    W1_CHECK(failed_attempt_insert_chain(session, 20) == 0, "w1 input");
    wl_columnar_eval_serial_test_before_delta_clone =
        failed_attempt_refuse_clone;
    int rc = wl_session_step(session);
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    W1_CHECK(rc != 0 && rc != EBUSY && coord->plain_step_completion_pending
        && coord->plain_step_completion_phase
        == WL_COLUMNAR_PLAIN_STEP_COMPLETION_EVALUATE_REMAINING,
        "w1 first refusal");
    const col_rel_t *q = session_find_rel(coord, "q");
    W1_CHECK(q, "w1 prefix relation");
    const uint32_t q_rows = q->nrows;
    const uint64_t q_view = q->view_generation;
    const uint64_t q_storage = q->storage_generation;
    const uint32_t cursor_stratum = coord->plain_step_completion_stratum;
    for (unsigned retry = 0; retry < 4; retry++) {
        W1_CHECK(failed_attempt_verb(session, retry % 2 == 1) == rc,
            "w1 retry code");
        W1_CHECK(coord->plain_step_completion_pending
            && !coord->plain_step_completion_active
            && coord->plain_step_completion_stratum == cursor_stratum,
            "w1 cursor moved");
        W1_CHECK(q->nrows == q_rows && q->view_generation == q_view
            && q->storage_generation == q_storage, "w1 prefix ran again");
        W1_CHECK(wl_session_remove(session, "e", edge, 1, 2) == EBUSY,
            "w1 input stays refused");
    }
    idb_restore_budget(coord);
    W1_CHECK(wl_session_step(session) == 0
        && !coord->plain_step_completion_pending, "w1 recovery");
    failure = failed_attempt_check_reference(session, plan, 1,
            FAILED_ATTEMPT_THEN_NOTHING, names, 2);
w1_cleanup:
    wl_columnar_eval_serial_test_before_delta_clone = NULL;
    if (session)
        idb_restore_budget(COL_SESSION(session));
    wl_session_destroy(session);
    wl_plan_free(plan);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef W1_CHECK
}

/* A compaction that keeps refusing with a non-EBUSY code keeps the cursor at
 * compaction.  Each retry jumps straight there, so no evaluation consumes the
 * armed refusal (#2329). */
static void
test_completion_repeated_compaction(bool retry_snapshot)
{
    TEST("W=1 repeated EAGAIN at compaction keeps the cursor");
    static const char program[] =
        ".decl input(x: int64)\n.decl output(x: int64)\n"
        ".decl later(x: int64)\noutput(x) :- input(x).\nlater(x) :- output(x).\n";
    wl_session_t *session = NULL;
    int64_t *values = NULL;
    wl_columnar_source_access_reader_t reader;
    const char *failure = NULL;
#define COMPACT_REPEAT_CHECK(c, m) do { if (!(c)) { failure = (m); \
                                                    goto compact_repeat_cleanup; \
                                        } } while (0)
    memset(&reader, 0, sizeof(reader));
    wl_plan_t *plan = build_plan(program);
    COMPACT_REPEAT_CHECK(plan, "compact repeat plan");
    COMPACT_REPEAT_CHECK(wl_session_create(wl_backend_columnar(), plan, 1,
        &session) == 0, "compact repeat session");
    wl_col_session_t *coord = COL_SESSION(session);
    values = malloc(65536 * sizeof(*values));
    COMPACT_REPEAT_CHECK(values, "compact repeat values");
    for (uint32_t i = 0; i < 65536; i++)
        values[i] = i & 1 ? 42 : 7;
    COMPACT_REPEAT_CHECK(wl_session_insert(session, "input", values, 65536, 1)
        == 0, "compact repeat input");
    col_rel_t *input = session_find_rel(coord, "input");
    COMPACT_REPEAT_CHECK(input
        && col_rel_source_reader_acquire(input, &reader) == 0,
        "compact repeat reader");
    COMPACT_REPEAT_CHECK(wl_session_step(session) == EBUSY
        && coord->plain_step_completion_pending
        && coord->plain_step_completion_phase
        == WL_COLUMNAR_PLAIN_STEP_COMPLETION_COMPACT,
        "compact repeat first refusal");
    COMPACT_REPEAT_CHECK(col_rel_source_reader_release(&reader) == 0,
        "compact repeat reader release");
    for (unsigned retry = 0; retry < 3; retry++) {
        wl_columnar_relation_test_fail_next_prepare_resize();
        wl_columnar_relation_test_fail_next_compact_rollback();
        int rc = failed_attempt_verb(session, retry_snapshot);
        wl_columnar_relation_test_clear_prepare_resize();
        COMPACT_REPEAT_CHECK(rc == EAGAIN, "compact repeat retry code");
        COMPACT_REPEAT_CHECK(coord->plain_step_completion_pending
            && !coord->plain_step_completion_active
            && coord->plain_step_completion_phase
            == WL_COLUMNAR_PLAIN_STEP_COMPLETION_COMPACT,
            "compact repeat cursor moved");
    }
    COMPACT_REPEAT_CHECK(wl_session_step(session) == 0
        && !coord->plain_step_completion_pending, "compact repeat recovery");
    const col_rel_t *later = session_find_rel(coord, "later");
    COMPACT_REPEAT_CHECK(later && later->nrows == 2, "compact repeat rows");
compact_repeat_cleanup:
    wl_columnar_relation_test_clear_prepare_resize();
    if (reader.owner)
        (void)col_rel_source_reader_release(&reader);
    free(values);
    wl_session_destroy(session);
    wl_plan_free(plan);
    if (failure) {
        FAIL(failure); return;
    }
    PASS();
#undef COMPACT_REPEAT_CHECK
}

int
main(void)
{
#ifdef WL_SESSION_TEST_HOOKS
    for (unsigned mode = 0; mode < 6; mode++) {
#ifndef WL_TEST_ALLOC_WRAP
        if (mode == 2) continue;
#endif
        test_plain_step_ordinary_error(false, mode);
    }
    test_plain_step_ordinary_error(true, 0);
    test_plain_step_ordinary_error(true, 1);
    test_worker_image_run_guard();
    test_worker_failure_recovery(2);
    test_worker_failure_recovery(8);
    test_recursive_finalization_recovery(2, false, false);
    test_recursive_finalization_recovery(2, true, false);
    test_recursive_finalization_recovery(8, false, false);
    test_recursive_finalization_recovery(8, true, false);
    test_recursive_finalization_recovery(2, false, true);
    test_recursive_finalization_recovery(8, true, true);
    /* Stale state from an earlier run must not satisfy the guard test. */
    run_guard.other = 1;
    run_guard.count = RUN_GUARD_SLOTS;
    test_worker_image_run_guard();
#endif
#ifdef WL_SESSION_TEST_HOOKS
    test_governed_retraction_transaction();
    test_retraction_row_buffer_failure_before_removal();
#endif
    test_operator_null_session_guards();
    for (unsigned route = 0; route < 3; route++)
        for (unsigned fallback = 0; fallback < 2; fallback++)
            test_serial_borrowed_clone_admission(1, 0, route, fallback != 0);
    test_serial_borrowed_clone_admission(1, 1, 0, false);
    test_serial_borrowed_clone_admission(1, 2, 0, false);
    test_serial_borrowed_clone_admission(2, 0, 0, false);
    test_serial_borrowed_clone_admission(8, 0, 0, false);
    for (unsigned route = 0; route < 3; route++)
        for (unsigned ts = 0; ts < 2; ts++)
            for (unsigned phase = 0; phase < 4; phase++)
                for (unsigned sg = 0; sg < 2; sg++)
                    test_filter_governed_admission(route, ts != 0, phase,
                        sg != 0);
    test_governed_worker_filter_publication(2);
    test_governed_worker_filter_publication(8);
    test_governed_pool_publication(0);
    test_ungoverned_pool_payload_promotion();
    test_governed_pool_publication(1);
    test_governed_pool_publication(4);
#ifdef WL_TEST_ALLOC_WRAP
    test_governed_pool_publication(2);
    test_governed_pool_publication(3);
#endif
    printf("test_session: persistent columnar session delta tests\n");

    test_session_hash_overflow_rejected();
    test_session_hash_admission_and_image_lifetime();
    test_session_hash_governor_transition();
    test_session_registry_pointer_admission();
    test_retraction_registry_pointer_admission();
    test_worker_registry_pointer_admission();
    test_worker_diff_registry_accounting();
    test_retained_relation_admission();
    test_bulk_relation_append_transaction();
    test_governed_compaction_transaction();
    test_intern_reservation_program_lifetime();
    test_intern_rebinds_to_next_session();
    test_intern_rebind_waits_for_last_holder();
    test_session_create_destroy();
    test_session_nonjoin_skips_diff_registry_admission();
    test_session_preallocates_registry_for_join_candidates();
    test_diff_registry_growth_admission();
    test_session_create_destroy_columnar();
    test_session_create_with_options();
    test_session_injected_governor_admission();
#ifdef _WIN32
    test_session_windows_job_options();
#endif
    test_session_create_multi_worker_rejected();
    test_session_step_initial_delta();
    test_session_step_incremental_delta();
    test_session_remove_admission();
    test_session_remove_rejects_live_alias(false);
    test_session_remove_rejects_live_alias(true);
    test_session_step_no_change();

    /* GREEN: diff=-1 retraction deltas now implemented */
    test_session_remove_single_delta();
    test_session_remove_nonexistent();
    test_session_remove_bulk_transaction();
    test_session_remove_incremental_batch_transaction();
    test_session_remove_live_alias();
    test_session_remove_wide_alias_before_allocation();
    test_session_remove_reader_exclusion();
    test_session_remove_incremental_reader_exclusion();
#ifdef WL_SESSION_TEST_HOOKS
    test_kfusion_retained_pool_entry_retry();
    test_kfusion_parallel_cohort_refusal_retry();
    test_kfusion_cohort_refuses_pinned_sorted_arrangement();
    test_map_input_cleanup_retry();
#endif
    test_map_entry_storage_modes();
#ifdef WL_SESSION_TEST_HOOKS
    test_reduce_entry_storage_modes();
#endif
#ifdef WL_SESSION_TEST_HOOKS
    test_session_destroy_orders_worker_retirement();
    test_reduce_input_cleanup_retry();
#endif
    test_session_full_idb_clear_reader_exclusion();
#ifdef WL_TEST_ALLOC_WRAP
    test_delta_snapshot_capture_failure(0);
    test_delta_snapshot_capture_failure(1);
#endif
#ifdef WL_SESSION_TEST_HOOKS
    test_eval_stratum_heads_final(false, false);
    test_eval_stratum_heads_final(true, false);
    test_eval_stratum_heads_final(false, true);
    test_eval_stratum_heads_final(true, true);
    test_heads_final_recursive_agg_failure();
    test_heads_final_skips_restore();
    test_terminal_removal_propagates();
    test_terminal_removal_enoent_is_not_a_failure();
    test_terminal_removal_sweeps_past_refusal();
    test_persistent_delta_rollback(false);
    test_persistent_delta_rollback(true);
    test_delta_rollback_preserves_progress(false, false);
    test_delta_rollback_preserves_progress(false, true);
    test_delta_rollback_preserves_progress(true, false);
    test_delta_rollback_restores_incomplete_heads(false);
    test_delta_rollback_restores_incomplete_heads(true);
#endif
    test_delta_rollback_frontier_gc(false);
    test_delta_rollback_frontier_gc(true);
    test_delta_rollback_timestamp_charge();
    test_delta_rollback_short_timestamps(false);
    test_delta_rollback_short_timestamps(true);
    test_delta_rollback_short_timestamps_zero_width(false);
    test_delta_rollback_short_timestamps_zero_width(true);
    test_delta_alias_rollback(false);
    test_delta_alias_rollback(true);
    test_pending_cleanup_synchronous_destroy();
    test_serial_cleanup_admission_and_failures(false, 1);
    test_serial_cleanup_admission_and_failures(false, 2);
    test_serial_cleanup_admission_and_failures(true, 1);
    test_serial_cleanup_admission_and_failures(true, 8);
    test_serial_staging_metadata();
    test_serial_cleanup_caller(0, false, false, 0, 1);
    test_serial_cleanup_caller(1, false, false, 0, 1);
    test_serial_cleanup_caller(0, true, false, 0, 1);
    test_serial_cleanup_caller(1, true, false, 0, 1);
    test_serial_cleanup_caller(2, true, false, 0, 1);
    test_serial_cleanup_caller(1, false, true, 0, 1);
    test_serial_cleanup_caller(0, false, false, 1, 1);
    test_serial_cleanup_caller(1, false, false, 1, 1);
    test_serial_cleanup_caller(0, true, false, 1, 1);
    test_serial_cleanup_caller(1, true, false, 1, 1);
    test_serial_cleanup_caller(2, true, false, 1, 1);
    test_serial_cleanup_caller(1, false, false, 2, 1);
    test_serial_cleanup_caller(1, false, false, 3, 1);
    test_serial_cleanup_caller(1, false, false, 4, 1);
    test_serial_cleanup_caller(0, false, false, 5, 1);
    test_serial_cleanup_caller(1, false, false, 5, 1);
    test_serial_cleanup_caller(0, true, false, 5, 1);
    test_serial_cleanup_caller(1, true, false, 5, 1);
    test_serial_cleanup_caller(2, true, false, 5, 1);
    test_serial_cleanup_caller(1, false, false, 6, 1);
    test_serial_cleanup_caller(1, false, false, 7, 1);
    test_serial_cleanup_caller(1, false, false, 8, 1);
    test_serial_cleanup_caller(1, false, false, 0, 2);
    test_serial_cleanup_caller(0, true, false, 0, 2);
    test_serial_cleanup_caller(1, true, false, 0, 8);
    test_serial_cleanup_caller(2, true, false, 0, 8);
    test_serial_cleanup_caller(1, false, false, 1, 2);
    test_serial_cleanup_caller(1, false, false, 2, 2);
    test_serial_cleanup_caller(1, false, false, 3, 8);
    test_serial_cleanup_caller(1, false, false, 4, 8);
    test_serial_cleanup_caller(1, false, false, 5, 2);
    test_serial_cleanup_caller(1, false, false, 6, 2);
    test_serial_cleanup_caller(1, false, false, 7, 8);
    test_serial_cleanup_caller(1, false, false, 8, 8);
    test_recursive_delta_operator_error();
    for (uint32_t workers = 2; workers <= 8; workers += 6)
        for (unsigned typed = 0; typed < 2; typed++)
            for (unsigned existing = 0; existing < 2; existing++)
                test_parallel_schema_parity(workers, typed != 0, existing != 0);


    for (unsigned mode = 0; mode < 6; mode++) {
#ifndef WL_TEST_ALLOC_WRAP
        if (mode == 4)
            continue;
#endif
        test_aggregate_publication_guard(mode, false);
        test_aggregate_publication_guard(mode, true);
    }
    test_aggregate_public_retry(1, false, false);
    test_aggregate_public_retry(2, false, false);
    test_aggregate_public_retry(2, true, false);
    test_aggregate_public_retry(8, false, false);
    test_aggregate_public_retry(8, true, false);
    test_aggregate_public_retry(2, false, true);
    test_aggregate_public_retry(8, true, true);
    test_coordinator_specialized_parallel();
    test_filter_worker_provenance(2);
    test_filter_worker_provenance(8);
    test_correctness_replay_refusal(0);
    test_correctness_replay_refusal(1);
    test_correctness_replay_refusal(2);
    for (unsigned mode = 0; mode < 3; mode++) {
        test_worker_serial_segments(false, mode);
        test_worker_serial_segments(true, mode);
    }
    for (unsigned storage = 0; storage < 5; storage++) {
        test_worker_frame_retention(2, storage, true, false, 0);
        test_worker_frame_retention(2, storage, false, true, 0);
    }
    for (unsigned storage = 0; storage < 5; storage++)
        test_tdd_recursive_frame_retention(2, storage, 0, false);
    test_tdd_recursive_frame_retention(8, 0, 1, false);
    test_tdd_recursive_frame_retention(8, 3, 1, false);
    for (unsigned storage = 0; storage < 7; storage++)
        test_tdd_outbound_frame_retention(2, storage, 0, false);
    test_tdd_outbound_frame_retention(8, 0, 1, false);
    test_tdd_outbound_frame_retention(8, 3, 1, false);
    test_tdd_outbound_frame_retention(8, 5, 1, false);
    test_tdd_outbound_frame_retention(8, 6, 1, false);
    test_tdd_outbound_frame_retention(2, 0, 0, true);
    test_tdd_outbound_frame_retention(8, 3, 0, true);
    test_tdd_outbound_frame_retention(2, 5, 0, true);
    test_tdd_outbound_frame_retention(8, 6, 1, true);
    for (uint32_t workers = 2; workers <= 8; workers *= 4) {
        for (unsigned initial = 0; initial < 3; initial++)
            test_global_read_publication(workers, initial, 0, 0, false);
        for (unsigned mode = 1; mode <= 8; mode++) {
#ifndef WL_TEST_ALLOC_WRAP
            if (mode == 4 || mode == 5)
                continue;
#endif
            test_global_read_publication(workers, 1, mode, 0, false);
            test_global_read_publication(workers, 1, mode, 1, false);
        }
#ifdef WL_TEST_ALLOC_WRAP
        test_global_read_publication(workers, 0, 9, 0, false);
        test_global_read_publication(workers, 0, 9, 1, false);
#endif
        test_global_read_publication(workers, 1, 0, 1, true);
        test_outbound_head_growth_refused(workers, false);
        test_outbound_head_growth_refused(workers, true);
        test_global_read_publication(workers, 1, 1, 1, true);
        test_global_read_publication(workers, 1, 3, 1, true);
        test_global_read_prefix_retry(workers, 1);
        test_global_read_prefix_retry(workers, 2);
        test_global_read_prefix_retry(workers, 3);
        test_global_read_prefix_retry(workers, 6);
    }
    for (uint32_t workers = 2; workers <= 8; workers *= 4) {
        for (unsigned initial = 0; initial < 3; initial++)
            test_specialized_publication(workers, initial, 0, initial == 2);
        for (unsigned mode = 1; mode <= 23; mode++) {
#ifndef WL_TEST_ALLOC_WRAP
            if (mode >= 9 && mode <= 12)
                continue;
#endif
            test_specialized_publication(workers, 2, mode, false);
        }
        test_specialized_publication(workers, 0, 20, false);
    }
    test_nonrec_merge_budget_denial();
    test_nonrec_merge_allocation_failure();
    test_tdd_recursive_frame_retention(2, 0, 0, true);
    test_tdd_recursive_frame_retention(8, 3, 1, true);
    for (unsigned mode = 0; mode < 8; mode++) {
#ifndef WL_TEST_ALLOC_WRAP
        if (mode == 5) continue;
#endif
        test_outbound_publisher_ownership(mode);
    }
    for (unsigned mode = 0; mode < 5; mode++) {
        test_tdd_ordinary_frame_gates(2, mode);
        test_tdd_ordinary_frame_gates(8, mode);
    }
    test_tdd_ordinary_frame_gates(2, 5);
    test_tdd_wide_worker_private_rollback(9, 0);
    test_tdd_wide_worker_private_rollback(32, 0);
    test_tdd_wide_worker_private_rollback(32, true);
    test_tdd_wide_worker_private_rollback(9, 2);
    test_tdd_wide_worker_private_rollback(9, 3);
    test_tdd_wide_worker_private_rollback(9, 8);
    test_tdd_wide_worker_private_rollback(32, 3);
    test_tdd_wide_worker_private_rollback(9, 4);
    test_tdd_wide_worker_private_rollback(32, 4);
    test_tdd_wide_worker_private_rollback(9, 5);
    test_tdd_wide_worker_private_rollback(32, 5);
    test_tdd_wide_worker_private_rollback(9, 10);
    test_tdd_wide_worker_private_rollback(9, 6);
    test_tdd_wide_worker_private_rollback(32, 6);
    test_tdd_wide_worker_private_rollback(9, 9);
    test_tdd_wide_worker_private_rollback(9, 7);
    test_tdd_wide_worker_private_rollback(32, 7);
    test_tdd_wide_worker_private_rollback(9, 11);
    test_worker_frame_admission(false);
    test_worker_frame_admission(true);
    test_worker_frame_retention(8, 0, true, false, 0);
    test_worker_frame_retention(8, 3, true, false, 0);
    test_worker_frame_retention(8, 0, false, true, 1);
    test_worker_frame_retention(8, 3, false, true, 1);
    test_worker_frame_retention(2, 0, false, false, 0);
    test_worker_frame_retention(8, 3, false, false, 0);
    test_recursive_cleanup_scope(0);
    test_recursive_cleanup_scope(1);
    test_recursive_cleanup_scope(2);
    test_observer_retry(false, false, false, false);
    test_observer_retry(true, false, false, false);
    test_observer_retry(false, true, false, false);
    test_observer_retry(true, true, false, false);
    test_observer_retry(false, false, true, false);
    test_observer_retry(false, false, false, true);
    test_observer_retry(false, false, 2, false);
    test_observer_retry(false, false, 2, true);
    test_observer_logical_identity(0);
    test_observer_logical_identity(1);
    test_observer_logical_identity(2);
    test_observer_compound_removal();
    test_observer_callback_binding(0, false);
    test_observer_callback_binding(1, false);
    test_observer_callback_binding(2, false);
    test_observer_callback_binding(0, true);
    test_observer_callback_binding(1, true);
    test_observer_callback_binding(2, true);
    test_idb_small_input(true, false);
    test_idb_small_input(false, false);
    test_idb_small_input(false, true);
    {
        static const char *const p_only[] = { "p" };
        static const char *const a_b[] = { "a", "b" };
        static const char mutual[] =
            ".decl e(x: int64, y: int64)\n.decl a(x: int64, y: int64)\n"
            ".decl b(x: int64, y: int64)\na(x,y) :- e(x,y).\n"
            "a(x,w) :- b(x,y), e(y,w).\nb(x,w) :- a(x,y), e(y,w).\n"
            "b(x,y) :- e(x,y).\n";
        for (uint32_t workers = 2; workers <= 8; workers += 6) {
            for (unsigned change = 0; change < 3; change++) {
                for (unsigned verbs = 0; verbs < 4; verbs++)
                    test_failed_attempt_refused_finalize(workers,
                        failed_attempt_binary, "p", p_only, 1,
                        (verbs & 1) != 0, (verbs & 2) != 0, change);
                test_failed_attempt_refused_finalize(workers,
                    failed_attempt_triple, "p", p_only, 1, false, false,
                    change);
                test_failed_attempt_refused_finalize(workers, mutual, "b",
                    a_b, 2, false, false, change);
            }
            test_failed_attempt_refused_retirement(workers,
                failed_attempt_binary, false);
            test_failed_attempt_refused_retirement(workers,
                failed_attempt_binary, true);
            test_failed_attempt_refused_retirement(workers,
                failed_attempt_triple, false);
            test_failed_later_attempt_retained_workers(workers, false);
            test_failed_later_attempt_retained_workers(workers, true);
            test_failed_attempt_with_cursor(workers);
            test_failed_attempt_host_seed(workers);
        }
    }
    {
        static const char linear[] = FAILED_ATTEMPT_DECLS
            "p(x,w) :- p(x,y), e(y,w).\n";
        for (uint32_t workers = 1; workers <= 8;
            workers = workers == 1 ? 2 : workers + 6) {
            test_failed_attempt_mid_fixpoint(workers, failed_attempt_binary,
                false);
            test_failed_attempt_mid_fixpoint(workers, linear, false);
#ifdef WL_TEST_ALLOC_WRAP
            if (workers > 1)
                test_failed_attempt_mid_fixpoint(workers,
                    failed_attempt_binary, true);
#endif
            for (unsigned removals = 0; removals < 4; removals++) {
                test_failed_attempt_then_callback(workers, removals, true);
                /* With a callback installed, one step stages removals from a
                 * single relation, so both orders exist only for one. */
                if (removals != (FAILED_CALLBACK_REMOVE_EDGE
                    | FAILED_CALLBACK_REMOVE_HEAD_ROW))
                    test_failed_attempt_then_callback(workers, removals, false);
            }
            test_failed_later_attempt_then_callback(workers, false);
            test_failed_later_attempt_then_callback(workers, true);
        }
        test_failed_attempt_mid_fixpoint(1, failed_attempt_triple, false);
    }
    test_completion_repeats_at_one_worker();
    test_completion_cursor_then_callback();
    for (uint32_t w = 1; w <= 2; w++) {
        test_committed_clear_failure_then_callback(w);
        test_capped_step_then_callback(w, false);
        test_capped_step_then_callback(w, true);
        for (unsigned mode = 0; mode < 3; mode++)
            test_capped_removal_then_followup(w, mode);
        test_observed_regrow_from_detached_head(w);
    }
    for (uint32_t workers = 2; workers <= 8; workers += 6) {
        test_completion_later_stratum_repeats(workers, COMPLETION_FAIL_BUDGET);
#ifdef WL_TEST_ALLOC_WRAP
        test_completion_later_stratum_repeats(workers, COMPLETION_FAIL_ALLOC);
#endif
    }
    test_completion_repeated_compaction(false);
    test_completion_repeated_compaction(true);
    for (uint32_t workers = 2; workers <= 8; workers += 6)
        test_completion_no_finalize_replay(workers);
    test_refused_channel_reservation(2, failed_attempt_triple);
    test_refused_channel_reservation(2, failed_attempt_binary);
    test_refused_channel_reservation(8, failed_attempt_triple);
    for (uint32_t workers = 2; workers <= 8; workers += 6) {
        for (unsigned verb = 0; verb < 2; verb++) {
            test_later_stratum_completion_retry(workers, verb == 0);
            test_mixed_completion_specialized_retry(workers, verb == 0);
        }
        test_completion_repeated_failure(workers, COMPLETION_FAIL_BUDGET,
            COMPLETION_EXIT_STEP);
        test_completion_repeated_failure(workers, COMPLETION_FAIL_BUDGET,
            COMPLETION_EXIT_SNAPSHOT);
        test_completion_repeated_failure(workers, COMPLETION_FAIL_BUDGET,
            COMPLETION_EXIT_DESTROY);
#ifdef WL_TEST_ALLOC_WRAP
        test_completion_repeated_failure(workers, COMPLETION_FAIL_ALLOC,
            COMPLETION_EXIT_STEP);
#endif
        test_completion_retirement_refusal(workers, COMPLETION_EXIT_STEP);
        test_completion_retirement_refusal(workers, COMPLETION_EXIT_SNAPSHOT);
        test_completion_retirement_refusal(workers, COMPLETION_EXIT_DESTROY);
        for (unsigned mode = 0; mode < 6; mode++) {
#ifndef WL_TEST_ALLOC_WRAP
            if (mode == 3)
                continue;
#endif
            test_final_normalization(workers, 0, mode);
        }
        for (unsigned route = 1; route <= 1; route++) {
            test_final_normalization(workers, route, 0);
            test_final_normalization(workers, route, 5);
        }
    }
    test_idb_consolidation(0, false);
    test_idb_consolidation(1, false);
    test_idb_consolidation(0, true);
    test_idb_consolidation(1, true);
    test_idb_consolidation(2, true);
    test_idb_consolidation(3, true);
    test_idb_consolidation(7, false);
    test_idb_consolidation(8, true);
    test_idb_consolidation(9, true);
    test_idb_consolidation(10, true);
#ifdef WL_TEST_ALLOC_WRAP
    test_idb_consolidation(4, false);
    test_idb_consolidation(4, true);
    test_idb_consolidation(5, false);
    test_idb_consolidation(6, false);
#endif
    for (unsigned at = 0; at <= 2; at++) {
        test_consolidate_budget_denial(at, false);
        test_consolidate_budget_denial(at, true);
    }
    test_consolidate_allocation_fault(0, CONSOL_ARM_RESIZE, false, false);
    test_consolidate_allocation_fault(0, CONSOL_ARM_RESIZE, true, false);
#ifdef WL_TEST_ALLOC_WRAP
    test_consolidate_allocation_fault(0, CONSOL_ARM_FAULT, false, false);
    test_consolidate_allocation_fault(0, CONSOL_ARM_FAULT, true, false);
    test_consolidate_allocation_fault(2, CONSOL_ARM_FAULT, false, false);
    test_consolidate_allocation_fault(2, CONSOL_ARM_FAULT, true, false);
    test_consolidate_allocation_fault(2, CONSOL_ARM_FAULT, true, true);
#endif
    test_observer_completion_retry(0, false);
    test_observer_completion_retry(0, true);
    test_observer_completion_retry(2, false);
    test_observer_retirement_credit(
        WL_COLUMNAR_EVAL_DELTA_OBSERVER_CREDIT_STAGING);
    test_observer_retirement_credit(
        WL_COLUMNAR_EVAL_DELTA_OBSERVER_CREDIT_PAYLOAD);
    test_observer_retirement_credit(
        WL_COLUMNAR_EVAL_DELTA_OBSERVER_CREDIT_METADATA);
    test_observer_begin_abort_retirement();
#ifdef WL_TEST_ALLOC_WRAP
    test_observer_completion_retry(1, false);
    test_observer_capture_failure(0);
    test_observer_capture_failure(1);
    test_observer_capture_failure(2);
#endif
    test_pending_cleanup_operation_guards(0, false);
    test_pending_cleanup_operation_guards(1, false);
    test_pending_cleanup_operation_guards(2, false);
    test_pending_cleanup_operation_guards(2, true);
    test_snapshot_error_preserves_delta_reader();
    test_recursive_delta_publication_failure(false);
    test_recursive_nullary_delta_stamping();
    test_recursive_delta_admission_retry(1);
    test_recursive_delta_admission_retry(2);
    test_recursive_delta_admission_retry(3);
    test_worker_delta_preflight(1, 1);
    test_worker_delta_preflight(1, 17);
    test_worker_delta_preflight(0, 17);
    test_worker_delta_preflight(1, 0);
#ifdef WL_TEST_ALLOC_WRAP
    test_recursive_delta_publication_failure(true);
#endif
#ifdef WL_TEST_ALLOC_WRAP
#ifdef WL_TEST_ALLOC_WRAP
    test_filter_timestamp_allocation_failure_without_reader();
    test_filter_timestamp_allocation_failure_retry();
#endif
    test_filter_timestamp_pool_and_heap_routes();
#endif
    /* GREEN: col_session_remove returns 0 for uninitialized schema */
    /* test_session_snapshot_empty(); */
    /* test_session_snapshot_after_insert(); */
    /* test_session_duplicate_insert(); */

    /* RED: the following tests require TASK 4 (Variable collections + iterate) */
    /* Disabled until wl_session_iterate is implemented in columnar backend */
    /* test_session_tc_insert(); */

    printf("\n  %d tests: %d passed, %d failed\n", tests_run, tests_passed,
        tests_failed);
    return tests_failed > 0 ? 1 : 0;
}
