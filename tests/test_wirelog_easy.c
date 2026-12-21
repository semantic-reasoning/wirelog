/*
 * test_wirelog-easy.c - Unit tests for the wirelog_easy convenience facade (Issue #441)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 */

#define _POSIX_C_SOURCE 200809L

#include "../wirelog/wirelog-easy.h"
#include "../wirelog/wirelog-extension.h"
#include "../wirelog/util/log.h"
#include "../wirelog/arena/compound_arena.h"
#include "../wirelog/columnar/memory_governor.h"
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/io/csv_reader.h"
#include "../wirelog/io/io_adapter.h"
#include "../wirelog/intern.h"
#include "../wirelog/session.h"
#include "test_tmpdir.h"

#include <fcntl.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef _WIN32
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
#endif

#ifdef _WIN32
static int
wl_test_setenv_(const char *name, const char *value, int overwrite)
{
    (void)overwrite;
    return _putenv_s(name, (value && *value) ? value : "1");
}

static int
wl_test_unsetenv_(const char *name)
{
    return _putenv_s(name, "");
}

#  define setenv   wl_test_setenv_
#  define unsetenv wl_test_unsetenv_
#endif

/* ======================================================================== */
/* Test Harness                                                             */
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
#define SKIP(msg)                         \
        do {                                  \
            printf(" ... SKIP: %s\n", (msg)); \
        } while (0)

/* ======================================================================== */
/* Shared Datalog Programs                                                  */
/* ======================================================================== */

static const char *ACCESS_CONTROL_SRC
    = ".decl can(user: symbol, perm: symbol)\n"
    ".decl granted(user: symbol, perm: symbol)\n"
    "granted(U, P) :- can(U, P).\n";

static const char *RELATION_NAME_LIFETIME_SRC
    = ".decl edge(x: int64, y: int64)\n"
    ".decl reach(x: int64, y: int64)\n"
    "reach(X, Y) :- edge(X, Y).\n";

/* ======================================================================== */
/* Extension snapshot lifetime                                              */
/* ======================================================================== */

static int easy_snapshot_destroy_calls;
static int easy_snapshot_fail;

static int
easy_snapshot_invoke(const wirelog_extension_value_t *args, uint32_t nargs,
    wirelog_extension_value_t *result, void *user_data)
{
    (void)args;
    (void)nargs;
    (void)user_data;
    if (easy_snapshot_fail)
        return 1;
    result->type = WIRELOG_EXTENSION_VALUE_INT64;
    result->size = sizeof(int64_t);
    result->as.int64_value = args[0].as.int64_value + 1;
    return 0;
}

static void
easy_snapshot_destroy(void *user_data)
{
    (void)user_data;
    easy_snapshot_destroy_calls++;
}

static wirelog_extension_registry_t *
easy_snapshot_registry(wirelog_extension_snapshot_t **snapshot_out)
{
    static const uint32_t argument_types[] = {
        WIRELOG_EXTENSION_VALUE_INT64
    };
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    wirelog_extension_descriptor_t descriptor = {
        WIRELOG_EXTENSION_ABI_VERSION,
        sizeof(descriptor),
        "easy.test",
        1,
        argument_types,
        WIRELOG_EXTENSION_VALUE_INT64,
        easy_snapshot_invoke,
        NULL,
        easy_snapshot_destroy
    };

    if (!registry
        || wirelog_extension_register(registry, &descriptor) != 0) {
        if (registry)
            wirelog_extension_registry_destroy(registry);
        return NULL;
    }
    *snapshot_out = wirelog_extension_snapshot_acquire(registry);
    if (!*snapshot_out) {
        wirelog_extension_registry_destroy(registry);
        return NULL;
    }
    return registry;
}

/* PARITY: easy facade snapshot ownership is specific to this API. */
static void
test_easy_snapshot_lazy_lifetime(void)
{
    TEST(
        "easy snapshot survives caller release and unregister before lazy build");
    wirelog_extension_snapshot_t *snapshot = NULL;
    wirelog_extension_registry_t *registry = easy_snapshot_registry(&snapshot);
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    easy_snapshot_destroy_calls = 0;
    opts.extension_snapshot = snapshot;

    if (!registry || wirelog_easy_open_opts(ACCESS_CONTROL_SRC, &opts,
        &session) != WIRELOG_OK || !session) {
        FAIL("snapshot-aware lazy open failed");
        if (snapshot)
            wirelog_extension_snapshot_release(snapshot);
        if (registry)
            wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_extension_snapshot_release(snapshot);
    if (wirelog_extension_unregister(registry, "easy.test") != 0
        || easy_snapshot_destroy_calls != 0
        || wirelog_easy_step(session) != WIRELOG_OK) {
        FAIL("easy session did not retain snapshot through lazy build");
        wirelog_easy_close(session);
        wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_easy_close(session);
    if (easy_snapshot_destroy_calls != 1
        || wirelog_extension_registry_destroy(registry) != 0) {
        FAIL("easy snapshot was not destroyed exactly once");
        return;
    }
    PASS();
}

/* PARITY: easy facade snapshot ownership is specific to this API. */
static void
test_easy_snapshot_eager_and_close_before_build(void)
{
    TEST(
        "easy snapshot releases exactly once on eager build and pre-build close");
    wirelog_extension_snapshot_t *snapshot = NULL;
    wirelog_extension_registry_t *registry = easy_snapshot_registry(&snapshot);
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    easy_snapshot_destroy_calls = 0;
    opts.eager_build = true;
    opts.extension_snapshot = snapshot;

    if (!registry || wirelog_easy_open_opts(ACCESS_CONTROL_SRC, &opts,
        &session) != WIRELOG_OK || !session) {
        FAIL("snapshot-aware eager open failed");
        if (snapshot)
            wirelog_extension_snapshot_release(snapshot);
        if (registry)
            wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_extension_snapshot_release(snapshot);
    if (wirelog_extension_unregister(registry, "easy.test") != 0
        || easy_snapshot_destroy_calls != 0) {
        FAIL("eager easy session lost its snapshot reference");
        wirelog_easy_close(session);
        wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_easy_close(session);
    if (easy_snapshot_destroy_calls != 1
        || wirelog_extension_registry_destroy(registry) != 0) {
        FAIL("eager snapshot was not destroyed exactly once");
        return;
    }
    PASS();
}

/* PARITY: easy facade snapshot ownership is specific to this API. */
static void
test_easy_snapshot_close_before_build(void)
{
    TEST("easy close before lazy build releases its snapshot reference");
    wirelog_extension_snapshot_t *snapshot = NULL;
    wirelog_extension_registry_t *registry = easy_snapshot_registry(&snapshot);
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    easy_snapshot_destroy_calls = 0;
    opts.extension_snapshot = snapshot;

    if (!registry || wirelog_easy_open_opts(ACCESS_CONTROL_SRC, &opts,
        &session) != WIRELOG_OK || !session) {
        FAIL("snapshot-aware open for close-before-build failed");
        if (snapshot)
            wirelog_extension_snapshot_release(snapshot);
        if (registry)
            wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_extension_snapshot_release(snapshot);
    if (wirelog_extension_unregister(registry, "easy.test") != 0
        || easy_snapshot_destroy_calls != 0) {
        FAIL("snapshot was released before easy close");
        wirelog_easy_close(session);
        wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_easy_close(session);
    if (easy_snapshot_destroy_calls != 1
        || wirelog_extension_registry_destroy(registry) != 0) {
        FAIL("pre-build close did not release snapshot exactly once");
        return;
    }
    PASS();
}

/* PARITY: easy facade snapshot ownership is specific to this API. */
static void
test_easy_snapshot_failure_preserves_caller_reference(void)
{
    TEST("easy snapshot failure preserves caller reference");
    wirelog_extension_snapshot_t *snapshot = NULL;
    wirelog_extension_registry_t *registry = easy_snapshot_registry(&snapshot);
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = (wirelog_easy_session_t *)0xdeadbeef;
    easy_snapshot_destroy_calls = 0;
    opts.extension_snapshot = snapshot;

    if (!registry || wirelog_easy_open_opts("not datalog", &opts, &session)
        == WIRELOG_OK || session != NULL
        || wirelog_extension_unregister(registry, "easy.test") != 0) {
        FAIL("invalid easy open did not preserve snapshot ownership");
        if (session)
            wirelog_easy_close(session);
        if (snapshot)
            wirelog_extension_snapshot_release(snapshot);
        if (registry)
            wirelog_extension_registry_destroy(registry);
        return;
    }
    wirelog_extension_snapshot_release(snapshot);
    if (easy_snapshot_destroy_calls != 1
        || wirelog_extension_registry_destroy(registry) != 0) {
        FAIL("failed easy open leaked or consumed snapshot reference");
        return;
    }
    PASS();
}

/* PARITY: easy facade options-prefix compatibility is specific to this API. */
static void
test_easy_snapshot_old_options_size_compatibility(void)
{
    TEST("old easy options size ignores appended snapshot field");
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    opts.size = (uint32_t)offsetof(wirelog_easy_open_opts_t,
            extension_snapshot);
    opts.extension_snapshot = (wirelog_extension_snapshot_t *)(uintptr_t)1;
    if (wirelog_easy_open_opts(ACCESS_CONTROL_SRC, &opts, &session)
        != WIRELOG_OK || !session) {
        FAIL("old options prefix was rejected or new field was read");
        if (session)
            wirelog_easy_close(session);
        return;
    }
    wirelog_easy_close(session);
    PASS();
}

static void
test_scalar_extension_step_failure_diagnostic(void)
{
    static const char *src =
        ".decl src(x: int64)\n"
        ".decl out(x: int64)\n"
        "out(@call(\"easy.test\", x)) :- src(x).\n";
    TEST("scalar extension step failure exposes callback diagnostic");
    wirelog_extension_snapshot_t *snapshot = NULL;
    wirelog_extension_registry_t *registry = easy_snapshot_registry(&snapshot);
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    int64_t value = 7;
    bool ok = true;

    easy_snapshot_fail = 0;
    opts.num_workers = 1;
    opts.eager_build = true;
    opts.extension_snapshot = snapshot;
    wirelog_error_t open_error = wirelog_easy_open_opts(src, &opts, &session);
    if (!registry || !snapshot || open_error != WIRELOG_OK || !session) {
        fprintf(stderr, "easy extension open: error=%d session=%p\n",
            open_error, (void *)session);
        ok = false;
    }
    wirelog_extension_snapshot_release(snapshot);
    snapshot = NULL;
    if (ok && wirelog_easy_insert(session, "src", &value, 1) != WIRELOG_OK) {
        fprintf(stderr, "easy extension insert failed\n");
        ok = false;
    }

    easy_snapshot_fail = 1;
    if (ok) {
        wirelog_error_t error = wirelog_easy_step(session);
        const char *diagnostic = wirelog_extension_last_error();
        if (error != WIRELOG_ERR_EXEC || !strstr(diagnostic, "callback")) {
            fprintf(stderr, "easy extension failure: error=%d diagnostic=%s\n",
                error, diagnostic);
            ok = false;
        }
    }

    wirelog_easy_close(session);
    wirelog_extension_snapshot_release(snapshot);
    if (registry && wirelog_extension_unregister(registry, "easy.test") != 0)
        ok = false;
    if (registry && wirelog_extension_registry_destroy(registry) != 0)
        ok = false;
    easy_snapshot_fail = 0;
    if (!ok) {
        FAIL("step failure did not preserve scalar callback diagnostic");
        return;
    }
    PASS();
}

/* ======================================================================== */
/* Delta Collector                                                          */
/* ======================================================================== */

#define MAX_DELTAS 64
#define MAX_COLS 8

typedef struct {
    int count;
    char relations[MAX_DELTAS][32];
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
    strncpy(c->relations[idx], relation, 31);
    c->relations[idx][31] = '\0';
    c->ncols[idx] = ncols;
    c->diffs[idx] = diff;
    for (uint32_t i = 0; i < ncols && i < MAX_COLS; i++)
        c->rows[idx][i] = row[i];
}

/* ======================================================================== */
/* Tuple Collector                                                          */
/* ======================================================================== */

typedef struct {
    int count;
    char relations[MAX_DELTAS][32];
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
    strncpy(c->relations[idx], relation, 31);
    c->relations[idx][31] = '\0';
    c->ncols[idx] = ncols;
    for (uint32_t i = 0; i < ncols && i < MAX_COLS; i++)
        c->rows[idx][i] = row[i];
}

static bool
drive_access_control_trace(wirelog_easy_session_t *s)
{
    int64_t alice = wirelog_easy_intern(s, "alice");
    int64_t read = wirelog_easy_intern(s, "read");
    if (alice < 0 || read < 0)
        return false;

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (wirelog_easy_set_delta_cb(s, collect_delta, &deltas) != WIRELOG_OK)
        return false;

    int64_t row[2] = { alice, read };
    if (wirelog_easy_insert(s, "can", row, 2) != WIRELOG_OK)
        return false;
    if (wirelog_easy_step(s) != WIRELOG_OK)
        return false;

    bool found_delta = false;
    for (int i = 0; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "granted") == 0
            && deltas.ncols[i] == 2 && deltas.rows[i][0] == alice
            && deltas.rows[i][1] == read && deltas.diffs[i] == 1) {
            found_delta = true;
            break;
        }
    }
    if (!found_delta)
        return false;

    tuple_collector_t granted_t;
    memset(&granted_t, 0, sizeof(granted_t));
    if (wirelog_easy_snapshot(s, "granted", collect_tuple, &granted_t)
        != WIRELOG_OK)
        return false;

    for (int i = 0; i < granted_t.count; i++) {
        if (strcmp(granted_t.relations[i], "granted") == 0
            && granted_t.ncols[i] == 2 && granted_t.rows[i][0] == alice
            && granted_t.rows[i][1] == read)
            return true;
    }
    return false;
}

static bool
file_contains_substring(const char *path, const char *needle)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return false;

    char buf[4096];
    size_t n = fread(buf, 1, sizeof(buf) - 1, f);
    fclose(f);
    buf[n] = '\0';
    return strstr(buf, needle) != NULL;
}

#ifndef _WIN32
static bool
capture_num_workers_log(const wirelog_easy_open_opts_t *opts, uint32_t expected)
{
    char path[128];
    snprintf(path, sizeof(path), "/tmp/wl-easy-num-test-%ld-%u.log",
        (long)getpid(), expected);
    unlink(path);

    char needle[32];
    snprintf(needle, sizeof(needle), "num_workers=%u", expected);

    setenv("WL_LOG", "SESSION:4", 1);
    wl_log_init();

    int saved_stderr = dup(STDERR_FILENO);
    if (saved_stderr < 0) {
        unsetenv("WL_LOG");
        return false;
    }

    int log_fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (log_fd < 0) {
        close(saved_stderr);
        unsetenv("WL_LOG");
        return false;
    }
    if (dup2(log_fd, STDERR_FILENO) < 0) {
        close(log_fd);
        close(saved_stderr);
        unsetenv("WL_LOG");
        return false;
    }
    close(log_fd);

    wirelog_easy_session_t *s = NULL;
    wirelog_error_t open_rc = wirelog_easy_open_opts(ACCESS_CONTROL_SRC, opts,
            &s);
    wirelog_error_t build_rc = WIRELOG_ERR_EXEC;
    if (open_rc == WIRELOG_OK && s)
        build_rc = wirelog_easy_set_delta_cb(s, NULL, NULL);

    fflush(stderr);
    bool restored = dup2(saved_stderr, STDERR_FILENO) >= 0;
    close(saved_stderr);

    bool found = file_contains_substring(path, needle);
    unsetenv("WL_LOG");
    wl_log_init();
    if (s)
        wirelog_easy_close(s);
    unlink(path);

    return restored && open_rc == WIRELOG_OK && build_rc == WIRELOG_OK
           && found;
}
#endif

/* ======================================================================== */
/* Tests                                                                    */
/* ======================================================================== */

/* PARITY: paired -- mirrored by test_null_safety on the advanced side (#785). */
static void
test_open_close_null_safe(void)
{
    TEST("open NULL src + NULL out + close(NULL) safe");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(NULL, &s) == WIRELOG_OK) {
        FAIL("expected non-OK on NULL src");
        return;
    }
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, NULL) == WIRELOG_OK) {
        FAIL("expected non-OK on NULL out");
        return;
    }
    /* Must not crash */
    wirelog_easy_close(NULL);
    PASS();
}

static void
test_open_parse_error(void)
{
    TEST("open invalid Datalog returns error");

    wirelog_easy_session_t *s = (wirelog_easy_session_t *)0xdeadbeef;
    wirelog_error_t rc = wirelog_easy_open("this is not datalog ::: !!!", &s);
    if (rc == WIRELOG_OK) {
        FAIL("parse should have failed");
        return;
    }
    if (s != NULL) {
        FAIL("*out should be NULL on error");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- wirelog_session_create has no opts struct (#785). */
static void
test_open_opts_null_equiv_to_open(void)
{
    TEST("open_opts NULL opts equivalent to open");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open_opts(ACCESS_CONTROL_SRC, NULL,
        &s) != WIRELOG_OK || !s) {
        FAIL("open_opts failed");
        return;
    }
    if (!drive_access_control_trace(s)) {
        FAIL("access-control trace failed");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);

    PASS();
}

/* PARITY: facade-only -- advanced API has no opts struct to size-validate (#785). */
static void
test_open_opts_zero_size_rejected(void)
{
    TEST("open_opts rejects zero size");

    wirelog_easy_open_opts_t opts = { 0 };
    wirelog_easy_session_t *s = (wirelog_easy_session_t *)0xdeadbeef;
    wirelog_error_t rc = wirelog_easy_open_opts(ACCESS_CONTROL_SRC, &opts, &s);
    if (rc != WIRELOG_ERR_EXEC) {
        FAIL("expected WIRELOG_ERR_EXEC");
        return;
    }
    if (s != NULL) {
        FAIL("*out should be NULL on error");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- no _reserved field on the advanced API surface (#785). */
static void
test_open_opts_reserved_rejected(void)
{
    TEST("open_opts rejects reserved field before parsing");

    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    opts._reserved = (const void *)0x1;
    wirelog_easy_session_t *s = (wirelog_easy_session_t *)0xdeadbeef;
    wirelog_error_t rc
        = wirelog_easy_open_opts("this is not datalog", &opts, &s);
    if (rc != WIRELOG_ERR_EXEC) {
        FAIL("expected WIRELOG_ERR_EXEC");
        return;
    }
    if (s != NULL) {
        FAIL("*out should be NULL on error");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- WIRELOG_EASY_OPEN_OPTS_INIT is a facade convenience macro (#785). */
static void
test_open_opts_init_macro(void)
{
    TEST("open_opts init macro sets defaults");

    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    if (opts.size != sizeof(wirelog_easy_open_opts_t)) {
        FAIL("unexpected size");
        return;
    }
    if (opts.num_workers != 0) {
        FAIL("unexpected num_workers");
        return;
    }
    if (opts.eager_build) {
        FAIL("unexpected eager_build");
        return;
    }
    if (opts._reserved != NULL) {
        FAIL("unexpected _reserved");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- advanced wirelog_session_create is always eager; no eager_build flag (#785). */
static void
test_open_opts_eager_build_ok(void)
{
    TEST("open_opts eager_build opens usable session");

    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    opts.eager_build = true;
    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open_opts(ACCESS_CONTROL_SRC, &opts,
        &s) != WIRELOG_OK || !s) {
        FAIL("open_opts eager_build failed");
        return;
    }
    if (!drive_access_control_trace(s)) {
        FAIL("access-control trace failed");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

/*
 * The codebase has no fixture for "parses-clean-but-plans-dirty" today, so
 * the eager-build error contract is currently exercised only via the
 * parse-error path (per the architect+critic synthesis plan, scope-narrow per
 * Critic MAJOR #6).
 */
/* PARITY: facade-only -- advanced parse error is covered by test_open_parse_error (#785). */
static void
test_open_opts_eager_build_propagates_parse_error(void)
{
    TEST("open_opts eager_build propagates parse error");

    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    opts.eager_build = true;
    wirelog_easy_session_t *s = (wirelog_easy_session_t *)0xdeadbeef;
    wirelog_error_t rc
        = wirelog_easy_open_opts("definitely not datalog", &opts, &s);
    if (rc != WIRELOG_ERR_PARSE) {
        FAIL("expected WIRELOG_ERR_PARSE");
        return;
    }
    if (s != NULL) {
        FAIL("*out should be NULL on error");
        return;
    }
    PASS();
}

static void
test_num_workers_default_is_one(void)
{
    TEST("open_opts default num_workers logs one");

#ifdef _WIN32
    SKIP("POSIX fd redirection not available on Windows");
    return;
#else
    if (!capture_num_workers_log(NULL, 1)) {
        FAIL("expected num_workers=1 log");
        return;
    }
    PASS();
#endif
}

static void
test_num_workers_explicit_four(void)
{
    TEST("open_opts explicit num_workers logs four");

#ifdef _WIN32
    SKIP("POSIX fd redirection not available on Windows");
    return;
#else
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    opts.num_workers = 4;
    if (!capture_num_workers_log(&opts, 4)) {
        FAIL("expected num_workers=4 log");
        return;
    }
    PASS();
#endif
}

static void
test_intern_returns_same_id(void)
{
    TEST("intern same string returns same id");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }
    int64_t a = wirelog_easy_intern(s, "alice");
    int64_t b = wirelog_easy_intern(s, "alice");
    if (a < 0 || b < 0 || a != b) {
        FAIL("intern returned inconsistent ids");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

static void
test_insert_step_delta(void)
{
    TEST("insert + step fires delta callback");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }
    int64_t alice = wirelog_easy_intern(s, "alice");
    int64_t read = wirelog_easy_intern(s, "read");
    if (alice < 0 || read < 0) {
        FAIL("intern failed");
        wirelog_easy_close(s);
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wirelog_easy_set_delta_cb(s, collect_delta, &deltas);

    int64_t row[2] = { alice, read };
    if (wirelog_easy_insert(s, "can", row, 2) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step failed");
        wirelog_easy_close(s);
        return;
    }

    bool found = false;
    for (int i = 0; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "granted") == 0
            && deltas.ncols[i] == 2 && deltas.rows[i][0] == alice
            && deltas.rows[i][1] == read && deltas.diffs[i] == 1) {
            found = true;
            break;
        }
    }
    wirelog_easy_close(s);
    if (!found) {
        FAIL("expected +granted(alice,read) delta not seen");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- advanced facade has no eager-open API or
 * session-scoped public symbol interning API (#932). */
static void
test_eager_sessions_preintern_projection_literals(void)
{
    TEST("eager sessions pre-intern projection literals");

    const char *src = ".decl trigger(value: symbol)\n"
        ".decl unused(value: symbol, plane: symbol)\n"
        "unused(X, \"data\") :- trigger(X).\n";
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    opts.eager_build = true;
    wirelog_easy_session_t *read_session = NULL;
    wirelog_easy_session_t *delta_session = NULL;

    if (wirelog_easy_open_opts(src, &opts, &read_session) != WIRELOG_OK
        || !read_session
        || wirelog_easy_open_opts(src, &opts, &delta_session) != WIRELOG_OK
        || !delta_session) {
        FAIL("eager open failed");
        wirelog_easy_close(delta_session);
        wirelog_easy_close(read_session);
        return;
    }

    int64_t read_seed = wirelog_easy_intern(read_session, "seed");
    int64_t delta_seed = wirelog_easy_intern(delta_session, "seed");
    if (read_seed < 0 || read_seed != delta_seed) {
        FAIL("identical eager sessions assigned different seed ids");
        wirelog_easy_close(delta_session);
        wirelog_easy_close(read_session);
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (wirelog_easy_set_delta_cb(delta_session, collect_delta, &deltas)
        != WIRELOG_OK
        || wirelog_easy_insert(read_session, "trigger", &read_seed, 1)
        != WIRELOG_OK
        || wirelog_easy_insert(delta_session, "trigger", &delta_seed, 1)
        != WIRELOG_OK
        || wirelog_easy_step(delta_session) != WIRELOG_OK) {
        FAIL("incremental projection evaluation failed");
        wirelog_easy_close(delta_session);
        wirelog_easy_close(read_session);
        return;
    }

    int64_t read_late = wirelog_easy_intern(read_session, "late");
    int64_t delta_late = wirelog_easy_intern(delta_session, "late");
    if (read_late < 0 || read_late != delta_late) {
        FAIL("runtime projection literal changed later symbol ids");
        wirelog_easy_close(delta_session);
        wirelog_easy_close(read_session);
        return;
    }

    int64_t data = wirelog_easy_intern(delta_session, "data");
    bool found = false;
    for (int i = 0; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "unused") == 0
            && deltas.ncols[i] == 2 && deltas.rows[i][0] == delta_seed
            && deltas.rows[i][1] == data && deltas.diffs[i] == 1) {
            found = true;
            break;
        }
    }

    wirelog_easy_close(delta_session);
    wirelog_easy_close(read_session);
    if (!found) {
        FAIL("expected +unused(seed,data) delta not seen");
        return;
    }
    PASS();
}

/* PARITY: paired in test_wirelog_advanced.c by the same test name (#931). */
static void
test_relation_name_lifetime(void)
{
    TEST("insert/remove retain relation name until evaluation");

    int64_t row[2] = { 1, 2 };
    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(RELATION_NAME_LIFETIME_SRC, &s) != WIRELOG_OK
        || !s) {
        FAIL("regular-path open failed");
        return;
    }

    tuple_collector_t tuples;
    memset(&tuples, 0, sizeof(tuples));
    if (wirelog_easy_snapshot(s, "reach", collect_tuple, &tuples)
        != WIRELOG_OK) {
        FAIL("baseline snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    char regular_relation[8] = "edge";
    if (wirelog_easy_insert(s, regular_relation, row, 2) != WIRELOG_OK) {
        FAIL("regular-path insert failed");
        wirelog_easy_close(s);
        return;
    }
    strcpy(regular_relation, "bogus");

    memset(&tuples, 0, sizeof(tuples));
    if (wirelog_easy_snapshot(s, "reach", collect_tuple, &tuples)
        != WIRELOG_OK) {
        FAIL("snapshot after mutable-name insert failed");
        wirelog_easy_close(s);
        return;
    }
    bool found_snapshot = false;
    for (int i = 0; i < tuples.count; i++) {
        if (strcmp(tuples.relations[i], "reach") == 0
            && tuples.ncols[i] == 2 && tuples.rows[i][0] == row[0]
            && tuples.rows[i][1] == row[1]) {
            found_snapshot = true;
            break;
        }
    }
    wirelog_easy_close(s);
    if (!found_snapshot) {
        FAIL("mutable regular relation name suppressed reach(1,2)");
        return;
    }

    s = NULL;
    if (wirelog_easy_open(RELATION_NAME_LIFETIME_SRC, &s) != WIRELOG_OK
        || !s) {
        FAIL("delta-path open failed");
        return;
    }
    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (wirelog_easy_set_delta_cb(s, collect_delta, &deltas) != WIRELOG_OK) {
        FAIL("set_delta_cb failed");
        wirelog_easy_close(s);
        return;
    }

    char inserted_relation[8] = "edge";
    if (wirelog_easy_insert(s, inserted_relation, row, 2) != WIRELOG_OK) {
        FAIL("delta-path insert failed");
        wirelog_easy_close(s);
        return;
    }
    strcpy(inserted_relation, "bogus");
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step after mutable-name insert failed");
        wirelog_easy_close(s);
        return;
    }

    bool found_insert = false;
    for (int i = 0; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "reach") == 0
            && deltas.ncols[i] == 2 && deltas.rows[i][0] == row[0]
            && deltas.rows[i][1] == row[1] && deltas.diffs[i] == 1) {
            found_insert = true;
            break;
        }
    }
    int before_remove = deltas.count;

    char removed_relation[8] = "edge";
    if (wirelog_easy_remove(s, removed_relation, row, 2) != WIRELOG_OK) {
        FAIL("delta-path remove failed");
        wirelog_easy_close(s);
        return;
    }
    strcpy(removed_relation, "bogus");
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step after mutable-name remove failed");
        wirelog_easy_close(s);
        return;
    }

    bool found_remove = false;
    for (int i = before_remove; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "reach") == 0
            && deltas.ncols[i] == 2 && deltas.rows[i][0] == row[0]
            && deltas.rows[i][1] == row[1] && deltas.diffs[i] == -1) {
            found_remove = true;
            break;
        }
    }
    wirelog_easy_close(s);
    if (!found_insert) {
        FAIL("mutable inserted relation name suppressed +reach(1,2)");
        return;
    }
    if (!found_remove) {
        FAIL("mutable removed relation name suppressed -reach(1,2)");
        return;
    }
    PASS();
}

static void
test_inline_compound_body_binding(void)
{
    TEST("inline compound body pattern binds public Datalog variables");

    const char *src
        = ".decl event(id: int64, payload: metadata/4 inline)\n"
        ".decl hot(id: int64)\n"
        "hot(ID) :- event(ID, metadata(Level, Ts, Host, Risk)), Risk > 80.\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t hot_row[5] = { 7, 1, 2, 3, 90 };
    int64_t cold_row[5] = { 8, 1, 2, 3, 40 };
    if (wirelog_easy_insert(s, "event", hot_row, 5) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", cold_row, 5) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t hot;
    memset(&hot, 0, sizeof(hot));
    if (wirelog_easy_snapshot(s, "hot", collect_tuple, &hot) != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (hot.count != 1 || strcmp(hot.relations[0], "hot") != 0
        || hot.ncols[0] != 1 || hot.rows[0][0] != 7) {
        FAIL("expected only hot(7)");
        return;
    }
    PASS();
}

static void
test_inline_compound_body_join_binding(void)
{
    TEST("inline compound body variables participate in joins");

    const char *src
        = ".decl event(id: int64, payload: metadata/4 inline)\n"
        ".decl threshold(risk: int64)\n"
        ".decl hot(id: int64)\n"
        "hot(ID) :- event(ID, metadata(Level, Ts, Host, Risk)), "
        "threshold(Risk).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t matched_row[5] = { 7, 1, 2, 3, 90 };
    int64_t unmatched_row[5] = { 8, 1, 2, 3, 40 };
    int64_t threshold_row[1] = { 90 };
    if (wirelog_easy_insert(s, "event", matched_row, 5) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", unmatched_row, 5) != WIRELOG_OK
        || wirelog_easy_insert(s, "threshold", threshold_row,
        1) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t hot;
    memset(&hot, 0, sizeof(hot));
    if (wirelog_easy_snapshot(s, "hot", collect_tuple, &hot) != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (hot.count != 1 || strcmp(hot.relations[0], "hot") != 0
        || hot.ncols[0] != 1 || hot.rows[0][0] != 7) {
        FAIL("expected join to derive only hot(7)");
        return;
    }
    PASS();
}

static void
test_inline_compound_functor_mismatch_is_empty(void)
{
    TEST("inline compound functor mismatch does not match");

    const char *src
        = ".decl event(id: int64, payload: metadata/4 inline)\n"
        ".decl bad(id: int64)\n"
        "bad(ID) :- event(ID, other(Level, Ts, Host, Risk)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t row[5] = { 7, 1, 2, 3, 90 };
    if (wirelog_easy_insert(s, "event", row, 5) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t bad;
    memset(&bad, 0, sizeof(bad));
    if (wirelog_easy_snapshot(s, "bad", collect_tuple, &bad) != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (bad.count != 0) {
        FAIL("mismatched functor should derive no rows");
        return;
    }
    PASS();
}

static void
test_inline_compound_constant_child_filters(void)
{
    TEST("inline compound constant child filters rows");

    const char *src
        = ".decl event(id: int64, payload: metadata/4 inline)\n"
        ".decl hot(id: int64)\n"
        "hot(ID) :- event(ID, metadata(_, _, _, 90)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t hot_row[5] = { 7, 1, 2, 3, 90 };
    int64_t cold_row[5] = { 8, 1, 2, 3, 40 };
    if (wirelog_easy_insert(s, "event", hot_row, 5) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", cold_row, 5) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t hot;
    memset(&hot, 0, sizeof(hot));
    if (wirelog_easy_snapshot(s, "hot", collect_tuple, &hot) != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (hot.count != 1 || hot.ncols[0] != 1 || hot.rows[0][0] != 7) {
        FAIL("expected only row with constant child value 90");
        return;
    }
    PASS();
}

static void
test_inline_compound_duplicate_child_variables_filter(void)
{
    TEST("inline compound duplicate child variables filter rows");

    const char *src
        = ".decl event(id: int64, payload: metadata/4 inline)\n"
        ".decl same(id: int64)\n"
        "same(ID) :- event(ID, metadata(X, X, _, _)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t matched_row[5] = { 7, 4, 4, 3, 90 };
    int64_t unmatched_row[5] = { 8, 1, 2, 3, 90 };
    if (wirelog_easy_insert(s, "event", matched_row, 5) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", unmatched_row, 5) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t same;
    memset(&same, 0, sizeof(same));
    if (wirelog_easy_snapshot(s, "same", collect_tuple, &same) != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (same.count != 1 || same.ncols[0] != 1 || same.rows[0][0] != 7) {
        FAIL("expected only row with equal duplicate child variables");
        return;
    }
    PASS();
}

static wirelog_error_t
make_compound4(wirelog_easy_session_t *s, const char *functor, int64_t a0,
    int64_t a1, int64_t a2, int64_t a3, uint64_t *handle)
{
    wirelog_compound_arg_t args[4] = {
        { WIRELOG_TYPE_INT64, a0 },
        { WIRELOG_TYPE_INT64, a1 },
        { WIRELOG_TYPE_INT64, a2 },
        { WIRELOG_TYPE_INT64, a3 },
    };
    return wirelog_easy_make_compound(s, functor, 4, args, handle);
}

static wirelog_error_t
make_compound1(wirelog_easy_session_t *s, const char *functor, int64_t a0,
    uint64_t *handle)
{
    wirelog_compound_arg_t args[1] = {
        { WIRELOG_TYPE_INT64, a0 },
    };
    return wirelog_easy_make_compound(s, functor, 1, args, handle);
}

static void
test_side_compound_body_field_binding(void)
{
    TEST("side compound body pattern binds fields through side join");

    const char *src
        = ".decl event(id: int64, tenant: symbol, payload: metadata/4 side)\n"
        ".decl host_hit(id: int64, host: symbol)\n"
        "host_hit(ID, Host) :- event(ID, Tenant, "
        "metadata(Level, Ts, Host, Risk)), Risk > 80.\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t tenant = wirelog_easy_intern(s, "acme");
    int64_t host_a = wirelog_easy_intern(s, "edge-a");
    int64_t host_b = wirelog_easy_intern(s, "edge-b");
    uint64_t hot_handle = 0;
    uint64_t cold_handle = 0;
    if (tenant < 0 || host_a < 0 || host_b < 0
        || make_compound4(s, "metadata", 1, 100, host_a, 90,
        &hot_handle) != WIRELOG_OK
        || make_compound4(s, "metadata", 1, 101, host_b, 40,
        &cold_handle) != WIRELOG_OK) {
        FAIL("compound allocation failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t hot_row[3] = { 7, tenant, (int64_t)hot_handle };
    int64_t cold_row[3] = { 8, tenant, (int64_t)cold_handle };
    if (wirelog_easy_insert(s, "event", hot_row, 3) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", cold_row, 3) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t host_hit;
    memset(&host_hit, 0, sizeof(host_hit));
    if (wirelog_easy_snapshot(s, "host_hit", collect_tuple, &host_hit)
        != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (host_hit.count != 1 || host_hit.ncols[0] != 2
        || host_hit.rows[0][0] != 7 || host_hit.rows[0][1] != host_a) {
        FAIL("expected only host_hit(7, edge-a)");
        return;
    }
    PASS();
}

static void
test_side_compound_constant_child_filters(void)
{
    TEST("side compound constant child filters rows");

    const char *src
        = ".decl event(id: int64, tenant: symbol, payload: metadata/4 side)\n"
        ".decl hot(id: int64)\n"
        "hot(ID) :- event(ID, _, metadata(_, _, _, 90)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t tenant = wirelog_easy_intern(s, "acme");
    uint64_t hot_handle = 0;
    uint64_t cold_handle = 0;
    if (tenant < 0
        || make_compound4(s, "metadata", 1, 100, 3, 90,
        &hot_handle) != WIRELOG_OK
        || make_compound4(s, "metadata", 1, 101, 3, 40,
        &cold_handle) != WIRELOG_OK) {
        FAIL("compound allocation failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t hot_row[3] = { 7, tenant, (int64_t)hot_handle };
    int64_t cold_row[3] = { 8, tenant, (int64_t)cold_handle };
    if (wirelog_easy_insert(s, "event", hot_row, 3) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", cold_row, 3) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t hot;
    memset(&hot, 0, sizeof(hot));
    if (wirelog_easy_snapshot(s, "hot", collect_tuple, &hot) != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (hot.count != 1 || hot.ncols[0] != 1 || hot.rows[0][0] != 7) {
        FAIL("expected only side row with constant child value 90");
        return;
    }
    PASS();
}

static void
test_side_compound_duplicate_child_variables_filter(void)
{
    TEST("side compound duplicate child variables filter rows");

    const char *src
        = ".decl event(id: int64, tenant: symbol, payload: metadata/4 side)\n"
        ".decl same(id: int64)\n"
        "same(ID) :- event(ID, _, metadata(X, X, _, _)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t tenant = wirelog_easy_intern(s, "acme");
    uint64_t matched_handle = 0;
    uint64_t unmatched_handle = 0;
    if (tenant < 0
        || make_compound4(s, "metadata", 4, 4, 3, 90,
        &matched_handle) != WIRELOG_OK
        || make_compound4(s, "metadata", 1, 2, 3, 90,
        &unmatched_handle) != WIRELOG_OK) {
        FAIL("compound allocation failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t matched_row[3] = { 7, tenant, (int64_t)matched_handle };
    int64_t unmatched_row[3] = { 8, tenant, (int64_t)unmatched_handle };
    if (wirelog_easy_insert(s, "event", matched_row, 3) != WIRELOG_OK
        || wirelog_easy_insert(s, "event", unmatched_row, 3) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t same;
    memset(&same, 0, sizeof(same));
    if (wirelog_easy_snapshot(s, "same", collect_tuple, &same)
        != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (same.count != 1 || same.ncols[0] != 1 || same.rows[0][0] != 7) {
        FAIL("expected only side row with equal duplicate child variables");
        return;
    }
    PASS();
}

static void
test_side_compound_wrong_functor_handle_no_match(void)
{
    TEST("side compound wrong functor handle does not match metadata pattern");

    const char *src
        = ".decl event(id: int64, tenant: symbol, payload: metadata/4 side)\n"
        ".decl seen(id: int64)\n"
        "seen(ID) :- event(ID, _, metadata(_, _, _, _)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    int64_t tenant = wirelog_easy_intern(s, "acme");
    uint64_t wrong_handle = 0;
    if (tenant < 0
        || make_compound4(s, "other", 1, 2, 3, 4,
        &wrong_handle) != WIRELOG_OK) {
        FAIL("compound allocation failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t row[3] = { 7, tenant, (int64_t)wrong_handle };
    if (wirelog_easy_insert(s, "event", row, 3) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t seen;
    memset(&seen, 0, sizeof(seen));
    if (wirelog_easy_snapshot(s, "seen", collect_tuple, &seen)
        != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (seen.count != 0) {
        FAIL("wrong functor handle should not join metadata side relation");
        return;
    }
    PASS();
}

static void
test_side_compound_nested_child_no_match(void)
{
    TEST("side compound nested child pattern is not recursive");

    const char *src
        = ".decl record(id: int64, scope_col: scope/1 side)\n"
        ".decl seen(id: int64)\n"
        "seen(ID) :- record(ID, scope(metadata(Level, Ts, Host, Risk))).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    uint64_t metadata_handle = 0;
    uint64_t scope_handle = 0;
    if (make_compound4(s, "metadata", 1, 100, 3, 90, &metadata_handle)
        != WIRELOG_OK
        || make_compound1(s, "scope", (int64_t)metadata_handle,
        &scope_handle) != WIRELOG_OK) {
        FAIL("compound allocation failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t row[2] = { 7, (int64_t)scope_handle };
    if (wirelog_easy_insert(s, "record", row, 2) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t seen;
    memset(&seen, 0, sizeof(seen));
    if (wirelog_easy_snapshot(s, "seen", collect_tuple, &seen)
        != WIRELOG_OK) {
        FAIL("snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (seen.count != 0) {
        FAIL("nested side body destructuring should not match");
        return;
    }
    PASS();
}

/* #2231: the slots of an inline compound hold scalars, so a compound term in
 * one matches no row; it used to be read as an anonymous slot. */
static void
test_inline_compound_nested_child_no_match(void)
{
    TEST("inline compound nested child pattern matches no row");

    const char *src
        = ".decl pred(a: int64, payload: f/2 inline)\n"
        "pred(1, 10, 20).\npred(2, 10, 30).\n"
        ".decl seen(a: int64)\n.decl first(a: int64)\n"
        ".decl same(a: int64)\n.decl plain(a: int64)\n"
        "seen(a) :- pred(a, f(b, g(c, _))).\n"
        "first(a) :- pred(a, f(g(c), b)).\n"
        "same(a) :- pred(a, f(f(x, y), b)).\n"
        "plain(a) :- pred(a, f(b, _)).\n"
        ".decl k(a: int64)\nk(1).\nk(2).\nk(3).\n.decl absent(a: int64)\n"
        "absent(a) :- k(a), !pred(a, f(_, g(_, _))).\n"
        ".decl p2(a: int64, x: f/2 inline, y: g/1 inline)\n"
        "p2(1, 10, 20, 30).\n.decl second(a: int64)\n.decl flat(a: int64)\n"
        "second(a) :- p2(a, f(b, c), g(h(d))).\n"
        "flat(a) :- p2(a, f(b, c), g(d)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    static const char *const empty[] = { "seen", "first", "same", "second" };
    tuple_collector_t rows;
    for (size_t i = 0; i < sizeof(empty) / sizeof(empty[0]); i++) {
        memset(&rows, 0, sizeof(rows));
        if (wirelog_easy_snapshot(s, empty[i], collect_tuple, &rows)
            != WIRELOG_OK || rows.count != 0) {
            wirelog_easy_close(s);
            FAIL("a nested inline pattern should match no row");
            return;
        }
    }
    memset(&rows, 0, sizeof(rows));
    if (wirelog_easy_snapshot(s, "plain", collect_tuple, &rows)
        != WIRELOG_OK || rows.count != 2) {
        wirelog_easy_close(s);
        FAIL("the pattern without a nested term should match both rows");
        return;
    }
    memset(&rows, 0, sizeof(rows));
    if (wirelog_easy_snapshot(s, "flat", collect_tuple, &rows)
        != WIRELOG_OK || rows.count != 1) {
        wirelog_easy_close(s);
        FAIL("the second inline column without a nested term should match");
        return;
    }
    /* Negating a pattern that matches no row keeps every k row. */
    memset(&rows, 0, sizeof(rows));
    if (wirelog_easy_snapshot(s, "absent", collect_tuple, &rows)
        != WIRELOG_OK || rows.count != 3) {
        wirelog_easy_close(s);
        FAIL("negating a nested inline pattern should keep every row");
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

static void
test_negated_side_compound_body_pattern_rejected(void)
{
    TEST("negated side compound body pattern is rejected");

    const char *src
        = ".decl all_events(id: int64)\n"
        ".decl event(id: int64, payload: metadata/4 side)\n"
        ".decl clean(id: int64)\n"
        "clean(ID) :- all_events(ID), !event(ID, metadata(_, _, _, 90)).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) == WIRELOG_OK || s) {
        wirelog_easy_close(s);
        FAIL("negated side compound pattern should fail open");
        return;
    }
    PASS();
}

/* Issue #920: a variable that appears only inside a negated body atom has an
 * unbounded range and must be rejected (range-restriction / safety). */
static void
test_unsafe_negation_variable_rejected(void)
{
    TEST("unsafe variable in negated atom is rejected");

    const char *src
        = ".decl a(x: symbol)\n"
        ".decl b(x: symbol, y: symbol)\n"
        ".decl c(x: symbol)\n"
        "c(X) :- a(X), !b(X, Y).\n"; /* Y bound only under negation */

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) == WIRELOG_OK || s) {
        wirelog_easy_close(s);
        FAIL("unsafe negation rule should fail open");
        return;
    }
    PASS();
}

/* Issue #920: the safe form, where the negated relation is projected to a key
 * relation first so every negated variable is positively bound, is accepted.
 * A wildcard under negation is likewise safe. */
static void
test_safe_negation_via_projection_accepted(void)
{
    TEST("safe negation (projected key / wildcard) is accepted");

    const char *src
        = ".decl a(x: symbol)\n"
        ".decl b(x: symbol, y: symbol)\n"
        ".decl b_key(x: symbol)\n"
        ".decl c(x: symbol)\n"
        ".decl d(x: symbol)\n"
        "b_key(X) :- b(X, Y).\n"          /* project away Y */
        "c(X) :- a(X), !b_key(X).\n"      /* X positively bound */
        "d(X) :- a(X), !b(X, _).\n";      /* wildcard column is safe */

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("safe negation rule should open");
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

static void
test_side_compound_public_allocation_saturates(void)
{
    TEST("public side compound allocation reports saturation");

    if (setenv("WIRELOG_COMPOUND_MAX_EPOCHS", "2", 1) != 0) {
        FAIL("setenv failed");
        return;
    }

    const char *src
        = ".decl event(id: int64, payload: metadata/4 side)\n"
        ".decl seen(id: int64)\n"
        ".decl edge(x: int64, y: int64)\n"
        ".decl tc(x: int64, y: int64)\n"
        "seen(ID) :- event(ID, _).\n"
        "tc(X, Y) :- edge(X, Y).\n"
        "tc(X, Z) :- edge(X, Y), tc(Y, Z).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        unsetenv("WIRELOG_COMPOUND_MAX_EPOCHS");
        FAIL("open failed");
        return;
    }

    wirelog_compound_arg_t args[4] = {
        { WIRELOG_TYPE_INT64, 1 },
        { WIRELOG_TYPE_INT64, 2 },
        { WIRELOG_TYPE_INT64, 3 },
        { WIRELOG_TYPE_INT64, 4 },
    };
    uint64_t handle = 0;
    wirelog_error_t rc = wirelog_easy_make_compound(s, "metadata", 4, args,
            &handle);
    if (rc != WIRELOG_OK || handle == 0) {
        wirelog_easy_close(s);
        unsetenv("WIRELOG_COMPOUND_MAX_EPOCHS");
        FAIL("first compound allocation failed");
        return;
    }
    int64_t row[2] = { 1, (int64_t)handle };
    int64_t edge_12[2] = { 1, 2 };
    int64_t edge_23[2] = { 2, 3 };
    int64_t edge_34[2] = { 3, 4 };
    if (wirelog_easy_insert(s, "event", row, 2) != WIRELOG_OK
        || wirelog_easy_insert(s, "edge", edge_12, 2) != WIRELOG_OK
        || wirelog_easy_insert(s, "edge", edge_23, 2) != WIRELOG_OK
        || wirelog_easy_insert(s, "edge", edge_34, 2) != WIRELOG_OK
        || wirelog_easy_step(s) != WIRELOG_OK) {
        wirelog_easy_close(s);
        unsetenv("WIRELOG_COMPOUND_MAX_EPOCHS");
        FAIL("first insert/step failed");
        return;
    }

    handle = 123;
    rc = wirelog_easy_make_compound(s, "metadata", 4, args, &handle);
    wirelog_easy_close(s);
    unsetenv("WIRELOG_COMPOUND_MAX_EPOCHS");
    if (rc != WIRELOG_ERR_COMPOUND_SATURATED || handle != 0) {
        FAIL("expected WIRELOG_ERR_COMPOUND_SATURATED with cleared handle");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- no wirelog_session_insert_sym variadic on advanced (#785). */
static void
test_insert_sym_variadic(void)
{
    TEST("insert_sym variadic helper");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wirelog_easy_set_delta_cb(s, collect_delta, &deltas);

    if (wirelog_easy_insert_sym(s, "can", "alice", "read", (const char *)NULL)
        != WIRELOG_OK) {
        FAIL("insert_sym failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step failed");
        wirelog_easy_close(s);
        return;
    }
    bool found = false;
    for (int i = 0; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "granted") == 0
            && deltas.diffs[i] == 1) {
            found = true;
            break;
        }
    }
    wirelog_easy_close(s);
    if (!found) {
        FAIL("no granted delta after insert_sym");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- no wirelog_session_remove_sym; row-form remove paired by test_insert_remove_roundtrip (#785). */
static void
test_remove_sym(void)
{
    TEST("remove_sym fires negative delta");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    wirelog_easy_set_delta_cb(s, collect_delta, &deltas);

    if (wirelog_easy_insert_sym(s, "can", "alice", "read", (const char *)NULL)
        != WIRELOG_OK) {
        FAIL("insert_sym failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step 1 failed");
        wirelog_easy_close(s);
        return;
    }
    int after_step1 = deltas.count;

    if (wirelog_easy_remove_sym(s, "can", "alice", "read", (const char *)NULL)
        != WIRELOG_OK) {
        FAIL("remove_sym failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step 2 failed");
        wirelog_easy_close(s);
        return;
    }

    bool found_neg = false;
    for (int i = after_step1; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "granted") == 0
            && deltas.diffs[i] == -1) {
            found_neg = true;
            break;
        }
    }
    wirelog_easy_close(s);
    if (!found_neg) {
        FAIL("no -granted delta after remove_sym + step");
        return;
    }
    PASS();
}

static void
test_snapshot_filter(void)
{
    TEST("snapshot filters by relation name");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    if (wirelog_easy_insert_sym(s, "can", "alice", "read", (const char *)NULL)
        != WIRELOG_OK
        || wirelog_easy_insert_sym(s, "can", "bob", "write", (const char *)NULL)
        != WIRELOG_OK) {
        FAIL("insert_sym failed");
        wirelog_easy_close(s);
        return;
    }
    /* NOTE: Do NOT call wirelog_easy_step() before wirelog_easy_snapshot().  The
     * columnar backend's snapshot path re-evaluates all strata and appends
     * to the IDB relation rows; a prior step() already derived the IDB
     * tuples, so combining the two would double-count.  See the doc
     * comment on wirelog_easy_snapshot() in wirelog-easy.h. */

    tuple_collector_t granted_t;
    memset(&granted_t, 0, sizeof(granted_t));
    if (wirelog_easy_snapshot(s, "granted", collect_tuple, &granted_t)
        != WIRELOG_OK) {
        FAIL("snapshot granted failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t can_t;
    memset(&can_t, 0, sizeof(can_t));
    if (wirelog_easy_snapshot(s, "can", collect_tuple, &can_t) != WIRELOG_OK) {
        FAIL("snapshot can failed");
        wirelog_easy_close(s);
        return;
    }

    wirelog_easy_close(s);

    if (granted_t.count != 2) {
        FAIL("expected 2 granted tuples in snapshot");
        return;
    }
    /* Filter must reject tuples whose relation != "granted" */
    for (int i = 0; i < granted_t.count; i++) {
        if (strcmp(granted_t.relations[i], "granted") != 0) {
            FAIL("granted snapshot leaked non-granted tuple");
            return;
        }
    }
    for (int i = 0; i < can_t.count; i++) {
        if (strcmp(can_t.relations[i], "can") != 0) {
            FAIL("can snapshot leaked non-can tuple");
            return;
        }
    }
    PASS();
}

/* PARITY: facade-only -- wirelog_easy_print_delta is a stdout helper; no advanced equivalent (#785). */
static void
test_print_delta_integer_column(void)
{
    TEST("print_delta on integer column does not abort");

    static const char *SRC = ".decl a(x: int32)\n"
        ".decl r(x: int32)\n"
        "r(x) :- a(x).\n";
    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }
    wirelog_easy_set_delta_cb(s, wirelog_easy_print_delta, s);
    int64_t row[1] = { 42 };
    if (wirelog_easy_insert(s, "a", row, 1) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step failed");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

/* PARITY: facade-only -- wirelog_easy_print_delta is a stdout helper; no advanced equivalent (#785). */
static void
test_print_delta_unknown_relation_integer_fallback(void)
{
    TEST("print_delta on unknown relation falls back to integer rendering");

#ifdef _WIN32
    SKIP("fork not available on Windows");
    return;
#else
    pid_t pid = fork();
    if (pid < 0) {
        FAIL("fork failed");
        return;
    }
    if (pid == 0) {
        /* Child: exits 0 only if print_delta completes without aborting.
         * We pass a relation name that the program does NOT declare, so
         * wirelog_program_get_schema() returns NULL.  Pre-fix, the
         * fallback set as_string=true for every column and the ids below
         * would trigger abort() on reverse-intern.  Post-fix, the
         * schema-less branch renders raw int64 values and returns
         * cleanly. */
        fclose(stdout);
        fclose(stderr);

        wirelog_easy_session_t *s = NULL;
        if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s)
            _exit(2);
        int64_t row[2] = { 123456789, 987654321 };
        wirelog_easy_print_delta("no_such_relation", row, 2, 1, s);
        wirelog_easy_close(s);
        _exit(0);
    }
    int status = 0;
    if (waitpid(pid, &status, 0) < 0) {
        FAIL("waitpid failed");
        return;
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        FAIL("print_delta aborted on schema-unavailable path");
        return;
    }
    PASS();
#endif
}

/* PARITY: facade-only -- wirelog_easy_print_delta is a stdout helper; no advanced equivalent (#785). */
static void
test_print_delta_missed_symbol_prints_integer(void)
{
    TEST("print_delta prints a missed reverse-intern as an integer");

#ifdef _WIN32
    SKIP("fork not available on Windows");
    return;
#else
    int fds[2];
    if (pipe(fds) != 0) {
        FAIL("pipe failed");
        return;
    }
    /* The child must not inherit this process's unflushed test log. */
    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    if (pid < 0) {
        close(fds[0]);
        close(fds[1]);
        FAIL("fork failed");
        return;
    }
    if (pid == 0) {
        /* Child: stdout and stderr share the pipe, unbuffered, so the
         * parent sees them in the order they were written. */
        close(fds[0]);
        if (dup2(fds[1], 1) < 0 || dup2(fds[1], 2) < 0)
            _exit(3);
        close(fds[1]);
        setvbuf(stdout, NULL, _IONBF, 0);

        wirelog_easy_session_t *s = NULL;
        if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s)
            _exit(2);
        wirelog_easy_set_delta_cb(s, wirelog_easy_print_delta, s);
        /* Ids the intern table never handed out. */
        int64_t row[2] = { 999999, 888888 };
        wirelog_easy_insert(s, "can", row, 2);
        wirelog_easy_step(s);
        wirelog_easy_close(s);
        fflush(stdout);
        _exit(0);
    }
    close(fds[1]);
    char out[4096];
    size_t len = 0;
    for (;;) {
        ssize_t n = read(fds[0], out + len, sizeof(out) - 1 - len);
        if (n <= 0)
            break;
        len += (size_t)n;
        if (len == sizeof(out) - 1)
            break;
    }
    out[len] = '\0';
    close(fds[0]);
    int status = 0;
    if (waitpid(pid, &status, 0) < 0) {
        FAIL("waitpid failed");
        return;
    }
    if (WIFSIGNALED(status)) {
        FAIL("child died on a signal");
        return;
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        FAIL("child did not exit 0");
        return;
    }
    const char *printed = strstr(out, "+ granted(999999, 888888)\n");
    const char *note = strstr(out, "missed reverse-intern for relation "
            "'granted' column 0 id 999999");
    if (!printed || !note || !strstr(out, "column 1 id 888888")) {
        FAIL("missing the integer row or the stderr note");
        return;
    }
    if (note < printed) {
        FAIL("stderr note written before the row was complete");
        return;
    }
    PASS();
#endif
}

static void
test_cleanup_order_no_use_after_free(void)
{
    TEST("open/use/close repeated has no leaks");

    for (int iter = 0; iter < 2; iter++) {
        wirelog_easy_session_t *s = NULL;
        if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
            FAIL("open failed");
            return;
        }
        if (wirelog_easy_insert_sym(s, "can", "alice", "read",
            (const char *)NULL)
            != WIRELOG_OK) {
            FAIL("insert_sym failed");
            wirelog_easy_close(s);
            return;
        }
        if (wirelog_easy_step(s) != WIRELOG_OK) {
            FAIL("step failed");
            wirelog_easy_close(s);
            return;
        }
        wirelog_easy_close(s);
    }
    PASS();
}

static void
test_intern_after_step_succeeds(void)
{
    TEST("intern after first step still succeeds (Option B contract)");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ACCESS_CONTROL_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }
    int64_t alice = wirelog_easy_intern(s, "alice");
    int64_t read = wirelog_easy_intern(s, "read");
    if (alice < 0 || read < 0) {
        FAIL("intern failed");
        wirelog_easy_close(s);
        return;
    }
    int64_t row[2] = { alice, read };
    if (wirelog_easy_insert(s, "can", row, 2) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("step failed");
        wirelog_easy_close(s);
        return;
    }
    /* After the plan has been built and stepped, interning a brand new
     * symbol must still succeed and return a fresh id, because the intern
     * table is aliased through the whole session lifetime. */
    int64_t late = wirelog_easy_intern(s, "late_symbol");
    /* And a new insert using that id must also succeed, proving the id is
     * actually visible to the running backend. */
    int64_t late_row[2] = { late, read };
    wirelog_error_t ins_rc
        = wirelog_easy_insert(s, "can", late_row, 2);
    wirelog_error_t step_rc = wirelog_easy_step(s);
    wirelog_easy_close(s);
    if (late < 0) {
        FAIL("late intern should have returned a non-negative id");
        return;
    }
    if (ins_rc != WIRELOG_OK || step_rc != WIRELOG_OK) {
        FAIL("insert/step using late-interned id failed");
        return;
    }
    PASS();
}

static void
test_delta_cb_multi_round_recursive_insert(void)
{
    TEST("delta_cb + recursive insert/step rounds produce expected deltas");

    /* Issue #662: when wirelog_easy_set_delta_cb has installed a callback, a
     * subsequent wirelog_easy_insert must take the same incremental path that
     * wirelog_easy_remove already takes, so that arrangement caches are
     * invalidated and the outer-epoch counter advances.  Without that
     * symmetry, a second insert+step round on a recursive stratum either
     * skips the new iteration (no delta surfaces) or trips the join over
     * stale arrangements and the easy facade reports WIRELOG_ERR_EXEC. */
    static const char *RECURSIVE_REACH_SRC
        = ".decl edge(a: int64, b: int64)\n"
        ".decl reach(a: int64, b: int64)\n"
        "reach(A, B) :- edge(A, B).\n"
        "reach(A, C) :- reach(A, B), edge(B, C).\n";

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(RECURSIVE_REACH_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (wirelog_easy_set_delta_cb(s, collect_delta, &deltas) != WIRELOG_OK) {
        FAIL("set_delta_cb failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t e12[2] = { 1, 2 };
    if (wirelog_easy_insert(s, "edge", e12, 2) != WIRELOG_OK) {
        FAIL("insert edge(1,2) failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("first step returned non-OK");
        wirelog_easy_close(s);
        return;
    }
    int round1_count = deltas.count;
    if (round1_count == 0) {
        FAIL("first step produced no deltas");
        wirelog_easy_close(s);
        return;
    }

    int64_t e23[2] = { 2, 3 };
    if (wirelog_easy_insert(s, "edge", e23, 2) != WIRELOG_OK) {
        FAIL("insert edge(2,3) failed");
        wirelog_easy_close(s);
        return;
    }
    if (wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("second step returned non-OK (issue #662 reproduction)");
        wirelog_easy_close(s);
        return;
    }

    /* The transitive consequence reach(1,3) must surface as a +1 delta
     * during round 2.  A bug that suppresses the new iteration (stale
     * outer_epoch) produces +reach(2,3) but not +reach(1,3); a bug that
     * trips the join (stale arrangements) returns non-OK above. */
    bool saw_reach_1_3 = false;
    for (int i = round1_count; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "reach") == 0
            && deltas.ncols[i] == 2 && deltas.rows[i][0] == 1
            && deltas.rows[i][1] == 3 && deltas.diffs[i] == 1) {
            saw_reach_1_3 = true;
            break;
        }
    }
    wirelog_easy_close(s);
    if (!saw_reach_1_3) {
        FAIL("expected +reach(1,3) delta in round 2 not seen");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- this regression uses the easy snapshot callback API. */
static void
test_delta_cb_snapshot_recomputes_fused_recursive_relation(void)
{
    TEST("delta_cb snapshot recomputes a fused recursive relation");

    static const char *src
        = ".decl edge(a: int64, b: int64)\n"
        ".decl path(a: int64, b: int64)\n"
        "path(A, B) :- edge(A, B).\n"
        "path(A, C) :- path(A, B), path(B, C).\n";
    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }

    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (wirelog_easy_set_delta_cb(s, collect_delta, &deltas) != WIRELOG_OK) {
        FAIL("set_delta_cb failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t first[] = { 1, 2 };
    if (wirelog_easy_insert(s, "edge", first, 2) != WIRELOG_OK
        || wirelog_easy_step(s) != WIRELOG_OK) {
        FAIL("initial insert/step failed");
        wirelog_easy_close(s);
        return;
    }

    int64_t second[] = { 2, 3 };
    if (wirelog_easy_insert(s, "edge", second, 2) != WIRELOG_OK) {
        FAIL("second insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t tuples;
    memset(&tuples, 0, sizeof(tuples));
    if (wirelog_easy_snapshot(s, "path", collect_tuple, &tuples)
        != WIRELOG_OK || tuples.count != 3) {
        FAIL("snapshot after the second insert must contain the full closure");
        wirelog_easy_close(s);
        return;
    }

    bool found = false;
    for (int i = 0; i < tuples.count; i++) {
        if (tuples.rows[i][0] == 1 && tuples.rows[i][1] == 3) {
            found = true;
            break;
        }
    }
    if (!found) {
        FAIL("snapshot missed path(1,3) after the second insert");
        wirelog_easy_close(s);
        return;
    }

    /* A clean repeated snapshot must expose the same complete fused state,
     * not a partially cached K-fusion result. */
    memset(&tuples, 0, sizeof(tuples));
    if (wirelog_easy_snapshot(s, "path", collect_tuple, &tuples)
        != WIRELOG_OK || tuples.count != 3) {
        FAIL("repeated snapshot must preserve the complete closure");
        wirelog_easy_close(s);
        return;
    }

    int64_t third[] = { 3, 4 };
    if (wirelog_easy_insert(s, "edge", third, 2) != WIRELOG_OK) {
        FAIL("third insert failed");
        wirelog_easy_close(s);
        return;
    }
    memset(&tuples, 0, sizeof(tuples));
    if (wirelog_easy_snapshot(s, "path", collect_tuple, &tuples)
        != WIRELOG_OK || tuples.count != 6) {
        FAIL("snapshot after a later insert must recompute the full closure");
        wirelog_easy_close(s);
        return;
    }

    memset(&tuples, 0, sizeof(tuples));
    if (wirelog_easy_snapshot(s, "path", collect_tuple, &tuples)
        != WIRELOG_OK || tuples.count != 6) {
        FAIL("repeated later snapshot must remain complete");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

/* Issue #665: a 5-relation conjunctive rule was reported to surface
* WIRELOG_ERR_EXEC from wirelog_easy_step when the EDB prerequisites were
* inserted across separate epochs and only some were present at step time.
* PR #663 (Closes #662) made col_session_insert reroute to the incremental
* path under an installed delta callback; that reroute also covers the
* partial-conjunction shape from #665.  Pin the shape and the per-epoch
* delta semantics so future refactors do not silently regress it. */
static const char *ISSUE_665_PROGRAM_SRC
    = ".decl grant(user: symbol, perm: symbol)\n"
    ".decl principal_state(user: symbol, state: symbol)\n"
    ".decl session_state(scope: symbol, state: symbol)\n"
    ".decl session_active(state: symbol)\n"
    ".decl perm_state(user: symbol, perm: symbol, scope: symbol, "
    "state: symbol)\n"
    ".decl allow_bool(user: symbol, perm: symbol, scope: symbol)\n"
    "allow_bool(U, P, S) :-\n"
    "    grant(U, P),\n"
    "    principal_state(U, \"authenticated\"),\n"
    "    session_state(S, ST),\n"
    "    session_active(ST),\n"
    "    perm_state(U, P, S, \"armed\").\n";

static int
count_allow_bool_added(const delta_collector_t *deltas, int from)
{
    int hits = 0;
    for (int i = from; i < deltas->count; i++) {
        if (strcmp(deltas->relations[i], "allow_bool") == 0
            && deltas->diffs[i] == 1)
            hits++;
    }
    return hits;
}

static bool
drive_issue_665_partial_conjunction(wirelog_easy_session_t *s)
{
    delta_collector_t deltas;
    memset(&deltas, 0, sizeof(deltas));
    if (wirelog_easy_set_delta_cb(s, collect_delta, &deltas) != WIRELOG_OK)
        return false;

    /* Step 1: only grant present. allow_bool requires four more EDB legs;
     * the partial-prereq step must succeed and emit no allow_bool delta. */
    if (wirelog_easy_insert_sym(s, "grant", "u", "p", (const char *)NULL)
        != WIRELOG_OK)
        return false;
    if (wirelog_easy_step(s) != WIRELOG_OK)
        return false;
    if (count_allow_bool_added(&deltas, 0) != 0)
        return false;
    int after_grant = deltas.count;

    /* Step 2: add principal_state with the literal "authenticated". */
    if (wirelog_easy_insert_sym(s, "principal_state", "u", "authenticated",
        (const char *)NULL)
        != WIRELOG_OK)
        return false;
    if (wirelog_easy_step(s) != WIRELOG_OK)
        return false;
    if (count_allow_bool_added(&deltas, after_grant) != 0)
        return false;
    int after_principal = deltas.count;

    /* Step 3: session_state(S, ST) — still missing session_active and
     * perm_state, so the join body is unsatisfied. */
    if (wirelog_easy_insert_sym(s, "session_state", "s", "st",
        (const char *)NULL)
        != WIRELOG_OK)
        return false;
    if (wirelog_easy_step(s) != WIRELOG_OK)
        return false;
    if (count_allow_bool_added(&deltas, after_principal) != 0)
        return false;
    int after_session = deltas.count;

    /* Step 4: session_active(ST) — perm_state still missing. */
    if (wirelog_easy_insert_sym(s, "session_active", "st", (const char *)NULL)
        != WIRELOG_OK)
        return false;
    if (wirelog_easy_step(s) != WIRELOG_OK)
        return false;
    if (count_allow_bool_added(&deltas, after_session) != 0)
        return false;
    int after_active = deltas.count;

    /* Step 5: perm_state(U, P, S, "armed") completes the conjunction.
     * Exactly one +allow_bool("u","p","s") must surface. */
    if (wirelog_easy_insert_sym(s, "perm_state", "u", "p", "s", "armed",
        (const char *)NULL)
        != WIRELOG_OK)
        return false;
    if (wirelog_easy_step(s) != WIRELOG_OK)
        return false;
    if (count_allow_bool_added(&deltas, after_active) != 1)
        return false;

    /* Verify the bound row matches the inputs we interned through the
     * insert_sym helper: allow_bool(u, p, s). */
    int64_t u = wirelog_easy_intern(s, "u");
    int64_t p = wirelog_easy_intern(s, "p");
    int64_t scope = wirelog_easy_intern(s, "s");
    if (u < 0 || p < 0 || scope < 0)
        return false;
    bool matched = false;
    for (int i = after_active; i < deltas.count; i++) {
        if (strcmp(deltas.relations[i], "allow_bool") != 0
            || deltas.diffs[i] != 1)
            continue;
        if (deltas.ncols[i] == 3 && deltas.rows[i][0] == u
            && deltas.rows[i][1] == p && deltas.rows[i][2] == scope) {
            matched = true;
            break;
        }
    }
    return matched;
}

/* PARITY: paired in test_wirelog_advanced.c by the same test name (#825). */
static void
test_issue_665_partial_conjunction_default_workers(void)
{
    TEST("issue 665: partial conjunctive EDB updates step OK across epochs");

    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(ISSUE_665_PROGRAM_SRC, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }
    bool ok = drive_issue_665_partial_conjunction(s);
    wirelog_easy_close(s);
    if (!ok) {
        FAIL("partial-prereq step regressed");
        return;
    }
    PASS();
}

/* PARITY: paired in test_wirelog_advanced.c by the same test name (#825). */
static void
test_issue_665_partial_conjunction_multi_worker(void)
{
    /* Singleton EDBs sit below the parallel keyed-join activation
     * threshold (col_join_should_parallelize_rows requires nrows >=
     * num_workers * WIRELOG_JOIN_PAR_MIN_LEFT_ROWS), so the joins still
     * run on the sequential path.  This variant locks the multi-worker
     * session plumbing — worker pool creation under an installed delta
     * callback, dispatch handoff, teardown — against the same per-epoch
     * delta contract that the default-workers test pins. */
    TEST("issue 665: partial conjunctive shape stable on num_workers=4");

    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    opts.num_workers = 4;
    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open_opts(ISSUE_665_PROGRAM_SRC, &opts, &s) != WIRELOG_OK
        || !s) {
        FAIL("open_opts failed");
        return;
    }
    bool ok = drive_issue_665_partial_conjunction(s);
    wirelog_easy_close(s);
    if (!ok) {
        FAIL("partial-prereq step regressed under multi-worker");
        return;
    }
    PASS();
}

/* PARITY: facade-only -- this regression targets the easy query-mode API
 * contract; the advanced API has no snapshot-by-relation facade. */
static void
test_snapshot_rebuilds_idb_after_query_mode_input_changes(void)
{
    TEST("query snapshots rebuild IDB rows after input changes");

    const char *src
        = ".decl A(x: int32)\n"
        ".decl B(x: int32)\n"
        ".decl P(x: int32)\n"
        ".decl Q(x: int32)\n"
        ".decl Alarm(x: int32)\n"
        "Q(x) :- A(x).\n"
        "Q(x) :- B(x).\n"
        "Alarm(x) :- P(x), !Q(x).\n";
    int64_t row[] = { 7 };
    wirelog_easy_session_t *s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s) {
        FAIL("open failed");
        return;
    }
    if (wirelog_easy_insert(s, "A", row, 1) != WIRELOG_OK
        || wirelog_easy_insert(s, "B", row, 1) != WIRELOG_OK
        || wirelog_easy_insert(s, "P", row, 1) != WIRELOG_OK) {
        FAIL("insert failed");
        wirelog_easy_close(s);
        return;
    }

    tuple_collector_t q;
    memset(&q, 0, sizeof(q));
    if (wirelog_easy_snapshot(s, "Q", collect_tuple, &q) != WIRELOG_OK
        || q.count != 1) {
        FAIL("initial snapshot should contain one Q row");
        wirelog_easy_close(s);
        return;
    }
    memset(&q, 0, sizeof(q));
    if (wirelog_easy_remove(s, "A", row, 1) != WIRELOG_OK
        || wirelog_easy_snapshot(s, "Q", collect_tuple, &q) != WIRELOG_OK
        || q.count != 1) {
        FAIL("retraction snapshot failed");
        wirelog_easy_close(s);
        return;
    }

    memset(&q, 0, sizeof(q));
    if (wirelog_easy_remove(s, "B", row, 1) != WIRELOG_OK
        || wirelog_easy_snapshot(s, "Q", collect_tuple, &q) != WIRELOG_OK
        || q.count != 0) {
        FAIL("fully retracted Q row must not remain materialized");
        wirelog_easy_close(s);
        return;
    }
    memset(&q, 0, sizeof(q));
    if (wirelog_easy_snapshot(s, "Alarm", collect_tuple, &q) != WIRELOG_OK
        || q.count != 1) {
        FAIL("retraction must expose the negation-derived alarm");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);

    s = NULL;
    if (wirelog_easy_open(src, &s) != WIRELOG_OK || !s
        || wirelog_easy_insert(s, "B", row, 1) != WIRELOG_OK) {
        FAIL("incremental-insert setup failed");
        if (s)
            wirelog_easy_close(s);
        return;
    }
    memset(&q, 0, sizeof(q));
    if (wirelog_easy_snapshot(s, "Q", collect_tuple, &q) != WIRELOG_OK
        || q.count != 1
        || wirelog_easy_insert(s, "A", row, 1) != WIRELOG_OK) {
        FAIL("incremental-insert setup snapshot failed");
        wirelog_easy_close(s);
        return;
    }
    memset(&q, 0, sizeof(q));
    if (wirelog_easy_snapshot(s, "Q", collect_tuple, &q) != WIRELOG_OK
        || q.count != 1) {
        FAIL("input change must not duplicate Q rows");
        wirelog_easy_close(s);
        return;
    }
    wirelog_easy_close(s);
    PASS();
}

/* ======================================================================== */
/* Issue #1473: create-time governor denial maps to WIRELOG_ERR_MEMORY_BUDGET */
/* ======================================================================== */

/* The columnar session reserves its initial sixteen relation pointers. */
#define SESSION_REGISTRY_BYTES (16u * sizeof(void *))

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

/* The create-time floor of a fact-free program: the bytes its intern table
 * admits when a session attaches it (#1431), planned EDB descriptors, and
 * the session's fixed
 * compound arena (probed with the library-default epoch count, so like the
 * budget tests this assumes WIRELOG_COMPOUND_MAX_EPOCHS is unset).  The
 * delta pool and eval arena degrade to malloc when denied. Callers add the
 * initial relation registry to the measured owners. */
static int
measure_create_floor(wirelog_program_t *prog, uint64_t *intern_bytes,
    uint64_t *compound_bytes, uint64_t *descriptor_bytes)
{
    wl_columnar_memory_governor_ref_t *probe
        = enforcing_governor(UINT64_MAX / 4u);
    wl_compound_arena_t *arena = NULL;
    wl_plan_t *plan = NULL;
    /* The public accessor is read-only; the probe attaches and detaches
     * the program-owned table exactly as session creation does. */
    wl_intern_t *intern = (wl_intern_t *)wirelog_program_get_intern(prog);
    int ok = 0;

    if (!probe || !intern)
        goto out;
    if (wl_plan_from_program(prog, &plan) != 0 || !plan)
        goto out;
    *descriptor_bytes = 0;
    for (uint32_t i = 0; i < plan->edb_count; i++) {
        size_t name_len = strlen(plan->edb_relations[i]);
        uint64_t name_bytes, relation_bytes;
        if (name_len == SIZE_MAX
            || !wl_columnar_memory_size_add((uint64_t)name_len, 1u,
            &name_bytes)
            || !wl_columnar_memory_size_add(sizeof(col_rel_t), name_bytes,
            &relation_bytes)
            || !wl_columnar_memory_size_add(*descriptor_bytes,
            relation_bytes, descriptor_bytes))
            goto out;
    }
    wl_plan_free(plan);
    plan = NULL;
    if (wl_intern_attach_memory_governor(intern, probe) != 0)
        goto out;
    *intern_bytes = reserved_on(probe);
    if (wl_intern_detach_memory_governor(intern, probe) != 0
        || reserved_on(probe) != 0)
        goto out;
    /* Match session creation, including the ref-owned admission context. */
    arena = wl_arena_compound_arena_create_managed_ref(0x53455353u,
            4096u, 0u, probe);
    if (!arena)
        goto out;
    *compound_bytes = reserved_on(probe);
    wl_compound_arena_free(arena);
    ok = reserved_on(probe) == 0 && *intern_bytes > 0
        && *compound_bytes > 0;
out:
    if (plan)
        wl_plan_free(plan);
    if (probe)
        wl_columnar_memory_governor_ref_release(probe);
    return ok ? 0 : -1;
}

/* Parse and plan the source the way the easy facade does, so the intern
 * table measured here matches the one the facade's session will attach. */
static int
measure_easy_floor(const char *src, uint64_t *intern_bytes,
    uint64_t *compound_bytes, uint64_t *descriptor_bytes)
{
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    int rc = -1;
    if (!prog)
        return -1;
    if (wirelog_optimize(prog, &err))
        rc = measure_create_floor(prog, intern_bytes, compound_bytes,
                descriptor_bytes);
    wirelog_program_free(prog);
    return rc;
}

/* PARITY: facade-only -- exercises lazy retry after inline fact admission. */
static void
test_inline_fact_budget_denial_maps_and_retries(void)
{
    const char *src = ".decl src(x: int64)\nsrc(17).\n";
    wirelog_easy_session_t *session = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    uint64_t intern_bytes = 0;
    uint64_t compound_bytes = 0;
    uint64_t descriptor_bytes = 0;
    uint64_t floor;

    TEST("#1936 easy inline fact denial reports budget and retries");
    if (measure_easy_floor(src, &intern_bytes, &compound_bytes,
        &descriptor_bytes) != 0
        || !wl_columnar_memory_size_add(intern_bytes, compound_bytes,
        &floor)
        || !wl_columnar_memory_size_add(floor, SESSION_REGISTRY_BYTES,
        &floor)
        || !wl_columnar_memory_size_add(floor, descriptor_bytes, &floor)) {
        FAIL("could not measure inline fact session floor");
        return;
    }
    ref = enforcing_governor(floor);
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    wirelog_error_t rc = wirelog_easy_open(src, &session);
    if (rc != WIRELOG_OK || !session) {
        FAIL("lazy open failed");
        goto done;
    }
    wl_session_testhook_set_default_options(&options);
    rc = wirelog_easy_step(session);
    wl_session_testhook_set_default_options(NULL);
    if (rc != WIRELOG_ERR_MEMORY_BUDGET
        || reserved_on(ref) != intern_bytes) {
        fprintf(stderr, "inline fact budget: rc=%d reserved=%llu intern=%llu\n",
            rc, (unsigned long long)reserved_on(ref),
            (unsigned long long)intern_bytes);
        FAIL("inline fact admission denial was not preserved");
        goto done;
    }
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(ref)
        ->usable_bytes, UINT64_MAX / 4u, memory_order_release);
    wl_session_testhook_set_default_options(&options);
    rc = wirelog_easy_step(session);
    wl_session_testhook_set_default_options(NULL);
    if (rc != WIRELOG_OK) {
        FAIL("inline fact lazy build did not retry after budget restoration");
        goto done;
    }
    wirelog_easy_close(session);
    session = NULL;
    if (reserved_on(ref) != 0) {
        FAIL("closing the retried lazy session leaked its reservation");
        goto done;
    }
    PASS();
done:
    wl_session_testhook_set_default_options(NULL);
    wirelog_easy_close(session);
    wl_columnar_memory_governor_ref_release(ref);
}

/* PARITY: the advanced facade has no eager/lazy split; both easy paths and
 * the executor pair with test_injected_governor_denial_maps_to_memory. */
static void
test_injected_governor_easy_eager(void)
{
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    wirelog_error_t error;
    uint64_t intern_bytes = 0;
    uint64_t compound_bytes = 0;
    uint64_t descriptor_bytes = 0;

    TEST("#1473 easy eager: governor denial maps to WIRELOG_ERR_MEMORY_BUDGET");
    if (measure_easy_floor(RELATION_NAME_LIFETIME_SRC, &intern_bytes,
        &compound_bytes, &descriptor_bytes) != 0) {
        FAIL("could not measure the create-time floor");
        return;
    }
    opts.eager_build = true;
    wl_session_options_init(&options);

    ref = enforcing_governor(intern_bytes - 1u);
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    error = wirelog_easy_open_opts(RELATION_NAME_LIFETIME_SRC, &opts,
            &session);
    wl_session_testhook_set_default_options(NULL);
    if (error != WIRELOG_ERR_MEMORY_BUDGET || session != NULL
        || reserved_on(ref) != 0) {
        wirelog_easy_close(session);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("eager denial did not map to WIRELOG_ERR_MEMORY_BUDGET");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    TEST("#1473 easy eager: exact floor budget opens and is released");
    ref = enforcing_governor(intern_bytes + compound_bytes
            + SESSION_REGISTRY_BYTES + descriptor_bytes);
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    error = wirelog_easy_open_opts(RELATION_NAME_LIFETIME_SRC, &opts,
            &session);
    wl_session_testhook_set_default_options(NULL);
    if (error != WIRELOG_OK || !session
        || reserved_on(ref) != intern_bytes + compound_bytes
        + SESSION_REGISTRY_BYTES + descriptor_bytes) {
        wirelog_easy_close(session);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("exact-fit eager open did not admit the floor");
        return;
    }
    /* Close frees the session and the program, so the intern reservation
     * goes with it. */
    wirelog_easy_close(session);
    if (reserved_on(ref) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("close did not release the create-time floor");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();
}

/* PARITY: lazy build is an easy-facade-only surface; see the eager test. */
static void
test_injected_governor_easy_lazy(void)
{
    wirelog_easy_session_t *session = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    wirelog_error_t error;
    uint64_t intern_bytes = 0;
    uint64_t compound_bytes = 0;
    uint64_t descriptor_bytes = 0;

    TEST("#1473 easy lazy: governor denial maps to WIRELOG_ERR_MEMORY_BUDGET");
    if (measure_easy_floor(RELATION_NAME_LIFETIME_SRC, &intern_bytes,
        &compound_bytes, &descriptor_bytes) != 0) {
        FAIL("could not measure the create-time floor");
        return;
    }
    if (wirelog_easy_open(RELATION_NAME_LIFETIME_SRC, &session)
        != WIRELOG_OK || !session) {
        FAIL("lazy open failed");
        return;
    }
    wl_session_options_init(&options);
    ref = enforcing_governor(intern_bytes - 1u);
    if (!ref) {
        wirelog_easy_close(session);
        FAIL("governor allocation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    error = wirelog_easy_step(session);
    wl_session_testhook_set_default_options(NULL);
    if (error != WIRELOG_ERR_MEMORY_BUDGET || reserved_on(ref) != 0) {
        wirelog_easy_close(session);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("lazy denial did not map to WIRELOG_ERR_MEMORY_BUDGET");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    /* The same handle retries its build; the exact floor admits it.  The
     * delta-callback registration builds the session without stepping, so
     * only creation is measured. */
    TEST("#1473 easy lazy: exact floor budget builds on retry");
    ref = enforcing_governor(intern_bytes + compound_bytes
            + SESSION_REGISTRY_BYTES + descriptor_bytes);
    if (!ref) {
        wirelog_easy_close(session);
        FAIL("governor allocation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    error = wirelog_easy_set_delta_cb(session, NULL, NULL);
    wl_session_testhook_set_default_options(NULL);
    if (error != WIRELOG_OK
        || reserved_on(ref) != intern_bytes + compound_bytes
        + SESSION_REGISTRY_BYTES + descriptor_bytes) {
        wirelog_easy_close(session);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("exact-fit lazy build did not admit the floor");
        return;
    }
    wirelog_easy_close(session);
    if (reserved_on(ref) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("close did not release the create-time floor");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();
}

/* The batch executor builds its session from the caller's program, so the
 * floor is measured on that very intern table. */
/* PARITY: the batch executor (api_facade.c) has no advanced-facade
 * counterpart; the advanced session API exposes no executor. */
static void
test_injected_governor_executor(void)
{
    wirelog_error_t err;
    wirelog_program_t *prog;
    wirelog_executor_t *executor = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    wl_plan_t *warm = NULL;
    uint64_t intern_bytes = 0;
    uint64_t compound_bytes = 0;
    uint64_t descriptor_bytes = 0;

    TEST("#1473 executor: governor denial maps to WIRELOG_ERR_MEMORY_BUDGET");
    prog = wirelog_parse_string(RELATION_NAME_LIFETIME_SRC, &err);
    /* Plan generation may intern; run it once so the measurement sees the
     * table the executor's own plan generation will attach. */
    if (!prog || wl_plan_from_program(prog, &warm) != 0 || !warm) {
        if (prog)
            wirelog_program_free(prog);
        FAIL("could not parse the fixture");
        return;
    }
    wl_plan_free(warm);
    if (measure_create_floor(prog, &intern_bytes, &compound_bytes,
        &descriptor_bytes) != 0) {
        wirelog_program_free(prog);
        FAIL("could not measure the create-time floor");
        return;
    }
    wl_session_options_init(&options);
    ref = enforcing_governor(intern_bytes - 1u);
    if (!ref) {
        wirelog_program_free(prog);
        FAIL("governor allocation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    err = WIRELOG_OK;
    executor = wirelog_executor_create(prog, &err);
    wl_session_testhook_set_default_options(NULL);
    if (executor || err != WIRELOG_ERR_MEMORY_BUDGET || reserved_on(ref) != 0) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(prog);
        FAIL("executor denial did not map to WIRELOG_ERR_MEMORY_BUDGET");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();

    TEST("#1473 executor: exact floor budget creates and is released");
    ref = enforcing_governor(intern_bytes + compound_bytes
            + SESSION_REGISTRY_BYTES + descriptor_bytes);
    if (!ref) {
        wirelog_program_free(prog);
        FAIL("governor allocation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    err = WIRELOG_OK;
    executor = wirelog_executor_create(prog, &err);
    wl_session_testhook_set_default_options(NULL);
    if (!executor || err != WIRELOG_OK
        || reserved_on(ref) != intern_bytes + compound_bytes
        + SESSION_REGISTRY_BYTES + descriptor_bytes) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(prog);
        FAIL("exact-fit executor create did not admit the floor");
        return;
    }
    wirelog_executor_free(executor);
    if (reserved_on(ref) != intern_bytes) {
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(prog);
        FAIL("executor free did not leave exactly the intern reservation");
        return;
    }
    wirelog_program_free(prog);
    if (reserved_on(ref) != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("program free did not release the intern reservation");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    PASS();
}

static wirelog_program_t *
program_with_csv_input(const char *path, wirelog_error_t *error)
{
    char source[1024];
    char portable_path[512];
    snprintf(portable_path, sizeof(portable_path), "%s", path);
    for (char *p = portable_path; *p; p++) {
        if (*p == '\\')
            *p = '/';
    }
    snprintf(source, sizeof(source),
        ".decl src(x: int64, y: int64)\n"
        ".input src(io=\"csv\", filename=\"%s\", delimiter=\",\")\n",
        portable_path);
    return wirelog_parse_string(source, error);
}

static int
write_csv_fixture(char *path, size_t path_size, const char *name,
    const char *contents)
{
    test_tmppath(path, path_size, name);
    FILE *file = fopen(path, "w");
    if (!file)
        return -1;
    int write_ok = fputs(contents, file) >= 0;
    int close_ok = fclose(file) == 0;
    return write_ok && close_ok ? 0 : -1;
}

/* PARITY: facade-only -- exercises CSV error mapping through wirelog_easy. */
static void
test_executor_csv_budget_and_retry(void)
{
    const char *filename = "wirelog_csv_budget_executor.csv";
    char path[512];
    wirelog_error_t error = WIRELOG_ERR_EXEC;
    wirelog_program_t *program = NULL;
    wirelog_executor_t *executor = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = NULL;
    uint64_t intern_bytes = 0;
    uint64_t compound_bytes = 0;
    uint64_t descriptor_bytes = 0;
    wl_plan_t *warm = NULL;

    TEST("#1908 CSV budget denial stays distinct, releases and retries");
    if (write_csv_fixture(path, sizeof(path), filename, "1,2\n") != 0) {
        FAIL("CSV budget fixture creation failed");
        return;
    }
    program = program_with_csv_input(path, &error);
    if (!program || wl_plan_from_program(program, &warm) != 0 || !warm) {
        if (warm)
            wl_plan_free(warm);
        if (program)
            wirelog_program_free(program);
        remove(path);
        FAIL("CSV budget fixture parse failed");
        return;
    }
    wl_plan_free(warm);
    if (measure_create_floor(program, &intern_bytes, &compound_bytes,
        &descriptor_bytes) != 0) {
        wirelog_program_free(program);
        remove(path);
        FAIL("CSV budget session floor could not be measured");
        return;
    }
    wl_session_options_init(&options);
    ref = enforcing_governor(intern_bytes + compound_bytes
            + SESSION_REGISTRY_BYTES + descriptor_bytes);
    if (!ref) {
        wirelog_program_free(program);
        remove(path);
        FAIL("CSV budget governor creation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    executor = wirelog_executor_create(program, &error);
    wl_session_testhook_set_default_options(NULL);
    if (executor || error != WIRELOG_ERR_MEMORY_BUDGET
        || reserved_on(ref) != intern_bytes) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        remove(path);
        FAIL("pre-callback CSV budget denial was misclassified or leaked");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);

    /* Reader admission succeeds exactly at its conservative peak, but the
     * whole-file staging reservation is denied before relation insertion. */
    uint64_t schema_bytes = 2u * sizeof(wirelog_column_type_t);
    uint64_t reader_bytes
        = 1024u * 2u * sizeof(int64_t) + 2u * sizeof(int64_t)
        + WL_CSV_READ_CHUNK + 2u * (WL_CSV_MAX_LINE + 1u);
    ref = enforcing_governor(intern_bytes + compound_bytes
            + SESSION_REGISTRY_BYTES + descriptor_bytes
            + schema_bytes + reader_bytes);
    if (!ref) {
        wirelog_program_free(program);
        remove(path);
        FAIL("callback budget governor creation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    executor = wirelog_executor_create(program, &error);
    wl_session_testhook_set_default_options(NULL);
    if (executor || error != WIRELOG_ERR_MEMORY_BUDGET
        || reserved_on(ref) != intern_bytes) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        remove(path);
        FAIL("callback insert budget denial was misclassified or leaked");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);

    ref = enforcing_governor(UINT64_C(64) * 1024u * 1024u);
    if (!ref) {
        wirelog_program_free(program);
        remove(path);
        FAIL("CSV retry governor creation failed");
        return;
    }
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    executor = wirelog_executor_create(program, &error);
    wl_session_testhook_set_default_options(NULL);
    if (!executor || error != WIRELOG_OK) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        remove(path);
        FAIL("CSV input did not succeed in a fresh admitted session");
        return;
    }
    wirelog_executor_free(executor);
    executor = NULL;
    if (reserved_on(ref) != intern_bytes) {
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        remove(path);
        FAIL("successful CSV load left session reservations behind");
        return;
    }

    remove(path);
    executor = wirelog_executor_create(program, &error);
    if (executor || error != WIRELOG_ERR_IO
        || reserved_on(ref) != intern_bytes) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        FAIL("missing CSV input did not remain an I/O error");
        return;
    }
    if (write_csv_fixture(path, sizeof(path), filename,
        "not-an-int,2\n") != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        FAIL("malformed CSV fixture creation failed");
        return;
    }
    executor = wirelog_executor_create(program, &error);
    if (executor || error != WIRELOG_ERR_IO
        || reserved_on(ref) != intern_bytes) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        remove(path);
        FAIL("malformed CSV input did not remain an I/O error");
        return;
    }
    if (write_csv_fixture(path, sizeof(path), filename, "1\n") != 0) {
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        FAIL("arity-invalid CSV fixture creation failed");
        return;
    }
    executor = wirelog_executor_create(program, &error);
    if (executor || error != WIRELOG_ERR_IO
        || reserved_on(ref) != intern_bytes) {
        wirelog_executor_free(executor);
        wl_columnar_memory_governor_ref_release(ref);
        wirelog_program_free(program);
        remove(path);
        FAIL("arity-invalid CSV input did not remain an I/O error");
        return;
    }
    wl_columnar_memory_governor_ref_release(ref);
    wirelog_program_free(program);
    PASS();
}

/* Governor arithmetic overflow is EOVERFLOW at the session layer; every
 * facade preserves it as an execution error distinct from budget denial. */
static void
test_injected_governor_overflow_maps_to_memory(void)
{
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    wirelog_executor_t *executor = NULL;
    wirelog_program_t *prog = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref;
    wl_columnar_memory_reservation_t token;
    wirelog_error_t err;

    TEST(
        "#1473 easy/executor: governor overflow remains WIRELOG_ERR_EXEC");
    /* Leave 16 bytes of headroom: the fixture's intern table holds more,
     * so attaching it overflows the governor total instead of being
     * denied within the budget. */
    wl_columnar_memory_reservation_init(&token);
    ref = enforcing_governor(UINT64_MAX);
    if (!ref || wl_columnar_memory_reserve_checked(
            wl_columnar_memory_governor_ref_get(ref), UINT64_MAX - 16u,
            &token) != WL_COLUMNAR_MEMORY_ADMISSION_OK) {
        if (ref)
            wl_columnar_memory_governor_ref_release(ref);
        FAIL("overflow fixture setup failed");
        return;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    opts.eager_build = true;
    wl_session_testhook_set_default_options(&options);
    err = wirelog_easy_open_opts(RELATION_NAME_LIFETIME_SRC, &opts,
            &session);
    wl_session_testhook_set_default_options(NULL);
    if (err != WIRELOG_ERR_EXEC || session != NULL
        || reserved_on(ref) != UINT64_MAX - 16u) {
        wirelog_easy_close(session);
        (void)wl_columnar_memory_release(&token);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("easy eager overflow did not remain WIRELOG_ERR_EXEC");
        return;
    }
    prog = wirelog_parse_string(RELATION_NAME_LIFETIME_SRC, &err);
    if (!prog) {
        (void)wl_columnar_memory_release(&token);
        wl_columnar_memory_governor_ref_release(ref);
        FAIL("could not parse the fixture");
        return;
    }
    wl_session_testhook_set_default_options(&options);
    err = WIRELOG_OK;
    executor = wirelog_executor_create(prog, &err);
    wl_session_testhook_set_default_options(NULL);
    wirelog_executor_free(executor);
    wirelog_program_free(prog);
    (void)wl_columnar_memory_release(&token);
    wl_columnar_memory_governor_ref_release(ref);
    if (executor || err != WIRELOG_ERR_EXEC)
        FAIL("executor overflow did not remain WIRELOG_ERR_EXEC");
    else
        PASS();
}

/* ======================================================================== */
/* Main                                                                     */
/* ======================================================================== */

static void
test_invalid_memory_budget(void)
{
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    wirelog_error_t error;

    opts.eager_build = true;
    setenv("WIRELOG_MEMORY_BUDGET", "0", 1);
    error = wirelog_easy_open_opts(RELATION_NAME_LIFETIME_SRC, &opts,
            &session);
    unsetenv("WIRELOG_MEMORY_BUDGET");
    if (error != WIRELOG_ERR_EXEC || session != NULL)
        FAIL("invalid memory budget must fail eager easy-session creation");
    else
        PASS();

    session = NULL;
    setenv("WIRELOG_MEMORY_BUDGET", "0", 1);
    error = wirelog_easy_open(RELATION_NAME_LIFETIME_SRC, &session);
    if (error != WIRELOG_OK || !session
        || wirelog_easy_step(session) != WIRELOG_ERR_EXEC)
        FAIL("invalid memory budget must fail lazy easy-session build");
    else
        PASS();
    unsetenv("WIRELOG_MEMORY_BUDGET");
    wirelog_easy_close(session);
}

/* Create an executor (@easy false) or an eager easy session for @source under
 * every @step-th budget from zero, until one is large enough.  Each refused
 * creation must report a budget denial. */
static bool
creation_refusals_are_budget_denials(const char *source, bool easy,
    uint64_t step)
{
    uint32_t denials = 0;
    for (uint64_t usable = 1; usable < UINT64_C(4) << 20; usable += step) {
        wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
        wirelog_program_t *program = NULL;
        wirelog_executor_t *executor = NULL;
        wirelog_easy_session_t *session = NULL;
        wl_session_options_t options;
        wl_columnar_memory_governor_ref_t *ref = enforcing_governor(usable);
        if (!ref)
            return false;
        wl_session_options_init(&options);
        options.memory_governor = ref;
        if (easy) {
            wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
            opts.eager_build = true;
            wl_session_testhook_set_default_options(&options);
            error = wirelog_easy_open_opts(source, &opts, &session);
        } else {
            program = wirelog_parse_string(source, &error);
            wl_session_testhook_set_default_options(&options);
            executor = program ? wirelog_executor_create(program, &error)
                               : NULL;
        }
        wl_session_testhook_set_default_options(NULL);
        bool created = easy ? session != NULL : executor != NULL;
        wirelog_easy_close(session);
        wirelog_executor_free(executor);
        wirelog_program_free(program);
        wl_columnar_memory_governor_ref_release(ref);
        if (created)
            return error == WIRELOG_OK && denials > 0;
        if (error != WIRELOG_ERR_MEMORY_BUDGET) {
            fprintf(stderr, "%s creation with %llu bytes: error=%d\n",
                easy ? "easy" : "executor", (unsigned long long)usable,
                (int)error);
            return false;
        }
        denials++;
    }
    return false;
}

/* PARITY: paired -- test_refused_creation_is_budget_error (#2525). */
static void
test_refused_creation_is_budget_error(void)
{
    static const char source[] =
        ".decl n(x: int64, y: float)\nn(1, 2.5).\n"
        ".decl p(x: int64, y: float)\np(X, Y) :- n(X, Y).\n";
    TEST("#2525 a refused session creation is a budget error");
    /* The compound arena is the widest step, about 230 KB. */
    if (!creation_refusals_are_budget_denials(source, false, 4001u)
        || !creation_refusals_are_budget_denials(source, true, 4001u)) {
        FAIL("a refused creation was misreported");
        return;
    }
    PASS();
}

/* An insert into a rule head first creates a session-private copy of the
 * relation.  A budget that refuses any part of it is a budget denial. */
static bool
head_insert_refusals_are_budget_denials(void)
{
    static const char source[] =
        ".decl i(x: int64, y: int64)\n.decl d(x: int64, y: int64)\n"
        "d(X, Y) :- i(X, Y).\n";
    const int64_t row[2] = { 1, 2 };
    wl_columnar_memory_governor_ref_t *ref
        = enforcing_governor(UINT64_MAX / 4u);
    wl_session_options_t options;
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    uint32_t denials = 0;
    bool ok = false;

    if (!ref)
        return false;
    wl_session_options_init(&options);
    options.memory_governor = ref;
    opts.eager_build = true;
    wl_session_testhook_set_default_options(&options);
    wirelog_error_t error = wirelog_easy_open_opts(source, &opts, &session);
    wl_session_testhook_set_default_options(NULL);
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    const uint64_t base = reserved_on(ref);
    for (uint64_t slack = 0; session && slack < 65536u; slack += 7u) {
        atomic_store_explicit(&governor->usable_bytes, base + slack,
            memory_order_release);
        error = wirelog_easy_insert(session, "d", row, 2);
        if (error == WIRELOG_OK) {
            ok = denials > 0;
            break;
        }
        if (error != WIRELOG_ERR_MEMORY_BUDGET) {
            fprintf(stderr, "insert with %llu bytes: error=%d\n",
                (unsigned long long)slack, (int)error);
            break;
        }
        denials++;
    }
    wirelog_easy_close(session);
    wl_columnar_memory_governor_ref_release(ref);
    return ok;
}

/* PARITY: facade-only -- the columnar insert path is shared; the easy facade
 * is the shortest way in (#2525). */
static void
test_refused_head_facts_are_budget_errors(void)
{
    /* Inline facts for a rule head go through the same insert at creation. */
    static const char source[] =
        ".decl i(x: int64, y: int64)\ni(1, 2).\n"
        ".decl d(x: int64, y: int64)\nd(3, 4).\nd(X, Y) :- i(X, Y).\n";
    TEST("#2525 a refused fact for a rule head is a budget error");
    if (!head_insert_refusals_are_budget_denials()
        || !creation_refusals_are_budget_denials(source, false, 499u)
        || !creation_refusals_are_budget_denials(source, true, 499u)) {
        FAIL("a refused rule-head fact was misreported");
        return;
    }
    PASS();
}

/* One relation with a row and several without, so result admission covers
* the result object, table growth, names, rows and type arrays (#2514). */
static const char evaluate_budget_src[] =
    ".decl n(x: int64, y: float)\nn(1, 2.5).\n"
    ".decl p(x: int64, y: float)\np(X, Y) :- n(X, Y).\n"
    "e0(X, Y) :- n(X, Y), X > 5.\ne1(X, Y) :- n(X, Y), X > 5.\n"
    "e2(X, Y) :- n(X, Y), X > 5.\ne3(X, Y) :- n(X, Y), X > 5.\n"
    "e4(X, Y) :- n(X, Y), X > 5.\ne5(X, Y) :- n(X, Y), X > 5.\n"
    "e6(X, Y) :- n(X, Y), X > 5.\ne7(X, Y) :- n(X, Y), X > 5.\n"
    "e8(X, Y) :- n(X, Y), X > 5.\n";

/* PARITY: facade-only -- wirelog_evaluate() result admission (#2525). */
static void
test_evaluate_result_budget_denial(void)
{
    const uint64_t roomy = UINT64_MAX / 4u;
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = NULL;
    wirelog_executor_t *executor = NULL;
    wirelog_result_t *result = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = enforcing_governor(roomy);
    wl_columnar_memory_governor_t *governor = NULL;
    uint32_t denials = 0;
    char path[512];

    TEST("#2525 wirelog_evaluate reports a refused result as a budget error");
    program = wirelog_parse_string(evaluate_budget_src, &error);
    if (!ref || !program) {
        FAIL("fixture setup failed");
        goto done;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    executor = wirelog_executor_create(program, &error);
    wl_session_testhook_set_default_options(NULL);
    if (!executor || error != WIRELOG_OK) {
        FAIL("executor creation failed");
        goto done;
    }
    /* The first evaluation also reserves for evaluating; later ones reserve
     * only for their result. */
    result = wirelog_evaluate(executor, &error);
    if (!result || error != WIRELOG_OK) {
        FAIL("warm evaluation failed");
        goto done;
    }
    wirelog_result_free(result);
    result = NULL;

    governor = wl_columnar_memory_governor_ref_get(ref);
    const uint64_t base = reserved_on(ref);
    /* Every budget between none and enough for the result refuses one of
     * its admissions: each must report a budget denial and give back what
     * it took.  Names take a few bytes, so step by one. */
    for (uint64_t slack = 0;; slack++) {
        if (slack > 65536u) {
            FAIL("no budget below 64 KiB admitted the result");
            goto done;
        }
        atomic_store_explicit(&governor->usable_bytes, base + slack,
            memory_order_release);
        error = WIRELOG_ERR_UNKNOWN;
        result = wirelog_evaluate(executor, &error);
        if (result)
            break;
        denials++;
        if (error != WIRELOG_ERR_MEMORY_BUDGET || reserved_on(ref) != base) {
            fprintf(stderr, "slack %llu: error=%d reserved=%llu base=%llu\n",
                (unsigned long long)slack, (int)error,
                (unsigned long long)reserved_on(ref),
                (unsigned long long)base);
            FAIL("refused result was misreported or leaked");
            goto done;
        }
    }
    if (error != WIRELOG_OK || denials == 0
        || wirelog_result_relation_cardinality(result, "p") != 1) {
        FAIL("the first admitted result is incomplete");
        goto done;
    }
    /* Only a relation the result holds writes a file. */
    if (write_csv_fixture(path, sizeof(path), "wirelog_eval_budget.csv", "")
        != 0 || !wirelog_result_write_csv(result, "e8", path, &error)) {
        remove(path);
        FAIL("the first admitted result lacks an empty relation");
        goto done;
    }
    remove(path);
    PASS();
done:
    wirelog_result_free(result);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    if (ref)
        wl_columnar_memory_governor_ref_release(ref);
}

/* Load @path into @relation with no budget left, expect a budget denial that
 * reserves nothing, then load it again with room. */
static bool
load_denied_then_retried(wirelog_executor_t *executor,
    wl_columnar_memory_governor_ref_t *ref, const char *relation,
    const char *path)
{
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    const uint64_t base = reserved_on(ref);
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    atomic_store_explicit(&governor->usable_bytes, base, memory_order_release);
    bool loaded = wirelog_load_facts_from_csv(executor, relation, path, &error);
    uint64_t after = reserved_on(ref);
    atomic_store_explicit(&governor->usable_bytes, UINT64_MAX / 4u,
        memory_order_release);
    if (loaded || error != WIRELOG_ERR_MEMORY_BUDGET || after != base) {
        fprintf(stderr, "%s: loaded=%d error=%d reserved=%llu base=%llu\n",
            relation, loaded, (int)error, (unsigned long long)after,
            (unsigned long long)base);
        return false;
    }
    error = WIRELOG_ERR_UNKNOWN;
    return wirelog_load_facts_from_csv(executor, relation, path, &error)
           && error == WIRELOG_OK;
}

/* PARITY: facade-only -- wirelog_load_facts_from_csv() admission (#2525). */
static void
test_load_csv_budget_denial(void)
{
    /* q interns a new symbol, which the reader admits; i has none, so its
     * rows are refused by the session.  d heads a rule, so the session first
     * refuses the private copy it keeps of such a relation. */
    static const char source[] =
        ".decl q(s: symbol, y: int64)\n.decl i(x: int64, y: int64)\n"
        ".decl d(x: int64, y: int64)\nd(X, Y) :- q(_, X), i(X, Y).\n"
        "rq(S, Y) :- q(S, Y).\nri(X, Y) :- i(X, Y).\n";
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = NULL;
    wirelog_executor_t *executor = NULL;
    wirelog_result_t *result = NULL;
    wl_session_options_t options;
    wl_columnar_memory_governor_ref_t *ref = enforcing_governor(
        UINT64_MAX / 4u);
    char symbols[512];
    char ints[512];
    bool files = false;

    TEST("#2525 wirelog_load_facts_from_csv reports a budget denial");
    program = wirelog_parse_string(source, &error);
    files = write_csv_fixture(symbols, sizeof(symbols),
            "wirelog_load_budget_s.csv", "new-symbol,1\n") == 0
        && write_csv_fixture(ints, sizeof(ints), "wirelog_load_budget_i.csv",
            "1,2\n3,4\n") == 0;
    if (!ref || !program || !files) {
        FAIL("fixture setup failed");
        goto done;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    wl_session_testhook_set_default_options(&options);
    executor = wirelog_executor_create(program, &error);
    wl_session_testhook_set_default_options(NULL);
    if (!executor) {
        FAIL("executor creation failed");
        goto done;
    }
    if (!load_denied_then_retried(executor, ref, "q", symbols)
        || !load_denied_then_retried(executor, ref, "i", ints)
        || !load_denied_then_retried(executor, ref, "d", ints)) {
        FAIL("a refused load was misreported or could not be retried");
        goto done;
    }
    result = wirelog_evaluate(executor, &error);
    if (!result || wirelog_result_relation_cardinality(result, "rq") != 1
        || wirelog_result_relation_cardinality(result, "ri") != 2) {
        FAIL("the retried loads are incomplete");
        goto done;
    }
    PASS();
done:
    if (files) {
        remove(symbols);
        remove(ints);
    }
    wirelog_result_free(result);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    if (ref)
        wl_columnar_memory_governor_ref_release(ref);
}

static void
ignore_delta(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *user_data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (void)diff;
    (void)user_data;
}

/* PARITY: paired -- test_refused_remove_is_budget_error (#2525). */
static void
test_refused_remove_is_budget_error(void)
{
    static const char source[] =
        ".decl i(x: int64, y: int64)\n.decl d(x: int64, y: int64)\n"
        "d(X, Y) :- i(X, Y).\n";
    /* An input relation and a rule head, which also keeps retired rows. */
    static const char *const relations[] = { "i", "d" };
    const int64_t row[2] = { 1, 2 };
    wl_columnar_memory_governor_ref_t *ref
        = enforcing_governor(UINT64_MAX / 4u);
    wl_session_options_t options;
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;

    TEST("#2525 a refused remove with a delta callback is a budget error");
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    opts.eager_build = true;
    wl_session_testhook_set_default_options(&options);
    (void)wirelog_easy_open_opts(source, &opts, &session);
    wl_session_testhook_set_default_options(NULL);
    if (!session
        || wirelog_easy_set_delta_cb(session, ignore_delta, NULL) != WIRELOG_OK
        || wirelog_easy_insert(session, "i", row, 2) != WIRELOG_OK
        || wirelog_easy_insert(session, "d", row, 2) != WIRELOG_OK
        || wirelog_easy_step(session) != WIRELOG_OK) {
        FAIL("fixture setup failed");
        goto done;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    for (size_t k = 0; k < sizeof(relations) / sizeof(relations[0]); k++) {
        const uint64_t base = reserved_on(ref);
        uint32_t denials = 0;
        wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
        for (uint64_t slack = 0; slack < 65536u; slack += 7u) {
            atomic_store_explicit(&governor->usable_bytes, base + slack,
                memory_order_release);
            error = wirelog_easy_remove(session, relations[k], row, 2);
            if (error != WIRELOG_ERR_MEMORY_BUDGET)
                break;
            denials++;
        }
        atomic_store_explicit(&governor->usable_bytes, UINT64_MAX / 4u,
            memory_order_release);
        /* A step publishes the removal before another relation's. */
        if (error == WIRELOG_OK)
            error = wirelog_easy_step(session);
        if (error != WIRELOG_OK || denials == 0) {
            fprintf(stderr, "remove from %s: error=%d after %u denials\n",
                relations[k], (int)error, denials);
            FAIL("a refused remove was misreported");
            goto done;
        }
    }
    PASS();
done:
    wirelog_easy_close(session);
    wl_columnar_memory_governor_ref_release(ref);
}

/* PARITY: paired -- test_refused_compound_is_budget_error (#2525). */
static void
test_refused_compound_is_budget_error(void)
{
    wl_columnar_memory_governor_ref_t *ref
        = enforcing_governor(UINT64_MAX / 4u);
    wl_session_options_t options;
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    wirelog_compound_arg_t arg = { WIRELOG_TYPE_INT64, 7 };
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    uint64_t handle = 0;
    uint32_t denials = 0;

    TEST("#2525 a refused compound is a budget error");
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    opts.eager_build = true;
    wl_session_testhook_set_default_options(&options);
    (void)wirelog_easy_open_opts(".decl i(x: int64)\n", &opts, &session);
    wl_session_testhook_set_default_options(NULL);
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    const uint64_t base = reserved_on(ref);
    for (uint64_t slack = 0; session && slack < 262144u; slack += 7u) {
        atomic_store_explicit(&governor->usable_bytes, base + slack,
            memory_order_release);
        error = wirelog_easy_make_compound(session, "f", 1, &arg, &handle);
        if (error != WIRELOG_ERR_MEMORY_BUDGET)
            break;
        denials++;
    }
    if (error != WIRELOG_OK || denials == 0 || handle == 0) {
        fprintf(stderr, "compound: error=%d after %u denials\n", (int)error,
            denials);
        FAIL("a refused compound was misreported");
    } else {
        PASS();
    }
    wirelog_easy_close(session);
    wl_columnar_memory_governor_ref_release(ref);
}

/* PARITY: facade-only -- the advanced API has no symbol row helpers. */
static void
test_refused_symbol_is_budget_error(void)
{
    static wirelog_error_t (*const calls[])(wirelog_easy_session_t *s,
        const char *relation, ...)
        = { wirelog_easy_insert_sym, wirelog_easy_remove_sym };
    static const char *const symbols[] = { "inserted", "removed" };
    wl_columnar_memory_governor_ref_t *ref
        = enforcing_governor(UINT64_MAX / 4u);
    wl_session_options_t options;
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;

    TEST("#2525 a refused symbol is a budget error");
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    opts.eager_build = true;
    wl_session_testhook_set_default_options(&options);
    (void)wirelog_easy_open_opts(".decl n(x: symbol)\n", &opts, &session);
    wl_session_testhook_set_default_options(NULL);
    if (!session) {
        FAIL("fixture setup failed");
        goto done;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    for (size_t i = 0; i < sizeof(calls) / sizeof(calls[0]); i++) {
        const uint64_t base = reserved_on(ref);
        uint32_t denials = 0;
        wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
        for (uint64_t slack = 0; slack < 65536u; slack++) {
            atomic_store_explicit(&governor->usable_bytes, base + slack,
                memory_order_release);
            error = calls[i](session, "n", symbols[i], (const char *)NULL);
            if (error != WIRELOG_ERR_MEMORY_BUDGET)
                break;
            denials++;
        }
        atomic_store_explicit(&governor->usable_bytes, UINT64_MAX / 4u,
            memory_order_release);
        if (error != WIRELOG_OK || denials == 0) {
            fprintf(stderr, "symbol %s: error=%d after %u denials\n",
                symbols[i], (int)error, denials);
            FAIL("a refused symbol was misreported");
            goto done;
        }
    }
    PASS();
done:
    wirelog_easy_close(session);
    wl_columnar_memory_governor_ref_release(ref);
}

static int64_t
intern_long_symbol(wirelog_io_ctx_t *ctx)
{
    char symbol[4096];
    memset(symbol, 's', sizeof(symbol) - 1u);
    symbol[sizeof(symbol) - 1u] = '\0';
    return wirelog_io_ctx_intern_string(ctx, symbol);
}

static int
validate_long_symbol(wirelog_io_ctx_t *ctx, char *errbuf, size_t errbuf_len,
    void *user_data)
{
    (void)errbuf;
    (void)errbuf_len;
    (void)user_data;
    return intern_long_symbol(ctx) < 0 ? -1 : 0;
}

/* Read one row whose only value is a new 4 KiB symbol. */
static int
read_long_symbol(wirelog_io_ctx_t *ctx, int64_t **out_data,
    uint32_t *out_nrows, void *user_data)
{
    (void)user_data;
    int64_t id = intern_long_symbol(ctx);
    if (id < 0)
        return -1;
    int64_t *data = (int64_t *)malloc(sizeof(*data));
    if (!data)
        return -1;
    data[0] = id;
    *out_data = data;
    *out_nrows = 1;
    return 0;
}

/* PARITY: facade-only -- the easy API opens no .input files. */
static void
test_refused_adapter_symbol_is_budget_error(void)
{
    static const wirelog_io_adapter_t adapters[] = {
        {
            .abi_version = WIRELOG_IO_ABI_VERSION,
            .scheme = "budget2525",
            .description = "one long symbol",
            .read = read_long_symbol,
        },
        {
            .abi_version = WIRELOG_IO_ABI_VERSION,
            .scheme = "budget2525",
            .description = "one long symbol, interned while validating",
            .read = read_long_symbol,
            .validate = validate_long_symbol,
        },
    };
    TEST("#2525 a symbol refused in an I/O adapter is a budget error");
    for (size_t i = 0; i < sizeof(adapters) / sizeof(adapters[0]); i++) {
        if (wirelog_io_register_adapter(&adapters[i]) != 0) {
            FAIL("adapter registration failed");
            return;
        }
        /* The step is smaller than the symbol, so one budget refuses only
         * the symbol. */
        bool ok = creation_refusals_are_budget_denials(
            ".decl e(x: symbol)\n.input e(io=\"budget2525\")\n"
            ".decl p(x: symbol)\np(X) :- e(X).\n", false, 1009u);
        (void)wirelog_io_unregister_adapter("budget2525");
        if (!ok) {
            fprintf(stderr, "adapter: %s\n", adapters[i].description);
            FAIL("a refused adapter symbol was misreported");
            return;
        }
    }
    PASS();
}

static void
test_fact_mutation_budget(void)
{
    const char *src = ".decl src(x: int64)\n";
    wl_columnar_memory_governor_ref_t *ref
        = enforcing_governor(UINT64_MAX / 4u);
    wl_session_options_t options;
    wirelog_easy_open_opts_t opts = WIRELOG_EASY_OPEN_OPTS_INIT;
    wirelog_easy_session_t *session = NULL;
    int64_t row = 17;
    TEST("#1369 easy fact mutation budget denial and retry");
    if (!ref) {
        FAIL("governor allocation failed");
        return;
    }
    wl_session_options_init(&options);
    options.memory_governor = ref;
    opts.eager_build = true;
    wl_session_testhook_set_default_options(&options);
    wirelog_error_t create_rc = wirelog_easy_open_opts(src, &opts, &session);
    wl_session_testhook_set_default_options(NULL);
    if (create_rc != WIRELOG_OK || !session) {
        FAIL("session creation failed");
        goto done;
    }
    wl_columnar_memory_governor_t *governor
        = wl_columnar_memory_governor_ref_get(ref);
    atomic_store_explicit(&governor->usable_bytes, reserved_on(ref),
        memory_order_release);
    wirelog_error_t denied_rc = wirelog_easy_insert(session, "src", &row, 1);
    wirelog_error_t stale_rc = wirelog_easy_insert(session, "missing", &row, 1);
    if (denied_rc != WIRELOG_ERR_MEMORY_BUDGET
        || strcmp(wirelog_error_string(denied_rc),
        "memory budget exhausted") != 0
        || stale_rc != WIRELOG_ERR_EXEC) {
        fprintf(stderr, "fact budget: denied=%d stale=%d baseline=%llu\n",
            denied_rc, stale_rc, (unsigned long long)reserved_on(ref));
        FAIL("denial or stale status mapping failed");
        goto done;
    }
    atomic_store_explicit(&governor->usable_bytes, UINT64_MAX / 4u,
        memory_order_release);
    if (wirelog_easy_insert(session, "src", &row, 1) != WIRELOG_OK
        || wirelog_easy_remove(session, "src", &row, 1) != WIRELOG_OK) {
        FAIL("retry failed");
        goto done;
    }
    PASS();
done:
    wirelog_easy_close(session);
    wl_columnar_memory_governor_ref_release(ref);
}

int
main(void)
{
    printf("wirelog_easy Tests (Issue #441)\n");
    printf("==========================\n\n");

    test_invalid_memory_budget();
    test_fact_mutation_budget();
    test_injected_governor_easy_eager();
    test_injected_governor_easy_lazy();
    test_inline_fact_budget_denial_maps_and_retries();
    test_injected_governor_executor();
    test_executor_csv_budget_and_retry();
    test_refused_creation_is_budget_error();
    test_refused_remove_is_budget_error();
    test_refused_compound_is_budget_error();
    test_refused_symbol_is_budget_error();
    test_refused_adapter_symbol_is_budget_error();
    test_refused_head_facts_are_budget_errors();
    test_evaluate_result_budget_denial();
    test_load_csv_budget_denial();
    test_injected_governor_overflow_maps_to_memory();

    test_open_close_null_safe();
    test_open_parse_error();
    test_open_opts_null_equiv_to_open();
    test_open_opts_zero_size_rejected();
    test_open_opts_reserved_rejected();
    test_open_opts_init_macro();
    test_open_opts_eager_build_ok();
    test_open_opts_eager_build_propagates_parse_error();
    test_easy_snapshot_lazy_lifetime();
    test_easy_snapshot_eager_and_close_before_build();
    test_easy_snapshot_close_before_build();
    test_easy_snapshot_failure_preserves_caller_reference();
    test_easy_snapshot_old_options_size_compatibility();
    test_scalar_extension_step_failure_diagnostic();
    test_num_workers_default_is_one();
    test_num_workers_explicit_four();
    test_intern_returns_same_id();
    test_insert_step_delta();
    test_eager_sessions_preintern_projection_literals();
    test_relation_name_lifetime();
    test_inline_compound_body_binding();
    test_inline_compound_body_join_binding();
    test_inline_compound_functor_mismatch_is_empty();
    test_inline_compound_constant_child_filters();
    test_inline_compound_duplicate_child_variables_filter();
    test_side_compound_body_field_binding();
    test_side_compound_constant_child_filters();
    test_side_compound_duplicate_child_variables_filter();
    test_side_compound_wrong_functor_handle_no_match();
    test_side_compound_nested_child_no_match();
    test_inline_compound_nested_child_no_match();
    test_negated_side_compound_body_pattern_rejected();
    test_unsafe_negation_variable_rejected();
    test_safe_negation_via_projection_accepted();
    test_side_compound_public_allocation_saturates();
    test_insert_sym_variadic();
    test_remove_sym();
    test_snapshot_filter();
    test_print_delta_integer_column();
    test_print_delta_unknown_relation_integer_fallback();
    test_print_delta_missed_symbol_prints_integer();
    test_cleanup_order_no_use_after_free();
    test_intern_after_step_succeeds();
    test_delta_cb_multi_round_recursive_insert();
    test_delta_cb_snapshot_recomputes_fused_recursive_relation();
    test_issue_665_partial_conjunction_default_workers();
    test_issue_665_partial_conjunction_multi_worker();
    test_snapshot_rebuilds_idb_after_query_mode_input_changes();

    printf("\nPassed: %d/%d\n", tests_passed, tests_run);
    printf("Failed: %d/%d\n", tests_failed, tests_run);
    return tests_failed > 0 ? 1 : 0;
}
