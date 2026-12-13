/*
 * test_source_visit.c - bounded host source-row visit (Issue #2487).
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * wirelog_session_source_visit() passes each host source row of a relation
 * to a callback without evaluating.  Every row set below comes from real
 * public inserts, removes and evaluation, and is compared with the rows the
 * test itself inserted.  The re-entry cases call each refused operation from
 * inside the visit callback and then repeat it after the visit returns, so a
 * refusal that does not come from the visit guard shows up as a failed
 * positive control.
 */

#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif

#include "wirelog/wirelog-advanced.h"
#include "wirelog/wirelog-easy.h"
#include "wirelog/wirelog.h"
#include "test_tmpdir.h"
#include "wirelog/columnar/internal.h"
#include "wirelog/evaluation_control.h"
#include "wirelog/ir/program.h"
#include "wirelog/session.h"

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include <windows.h>
#include <direct.h>
#else
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

wl_session_t *wirelog_session_testhook_inner(wirelog_session_t *session);

static int failures;

#define CHECK(cond, ...)                                                   \
        do {                                                               \
            if (!(cond)) {                                                 \
                fprintf(stderr, "%s:%d: CHECK(%s) failed: ", __FILE__,     \
                    __LINE__, #cond);                                      \
                fprintf(stderr, __VA_ARGS__);                              \
                fputc('\n', stderr);                                       \
                failures++;                                                \
            }                                                              \
        } while (0)

#define ALL UINT64_MAX
#define MAX_ROWS 64u
#define MAX_LANES 80u

static wirelog_program_t *
parse(const char *src)
{
    wirelog_error_t err = WIRELOG_OK;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    if (!prog) {
        fprintf(stderr, "parse failed (%d):\n%s\n", err, src);
        exit(2);
    }
    return prog;
}

static wirelog_session_t *
open_session(wirelog_program_t *prog, uint32_t workers)
{
    wirelog_session_t *s = NULL;
    wirelog_error_t err = wirelog_session_create(prog,
            WIRELOG_BACKEND_COLUMNAR, workers, &s);
    if (err != WIRELOG_OK || !s) {
        fprintf(stderr, "create failed (%d)\n", err);
        exit(2);
    }
    return s;
}

static void
ins(wirelog_session_t *s, const char *rel, const int64_t *row, uint32_t n)
{
    wirelog_error_t err = wirelog_session_insert(s, rel, row, 1, n);
    CHECK(err == WIRELOG_OK, "insert %s err=%d", rel, err);
}

static void
ins1(wirelog_session_t *s, const char *rel, int64_t v)
{
    ins(s, rel, &v, 1);
}

static void
rem1(wirelog_session_t *s, const char *rel, int64_t v)
{
    wirelog_error_t err = wirelog_session_remove(s, rel, &v, 1, 1);
    CHECK(err == WIRELOG_OK, "remove %s(%lld) err=%d", rel, (long long)v,
        err);
}

static void
step(wirelog_session_t *s)
{
    wirelog_error_t err = wirelog_session_step(s);
    CHECK(err == WIRELOG_OK, "step err=%d", err);
}

/* ---- collecting visits ------------------------------------------------- */

typedef struct {
    int64_t rows[MAX_ROWS][MAX_LANES];
    uint32_t ncols[MAX_ROWS];
    uint32_t calls;
    uint32_t stop_at; /* return false on this call (1-based); 0 = never */
} visit_log_t;

static bool
collect(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    visit_log_t *log = user_data;
    if (log->calls < MAX_ROWS) {
        log->ncols[log->calls] = ncols;
        for (uint32_t c = 0; c < ncols && c < MAX_LANES; c++)
            log->rows[log->calls][c] = lanes[c];
    }
    log->calls++;
    return log->stop_at == 0 || log->calls != log->stop_at;
}

typedef struct {
    wirelog_source_query_status_t st;
    uint64_t visited;
    bool complete;
} visit_result_t;

static visit_result_t
visit(wirelog_session_t *s, const char *rel, uint32_t ncols, uint64_t max,
    visit_log_t *log)
{
    visit_result_t r = { (wirelog_source_query_status_t)99, 99, true };
    r.st = wirelog_session_source_visit(s, rel, ncols, max, collect, log,
            &r.visited, &r.complete);
    return r;
}

static int
cmp_i64(const void *a, const void *b)
{
    int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

/* Visit a one-lane relation completely and compare the sorted values with
 * @want (sorted), as a multiset. */
static bool
visit_equals(wirelog_session_t *s, const char *rel, const int64_t *want,
    uint32_t nwant)
{
    visit_log_t log = { 0 };
    int64_t got[MAX_ROWS];
    visit_result_t r = visit(s, rel, 1, ALL, &log);
    if (r.st != WIRELOG_SOURCE_QUERY_OK || !r.complete
        || r.visited != log.calls || log.calls != nwant || nwant > MAX_ROWS)
        return false;
    for (uint32_t i = 0; i < nwant; i++) {
        if (log.ncols[i] != 1)
            return false;
        got[i] = log.rows[i][0];
    }
    if (nwant == 0)
        return true;
    qsort(got, nwant, sizeof(got[0]), cmp_i64);
    return memcmp(got, want, nwant * sizeof(got[0])) == 0;
}

static const char *EDB_HEAD_SRC =
    ".decl e(x: int64)\n"
    ".decl h(x: int64)\n"
    "h(X) :- e(X).\n";

/* ======================================================================== */
/* Source transitions                                                       */
/* ======================================================================== */

static void
test_edb_and_head(uint32_t workers)
{
    wirelog_program_t *prog = parse(EDB_HEAD_SRC);
    wirelog_session_t *s = open_session(prog, workers);

    CHECK(visit_equals(s, "e", NULL, 0), "w=%u empty edb", workers);
    ins1(s, "e", 8);
    ins1(s, "e", 7);
    ins1(s, "e", 7);
    CHECK(visit_equals(s, "e", (int64_t[]){ 7, 7, 8 }, 3),
        "w=%u pending inserts visible, duplicates repeated", workers);
    step(s);
    CHECK(visit_equals(s, "e", (int64_t[]){ 7, 7, 8 }, 3),
        "w=%u after evaluation", workers);
    rem1(s, "e", 7);
    CHECK(visit_equals(s, "e", (int64_t[]){ 7, 8 }, 2),
        "w=%u pending removal applies", workers);
    step(s);
    CHECK(visit_equals(s, "e", (int64_t[]){ 7, 8 }, 2),
        "w=%u removal after evaluation", workers);

    /* A head shows only what the host inserted into it. */
    CHECK(visit_equals(s, "h", NULL, 0), "w=%u derived-only head", workers);
    ins1(s, "h", 5);
    ins1(s, "e", 5);
    step(s);
    CHECK(visit_equals(s, "h", (int64_t[]){ 5 }, 1),
        "w=%u head seed only, not derived 5/7/8", workers);
    ins1(s, "h", 5);
    step(s);
    CHECK(visit_equals(s, "h", (int64_t[]){ 5, 5 }, 2),
        "w=%u repeated head seed", workers);
    rem1(s, "h", 5);
    step(s);
    CHECK(visit_equals(s, "h", (int64_t[]){ 5 }, 1),
        "w=%u head removal", workers);
    rem1(s, "h", 5);
    step(s);
    CHECK(visit_equals(s, "h", NULL, 0), "w=%u head emptied", workers);
    /* Removing a derived-only row matches no host row. */
    rem1(s, "h", 7);
    step(s);
    CHECK(visit_equals(s, "h", NULL, 0), "w=%u derived-only remove", workers);
    CHECK(visit_equals(s, "e", (int64_t[]){ 5, 7, 8 }, 3),
        "w=%u edb intact", workers);
    wirelog_session_destroy(s);
    wirelog_program_free(prog);
}

/* ---- delta recording, to compare a visited session with a twin -------- */

struct delta_log {
    char buf[4096];
    size_t len;
};

static void
record_delta(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *user_data)
{
    struct delta_log *log = user_data;
    if (log->len < sizeof(log->buf)) {
        int n = snprintf(log->buf + log->len, sizeof(log->buf) - log->len,
                "%s(%lld%s)%+d;", relation, (long long)row[0],
                ncols > 1 ? ",.." : "", (int)diff);
        if (n > 0)
            log->len += (size_t)n;
    }
}

/* A visit evaluates nothing: pending input stays pending, and the next step
 * reports the same deltas as a twin session that was never visited. */
static void
test_pending_stays_pending(void)
{
    wirelog_program_t *prog = parse(EDB_HEAD_SRC);
    wirelog_program_t *prog2 = parse(EDB_HEAD_SRC);
    wirelog_session_t *s = open_session(prog, 1);
    wirelog_session_t *twin = open_session(prog2, 1);
    wl_col_session_t *cs = COL_SESSION(wirelog_session_testhook_inner(s));
    struct delta_log log = { 0 }, twin_log = { 0 };
    CHECK(wirelog_session_set_delta_cb(s, record_delta, &log) == WIRELOG_OK,
        "cb");
    CHECK(wirelog_session_set_delta_cb(twin, record_delta, &twin_log)
        == WIRELOG_OK, "twin cb");
    step(s);
    step(twin);
    ins1(s, "e", 1);
    ins1(s, "h", 2);
    ins1(twin, "e", 1);
    ins1(twin, "h", 2);

    bool pending = cs->pending_input_change;
    uint32_t epoch = cs->outer_epoch;
    uint32_t nrels = cs->nrels;
    uint32_t interned = wl_intern_count(prog->intern);
    CHECK(pending, "fixture has pending input");
    for (int i = 0; i < 3; i++) {
        CHECK(visit_equals(s, "e", (int64_t[]){ 1 }, 1), "edb");
        CHECK(visit_equals(s, "h", (int64_t[]){ 2 }, 1), "head");
    }
    CHECK(cs->pending_input_change == pending, "still pending");
    CHECK(cs->outer_epoch == epoch, "epoch untouched");
    CHECK(cs->nrels == nrels, "no relation registered");
    CHECK(wl_intern_count(prog->intern) == interned, "intern untouched");
    CHECK(log.len == 0, "no delta delivered by visiting");
    step(s);
    step(twin);
    CHECK(log.len > 0 && log.len == twin_log.len
        && memcmp(log.buf, twin_log.buf, log.len) == 0,
        "step after visit matches twin: [%.*s] vs [%.*s]", (int)log.len,
        log.buf, (int)twin_log.len, twin_log.buf);
    wirelog_session_destroy(s);
    wirelog_session_destroy(twin);
    wirelog_program_free(prog);
    wirelog_program_free(prog2);
}

/* ======================================================================== */
/* Widths and values                                                        */
/* ======================================================================== */

static void
test_mixed_widths(void)
{
    char src[4096];
    size_t len = (size_t)snprintf(src, sizeof(src),
            ".decl one(x: int64)\n"
            ".decl mix(a: int64, s: symbol, b: int64)\n"
            ".decl wide(");
    for (uint32_t c = 0; c < 65; c++)
        len += (size_t)snprintf(src + len, sizeof(src) - len, "%sc%u: int64",
                c ? ", " : "", c);
    snprintf(src + len, sizeof(src) - len, ")\n");
    wirelog_program_t *prog = parse(src);
    wirelog_session_t *s = open_session(prog, 1);

    ins1(s, "one", -3);
    CHECK(visit_equals(s, "one", (int64_t[]){ -3 }, 1), "width 1");

    int64_t alpha = wl_intern_put(prog->intern, "alpha");
    int64_t beta = wl_intern_put(prog->intern, "beta");
    CHECK(alpha >= 0 && beta >= 0, "intern");
    ins(s, "mix", (int64_t[]){ 1, alpha, INT64_MIN }, 3);
    ins(s, "mix", (int64_t[]){ 2, beta, INT64_MAX }, 3);
    visit_log_t log = { 0 };
    visit_result_t r = visit(s, "mix", 3, ALL, &log);
    CHECK(r.st == WIRELOG_SOURCE_QUERY_OK && r.complete && r.visited == 2
        && log.calls == 2, "mix visit st=%d", r.st);
    bool seen1 = false, seen2 = false;
    for (uint32_t i = 0; i < log.calls && i < 2; i++) {
        CHECK(log.ncols[i] == 3, "mix width");
        if (log.rows[i][0] == 1)
            seen1 = log.rows[i][1] == alpha && log.rows[i][2] == INT64_MIN;
        if (log.rows[i][0] == 2)
            seen2 = log.rows[i][1] == beta && log.rows[i][2] == INT64_MAX;
    }
    CHECK(seen1 && seen2, "symbol lanes are intern IDs, int lanes exact");

    /* 65 lanes take the heap buffer. */
    int64_t w[65];
    for (uint32_t c = 0; c < 65; c++)
        w[c] = (int64_t)c * 1000 + 7;
    ins(s, "wide", w, 65);
    w[64] = -1;
    ins(s, "wide", w, 65);
    memset(&log, 0, sizeof(log));
    r = visit(s, "wide", 65, ALL, &log);
    CHECK(r.st == WIRELOG_SOURCE_QUERY_OK && r.complete && r.visited == 2,
        "wide visit st=%d", r.st);
    uint32_t last_seen = 0;
    for (uint32_t i = 0; i < 2; i++) {
        CHECK(log.ncols[i] == 65, "wide width");
        for (uint32_t c = 0; c < 64; c++)
            CHECK(log.rows[i][c] == (int64_t)c * 1000 + 7, "wide lane %u", c);
        if (log.rows[i][64] == (int64_t)64 * 1000 + 7)
            last_seen |= 1u;
        if (log.rows[i][64] == -1)
            last_seen |= 2u;
    }
    CHECK(last_seen == 3u, "both wide rows, last lane exact");
    wirelog_session_destroy(s);
    wirelog_program_free(prog);
}

/* ======================================================================== */
/* Endings and the work bound                                               */
/* ======================================================================== */

static void
test_empty(void)
{
    wirelog_program_t *prog = parse(EDB_HEAD_SRC);
    wirelog_session_t *s = open_session(prog, 1);
    visit_log_t log = { 0 };

    /* Never inserted, before and after the first step; a head that never
     * had a host row; and a source emptied by removal.  max_rows 0 is
     * enough for each. */
    visit_result_t r = visit(s, "e", 1, 0, &log);
    CHECK(r.st == WIRELOG_SOURCE_QUERY_OK && r.complete && r.visited == 0,
        "never inserted");
    step(s);
    r = visit(s, "e", 1, 0, &log);
    CHECK(r.st == WIRELOG_SOURCE_QUERY_OK && r.complete && r.visited == 0,
        "never inserted, evaluated");
    ins1(s, "e", 1);
    step(s);
    r = visit(s, "h", 1, 0, &log);
    CHECK(r.st == WIRELOG_SOURCE_QUERY_OK && r.complete && r.visited == 0,
        "head without host rows");
    rem1(s, "e", 1);
    r = visit(s, "e", 1, 0, &log);
    CHECK(r.st == WIRELOG_SOURCE_QUERY_OK && r.complete && r.visited == 0,
        "emptied by removal");
    CHECK(log.calls == 0, "no callback for an empty source");
    wirelog_session_destroy(s);
    wirelog_program_free(prog);
}

static void
test_stop_and_limit(void)
{
    wirelog_program_t *prog = parse(EDB_HEAD_SRC);
    wirelog_session_t *s = open_session(prog, 1);
    for (int64_t v = 1; v <= 5; v++)
        ins1(s, "e", v);

    struct {
        uint64_t max;
        uint32_t stop_at;
        wirelog_source_query_status_t st;
        uint64_t visited;
        bool complete;
    } cases[] = {
        { ALL, 0, WIRELOG_SOURCE_QUERY_OK, 5, true },
        { 5, 0, WIRELOG_SOURCE_QUERY_OK, 5, true },  /* ends on the bound */
        { 4, 0, WIRELOG_SOURCE_QUERY_WORK_LIMIT, 4, false },
        { 1, 0, WIRELOG_SOURCE_QUERY_WORK_LIMIT, 1, false },
        { 0, 0, WIRELOG_SOURCE_QUERY_WORK_LIMIT, 0, false },
        { ALL, 2, WIRELOG_SOURCE_QUERY_OK, 2, false },  /* early stop */
        { ALL, 5, WIRELOG_SOURCE_QUERY_OK, 5, false },  /* stop on last */
        { 4, 4, WIRELOG_SOURCE_QUERY_OK, 4, false },  /* stop beats limit */
        { 4, 1, WIRELOG_SOURCE_QUERY_OK, 1, false },
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        visit_log_t log = { 0 };
        log.stop_at = cases[i].stop_at;
        visit_result_t r = visit(s, "e", 1, cases[i].max, &log);
        CHECK(r.st == cases[i].st && r.visited == cases[i].visited
            && r.complete == cases[i].complete
            && log.calls == cases[i].visited,
            "case %zu: st=%d visited=%llu complete=%d calls=%u", i, r.st,
            (unsigned long long)r.visited, r.complete, log.calls);
        /* Every visited row is a distinct stored row. */
        int64_t got[MAX_ROWS];
        for (uint32_t k = 0; k < log.calls && k < MAX_ROWS; k++)
            got[k] = log.rows[k][0];
        qsort(got, log.calls, sizeof(got[0]), cmp_i64);
        for (uint32_t k = 1; k < log.calls; k++)
            CHECK(got[k] != got[k - 1], "case %zu: row repeated", i);
    }
    wirelog_session_destroy(s);
    wirelog_program_free(prog);
}

/* ======================================================================== */
/* Refusals                                                                 */
/* ======================================================================== */

static bool
must_not_run(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    (void)lanes;
    (void)ncols;
    (*(unsigned *)user_data)++;
    return true;
}

static wirelog_source_query_status_t
refused(wirelog_session_t *s, const char *rel, uint32_t ncols,
    unsigned *calls)
{
    uint64_t visited = 7;
    bool complete = true;
    wirelog_source_query_status_t st = wirelog_session_source_visit(s, rel,
            ncols, ALL, must_not_run, calls, &visited, &complete);
    CHECK(visited == 0 && !complete, "%s: outputs reset (st=%d)", rel, st);
    return st;
}

static void
test_errors(void)
{
    wirelog_program_t *prog = parse(
        ".decl e(x: int64)\n"
        ".decl fl(x: float, y: int64)\n"
        ".decl i32(x: int32)\n"
        ".decl inl(x: int64)\n"
        "inl(1).\n");
    wirelog_session_t *s = open_session(prog, 1);
    unsigned calls = 0;
    uint64_t visited = 7;
    bool complete = true;
    ins1(s, "e", 1);

    CHECK(wirelog_session_source_visit(NULL, "e", 1, ALL, must_not_run,
        &calls, &visited, &complete) == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT
        && visited == 0 && !complete, "NULL session");
    CHECK(wirelog_session_source_visit(s, NULL, 1, ALL, must_not_run,
        &calls, &visited, &complete)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT, "NULL relation");
    CHECK(wirelog_session_source_visit(s, "e", 1, ALL, NULL, &calls,
        &visited, &complete) == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT,
        "NULL callback");
    CHECK(wirelog_session_source_visit(s, "e", 1, ALL, must_not_run, &calls,
        NULL, &complete) == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT,
        "NULL visited");
    CHECK(wirelog_session_source_visit(s, "e", 1, ALL, must_not_run, &calls,
        &visited, NULL) == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT,
        "NULL complete");
    CHECK(refused(s, "e", 0, &calls) == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT,
        "zero width");
    CHECK(refused(s, "e", 2, &calls) == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT,
        "wrong width");
    CHECK(refused(s, "nope", 1, &calls)
        == WIRELOG_SOURCE_QUERY_UNKNOWN_RELATION, "unknown");
    CHECK(refused(s, "$in$e", 1, &calls)
        == WIRELOG_SOURCE_QUERY_UNKNOWN_RELATION, "reserved name");
    CHECK(refused(s, "fl", 2, &calls) == WIRELOG_SOURCE_QUERY_UNSUPPORTED,
        "float lane");
    CHECK(refused(s, "i32", 1, &calls) == WIRELOG_SOURCE_QUERY_UNSUPPORTED,
        "int32 lane");
    CHECK(refused(s, "inl", 1, &calls) == WIRELOG_SOURCE_QUERY_UNSUPPORTED,
        "inline facts");
    CHECK(calls == 0, "no callback on refusal");
    wirelog_session_destroy(s);
    wirelog_program_free(prog);

    /* Controlled sessions are outside the inspected subset. */
    prog = parse(EDB_HEAD_SRC);
    wl_evaluation_control_t *control = NULL;
    CHECK(wl_evaluation_control_create(100, &control) == 0, "control");
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_testhook_set_default_options(&options);
    s = NULL;
    wirelog_error_t err = wirelog_session_create(prog,
            WIRELOG_BACKEND_COLUMNAR, 1, &s);
    wl_session_testhook_set_default_options(NULL);
    CHECK(err == WIRELOG_OK && s, "controlled create %d", err);
    if (s) {
        CHECK(refused(s, "e", 1, &calls) == WIRELOG_SOURCE_QUERY_UNSUPPORTED,
            "controlled session");
        wirelog_session_destroy(s);
    }
    wl_evaluation_control_release(control);
    wirelog_program_free(prog);
    CHECK(calls == 0, "no callback on refusal");
}

/* A visit from a delta or snapshot callback is BUSY and runs nothing. */
struct busy_probe {
    wirelog_session_t *s;
    wirelog_source_query_status_t st;
    unsigned calls, probes;
};

static void
probe_delta(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *user_data)
{
    struct busy_probe *p = user_data;
    (void)relation;
    (void)row;
    (void)ncols;
    (void)diff;
    p->probes++;
    p->st = refused(p->s, "e", 1, &p->calls);
}

static void
probe_tuple(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    probe_delta(relation, row, ncols, 1, user_data);
}

static void
test_busy_from_callbacks(void)
{
    wirelog_program_t *prog = parse(EDB_HEAD_SRC);
    wirelog_session_t *s = open_session(prog, 1);
    struct busy_probe d = { s, WIRELOG_SOURCE_QUERY_OK, 0, 0 };
    struct busy_probe t = { s, WIRELOG_SOURCE_QUERY_OK, 0, 0 };
    CHECK(wirelog_session_set_delta_cb(s, probe_delta, &d) == WIRELOG_OK,
        "cb");
    ins1(s, "e", 1);
    step(s);
    CHECK(d.probes > 0 && d.st == WIRELOG_SOURCE_QUERY_BUSY && d.calls == 0,
        "from delta callback: %d", d.st);
    CHECK(wirelog_session_snapshot(s, probe_tuple, &t) == WIRELOG_OK,
        "snapshot");
    CHECK(t.probes > 0 && t.st == WIRELOG_SOURCE_QUERY_BUSY && t.calls == 0,
        "from snapshot callback: %d", t.st);
    CHECK(visit_equals(s, "e", (int64_t[]){ 1 }, 1), "after the callbacks");
    wirelog_session_destroy(s);
    wirelog_program_free(prog);
}

/* ======================================================================== */
/* Re-entry from the visit callback                                         */
/* ======================================================================== */

typedef enum {
    RE_COUNT,
    RE_KEY,
    RE_VALIDATE,
    RE_LOOKUP,
    RE_VISIT,
    RE_INSERT,
    RE_REMOVE,
    RE_INSERT_TYPED,
    RE_REMOVE_TYPED,
    RE_COMPOUND,
    RE_SNAPSHOT,
    RE_STEP,
    RE_SET_DELTA_CB,
    RE_SET_TYPED_DELTA_CB,
    RE_TRY_DESTROY,
    RE_SNAPSHOT_TYPED,
    RE_COMPOUND_TYPED,
    RE_COUNT_OF,
} reentry_t;

static const char *const reentry_name[RE_COUNT_OF] = {
    [RE_COUNT] = "count",
    [RE_KEY] = "key",
    [RE_VALIDATE] = "validate",
    [RE_LOOKUP] = "lookup",
    [RE_VISIT] = "visit",
    [RE_INSERT] = "insert",
    [RE_REMOVE] = "remove",
    [RE_INSERT_TYPED] = "insert_typed",
    [RE_REMOVE_TYPED] = "remove_typed",
    [RE_COMPOUND] = "compound",
    [RE_SNAPSHOT] = "snapshot",
    [RE_STEP] = "step",
    [RE_SET_DELTA_CB] = "set_delta_cb",
    [RE_SET_TYPED_DELTA_CB] = "set_typed_delta_cb",
    [RE_TRY_DESTROY] = "try_destroy",
    [RE_SNAPSHOT_TYPED] = "snapshot_typed",
    [RE_COMPOUND_TYPED] = "compound_typed",
};

static void
ignore_tuple(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (void)user_data;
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

static void
ignore_typed(const char *relation, const wirelog_typed_row_v1_t *row,
    int32_t diff, void *user_data)
{
    (void)relation;
    (void)row;
    (void)diff;
    (void)user_data;
}

static bool
inner_visit(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    (void)lanes;
    (void)ncols;
    (*(unsigned *)user_data)++;
    return true;
}

/* Run @op on @s; 0 means it was accepted.  Values 9 and 19 are not in e
 * before the call, so an accepted insert or remove is visible. */
static int
run_op(wirelog_session_t *s, reentry_t op)
{
    int64_t v = op == RE_REMOVE || op == RE_REMOVE_TYPED ? 1 : 9;
    uint64_t n = 0, visited = 0, h = 0;
    bool b = false;
    int64_t id = -1;
    unsigned inner = 0;
    uint32_t types[1] = { WIRELOG_TYPE_INT64 };
    uint32_t offsets[1] = { 0 };
    uint64_t lane = 19;
    wirelog_typed_row_v1_t row;
    wirelog_compound_arg_t args[2] = {
        { WIRELOG_TYPE_INT64, 41 }, { WIRELOG_TYPE_INT64, 42 },
    };
    wirelog_typed_compound_arg_v1_t typed_args[2] = {
        { WIRELOG_TYPE_INT64, 41 }, { WIRELOG_TYPE_INT64, 42 },
    };

    memset(&row, 0, sizeof(row));
    row.struct_size = sizeof(row);
    row.abi_version = 1;
    row.logical_ncols = 1;
    row.physical_nlanes = 1;
    row.physical_stride = 1;
    row.types = types;
    row.lane_offsets = offsets;
    row.physical_types = types;
    row.lanes = &lane;
    if (op == RE_REMOVE_TYPED)
        lane = 1;

    switch (op) {
    case RE_COUNT:
        return (int)wirelog_session_source_count(s, "e", &v, 1, ALL, &n);
    case RE_KEY:
        return (int)wirelog_session_source_key_exists(s, "e", v, ALL, &b);
    case RE_VALIDATE:
        return (int)wirelog_session_source_validate(s, "e", 1);
    case RE_LOOKUP:
        return (int)wirelog_session_lookup_symbol(s, "x", &id, &b);
    case RE_VISIT: {
        /* A refused visit must not have run its callback. */
        wirelog_source_query_status_t st = wirelog_session_source_visit(s,
                "e", 1, ALL, inner_visit, &inner, &visited, &b);
        return (int)st + (st != WIRELOG_SOURCE_QUERY_OK && inner ? 1000 : 0);
    }
    case RE_INSERT:
        return (int)wirelog_session_insert(s, "e", &v, 1, 1);
    case RE_REMOVE:
        return (int)wirelog_session_remove(s, "e", &v, 1, 1);
    case RE_INSERT_TYPED:
        return (int)wirelog_session_insert_typed(s, "e", &row, 1, NULL);
    case RE_REMOVE_TYPED:
        return (int)wirelog_session_remove_typed(s, "e", &row, 1, NULL);
    case RE_COMPOUND:
        return (int)wirelog_session_make_compound(s, "pair", 2, args, &h);
    case RE_SNAPSHOT:
        return (int)wirelog_session_snapshot(s, ignore_tuple, NULL);
    case RE_STEP:
        return (int)wirelog_session_step(s);
    case RE_SET_DELTA_CB:
        return (int)wirelog_session_set_delta_cb(s, ignore_delta, NULL);
    case RE_SET_TYPED_DELTA_CB:
        return (int)wirelog_session_set_typed_delta_cb(s, ignore_typed,
                   NULL);
    case RE_TRY_DESTROY: {
        /* A refusal leaves the slot, and the session, untouched. */
        wl_session_t *inner_session = wirelog_session_testhook_inner(s);
        int rc = wl_session_try_destroy(&inner_session);
        if (inner_session != wirelog_session_testhook_inner(s))
            return -2;
        return rc;
    }
    case RE_SNAPSHOT_TYPED:
        return (int)wirelog_session_snapshot_typed(s, ignore_typed, NULL);
    case RE_COMPOUND_TYPED:
        return (int)wirelog_session_make_compound_typed(s, "pair", 2,
                   typed_args, 2, &h);
    case RE_COUNT_OF:
        break;
    }
    return -1;
}

static const char *REENTRY_SRC =
    ".decl e(x: int64)\n"
    ".decl h(x: int64)\n"
    ".decl event(id: int64, payload: pair/2)\n"
    ".decl __compound_pair_2(h: int64, a: int64, b: int64)\n"
    "h(X) :- e(X).\n";

struct reentry {
    wirelog_session_t *s;
    reentry_t op;
    int rc;
    unsigned calls;
};

static bool
reenter(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    struct reentry *r = user_data;
    (void)lanes;
    (void)ncols;
    if (r->calls++ == 0)
        r->rc = run_op(r->s, r->op);
    return true;
}

static void
test_reentry(void)
{
    for (reentry_t op = 0; op < RE_COUNT_OF; op++) {
        wirelog_program_t *prog = parse(REENTRY_SRC);
        wirelog_session_t *s = open_session(prog, 1);
        wl_col_session_t *cs = COL_SESSION(wirelog_session_testhook_inner(s));
        step(s);
        ins1(s, "e", 1);
        ins1(s, "e", 2);
        bool pending = cs->pending_input_change;

        struct reentry r = { s, op, -1, 0 };
        uint64_t visited = 0;
        bool complete = false;
        wirelog_source_query_status_t st = wirelog_session_source_visit(s,
                "e", 1, ALL, reenter, &r, &visited, &complete);
        CHECK(st == WIRELOG_SOURCE_QUERY_OK && complete && visited == 2
            && r.calls == 2, "%s: outer visit st=%d", reentry_name[op], st);
        if (op <= RE_VISIT)
            CHECK(r.rc == WIRELOG_SOURCE_QUERY_BUSY, "%s: BUSY, got %d",
                reentry_name[op], r.rc);
        else if (op == RE_TRY_DESTROY)
            CHECK(r.rc == EBUSY, "%s: EBUSY, got %d", reentry_name[op],
                r.rc);
        else
            CHECK(r.rc != WIRELOG_OK, "%s: refused, got %d",
                reentry_name[op], r.rc);
        /* The refusal changed nothing. */
        CHECK(visit_equals(s, "e", (int64_t[]){ 1, 2 }, 2),
            "%s: source unchanged", reentry_name[op]);
        CHECK(wirelog_session_source_validate(s, "e", 1)
            == WIRELOG_SOURCE_QUERY_OK, "%s: still certified",
            reentry_name[op]);
        CHECK(cs->pending_input_change == pending, "%s: still pending",
            reentry_name[op]);

        /* Positive control: the same call is accepted after the visit. */
        if (op != RE_TRY_DESTROY) {
            int rc = run_op(s, op);
            CHECK(rc == 0, "%s: accepted after the visit, got %d",
                reentry_name[op], rc);
        }
        wirelog_session_destroy(s);
        wirelog_program_free(prog);
    }
}

/* A callback visiting a second session does not lift the guard on the
 * first: from inside B's callback, A still refuses an insert. */
struct nested {
    wirelog_session_t *a, *b;
    int a_from_b, b_from_b, a_after_b;
    wirelog_source_query_status_t b_status;
    unsigned outer, inner;
};

static bool
nested_inner(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    struct nested *n = user_data;
    int64_t v = 9;
    (void)lanes;
    (void)ncols;
    if (n->inner++ == 0) {
        n->a_from_b = (int)wirelog_session_insert(n->a, "e", &v, 1, 1);
        n->b_from_b = (int)wirelog_session_insert(n->b, "e", &v, 1, 1);
    }
    return true;
}

static bool
nested_outer(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    struct nested *n = user_data;
    int64_t v = 9;
    uint64_t visited = 0;
    bool complete = false;
    (void)lanes;
    (void)ncols;
    if (n->outer++ == 0) {
        n->b_status = wirelog_session_source_visit(n->b, "e", 1, ALL,
                nested_inner, n, &visited, &complete);
        if (n->b_status == WIRELOG_SOURCE_QUERY_OK
            && (!complete || visited != 1))
            n->b_status = (wirelog_source_query_status_t)99;
        n->a_after_b = (int)wirelog_session_insert(n->a, "e", &v, 1, 1);
    }
    return true;
}

static void
test_nested_sessions(void)
{
    wirelog_program_t *prog = parse(EDB_HEAD_SRC);
    wirelog_program_t *prog2 = parse(EDB_HEAD_SRC);
    wirelog_session_t *a = open_session(prog, 1);
    wirelog_session_t *b = open_session(prog2, 1);
    ins1(a, "e", 1);
    ins1(b, "e", 2);
    struct nested n = { a, b, 0, 0, 0, (wirelog_source_query_status_t)99,
                        0, 0 };
    uint64_t visited = 0;
    bool complete = false;
    CHECK(wirelog_session_source_visit(a, "e", 1, ALL, nested_outer, &n,
        &visited, &complete) == WIRELOG_SOURCE_QUERY_OK && complete
        && visited == 1, "outer visit");
    CHECK(n.b_status == WIRELOG_SOURCE_QUERY_OK && n.inner == 1,
        "a visit of another session runs: %d", n.b_status);
    CHECK(n.a_from_b != WIRELOG_OK, "A refuses from B's callback");
    CHECK(n.b_from_b != WIRELOG_OK, "B refuses from its own callback");
    CHECK(n.a_after_b != WIRELOG_OK, "A still refuses after B returns");
    CHECK(visit_equals(a, "e", (int64_t[]){ 1 }, 1), "A unchanged");
    CHECK(visit_equals(b, "e", (int64_t[]){ 2 }, 1), "B unchanged");
    ins1(a, "e", 9);
    ins1(b, "e", 9);
    CHECK(visit_equals(a, "e", (int64_t[]){ 1, 9 }, 2), "A accepts after");
    CHECK(visit_equals(b, "e", (int64_t[]){ 2, 9 }, 2), "B accepts after");
    wirelog_session_destroy(a);
    wirelog_session_destroy(b);
    wirelog_program_free(prog);
    wirelog_program_free(prog2);
}

/* Cold input and sealing from a visit callback are refused; the same calls
 * succeed afterwards on the same unevaluated session.  Appending to or
 * finishing a cold input needs a loading one, and a session with a loading
 * cold input refuses every visit of it, so neither can run from a callback
 * of a visit on that session. */
enum { COLD_BEGIN, COLD_SEAL, COLD_SEAL_JOIN, COLD_KINDS };

static const char *const cold_name[COLD_KINDS] = {
    [COLD_BEGIN] = "begin cold",
    [COLD_SEAL] = "seal",
    [COLD_SEAL_JOIN] = "seal_join",
};

struct cold_probe {
    wirelog_session_t *s;
    int kind;
    wirelog_error_t rc;
    unsigned calls;
};

static wirelog_error_t
cold_call(wirelog_session_t *s, int kind)
{
    switch (kind) {
    case COLD_BEGIN:
        return wirelog_session_begin_cold_input(s, "a");
    case COLD_SEAL:
        return wirelog_session_seal_input(s, "b");
    default:
        return wirelog_session_seal_join_input(s, "b");
    }
}

static bool
cold_reenter(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    struct cold_probe *p = user_data;
    (void)lanes;
    (void)ncols;
    if (p->calls++ == 0)
        p->rc = cold_call(p->s, p->kind);
    return true;
}

static void
test_cold_reentry(void)
{
    char dir[1024];
#ifdef _WIN32
    snprintf(dir, sizeof(dir), "%s/wirelog-source-visit-%lu", test_tmpdir(),
        (unsigned long)GetCurrentProcessId());
    CHECK(_mkdir(dir) == 0, "mkdir");
#else
    snprintf(dir, sizeof(dir), "%s/wirelog-source-visit-XXXXXX",
        test_tmpdir());
    CHECK(mkdtemp(dir) != NULL, "mkdtemp");
#endif
    wirelog_program_t *prog = parse(
        ".decl a(k: int64, v: int64)\n.decl b(k: int64, v: int64)\n"
        ".decl r(k: int64, x: int64, y: int64)\n"
        "r(k, x, y + 0) :- a(k, x), b(k, y).\n");
    wirelog_session_options_v1_t o = { 0 };
    o.struct_size = sizeof(o);
    o.abi_version = 1;
    o.spill_directory = dir;
    o.spill_quota_bytes = 1024 * 1024;
    o.spill_max_row_bytes = 64;
    o.spill_join_batch_bytes = 96;
    o.spill_join_index_bytes = 1024;
    for (int kind = 0; kind < COLD_KINDS; kind++) {
        wirelog_session_t *s = NULL;
        CHECK(wirelog_session_create_with_options(prog,
            WIRELOG_BACKEND_DEFAULT, 1, &o, &s) == WIRELOG_OK && s,
            "spill create");
        if (!s)
            continue;
        ins(s, "b", (int64_t[]){ 1, 2 }, 2);
        struct cold_probe p = { s, kind, WIRELOG_OK, 0 };
        uint64_t visited = 0;
        bool complete = false;
        CHECK(wirelog_session_source_visit(s, "b", 2, ALL, cold_reenter, &p,
            &visited, &complete) == WIRELOG_SOURCE_QUERY_OK && complete
            && visited == 1, "visit b (%s)", cold_name[kind]);
        CHECK(p.calls == 1 && p.rc != WIRELOG_OK, "%s refused: %d",
            cold_name[kind], p.rc);
        CHECK(wirelog_session_source_validate(s, "b", 2)
            == WIRELOG_SOURCE_QUERY_OK, "still unsealed (%s)",
            cold_name[kind]);
        /* Positive control. */
        CHECK(cold_call(s, kind) == WIRELOG_OK, "accepted after the visit "
            "(%s)", cold_name[kind]);
        if (kind == COLD_BEGIN) {
            /* While a cold input is loading, no visit starts, and append
             * and finish are accepted. */
            struct cold_probe q = { s, kind, WIRELOG_OK, 0 };
            visited = 7;
            complete = true;
            CHECK(wirelog_session_source_visit(s, "b", 2, ALL, cold_reenter,
                &q, &visited, &complete) == WIRELOG_SOURCE_QUERY_UNSUPPORTED
                && q.calls == 0 && visited == 0 && !complete,
                "a visit while loading is refused");
            CHECK(wirelog_session_append_cold_input(s, "a",
                (int64_t[]){ 1, 5 }, 1, 2) == WIRELOG_OK, "append");
            CHECK(wirelog_session_finish_cold_input(s, "a") == WIRELOG_OK,
                "finish");
        }
        wirelog_session_destroy(s);
    }
#ifdef _WIN32
    (void)_rmdir(dir);
#else
    (void)rmdir(dir);
#endif
    wirelog_program_free(prog);
}

#ifndef _WIN32
static bool
destroy_from_visit(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    (void)lanes;
    (void)ncols;
    wirelog_session_destroy(user_data);
    return true;
}

/* Destroying the visited session from its callback aborts instead of
 * waiting forever for the reservation the visit holds. */
static void
test_destroy_from_visit_aborts(void)
{
    fflush(NULL);
    pid_t pid = fork();
    CHECK(pid >= 0, "fork");
    if (pid == 0) {
        wirelog_program_t *prog = parse(EDB_HEAD_SRC);
        wirelog_session_t *s = open_session(prog, 1);
        uint64_t visited = 0;
        bool complete = false;
        int64_t v = 1;
        alarm(30);
        if (freopen("/dev/null", "w", stderr) == NULL)
            _exit(3);
        if (wirelog_session_insert(s, "e", &v, 1, 1) != WIRELOG_OK)
            _exit(4);
        (void)wirelog_session_source_visit(s, "e", 1, ALL,
            destroy_from_visit, s, &visited, &complete);
        _exit(0);
    }
    if (pid > 0) {
        int status = 0;
        CHECK(waitpid(pid, &status, 0) == pid, "waitpid");
        CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT,
            "destroy from the callback aborts (status %d)", status);
    }
}

static bool
easy_close_from_visit(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    (void)lanes;
    (void)ncols;
    wirelog_easy_close(user_data);
    return true;
}

/* The easy facade's close destroys the session first, so closing the
 * visited session from its callback aborts the same way. */
static void
test_easy_close_from_visit_aborts(void)
{
    fflush(NULL);
    pid_t pid = fork();
    CHECK(pid >= 0, "fork");
    if (pid == 0) {
        wirelog_easy_session_t *e = NULL;
        uint64_t visited = 0;
        bool complete = false;
        int64_t v = 1;
        /* Below meson's 30 s default, so a hang fails this check. */
        alarm(20);
        if (freopen("/dev/null", "w", stderr) == NULL)
            _exit(3);
        if (wirelog_easy_open(EDB_HEAD_SRC, &e) != WIRELOG_OK || !e)
            _exit(4);
        if (wirelog_easy_insert(e, "e", &v, 1) != WIRELOG_OK)
            _exit(5);
        (void)wirelog_easy_source_visit(e, "e", 1, ALL,
            easy_close_from_visit, e, &visited, &complete);
        _exit(0);
    }
    if (pid > 0) {
        int status = 0;
        CHECK(waitpid(pid, &status, 0) == pid, "waitpid");
        CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT,
            "easy close from the callback aborts (status %d)", status);
    }
}
#endif

int
main(void)
{
    test_edb_and_head(1);
    test_edb_and_head(2);
    test_pending_stays_pending();
    test_mixed_widths();
    test_empty();
    test_stop_and_limit();
    test_errors();
    test_busy_from_callbacks();
    test_reentry();
    test_nested_sessions();
    test_cold_reentry();
#ifndef _WIN32
    test_destroy_from_visit_aborts();
    test_easy_close_from_visit_aborts();
#endif
    if (failures) {
        fprintf(stderr, "%d check(s) failed\n", failures);
        return 1;
    }
    puts("source visit: all checks passed");
    return 0;
}
