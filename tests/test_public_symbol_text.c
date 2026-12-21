/*
 * test_public_symbol_text.c - Public-header reverse symbol mapping tests (#2515)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 */

#include "wirelog/wirelog.h"
#include "wirelog/wirelog-advanced.h"
#include "wirelog/wirelog-easy.h"

#include "test_tmpdir.h"

#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(cond)                                                          \
        do {                                                                     \
            if (!(cond)) {                                                       \
                fprintf(stderr, "FAIL: %s:%d: %s\n", __FILE__, __LINE__, #cond); \
                exit(1);                                                         \
            }                                                                    \
        } while (0)

typedef struct {
    wirelog_easy_session_t *easy;
    wirelog_session_t *adv;
    const wirelog_intern_t *intern;
    bool seen_inline;
    bool seen_empty;
    bool seen_host;
    bool seen_csv;
    bool seen_cat;
    unsigned delta_calls;
    unsigned snapshot_calls;
    unsigned visit_calls;
} cb_ctx_t;

static void
check_id_matches(cb_ctx_t *ctx, int64_t id, const char *expected)
{
    const char *text = NULL;
    bool found = false;

    if (ctx->intern) {
        const char *direct = wirelog_intern_reverse(ctx->intern, id);
        CHECK(direct != NULL);
        CHECK(strcmp(direct, expected) == 0);
    }
    if (ctx->adv) {
        text = "stale";
        found = false;
        CHECK(wirelog_session_symbol_text(ctx->adv, id, &text, &found)
            == WIRELOG_SOURCE_QUERY_OK);
        CHECK(found);
        CHECK(text != NULL);
        CHECK(strcmp(text, expected) == 0);
    }
    if (ctx->easy) {
        text = "stale";
        found = false;
        CHECK(wirelog_easy_symbol_text(ctx->easy, id, &text, &found)
            == WIRELOG_SOURCE_QUERY_OK);
        CHECK(found);
        CHECK(text != NULL);
        CHECK(strcmp(text, expected) == 0);
    }
}

static void
record_decoded(cb_ctx_t *ctx, int64_t id)
{
    const char *text = NULL;
    bool found = false;

    if (ctx->adv) {
        CHECK(wirelog_session_symbol_text(ctx->adv, id, &text, &found)
            == WIRELOG_SOURCE_QUERY_OK);
        CHECK(found && text != NULL);
    } else {
        CHECK(wirelog_easy_symbol_text(ctx->easy, id, &text, &found)
            == WIRELOG_SOURCE_QUERY_OK);
        CHECK(found && text != NULL);
    }

    if (ctx->intern) {
        const char *direct = wirelog_intern_reverse(ctx->intern, id);
        CHECK(direct != NULL && strcmp(direct, text) == 0);
    }

    if (strcmp(text, "x") == 0)
        ctx->seen_inline = true;
    else if (strcmp(text, "") == 0)
        ctx->seen_empty = true;
    else if (strcmp(text, "host_val") == 0)
        ctx->seen_host = true;
    else if (strcmp(text, "csv_val") == 0)
        ctx->seen_csv = true;
    else if (strcmp(text, "x!") == 0)
        ctx->seen_cat = true;
}

static void
on_delta(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *user_data)
{
    cb_ctx_t *ctx = user_data;
    (void)relation;
    if (diff > 0 && ncols == 1) {
        ctx->delta_calls++;
        record_decoded(ctx, row[0]);
    }
}

static void
on_snapshot(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    cb_ctx_t *ctx = user_data;
    (void)relation;
    if (ncols == 1) {
        ctx->snapshot_calls++;
        record_decoded(ctx, row[0]);
    }
}

static bool
on_visit(const int64_t *lanes, uint32_t ncols, void *user_data)
{
    cb_ctx_t *ctx = user_data;
    if (ncols == 1) {
        ctx->visit_calls++;
        record_decoded(ctx, lanes[0]);
    }
    return true;
}

static void
check_invalid_and_missing(wirelog_session_t *adv, wirelog_easy_session_t *easy,
    const wirelog_intern_t *intern)
{
    const char *text = "sentinel";
    bool found = true;

    /* wirelog_intern_reverse negative / unknown / NULL */
    CHECK(wirelog_intern_reverse(NULL, 0) == NULL);
    CHECK(wirelog_intern_reverse(intern, -1) == NULL);
    CHECK(wirelog_intern_reverse(intern, INT64_MIN) == NULL);
    CHECK(wirelog_intern_reverse(intern, 999999) == NULL);
    CHECK(wirelog_intern_reverse(intern, (int64_t)UINT32_MAX + 1) == NULL);
    CHECK(wirelog_intern_reverse(intern, INT64_MAX) == NULL);

    /* wirelog_session_symbol_text invalid arguments and output resets */
    CHECK(wirelog_session_symbol_text(NULL, 0, &text, &found)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT);
    CHECK(text == NULL && !found);

    text = "sentinel";
    found = true;
    CHECK(wirelog_session_symbol_text(adv, 0, NULL, &found)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT);
    CHECK(!found);

    text = "sentinel";
    CHECK(wirelog_session_symbol_text(adv, 0, &text, NULL)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT);
    CHECK(text == NULL);

    /* Out-of-range / negative on valid session */
    const int64_t bad_ids[] = {
        -1, INT64_MIN, 999999, (int64_t)UINT32_MAX + 1, INT64_MAX
    };
    for (size_t i = 0; i < sizeof(bad_ids) / sizeof(bad_ids[0]); i++) {
        text = "sentinel";
        found = true;
        CHECK(wirelog_session_symbol_text(adv, bad_ids[i], &text, &found)
            == WIRELOG_SOURCE_QUERY_OK);
        CHECK(text == NULL && !found);

        text = "sentinel";
        found = true;
        CHECK(wirelog_easy_symbol_text(easy, bad_ids[i], &text, &found)
            == WIRELOG_SOURCE_QUERY_OK);
        CHECK(text == NULL && !found);
    }

    /* wirelog_easy_symbol_text invalid arguments */
    text = "sentinel";
    found = true;
    CHECK(wirelog_easy_symbol_text(NULL, 0, &text, &found)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT);
    CHECK(text == NULL && !found);

    text = "sentinel";
    found = true;
    CHECK(wirelog_easy_symbol_text(easy, 0, NULL, &found)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT);
    CHECK(!found);

    text = "sentinel";
    CHECK(wirelog_easy_symbol_text(easy, 0, &text, NULL)
        == WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT);
    CHECK(text == NULL);
}

static void
write_csv_fixture(char *path, size_t path_cap)
{
    test_tmppath(path, path_cap, "wirelog_2515_csv.csv");
    FILE *fp = fopen(path, "w");
    CHECK(fp != NULL);
    fputs("csv_val\n", fp);
    fclose(fp);
}

static void
test_easy_facade(const char *csv_path)
{
    const char *src =
        ".decl s(a: symbol)\n"
        "s(\"x\").\n"
        "s(\"\").\n"
        ".decl h(a: symbol)\n"
        ".decl u(a: symbol)\n"
        "u(cat(X, \"!\")) :- s(X).\n"
        ".decl t(a: symbol)\n"
        "t(X) :- s(X).\n"
        "t(X) :- h(X).\n";
    (void)csv_path;

    wirelog_easy_session_t *s = NULL;
    CHECK(wirelog_easy_open(src, &s) == WIRELOG_OK && s != NULL);

    cb_ctx_t ctx = { 0 };
    ctx.easy = s;
    CHECK(wirelog_easy_set_delta_cb(s, on_delta, &ctx) == WIRELOG_OK);

    /* Calling symbol_text before step() does not trigger evaluation or intern. */
    const char *text = NULL;
    bool found = false;
    CHECK(wirelog_easy_symbol_text(s, 999999, &text, &found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(text == NULL && !found);
    CHECK(ctx.delta_calls == 0);

    /* Empty string is interned (distinct from not found). */
    int64_t empty_id = -1;
    bool empty_found = false;
    CHECK(wirelog_easy_lookup_symbol(s, "", &empty_id, &empty_found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(empty_found && empty_id >= 0);
    check_id_matches(&ctx, empty_id, "");

    /* Host insert via wirelog_easy_intern + wirelog_easy_insert. */
    int64_t host_id = wirelog_easy_intern(s, "host_val");
    CHECK(host_id >= 0);
    CHECK(wirelog_easy_insert(s, "h", &host_id, 1) == WIRELOG_OK);
    check_id_matches(&ctx, host_id, "host_val");

    /* Evaluate -> triggers delta callback which decodes inside callback. */
    CHECK(wirelog_easy_step(s) == WIRELOG_OK);
    CHECK(ctx.delta_calls > 0);
    CHECK(ctx.seen_inline && ctx.seen_empty && ctx.seen_host && ctx.seen_cat);

    /* Engine-created string ("x!") is now resolvable directly too. */
    int64_t cat_id = -1;
    bool cat_found = false;
    CHECK(wirelog_easy_lookup_symbol(s, "x!", &cat_id, &cat_found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(cat_found && cat_id >= 0);
    check_id_matches(&ctx, cat_id, "x!");

    /* Snapshot callback decodes all rows including cat(). */
    ctx.seen_inline = ctx.seen_empty = ctx.seen_host = ctx.seen_cat = false;
    CHECK(wirelog_easy_snapshot(s, "t", on_snapshot, &ctx) == WIRELOG_OK);
    CHECK(wirelog_easy_snapshot(s, "u", on_snapshot, &ctx) == WIRELOG_OK);
    CHECK(ctx.snapshot_calls > 0);
    CHECK(ctx.seen_inline && ctx.seen_empty && ctx.seen_host && ctx.seen_cat);

    /* Source-visit callback decodes host-inserted rows without BUSY refusal. */
    ctx.seen_host = false;
    uint64_t visited = 0;
    bool complete = false;
    CHECK(wirelog_easy_source_visit(s, "h", 1, 100, on_visit, &ctx,
        &visited, &complete) == WIRELOG_SOURCE_QUERY_OK);
    CHECK(complete && visited == 1 && ctx.visit_calls == 1 && ctx.seen_host);

    /* Clear delta cb before close. */
    CHECK(wirelog_easy_set_delta_cb(s, NULL, NULL) == WIRELOG_OK);
    wirelog_easy_close(s);
}

static void
test_advanced_and_program_apis(const char *csv_path)
{
    const char *src =
        ".decl s(a: symbol)\n"
        "s(\"x\").\n"
        "s(\"\").\n"
        ".decl h(a: symbol)\n"
        ".decl u(a: symbol)\n"
        "u(cat(X, \"!\")) :- s(X).\n"
        ".decl t(a: symbol)\n"
        "t(X) :- s(X).\n"
        "t(X) :- h(X).\n";
    (void)csv_path;

    wirelog_error_t err = WIRELOG_OK;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    CHECK(prog != NULL && err == WIRELOG_OK);

    const wirelog_intern_t *intern = wirelog_program_get_intern(prog);
    CHECK(intern != NULL);

    wirelog_session_t *sess = NULL;
    CHECK(wirelog_session_create(prog, WIRELOG_BACKEND_COLUMNAR, 1, &sess)
        == WIRELOG_OK && sess != NULL);

    /* Pair with an easy session for shared invalid/missing checks. */
    wirelog_easy_session_t *easy = NULL;
    CHECK(wirelog_easy_open(src, &easy) == WIRELOG_OK && easy != NULL);
    check_invalid_and_missing(sess, easy, intern);
    wirelog_easy_close(easy);

    cb_ctx_t ctx = { 0 };
    ctx.adv = sess;
    ctx.intern = intern;
    CHECK(wirelog_session_set_delta_cb(sess, on_delta, &ctx) == WIRELOG_OK);

    /* Before step(): unknown lookup neither interns nor triggers delta cb. */
    const char *text = NULL;
    bool found = false;
    CHECK(wirelog_session_symbol_text(sess, 999999, &text, &found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(text == NULL && !found);
    CHECK(wirelog_intern_reverse(intern, 999999) == NULL);
    CHECK(ctx.delta_calls == 0);

    /* Host insert via lookup/intern or program intern table? Use lookup for
     * inline/empty and step delta, then insert host_val via easy? Wait: for
     * advanced session, wirelog_easy_intern isn't applicable, so lookup inline
     * "x", "", and insert an existing/new id via CSV or inline, or test
     * wirelog_session_lookup_symbol + wirelog_session_insert. */
    int64_t x_id = -1;
    bool x_found = false;
    CHECK(wirelog_session_lookup_symbol(sess, "x", &x_id, &x_found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(x_found && x_id >= 0);
    check_id_matches(&ctx, x_id, "x");

    int64_t empty_id = -1;
    bool empty_found = false;
    CHECK(wirelog_session_lookup_symbol(sess, "", &empty_id, &empty_found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(empty_found && empty_id >= 0);
    check_id_matches(&ctx, empty_id, "");

    /* Insert x_id explicitly into h via wirelog_session_insert so source_visit
     * has a pure host row to inspect. */
    CHECK(wirelog_session_insert(sess, "h", &x_id, 1, 1) == WIRELOG_OK);

    /* Step -> triggers delta callback which decodes via both session_symbol_text
     * and wirelog_intern_reverse. */
    CHECK(wirelog_session_step(sess) == WIRELOG_OK);
    CHECK(ctx.delta_calls > 0);
    CHECK(ctx.seen_inline && ctx.seen_empty && ctx.seen_cat);

    /* Engine-created "x!" is resolvable via both wirelog_intern_reverse and
     * wirelog_session_symbol_text. */
    int64_t cat_id = -1;
    bool cat_found = false;
    CHECK(wirelog_session_lookup_symbol(sess, "x!", &cat_id, &cat_found)
        == WIRELOG_SOURCE_QUERY_OK);
    CHECK(cat_found && cat_id >= 0);
    check_id_matches(&ctx, cat_id, "x!");

    /* Snapshot callback decodes all rows including cat(). */
    ctx.seen_inline = ctx.seen_empty = ctx.seen_cat = false;
    CHECK(wirelog_session_snapshot(sess, on_snapshot, &ctx) == WIRELOG_OK);
    CHECK(ctx.snapshot_calls > 0);
    CHECK(ctx.seen_inline && ctx.seen_empty && ctx.seen_cat);

    /* Source-visit callback decodes host-inserted row without BUSY refusal. */
    ctx.seen_inline = false;
    uint64_t visited = 0;
    bool complete = false;
    CHECK(wirelog_session_source_visit(sess, "h", 1, 100, on_visit, &ctx,
        &visited, &complete) == WIRELOG_SOURCE_QUERY_OK);
    CHECK(complete && visited == 1 && ctx.visit_calls == 1
        && ctx.seen_inline);

    CHECK(wirelog_session_set_delta_cb(sess, NULL, NULL) == WIRELOG_OK);
    wirelog_session_destroy(sess);
    wirelog_program_free(prog);
}

static void
test_executor_csv_batch(const char *csv_path)
{
    const char *src =
        ".decl f(a: symbol)\n"
        ".decl g(a: symbol)\n"
        "g(X) :- f(X).\n"
        "g(cat(X, \"!\")) :- f(X).\n";
    wirelog_error_t err = WIRELOG_OK;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    CHECK(prog != NULL && err == WIRELOG_OK);
    CHECK(wirelog_optimize(prog, &err));

    wirelog_executor_t *exec = wirelog_executor_create(prog, &err);
    CHECK(exec != NULL && err == WIRELOG_OK);
    CHECK(wirelog_load_facts_from_csv(exec, "f", csv_path, &err));

    wirelog_result_t *res = wirelog_evaluate(exec, &err);
    CHECK(res != NULL && err == WIRELOG_OK);

    const wirelog_intern_t *intern = wirelog_program_get_intern(prog);
    CHECK(intern != NULL);
    const int64_t *rows = wirelog_result_get_relation(res, "g");
    uint64_t nrows = wirelog_result_relation_cardinality(res, "g");
    CHECK(rows != NULL && nrows == 2);

    bool seen_csv = false, seen_csv_cat = false;
    for (uint64_t i = 0; i < nrows; i++) {
        const char *text = wirelog_intern_reverse(intern, rows[i]);
        CHECK(text != NULL);
        if (strcmp(text, "csv_val") == 0)
            seen_csv = true;
        else if (strcmp(text, "csv_val!") == 0)
            seen_csv_cat = true;
    }
    CHECK(seen_csv && seen_csv_cat);

    wirelog_result_free(res);
    wirelog_executor_free(exec);
    wirelog_program_free(prog);
}

int
main(void)
{
    char csv_path[512];
    write_csv_fixture(csv_path, sizeof(csv_path));
    test_easy_facade(csv_path);
    test_advanced_and_program_apis(csv_path);
    test_executor_csv_batch(csv_path);
    remove(csv_path);
    printf("test_public_symbol_text: all assertions passed\n");
    return 0;
}
