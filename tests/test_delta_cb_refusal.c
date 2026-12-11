/*
 * test_delta_cb_refusal.c - A refused delta callback registration reports
 * the refusal and changes nothing (#2487).
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * The session refuses a delta callback registration made from a snapshot
 * callback.  The facades used to return WIRELOG_OK anyway, and the advanced
 * facade had already cleared or replaced its typed callback by then, so the
 * call half-applied.  Each case registers from inside a snapshot callback,
 * requires WIRELOG_ERR_EXEC, and requires the next step to reach the callback
 * that was registered before; a registration after the snapshot returns is
 * accepted.
 */

#include "../wirelog/wirelog-advanced.h"
#include "../wirelog/wirelog-easy.h"

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

static const char *const PROGRAM
    = ".decl a(x:int64)\n.decl b(x:int64)\nb(X) :- a(X).\n";

static unsigned plain_first, plain_second, typed_first, typed_second;

static void
on_plain_first(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (void)diff;
    (void)data;
    plain_first++;
}

static void
on_plain_second(const char *relation, const int64_t *row, uint32_t ncols,
    int32_t diff, void *data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (void)diff;
    (void)data;
    plain_second++;
}

static void
on_typed_first(const char *relation, const wirelog_typed_row_v1_t *row,
    int32_t diff, void *data)
{
    (void)relation;
    (void)row;
    (void)diff;
    (void)data;
    typed_first++;
}

static void
on_typed_second(const char *relation, const wirelog_typed_row_v1_t *row,
    int32_t diff, void *data)
{
    (void)relation;
    (void)row;
    (void)diff;
    (void)data;
    typed_second++;
}

typedef enum {
    SET_PLAIN,
    SET_TYPED,
    SET_TYPED_CLEAR,
    SET_EASY,
} set_kind_t;

typedef struct {
    set_kind_t kind;
    wirelog_session_t *session;
    wirelog_easy_session_t *easy;
    unsigned rows;
    wirelog_error_t status;
} attempt_t;

static void
register_from_snapshot(const char *relation, const int64_t *row,
    uint32_t ncols, void *data)
{
    attempt_t *a = data;

    (void)relation;
    (void)row;
    (void)ncols;
    if (a->rows++ != 0)
        return;
    switch (a->kind) {
    case SET_PLAIN:
        a->status = wirelog_session_set_delta_cb(a->session, on_plain_second,
                NULL);
        break;
    case SET_TYPED:
        a->status = wirelog_session_set_typed_delta_cb(a->session,
                on_typed_second, NULL);
        break;
    case SET_TYPED_CLEAR:
        a->status = wirelog_session_set_typed_delta_cb(a->session, NULL,
                NULL);
        break;
    case SET_EASY:
        a->status = wirelog_easy_set_delta_cb(a->easy, on_plain_second,
                NULL);
        break;
    }
}

static void
reset_counts(void)
{
    plain_first = plain_second = typed_first = typed_second = 0;
}

/* Insert one more row and step; the deltas reach whichever callback the
 * session holds. */
static void
advanced_step(wirelog_session_t *s, int64_t value)
{
    CHECK(wirelog_session_insert(s, "a", &value, 1, 1) == WIRELOG_OK);
    CHECK(wirelog_session_step(s) == WIRELOG_OK);
}

static void
advanced_case(set_kind_t kind, bool typed_before)
{
    wirelog_error_t err = WIRELOG_OK;
    wirelog_program_t *program = wirelog_parse_string(PROGRAM, &err);
    wirelog_session_t *s = NULL;

    CHECK(program && err == WIRELOG_OK);
    CHECK(wirelog_session_create(program, WIRELOG_BACKEND_DEFAULT, 1, &s)
        == WIRELOG_OK && s);
    if (typed_before)
        CHECK(wirelog_session_set_typed_delta_cb(s, on_typed_first, NULL)
            == WIRELOG_OK);
    else
        CHECK(wirelog_session_set_delta_cb(s, on_plain_first, NULL)
            == WIRELOG_OK);
    advanced_step(s, 1);

    attempt_t a = { kind, s, NULL, 0, WIRELOG_OK };
    CHECK(wirelog_session_snapshot(s, register_from_snapshot, &a)
        == WIRELOG_OK);
    CHECK(a.rows == 1 && a.status == WIRELOG_ERR_EXEC);

    /* The callback registered before the refusal still receives deltas. */
    reset_counts();
    advanced_step(s, 2);
    if (typed_before)
        CHECK(typed_first == 1 && plain_first == 0);
    else
        CHECK(plain_first == 1 && typed_first == 0);
    CHECK(plain_second == 0 && typed_second == 0);

    /* Positive control: the same registration outside a callback. */
    if (kind == SET_PLAIN)
        CHECK(wirelog_session_set_delta_cb(s, on_plain_second, NULL)
            == WIRELOG_OK);
    else if (kind == SET_TYPED)
        CHECK(wirelog_session_set_typed_delta_cb(s, on_typed_second, NULL)
            == WIRELOG_OK);
    else
        CHECK(wirelog_session_set_typed_delta_cb(s, NULL, NULL)
            == WIRELOG_OK);
    reset_counts();
    advanced_step(s, 3);
    CHECK(plain_first == 0 && typed_first == 0);
    CHECK(plain_second == (kind == SET_PLAIN ? 1u : 0u));
    CHECK(typed_second == (kind == SET_TYPED ? 1u : 0u));

    wirelog_session_destroy(s);
    wirelog_program_free(program);
}

static void
easy_case(void)
{
    wirelog_easy_session_t *s = NULL;

    CHECK(wirelog_easy_open(PROGRAM, &s) == WIRELOG_OK && s);
    CHECK(wirelog_easy_set_delta_cb(s, on_plain_first, NULL) == WIRELOG_OK);
    CHECK(wirelog_easy_insert(s, "a", (int64_t[]){ 1 }, 1) == WIRELOG_OK);
    CHECK(wirelog_easy_step(s) == WIRELOG_OK);

    attempt_t a = { SET_EASY, NULL, s, 0, WIRELOG_OK };
    CHECK(wirelog_easy_snapshot(s, "b", register_from_snapshot, &a)
        == WIRELOG_OK);
    CHECK(a.rows == 1 && a.status == WIRELOG_ERR_EXEC);

    reset_counts();
    CHECK(wirelog_easy_insert(s, "a", (int64_t[]){ 2 }, 1) == WIRELOG_OK);
    CHECK(wirelog_easy_step(s) == WIRELOG_OK);
    CHECK(plain_first == 1 && plain_second == 0);

    CHECK(wirelog_easy_set_delta_cb(s, on_plain_second, NULL) == WIRELOG_OK);
    reset_counts();
    CHECK(wirelog_easy_insert(s, "a", (int64_t[]){ 3 }, 1) == WIRELOG_OK);
    CHECK(wirelog_easy_step(s) == WIRELOG_OK);
    CHECK(plain_first == 0 && plain_second == 1);

    wirelog_easy_close(s);
}

int
main(void)
{
    advanced_case(SET_PLAIN, false);
    /* A refused plain registration must not clear the typed callback. */
    advanced_case(SET_PLAIN, true);
    advanced_case(SET_TYPED, false);
    advanced_case(SET_TYPED, true);
    advanced_case(SET_TYPED_CLEAR, true);
    easy_case();
    puts("delta callback refusal: reported, nothing changed");
    return 0;
}
