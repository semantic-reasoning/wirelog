/*
 * wirelog_session_step() reports a typed delta failure for the step that
 * failed, not for every later step (#2345).
 *
 * A typed delta is delivered through a layout that typed_emit() allocates.
 * When that allocation fails the step returns WIRELOG_ERR_EXEC.  The flag
 * recording it was never cleared by a later step, so every following
 * successful step also returned WIRELOG_ERR_EXEC.
 *
 * A step or typed snapshot called from a typed delta callback is refused,
 * and the refused call must not clear the failure the running step has
 * already recorded.  A typed callback registration from a delta callback is
 * accepted, and must not clear it either (both found in #2487).
 *
 * Linux only: the failure is injected with -Wl,--wrap=calloc.
 */

#include "../wirelog/wirelog-advanced.h"

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

#ifdef __linux__
void *__real_calloc(size_t count, size_t size);

/* Armed from inside the typed callback: the next one-column layout array
 * typed_emit() allocates for the following delta fails. */
static bool fail_next_layout;
static unsigned failed_layouts;

void *
__wrap_calloc(size_t count, size_t size)
{
    if (fail_next_layout && count == 1 && size == sizeof(uint32_t)) {
        fail_next_layout = false;
        failed_layouts++;
        return NULL;
    }
    return __real_calloc(count, size);
}

static unsigned deltas;
static bool arm_on_first;
static bool nest_after_failure;
static unsigned nest_fail_base;
static wirelog_session_t *nest_session;
static wirelog_error_t nested_step_rc = WIRELOG_OK;
static wirelog_error_t nested_snapshot_rc = WIRELOG_OK;
static unsigned nested_rows;
static bool register_after_failure;
static wirelog_error_t nested_register_rc = WIRELOG_ERR_EXEC;

static void
nested_row(const char *relation, const wirelog_typed_row_v1_t *row,
    int32_t diff, void *data)
{
    (void)relation;
    (void)row;
    (void)diff;
    (void)data;
    nested_rows++;
}

static void
typed_delta(const char *relation, const wirelog_typed_row_v1_t *row,
    int32_t diff, void *data)
{
    (void)relation;
    (void)row;
    (void)diff;
    (void)data;
    if (deltas++ == 0 && arm_on_first)
        fail_next_layout = true;
    /* First delta delivered after the failed one: call the refused
     * operations once each. */
    if (nest_after_failure && failed_layouts > nest_fail_base) {
        nest_after_failure = false;
        nested_snapshot_rc = wirelog_session_snapshot_typed(nest_session,
                nested_row, NULL);
        nested_step_rc = wirelog_session_step(nest_session);
    }
    /* Same, re-registering this callback, which the session accepts. */
    if (register_after_failure && failed_layouts > nest_fail_base) {
        register_after_failure = false;
        nested_register_rc = wirelog_session_set_typed_delta_cb(nest_session,
                typed_delta, NULL);
    }
}

int
main(void)
{
    wirelog_error_t err = WIRELOG_OK;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl a(x:int64)\n.decl b(x:int64)\nb(X) :- a(X).\n", &err);
    CHECK(program && err == WIRELOG_OK);
    wirelog_session_t *s = NULL;
    CHECK(wirelog_session_create(program, WIRELOG_BACKEND_DEFAULT, 1, &s)
        == WIRELOG_OK && s);
    CHECK(wirelog_session_set_typed_delta_cb(s, typed_delta, NULL)
        == WIRELOG_OK);

    /* A step whose second typed delta cannot be delivered fails ... */
    int64_t rows[] = { 1, 2 };
    CHECK(wirelog_session_insert(s, "a", rows, 2, 1) == WIRELOG_OK);
    arm_on_first = true;
    CHECK(wirelog_session_step(s) == WIRELOG_ERR_EXEC);
    arm_on_first = false;
    /* The undeliverable delta suppressed its callback. */
    CHECK(failed_layouts == 1 && !fail_next_layout && deltas == 1);

    /* ... and the next step, whose deltas are all delivered, succeeds. */
    int64_t more = 3;
    CHECK(wirelog_session_insert(s, "a", &more, 1, 1) == WIRELOG_OK);
    deltas = 0;
    CHECK(wirelog_session_step(s) == WIRELOG_OK);
    CHECK(deltas >= 1 && failed_layouts == 1);

    /* A failed delta followed by refused nested calls still fails the
     * running step. */
    int64_t three[] = { 10, 11, 12 };
    CHECK(wirelog_session_insert(s, "a", three, 3, 1) == WIRELOG_OK);
    deltas = 0;
    nest_session = s;
    nest_fail_base = failed_layouts;
    arm_on_first = true;
    nest_after_failure = true;
    wirelog_error_t outer = wirelog_session_step(s);
    arm_on_first = false;
    CHECK(failed_layouts == 2 && !nest_after_failure);
    CHECK(nested_snapshot_rc != WIRELOG_OK && nested_step_rc != WIRELOG_OK);
    CHECK(nested_rows == 0);
    CHECK(outer == WIRELOG_ERR_EXEC);

    /* Positive control: the same calls succeed once the step returned. */
    nested_rows = 0;
    CHECK(wirelog_session_snapshot_typed(s, nested_row, NULL) == WIRELOG_OK);
    CHECK(nested_rows > 0);
    CHECK(wirelog_session_step(s) == WIRELOG_OK);

    /* An accepted registration from the next delta's callback still leaves
     * the running step failed. */
    int64_t four[] = { 20, 21, 22 };
    CHECK(wirelog_session_insert(s, "a", four, 3, 1) == WIRELOG_OK);
    deltas = 0;
    nest_fail_base = failed_layouts;
    arm_on_first = true;
    register_after_failure = true;
    outer = wirelog_session_step(s);
    arm_on_first = false;
    CHECK(failed_layouts == 3 && !register_after_failure);
    CHECK(nested_register_rc == WIRELOG_OK);
    CHECK(outer == WIRELOG_ERR_EXEC);

    /* The callback is still registered and the next step succeeds. */
    int64_t five = 30;
    CHECK(wirelog_session_insert(s, "a", &five, 1, 1) == WIRELOG_OK);
    deltas = 0;
    CHECK(wirelog_session_step(s) == WIRELOG_OK);
    CHECK(deltas >= 1 && failed_layouts == 3);

    wirelog_session_destroy(s);
    wirelog_program_free(program);
    puts("advanced typed step failure: the flag is per step");
    return 0;
}
#else
int
main(void)
{
    puts("SKIP: calloc wrapping needs GNU ld --wrap (Linux)");
    return 77;
}
#endif
