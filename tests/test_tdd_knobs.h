/*
 * test_tdd_knobs.h - Isolate a test from the TDD environment knobs
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * Tests that compare models across worker counts, or that require a stratum
 * to run on more than one worker, read the environment through the library.
 * A knob left in a developer's shell can make such a test fail, or make it
 * pass while comparing W=2 with W=2.  test_tdd_knobs_isolate() saves and
 * clears every knob in test_tdd_knob_names, and test_tdd_knobs_restore()
 * puts them back.
 *
 * The library reads most knobs on each evaluation, but caches
 * WIRELOG_TDD_CORRECTNESS_CHECK at the first snapshot.  Call
 * test_tdd_knobs_isolate() at the start of main(), before the first
 * session is created.
 *
 * On POSIX the including file must define _POSIX_C_SOURCE (200809L or
 * later) before its first include, for setenv(), unsetenv() and strdup().
 */

#ifndef WIRELOG_TEST_TDD_KNOBS_H
#define WIRELOG_TEST_TDD_KNOBS_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Portable setenv/unsetenv.  On Windows an empty value removes the
 * variable. */
static inline int
wl_test_setenv(const char *name, const char *value)
{
#ifdef _WIN32
    return _putenv_s(name, value ? value : "");
#else
    return setenv(name, value ? value : "", 1);
#endif
}

static inline int
wl_test_unsetenv(const char *name)
{
#ifdef _WIN32
    return _putenv_s(name, "");
#else
    return unsetenv(name);
#endif
}

static inline char *
wl_test_strdup(const char *s)
{
#ifdef _WIN32
    return _strdup(s);
#else
    return strdup(s);
#endif
}

static const char *const test_tdd_knob_names[] = {
    /* Worker width: cap or replace the worker counts a test asks for. */
    "WIRELOG_MAX_WORKERS",
    "WIRELOG_TDD_MIN_ROWS_PER_WORKER",
    "WIRELOG_TDD_MAX_ACTIVE_WORKERS",
    "WIRELOG_TDD_GLOBAL_READ_MAX_ACTIVE_WORKERS",
    "WIRELOG_TDD_REPLICATE_W1",
    /* Evaluation mode: change which strategy runs, or add a replay. */
    "WIRELOG_TDD_GLOBAL_READ",
    "WIRELOG_TDD_CORRECTNESS_CHECK",
    /* Log volume: write profile or decision lines to stderr. */
    "WIRELOG_TDD_STRATUM_PROFILE",
    "WIRELOG_TDD_DECISION_DEBUG",
    "WIRELOG_TDD_GLOBAL_READ_DEBUG",
};

#define TEST_TDD_KNOB_COUNT \
        (sizeof(test_tdd_knob_names) / sizeof(test_tdd_knob_names[0]))

typedef struct {
    char *saved[TEST_TDD_KNOB_COUNT];
    int was_set[TEST_TDD_KNOB_COUNT];
} test_tdd_knobs_t;

/* Restore every knob to its saved value, or unset it, and free the saved
 * copies.  Safe to call after a failed test_tdd_knobs_isolate(). */
static inline void
test_tdd_knobs_restore(test_tdd_knobs_t *k)
{
    for (size_t i = 0; i < TEST_TDD_KNOB_COUNT; i++) {
        if (k->was_set[i] && k->saved[i])
            wl_test_setenv(test_tdd_knob_names[i], k->saved[i]);
        else
            wl_test_unsetenv(test_tdd_knob_names[i]);
        free(k->saved[i]);
        k->saved[i] = NULL;
        k->was_set[i] = 0;
    }
}

/* Save and clear every knob, then set WIRELOG_TDD_MIN_ROWS_PER_WORKER to
 * min_rows unless it is NULL.  Returns 0, or -1 when a value could not be
 * saved or the environment could not be changed; the caller then calls
 * test_tdd_knobs_restore() and fails. */
static inline int
test_tdd_knobs_isolate(test_tdd_knobs_t *k, const char *min_rows)
{
    int rc = 0;
    memset(k, 0, sizeof(*k));
    for (size_t i = 0; i < TEST_TDD_KNOB_COUNT; i++) {
        const char *old = getenv(test_tdd_knob_names[i]);
        if (old) {
            k->saved[i] = wl_test_strdup(old);
            if (!k->saved[i])
                return -1;
            k->was_set[i] = 1;
        }
    }
    for (size_t i = 0; i < TEST_TDD_KNOB_COUNT; i++) {
        if (wl_test_unsetenv(test_tdd_knob_names[i]) != 0)
            rc = -1;
    }
    if (min_rows
        && wl_test_setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", min_rows) != 0)
        rc = -1;
    return rc;
}

#endif /* WIRELOG_TEST_TDD_KNOBS_H */
