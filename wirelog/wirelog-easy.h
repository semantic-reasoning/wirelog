/*
 * wirelog-easy.h - wirelog convenience facade (Issue #441)
 *
 * Copyright (C) CleverPlant
 * SPDX-License-Identifier: LGPL-3.0-or-later
 * Licensed under LGPL-3.0-or-later
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 3 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public
 * License along with this library.  If not, see
 * <https://www.gnu.org/licenses/lgpl-3.0.html>.
 */

/**
 * @file wirelog-easy.h
 * @brief Convenience facade API; one-call session lifecycle for embedders.
 */

#ifndef WIRELOG_WL_EASY_H
#define WIRELOG_WL_EASY_H

#include "wirelog/wirelog-export.h"

#ifdef __cplusplus
extern "C" {
#endif

#include "wirelog/wirelog.h"
#include "wirelog/wirelog-extension.h"
#include "wirelog/wirelog-types.h"

#include <stdbool.h>
#include <stdint.h>

/**
 * wirelog_easy_session_t:
 *
 * Opaque convenience handle that bundles parse, optimize, plan and session
 * lifecycle in a single object.  Use wirelog_easy_open() / wirelog_easy_close() to
 * manage instances.
 *
 * Thread safety:
 *   A wirelog_easy_session_t is NOT thread-safe.  Any two concurrent calls on the
 *   same session pointer — including read-only helpers like wirelog_easy_intern()
 *   or wirelog_easy_snapshot() — race on the underlying program, plan and
 *   session state.  Callers MUST serialize access (e.g. with an external
 *   mutex) if they share a session across threads.
 *
 *   Independent sessions created by separate wirelog_easy_open() calls may be
 *   used on different threads provided the caller does not share any
 *   derived state (rows, callback user_data, intern ids) between them.
 */
typedef struct wirelog_easy_session wirelog_easy_session_t;

/**
 * wirelog_easy_open_opts_t:
 *
 * Optional configuration for wirelog_easy_open_opts().  All fields are
 * optional; pass NULL for all defaults (equivalent to wirelog_easy_open).
 *
 * The struct is ABI-versioned via @size.  Callers MUST initialize it
 * with the WIRELOG_EASY_OPEN_OPTS_INIT macro (or assign
 * `.size = sizeof(wirelog_easy_open_opts_t)` explicitly) so future field
 * additions remain ABI-safe.  Older callers may pass the size of the
 * prefix they know; fields appended after that prefix are ignored.
 *
 * @size:         Number of bytes in the initialized options prefix.  It must
 *                cover the fields the caller supplies; appended fields are
 *                ignored when they fall outside this prefix.  REQUIRED.
 *                Use WIRELOG_EASY_OPEN_OPTS_INIT.
 * @num_workers:  Number of worker threads for the underlying session.
 *                0 (the default) is permanently mapped to 1; do not
 *                rely on a different default in future releases.
 * @eager_build:  If true, force plan + session build before
 *                wirelog_easy_open_opts() returns, so parse/plan/session
 *                errors surface synchronously.  If false (default),
 *                the build is deferred until the first
 *                insert/remove/step/set_delta_cb/snapshot call
 *                (legacy wirelog_easy_open behavior).
 * @_reserved:    Reserved for future use; must be NULL.  Non-NULL
 *                returns WIRELOG_ERR_EXEC.
 * @extension_snapshot: Optional immutable scalar-addon snapshot.  When the
 *                field is present in @size and non-NULL, the easy session
 *                retains its own reference until wirelog_easy_close().  The
 *                caller retains ownership of its reference and may release
 *                it immediately after wirelog_easy_open_opts() returns.
 *
 * Lifetime: opts is read once during wirelog_easy_open_opts() and may be
 * freed by the caller immediately after the call returns.
 */
typedef struct {
    uint32_t size;
    uint32_t num_workers;
    bool eager_build;
    const void *_reserved;
    wirelog_extension_snapshot_t *extension_snapshot;
} wirelog_easy_open_opts_t;

#define WIRELOG_EASY_OPEN_OPTS_INIT \
        { .size = sizeof(wirelog_easy_open_opts_t), \
          .num_workers = 0, \
          .eager_build = false, \
          ._reserved = NULL, \
          .extension_snapshot = NULL }

/**
 * wirelog_easy_open_opts:
 * @dl_src: Datalog source text (must not be NULL).
 * @opts:   Optional configuration (may be NULL → defaults).  If
 *          non-NULL, must have @size set to
 *          at least the size of the fields known by the caller (use
 *          WIRELOG_EASY_OPEN_OPTS_INIT).  Appended fields are read only when
 *          covered by @size.
 * @out:    (out) Receives the new session handle on success.
 *
 * Same contract as wirelog_easy_open() but with optional configuration.
 * wirelog_easy_open(dl, out) is equivalent to
 * wirelog_easy_open_opts(dl, NULL, out).
 *
 * Error codes (in addition to wirelog_easy_open's):
 *   WIRELOG_ERR_EXEC      - opts->size too small / opts->_reserved non-NULL
 *   WIRELOG_ERR_INVALID_IR - eager_build set and plan generation failed
 *   WIRELOG_ERR_MEMORY    - eager_build set and allocation failed
 *   WIRELOG_ERR_MEMORY_BUDGET - the configured memory budget denied admission
 *
 * Returns: WIRELOG_OK on success; *out set to NULL on any error.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_open_opts(const char *dl_src,
    const wirelog_easy_open_opts_t *opts,
    wirelog_easy_session_t **out);

/**
 * wirelog_easy_open:
 * @dl_src: Datalog source text (must not be NULL).
 * @out:    (out) Receives the new session handle on success.
 *
 * Parse @dl_src, run the standard optimizer pipeline, and return a session
 * handle.  The execution plan and underlying session are
 * built lazily on the first call to wirelog_easy_insert/remove/step/set_delta_cb.
 * Symbol interning via wirelog_easy_intern() may happen before or after that
 * first step-class call; the intern table is shared through the whole
 * session lifetime.
 *
 * Inline `.dl` facts (e.g. `edge("a", "b").`) are seeded into the session
 * as base rows at first lazy build, before any host delta callback can be
 * installed.  Snapshots and IDB derivations therefore observe them.  Host
 * inserts of the same row add a second multiplicity (z-set semantics): a
 * subsequent wirelog_easy_remove() decrements one multiplicity, so a host that
 * mirrors a static fact and later retracts must mirror the retract too.
 * When a relation is also a rule head, an input row in it -- an inline fact
 * or a host row -- appears to rules and snapshots once, however many times
 * it was inserted and whether or not a rule also derives it.  The copies
 * only decide how many removals it takes to retract the input row.
 * Hosts that need to know which rows are already present from the source
 * can read them via wirelog_program_get_facts().
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_PARSE on parse failure,
 * WIRELOG_ERR_MEMORY on allocation failure, WIRELOG_ERR_MEMORY_BUDGET when
 * the configured memory budget denies admission, or another wirelog_error_t
 * on other failure modes.  *out is set to NULL on error.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_open(const char *dl_src, wirelog_easy_session_t **out);

/**
 * wirelog_easy_close:
 * @s: Session to free (NULL-safe).
 *
 * Release the session, plan, program, and intern table in the correct order.
 */
WIRELOG_API void
wirelog_easy_close(wirelog_easy_session_t *s);

/**
 * wirelog_easy_intern:
 * @s:   Open session (must not be NULL).
 * @sym: Symbol to intern (must not be NULL).
 *
 * Intern @sym into the program's intern table and return its id.  May be
 * called at any point in a session's lifetime — before or after the plan
 * has been built — because the program's intern table is aliased through
 * the plan and session, so a new id is immediately visible to any running
 * backend.  Calling this function repeatedly for the same string returns
 * the same id, so symbol ids remain stable across the run regardless of
 * call ordering.
 *
 * Returns: non-negative ID on success, -1 on NULL args or internal error.
 */
WIRELOG_API int64_t
wirelog_easy_intern(wirelog_easy_session_t *s, const char *sym);

/**
 * wirelog_easy_make_compound:
 * @s:          Open wirelog_easy session.
 * @functor:    Compound functor name, e.g. "metadata".
 * @arity:      Number of compound arguments.
 * @args:       Row values for arg0..arg{arity-1}.
 * @handle_out: (out) Receives a session-local compound handle.
 *
 * Allocate a handle-backed side-tier compound in the session-local compound
 * arena and insert its side-relation row (`__compound_<functor>_<arity>`).
 * The returned handle is valid only for this session.  Callers that rotate
 * sessions must persist source-level argument values and rebuild handles in
 * the fresh session; do not persist handles across `wirelog_easy_open()` calls.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_COMPOUND_SATURATED when the arena
 * refuses allocation after epoch saturation, WIRELOG_ERR_COMPOUND_BUSY when it
 * is temporarily frozen, WIRELOG_ERR_MEMORY for allocation failure,
 * WIRELOG_ERR_MEMORY_BUDGET on a governed admission denial, or
 * WIRELOG_ERR_EXEC for invalid arguments, plan/session build failure,
 * side-relation registration failure, or insertion failure.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_make_compound(wirelog_easy_session_t *s, const char *functor,
    uint32_t arity, const wirelog_compound_arg_t *args, uint64_t *handle_out);

/**
 * wirelog_easy_insert:
 * @s:        Open session.
 * @relation: Relation name (must not be NULL).
 * @row:      Row of @ncols int64_t values.
 * @ncols:    Number of columns.
 *
 * Insert a single row into @relation, lazily building the plan and session
 * on first call.
 *
 * Returns: WIRELOG_OK on success; a plan/session build error if lazy
 * initialization fails; WIRELOG_ERR_MEMORY on allocation failure;
 * WIRELOG_ERR_MEMORY_BUDGET on a governed admission denial; or
 * WIRELOG_ERR_EXEC on another mutation failure.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_insert(wirelog_easy_session_t *s, const char *relation,
    const int64_t *row,
    uint32_t ncols);

/**
 * wirelog_easy_remove:
 * @s:        Open session.
 * @relation: Relation name (must not be NULL).
 * @row:      Row of @ncols int64_t values.
 * @ncols:    Number of columns.
 *
 * Remove a single row from @relation.
 *
 * Returns: WIRELOG_OK on success; a plan/session build error if lazy
 * initialization fails; WIRELOG_ERR_MEMORY on allocation failure;
 * WIRELOG_ERR_MEMORY_BUDGET on a governed admission denial; or
 * WIRELOG_ERR_EXEC on another mutation failure.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_remove(wirelog_easy_session_t *s, const char *relation,
    const int64_t *row,
    uint32_t ncols);

/**
 * wirelog_easy_insert_sym:
 * @s:        Open session.
 * @relation: Relation name.
 * @...:      NULL-terminated list of (const char *) symbols, max 16.
 *
 * Variadic helper that interns each symbol then inserts the resulting row.
 *
 * Returns the same result as wirelog_easy_insert().  A failure to intern a
 * symbol is WIRELOG_ERR_MEMORY_BUDGET on a governed admission denial,
 * WIRELOG_ERR_MEMORY on allocation failure, or WIRELOG_ERR_EXEC otherwise.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_insert_sym(wirelog_easy_session_t *s, const char *relation, ...);

/**
 * wirelog_easy_remove_sym:
 *
 * Variadic counterpart of wirelog_easy_insert_sym for retraction.
 *
 * Returns the same result as wirelog_easy_remove().  A failure to intern a
 * symbol is WIRELOG_ERR_MEMORY_BUDGET on a governed admission denial,
 * WIRELOG_ERR_MEMORY on allocation failure, or WIRELOG_ERR_EXEC otherwise.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_remove_sym(wirelog_easy_session_t *s, const char *relation, ...);

/**
 * wirelog_easy_step:
 * @s: Open session.
 *
 * Advance the session by one step, lazily building the plan if needed.
 *
 * With a delta callback installed (wirelog_easy_set_delta_cb()) a step is
 * incremental and reports to the callback the set difference between the
 * model it derives and the one the last step or snapshot that evaluated
 * left.  The input rows of a relation that is also a rule head belong to
 * that model like its derived rows: an inline fact there, or a host row
 * inserted into it, is reported as +1 by the step that first adds it, and a
 * host removal of such a row as -1 once neither a rule nor another inserted
 * copy still holds it.  Without one a step
 * is a full re-evaluation: when anything was inserted or removed since the
 * last step or snapshot that evaluated, it discards the derived rows and
 * re-derives every rule, keeping the input rows of a relation that is also
 * a rule head.  Either way a step with nothing pending does no evaluation.
 *
 * If the evaluation reaches the fixed-point iteration limit, the step
 * reports no difference to the delta callback and returns
 * WIRELOG_ERR_ITERATION_LIMIT.  The input stays pending, so the next step or
 * snapshot evaluates again; the limit is fixed, so with the same input it is
 * reached again: remove input first.  The callback's baseline is given up at
 * the limit: on a session that had completed an evaluation, the step that
 * next completes reports no difference, and the step after it reports from
 * that model; on a first evaluation it reports the whole model.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_ITERATION_LIMIT as above,
 * WIRELOG_ERR_EXEC on failure.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_step(wirelog_easy_session_t *s);

/**
 * wirelog_easy_set_delta_cb:
 * @s:         Open session.
 * @cb:        Delta callback (may be NULL to clear).
 * @user_data: Opaque user data passed back to @cb.
 *
 * Register a delta callback.  This eagerly builds the plan and underlying
 * session (lazy-init path), which may fail; the return value propagates
 * that error to the caller.  Symbol interning via wirelog_easy_intern() may
 * happen before OR after this call.  Clearing the callback (a NULL @cb)
 * keeps the inserts and removals made while it was installed and not yet
 * evaluated: the next snapshot or step evaluates them as it would in a
 * session that never had a callback.
 *
 * The session refuses a registration made from a snapshot callback; that
 * call returns WIRELOG_ERR_EXEC and leaves the previous callback registered.
 *
 * Returns: WIRELOG_OK on success, or a wirelog_error_t describing the
 * plan/session build failure.  A NULL @s or a refused registration returns
 * WIRELOG_ERR_EXEC.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_set_delta_cb(wirelog_easy_session_t *s, wirelog_on_delta_fn cb,
    void *user_data);

/**
 * wirelog_easy_print_delta:
 * @relation:  Relation name from a delta event.
 * @row:       Row of @ncols int64_t values.
 * @ncols:     Number of columns.
 * @diff:      +1 (insertion) or -1 (removal).
 * @user_data: MUST be a wirelog_easy_session_t* (not the program intern).
 *
 * Convenience delta callback that prints "+" / "-" followed by the relation
 * and the columns formatted according to the parsed schema.  STRING columns
 * are reverse-interned; integer/bool columns are printed as %PRId64.  A
 * STRING column whose id the intern table cannot reverse (for example a
 * value inserted by the host that was never interned) is printed as a
 * bare, unquoted integer, and a line naming the relation, column and id is
 * written to stderr after the row.  A resolved string is always printed
 * quoted.
 */
WIRELOG_API void
wirelog_easy_print_delta(const char *relation, const int64_t *row,
    uint32_t ncols,
    int32_t diff, void *user_data);

/**
 * wirelog_easy_banner:
 * @label: Section label.
 *
 * Print a small "=== @label ===" banner used by examples.
 */
WIRELOG_API void
wirelog_easy_banner(const char *label);

/**
 * wirelog_easy_snapshot:
 * @s:         Open session.
 * @relation:  Relation to filter on (must not be NULL).
 * @cb:        Callback invoked once per matching tuple.
 * @user_data: Opaque user data passed back to @cb.
 *
 * Take a snapshot of the current state and forward only tuples whose
 * relation name matches @relation to @cb.
 *
 * wirelog_easy_snapshot() evaluates when input is pending: if anything was
 * inserted or removed since the last evaluation, it evaluates before it
 * emits.  After a completed wirelog_easy_step() with nothing inserted or
 * removed since, it emits the model that step left without evaluating
 * again, so a snapshot may follow a step on the same session.
 *
 * If an evaluation in this call reaches the fixed-point iteration limit, the
 * call forwards no tuples, of any relation, and returns
 * WIRELOG_ERR_ITERATION_LIMIT; this holds even for a relation that was
 * complete before the limit was reached.  The input stays pending, so the
 * next snapshot or step evaluates again.  The limit is fixed, so with the
 * same input it is reached again: remove input first.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_ITERATION_LIMIT as above,
 * WIRELOG_ERR_EXEC on failure.
 */
WIRELOG_API wirelog_error_t
wirelog_easy_snapshot(wirelog_easy_session_t *s, const char *relation,
    wirelog_on_tuple_fn cb,
    void *user_data);

/*
 * Host source inspection (Issue #2321, WIRELOG_SOURCE_QUERY_VERSION 1; the
 * visit call, Issue #2487, needs version 2).
 *
 * The easy counterparts of wirelog_session_source_count(),
 * wirelog_session_source_key_exists(), wirelog_session_source_validate(),
 * wirelog_session_source_visit() and wirelog_session_lookup_symbol() in
 * <wirelog/wirelog-advanced.h>, with the same source, origin, admission,
 * precedence, work, value and visit contract documented there.  In short:
 * they report what the host inserted with wirelog_easy_insert() (or
 * _insert_sym()) and has not removed -- a rule head's host input, never its
 * derived rows -- without evaluating, interning or invoking any callback but
 * the visit's own; relations with inline facts in the program, schemas other
 * than scalar `int64` / `symbol` / `string`, and names starting with `$` or
 * `__` are refused; @max_rows bounds the rows examined; and every non-OK
 * status leaves the outputs reset and is never absence, apart from a visit's
 * count of the callbacks that ran.
 *
 * Easy-specific behaviour:
 *
 * - These calls never build the lazy session.  Before the first call that
 *   builds it (insert, remove, step, snapshot, set_delta_cb, make_compound,
 *   or an eager open), nothing has been loaded: a supported relation answers
 *   count 0 / exists false after full validation, and lookup reads the
 *   program's intern table.  Inline facts, even on other relations, are not
 *   loaded by inspecting.
 * - If that lazy build failed (plan, session creation or inline-fact load),
 *   every inspection call answers WIRELOG_SOURCE_QUERY_INITIALIZATION_FAILED
 *   until a later building call succeeds.  Inspection never retries the
 *   build and never clears that state itself; arguments it rejects first are
 *   still INVALID_ARGUMENT.
 * - STRING lanes are IDs from wirelog_easy_intern() or
 *   wirelog_easy_lookup_symbol(); lookup does not intern.
 * - A visit of a session not yet built completes with no callback after full
 *   validation and leaves it unbuilt.  On a built session, the easy insert,
 *   remove, their _sym variants, step, snapshot, set_delta_cb and
 *   make_compound are refused from inside the visit callback, and
 *   wirelog_easy_close() on it aborts the process.  A refused _sym call may
 *   already have interned its symbols.  wirelog_easy_intern() stays
 *   available there: it changes no source row, and existing IDs keep their
 *   values.
 */

/**
 * wirelog_easy_source_count:
 * @s:         Open session.
 * @relation:  Relation name.
 * @tuple:     Exactly @ncols lanes.
 * @ncols:     The relation's declared width.
 * @max_rows:  Maximum source rows to examine.
 * @out_count: (out) Source occurrences equal to @tuple; reset to 0 on
 *             entry, meaningful only on WIRELOG_SOURCE_QUERY_OK.
 *
 * Count host source occurrences of @tuple; see the section comment above.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_easy_source_count(wirelog_easy_session_t *s, const char *relation,
    const int64_t *tuple, uint32_t ncols, uint64_t max_rows,
    uint64_t *out_count);

/**
 * wirelog_easy_source_key_exists:
 * @s:          Open session.
 * @relation:   Relation name.
 * @first_key:  First-column value.
 * @max_rows:   Maximum source rows to examine.
 * @out_exists: (out) True when some source occurrence has @first_key first;
 *              reset to false on entry, meaningful only on OK.
 *
 * Report first-column key presence after validating the whole schema; true
 * may be answered early, false only after the full source.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_easy_source_key_exists(wirelog_easy_session_t *s,
    const char *relation, int64_t first_key, uint64_t max_rows,
    bool *out_exists);

/**
 * wirelog_easy_source_validate:
 * @s:              Open session.
 * @relation:       Relation name.
 * @expected_ncols: Width the caller will query with; must be positive.
 *
 * Validate session state, relation identity, schema, origin, width and
 * source storage without reading rows, allocating or building the session.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_easy_source_validate(wirelog_easy_session_t *s, const char *relation,
    uint32_t expected_ncols);

/**
 * wirelog_easy_source_visit:
 * @s:            Open session.
 * @relation:     Relation name.
 * @ncols:        The relation's declared width.
 * @max_rows:     Maximum source rows to visit.
 * @visit:        Called once per source row; see wirelog_source_row_fn.
 * @user_data:    Passed to @visit.
 * @out_visited:  (out) Number of times @visit was called; reset to 0 on
 *                entry and set on every return.
 * @out_complete: (out) True when every source row was passed and no call
 *                returned false; reset to false, meaningful only on OK.
 *
 * Pass every host source row of @relation to @visit, with the endings, work
 * bound and re-entry rules of wirelog_session_source_visit(); see the
 * section comment above for the easy-specific behaviour.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_easy_source_visit(wirelog_easy_session_t *s, const char *relation,
    uint32_t ncols, uint64_t max_rows, wirelog_source_row_fn visit,
    void *user_data, uint64_t *out_visited, bool *out_complete);

/**
 * wirelog_easy_lookup_symbol:
 * @s:         Open session.
 * @symbol:    NUL-terminated symbol text.
 * @out_id:    (out) Intern ID; reset to -1, meaningful only when found.
 * @out_found: (out) True when interned; reset to false.
 *
 * Look @symbol up without interning it.  Not found is OK with *@out_found
 * false.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_easy_lookup_symbol(wirelog_easy_session_t *s, const char *symbol,
    int64_t *out_id, bool *out_found);

/**
 * wirelog_easy_symbol_text:
 * @s:         Open session.
 * @id:        Symbol ID to resolve.
 * @out_text:  (out) NUL-terminated string owned by the session's intern
 *             table (do not free; valid until wirelog_easy_close(@s) is
 *             called).  Reset to NULL on entry; meaningful only when found.
 * @out_found: (out) True when @id is present in the intern table.  Reset to
 *             false on entry.
 *
 * Reverse-map an interned symbol ID back to its text without interning or
 * triggering evaluation.  Not finding an ID (including negative or
 * out-of-range IDs) returns WIRELOG_SOURCE_QUERY_OK with *@out_found false
 * and *@out_text NULL, distinct from an interned empty string ("").
 * Lock-free and safe to call concurrently with writers or from inside delta,
 * snapshot, and source-visit callbacks without returning
 * WIRELOG_SOURCE_QUERY_BUSY.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT, or
 *          WIRELOG_SOURCE_QUERY_INITIALIZATION_FAILED.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_easy_symbol_text(wirelog_easy_session_t *s, int64_t id,
    const char **out_text, bool *out_found);

#ifdef __cplusplus
}
#endif

#endif /* WIRELOG_WL_EASY_H */
