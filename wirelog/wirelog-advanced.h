/*
 * wirelog-advanced.h - wirelog fine-grained session API (Issue #717 / #703)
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
 * @file wirelog-advanced.h
 * @brief Fine-grained session API; backend selection, worker count, manual stepping.
 *
 * Fine-grained session API.  This header is the public counterpart to the
 * convenience facade in <wirelog/wirelog-easy.h>: it lets a host pick the
 * compute backend, the worker count, and drive the session through the
 * same insert / remove / step / snapshot / set_delta_cb / make_compound
 * surface that wirelog_easy wraps.
 *
 * Status: Current.  The signatures and semantics here are stable for the
 * 0.x series and are intended to freeze at 1.0; see docs/SEMANTICS.md and
 * stable-release-plan.md §3.
 *
 * The internal wl_session_* primitives in wirelog/session.h are not part
 * of the installed public surface and may change without notice between
 * minor releases.  External users must use this header (or wirelog-easy.h).
 */

#ifndef WIRELOG_ADVANCED_H
#define WIRELOG_ADVANCED_H

#include "wirelog/wirelog-export.h"

#ifdef __cplusplus
extern "C" {
#endif

#include "wirelog/wirelog.h"
#include "wirelog/wirelog-types.h"

typedef struct wirelog_extension_snapshot wirelog_extension_snapshot_t;

#include <stdint.h>

/**
 * wirelog_session_t:
 *
 * Opaque advanced-session handle.  Allocated by wirelog_session_create()
 * and released by wirelog_session_destroy().  The pointer width and
 * struct layout are unspecified; callers must not sizeof, dereference,
 * or cast the handle.
 *
 * Thread safety: A wirelog_session_t is NOT thread-safe.  Any two
 * concurrent calls on the same session pointer race on the underlying
 * program, plan and session state.  Callers MUST serialize access (e.g.
 * with an external mutex) if they share a session across threads.
 * Independent sessions created by separate wirelog_session_create()
 * calls may be used on different threads provided no derived state
 * (rows, callback user_data, intern ids) is shared between them.
 */
typedef struct wirelog_session wirelog_session_t;

/**
 * wirelog_backend_kind_t:
 *
 * Selector for the compute backend used by a session.  Backends are
 * ABI-additive: new values may appear in future minor releases, but
 * existing values never change.  Callers that switch on this enum
 * should default to a conservative path for unknown values.
 *
 * - WIRELOG_BACKEND_DEFAULT: let the engine pick.  Today this maps to
 *   the columnar backend; future releases may change the default
 *   without breaking ABI.
 * - WIRELOG_BACKEND_COLUMNAR: explicit columnar (Pure C11) backend.
 */
typedef enum {
    WIRELOG_BACKEND_DEFAULT  = 0,
    WIRELOG_BACKEND_COLUMNAR = 1,
} wirelog_backend_kind_t;

/**
 * wirelog_session_create:
 * @program:     Parsed and (optionally) optimized program.  The session
 *               BORROWS the program; the caller retains ownership and
 *               MUST keep it alive for the lifetime of the session and
 *               free it via wirelog_program_free() AFTER calling
 *               wirelog_session_destroy().
 * @backend:     Compute backend selector.  Pass WIRELOG_BACKEND_DEFAULT
 *               unless a specific backend is required.
 * @num_workers: Worker count.  0 maps to 1 (single-threaded).
 * @out:         (out) Receives the new session handle on success; set
 *               to NULL on any error.
 *
 * Build the execution plan, instantiate the chosen backend, and seed
 * any inline `.dl` facts declared in @program into the session as base
 * rows (the same contract documented for wirelog_easy_open in #718 — see
 * docs/SEMANTICS.md "Inline `.dl` facts").  All work happens before
 * this call returns; there is no lazy-build path on the advanced API.
 *
 * Optimizer choice: this call assumes @program has already been run
 * through whichever optimizer passes the caller wants.  Use
 * wirelog_optimize() (the existing public entry point) before
 * wirelog_session_create() if you want fusion / JPP / SIP applied.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_EXEC on bad arguments or
 * backend selection, WIRELOG_ERR_INVALID_IR on plan generation failure,
 * WIRELOG_ERR_MEMORY on allocation failure, WIRELOG_ERR_MEMORY_BUDGET when
 * the configured memory budget denies admission.
 */
WIRELOG_API wirelog_error_t
wirelog_session_create(wirelog_program_t *program,
    wirelog_backend_kind_t backend, uint32_t num_workers,
    wirelog_session_t **out);

/**
 * wirelog_session_create_with_snapshot:
 * @program:     Parsed and (optionally) optimized program borrowed by the
 *               session, as for wirelog_session_create().
 * @backend:     Compute backend selector.
 * @num_workers: Worker count.  0 maps to 1.
 * @snapshot:    Scalar-addon snapshot reference borrowed by this call.
 *               On success the session retains an independent reference;
 *               the caller retains ownership and may release its reference
 *               immediately after this function returns.  The snapshot is
 *               not retained or released when creation fails.
 * @out:         (out) Receives the new session, or NULL on every error.
 *
 * Create an advanced session with an immutable scalar-addon snapshot.  This
 * additive API has the same plan-building, inline-fact, and ownership
 * semantics as wirelog_session_create(); the existing API and ABI are
 * unchanged.  The caller must keep @program alive until destruction of the
 * returned session.
 *
 * Returns: WIRELOG_OK on success, or the same error values as
 * wirelog_session_create().
 */
WIRELOG_API wirelog_error_t
wirelog_session_create_with_snapshot(wirelog_program_t *program,
    wirelog_backend_kind_t backend, uint32_t num_workers,
    wirelog_extension_snapshot_t *snapshot, wirelog_session_t **out);

/**
 * wirelog_session_options_v1_t:
 *
 * Versioned advanced-session configuration. Zero-initialize, set struct_size
 * to sizeof(wirelog_session_options_v1_t), and abi_version to 1. Version 1
 * accepts at least this prefix; larger trailing storage is ignored. A NULL
 * descriptor to create_with_options preserves legacy defaults.
 *
 * snapshot has the create_with_snapshot ownership contract. The descriptor
 * and spill_directory are borrowed only during creation; the store copies
 * the directory. The program remains borrowed for the session lifetime.
 *
 * NULL directory and zero spill limits disable spilling. Otherwise the
 * directory must already exist, quota must be positive, and max_row_bytes
 * must be at least 32 (wider schemas require more). Both join caps must be
 * zero (store only) or positive (enable eligible serial bounded JOINs).
 * Positive caps require a configured directory. No directories are created.
 *
 * Caps bound individual batches/index windows, not total memory. The existing
 * WIRELOG_MEMORY_BUDGET policy still governs managed memory. Inputs initially
 * fit in memory and capture needs additional scratch; final output remains
 * resident. Spill files are ephemeral and session-owned, not reopenable data.
 *
 * Environment: WIRELOG_JOIN_BATCH_BYTES is read when the session is created.
 * It is on when its whole value parses as a nonzero base-10 integer the way
 * strtoull() reads it, so leading whitespace and a sign are accepted ("-1"
 * turns it on). Any other value, including an empty one, "0", "0x10", "5x",
 * "abc" or one out of range, leaves it off. When it is on, that session
 * selects no spill JOIN even with positive join caps, and
 * wirelog_session_seal_input() and its compatibility spelling return
 * WIRELOG_ERR_EXEC. Changing the environment after creation does not affect
 * an existing session.
 */
typedef struct {
    uint32_t struct_size;
    uint32_t abi_version;
    wirelog_extension_snapshot_t *snapshot;
    const char *spill_directory;
    uint64_t spill_quota_bytes;
    uint64_t spill_max_row_bytes;
    uint64_t spill_join_batch_bytes;
    uint64_t spill_join_index_bytes;
} wirelog_session_options_v1_t;

/**
 * Create a session with explicit host configuration and optional scalar-addon
 * snapshot. Inline facts are seeded before return, as with create(). Legacy
 * constructors are unchanged. A non-NULL out is cleared before validation.
 *
 * Returns the create() errors: invalid descriptors/configuration and storage
 * open failures are WIRELOG_ERR_EXEC, allocator failure is WIRELOG_ERR_MEMORY,
 * and managed-memory denial is WIRELOG_ERR_MEMORY_BUDGET. Every failed call
 * releases its temporary owners and leaves the caller's snapshot reference
 * intact. NULL options uses legacy defaults, including no explicit spill opt-in.
 */
WIRELOG_API wirelog_error_t
wirelog_session_create_with_options(wirelog_program_t *program,
    wirelog_backend_kind_t backend, uint32_t num_workers,
    const wirelog_session_options_v1_t *options, wirelog_session_t **out);

/**
 * Seal one eligible input as persistent immutable spill input before
 * the first STEP/SNAPSHOT attempt. Load all inputs first. Requires configured
 * spill JOIN caps and a serial nonrecursive plan using only audited
 * VARIABLE/JOIN/MAP/CONSOLIDATE operations and the restricted FILTER below.
 * The selected name must have an eligible consumer: a JOIN input with
 * one or more matching INT64/STRING equality key pairs or a complete
 * VARIABLE followed by ordered direct-column MAP/FILTER stages and terminal
 * CONSOLIDATE (at least one MAP). Each FILTER compares a stage-local INT64
 * column with an integer literal
 * (=, !=, <, >, <=, >=; column on the left). Projected results and consolidation
 * remain resident; output capacity is admitted for the source row count even
 * when no row passes. Projection-only programs need no JOIN consumer.
 * A cold left input is consumed by an initial VARIABLE/JOIN pair, or by a
 * nonempty audited direct MAP/FILTER scan prefix before the first JOIN.
 * The latter route permits subsequent JOINs, direct MAPs and the same narrow
 * FILTERs. Prefix output, JOIN/FILTER intermediates and final output remain
 * resident and admitted; the prefix reserves full source-row capacity even
 * when no row passes. FILTER-only prefixes preserve names/INLINE layout; MAP
 * scalarizes fields. Both sides may be sealed, including a self-JOIN.
 * Multiple INT64/STRING equality key pairs are supported, including mixed
 * tuples and scalar flat INLINE fields. Each pair must have matching types.
 * Every MAP in a composite-key rule must be direct. Key metadata is governed.
 * No cross/theta JOIN, other key types, right filter, timestamps, whole compound
 * values, SIDE/nested layouts,
 * opaque/materialized rewrites, worker/control/delta modes or delta callback.
 * JOINs and standalone direct/filtered projections accept STRING lanes from
 * the originating program intern table, including non-key payload columns.
 * Corresponding JOIN keys must have the same type; IDs are never remapped.
 * Declared flat INLINE sources may supply scalar child lanes through these
 * projection/JOIN shapes. The initialized layout and original body-use
 * provenance must agree with the plan; nested/whole-value/wrong-functor or
 * wrong-arity uses make the source ineligible. Outputs are scalar fields,
 * not reconstructed compounds. Even numeric INLINE retains its functor table.
 * The program must outlive the session. Intern storage remains resident, and
 * sealing validates IDs even in unprojected STRING lanes.
 * Direct global or grouped COUNT and INT64 SUM/MIN/MAX stream an audited MAP/FILTER prefix without
 * materializing the source. Physical duplicates participate independently.
 * Empty/all-filtered input returns no row, as resident aggregation does. SUM
 * checks intermediate overflow in source order; MIN/MAX use the first value.
 * Group keys may be direct INT64/STRING scalar lanes. Group index and result
 * storage grow with distinct groups and require admission alongside the reader
 * and predicate storage.
 * A single ordinary JOIN with an explicit cold input may stream global/grouped
 * COUNT and direct INT64 MIN/MAX through direct MAP/narrow FILTER stages
 * without a resident pair relation.
 * Matching pairs count separately; the raw JOIN output cap and UINT32 row
 * ceiling still apply before filtering. Pre-JOIN prefixes keep their resident
 * floor. Group keys are direct INT64/STRING lanes; index/output growth is
 * admitted for current groups plus one batch's worst-case new groups before
 * mutation. High cardinality and batch floors can still refuse. SUM/FLOAT/AVG
 * and aggregation over multiple JOINs remain unsupported.
 * Optimized plans may therefore be ineligible. The session must also not have
 * been created with WIRELOG_JOIN_BATCH_BYTES on (see
 * wirelog_session_options_v1_t). Multiple loaded inputs may be
 * sealed individually, in any order, before the first evaluation attempt.
 *
 * Success reclaims the resident source and makes all fact/compound mutation
 * unsupported for the entire session. Further sealing of other already-loaded
 * eligible inputs is allowed until evaluation. Each seal is transactional:
 * failure preserves earlier bindings and the failed input's resident source.
 * Re-sealing an already sealed name is an error. The binding is reused by supported
 * STEP/SNAPSHOT calls until destruction; sealing cannot be undone. A refusal
 * preserves the original source and allows retry only while the session is
 * still eligible, and a refusal because WIRELOG_JOIN_BATCH_BYTES was on lasts
 * for the session's lifetime; an evaluation attempt permanently closes the
 * seal window.
 * Calls are synchronous and must be externally serialized with all session
 * operations. No callback or cancellation hook is invoked by this public API.
 *
 * Returns WIRELOG_OK, WIRELOG_ERR_MEMORY_BUDGET for governed admission refusal,
 * WIRELOG_ERR_MEMORY for allocation failure, WIRELOG_ERR_IO for disk I/O,
 * capacity or quota errors, and WIRELOG_ERR_EXEC for other invalid/unsupported,
 * busy or exhausted-generation states. Error classification is per operation.
 */
WIRELOG_API wirelog_error_t
wirelog_session_seal_input(wirelog_session_t *session,
    const char *relation);

/** Begin explicitly chunked loading of an empty declared scalar/flat INLINE EDB.
 * Requires the same serial spill-enabled ordinary mode as seal_input, before
 * evaluation, and supports audited MAP/FILTER scans, equality JOINs (including
 * mixed INT64/STRING composite keys and scalar flat INLINE fields)
 * and direct global/grouped COUNT or INT64 SUM/MIN/MAX consumers.
 * Successful begin freezes ordinary fact/compound mutation sessionwide. Load
 * resident facts first; additional empty inputs may begin and preloaded inputs
 * may be sealed afterward. A failed begin preserves the original input.
 * Calls are synchronous and externally serialized. Program outlives session.
 * STRING physical lanes must contain IDs from this session's program intern;
 * flat INLINE uses its exact declared functor/layout. Whole compounds, SIDE and
 * nested values are unsupported. Every STRING lane is validated, including
 * unused fields, but coincident foreign IDs cannot establish provenance: the
 * caller must supply IDs from this program. Intern strings remain resident.
 * Errors have the same classification as seal_input.
 */
WIRELOG_API wirelog_error_t
wirelog_session_begin_cold_input(wirelog_session_t *session,
    const char *relation);

/** Append borrowed row-major physical lanes to a loading input. The buffer is
 * copied synchronously and never retained. num_cols must match its declaration;
 * data may be NULL only for zero rows (a validated no-op). A successful append
 * spills one segment and releases its temporary governed rows; a failed append
 * preserves the previous prefix and permits retry. Chunk transitions, per-segment
 * metadata and caller-owned buffers are additional to the finished reader floor.
 */
WIRELOG_API wirelog_error_t
wirelog_session_append_cold_input(wirelog_session_t *session,
    const char *relation,
    const int64_t *data, uint32_t num_rows, uint32_t num_cols);

/** Finalize a loading input, admitting its O(segments) immutable directory.
 * Failure preserves the loading prefix for append/finish retry. Success forbids
 * further append and reuses the snapshot until session destruction. STEP and
 * either SNAPSHOT refuse unfinished inputs without closing this loading window.
 * Scan output still reserves full source-row capacity, even for rejecting FILTERs;
 * successful bounded loading does not promise every evaluation fits the budget.
 * Destroy also releases unfinished inputs. There is no abort or mutation API.
 */
WIRELOG_API wirelog_error_t
wirelog_session_finish_cold_input(wirelog_session_t *session,
    const char *relation);

/** Compatibility spelling of wirelog_session_seal_input, with identical
 * eligibility, errors and lifetime. A JOIN consumer is not required. */
WIRELOG_API wirelog_error_t
wirelog_session_seal_join_input(wirelog_session_t *session,
    const char *relation);

/**
 * wirelog_session_destroy:
 * @session: Session to free (NULL-safe).
 *
 * Release the session and its plan.  Does NOT free the program passed
 * to wirelog_session_create(); the caller still owns it.
 */
WIRELOG_API void
wirelog_session_destroy(wirelog_session_t *session);

/**
 * wirelog_session_insert:
 * @session:  Session.
 * @relation: Relation name (must not be NULL).
 * @data:     Row-major int64_t values; length = @num_rows * @num_cols.
 * @num_rows: Number of rows to insert.
 * @num_cols: Number of columns per row (must match the relation arity).
 *
 * Insert rows into @relation.  Each insert increments z-set
 * multiplicity by +1; a host that re-inserts a row already present
 * from inline `.dl` seeding will observe multiplicity +2 (see
 * docs/SEMANTICS.md).
 *
 * Returns: WIRELOG_OK on success.  A single-row call returns
 * WIRELOG_ERR_MEMORY for allocation failure or WIRELOG_ERR_MEMORY_BUDGET
 * when the configured budget denies admission.  Other failures return
 * WIRELOG_ERR_EXEC.  Multi-row calls apply atomically: a failed call leaves
 * the relation unchanged.
 */
WIRELOG_API wirelog_error_t
wirelog_session_insert(wirelog_session_t *session, const char *relation,
    const int64_t *data, uint32_t num_rows, uint32_t num_cols);

/**
 * wirelog_session_remove:
 * @session:  Session.
 * @relation: Relation name (must not be NULL).
 * @data:     Row-major int64_t values; length = @num_rows * @num_cols.
 * @num_rows: Number of rows to retract.
 * @num_cols: Number of columns per row.
 *
 * Retract rows from @relation.  Each remove decrements z-set
 * multiplicity by -1.
 *
 * Returns: WIRELOG_OK on success.  A single-row call returns
 * WIRELOG_ERR_MEMORY for allocation failure or WIRELOG_ERR_MEMORY_BUDGET
 * when the configured budget denies admission.  Other failures, including
 * unsupported retraction, return WIRELOG_ERR_EXEC.  Multi-row calls apply
 * atomically: a failed call leaves the relation unchanged.
 */
WIRELOG_API wirelog_error_t
wirelog_session_remove(wirelog_session_t *session, const char *relation,
    const int64_t *data, uint32_t num_rows, uint32_t num_cols);

/** Insert @num_rows borrowed, versioned typed rows.
 * FLOAT lanes are host-order IEEE-754 binary64 bits.  The descriptor's
 * logical/physical schema must match the relation; callbacks and input
 * buffers are used synchronously and never retained.  On failure, @error
 * receives the first invalid row/column and a bounded diagnostic message.
 * Budget denial returns WIRELOG_ERR_MEMORY_BUDGET after earlier typed rows
 * have been rolled back. */
WIRELOG_API wirelog_error_t
wirelog_session_insert_typed(wirelog_session_t *session,
    const char *relation, const wirelog_typed_row_v1_t *rows,
    uint32_t num_rows, wirelog_typed_error_v1_t *error);

/** Retract @num_rows typed rows; see wirelog_session_insert_typed(). */
WIRELOG_API wirelog_error_t
wirelog_session_remove_typed(wirelog_session_t *session,
    const char *relation, const wirelog_typed_row_v1_t *rows,
    uint32_t num_rows, wirelog_typed_error_v1_t *error);

/** Register a typed delta callback, or clear it with NULL.  The session
 * refuses a registration as wirelog_session_set_delta_cb() does; a refused
 * call returns WIRELOG_ERR_EXEC and leaves the previous callback registered.
 */
WIRELOG_API wirelog_error_t
wirelog_session_set_typed_delta_cb(wirelog_session_t *session,
    wirelog_on_typed_tuple_fn callback, void *user_data);

/** Snapshot rows through a borrowed typed descriptor valid during callback.
 * The descriptor arrays and lane storage are owned by the library only until
 * the callback returns; callback registration is synchronous and allocation
 * failure suppresses that callback without changing session state.  At the
 * fixed-point iteration limit it forwards no rows and returns
 * WIRELOG_ERR_ITERATION_LIMIT, as wirelog_session_snapshot() does. */
WIRELOG_API wirelog_error_t
wirelog_session_snapshot_typed(wirelog_session_t *session,
    wirelog_on_typed_tuple_fn callback, void *user_data);

/**
 * wirelog_session_step:
 * @session: Session.
 *
 * Advance the session by one step.  Triggers the delta callback (if
 * registered) for any insertions/removals derived since the previous
 * step.
 *
 * If the evaluation reaches the fixed-point iteration limit, the step
 * reports no delta and returns WIRELOG_ERR_ITERATION_LIMIT.  The input stays
 * pending, so the next step evaluates again; the limit is fixed, so with the
 * same input it is reached again: remove input first.  The callbacks'
 * baseline is given up at the limit: on a session that had completed an
 * evaluation, the step that next completes reports no delta; on a first
 * evaluation it reports the whole model.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_ITERATION_LIMIT as above,
 * WIRELOG_ERR_EXEC on failure.
 */
WIRELOG_API wirelog_error_t
wirelog_session_step(wirelog_session_t *session);

/**
 * wirelog_session_set_delta_cb:
 * @session:   Session.
 * @callback:  Delta callback (may be NULL to clear).
 * @user_data: Opaque user data passed to @callback.
 *
 * Register a delta callback.  Inline `.dl` facts loaded by
 * wirelog_session_create() are already in base by the time this call
 * runs, so the first wirelog_session_step() after registration does
 * NOT emit synthetic deltas for static rows.
 *
 * The session refuses a registration made from a snapshot callback or
 * while another operation on it is running.  A refused call returns
 * WIRELOG_ERR_EXEC and leaves the previous callback, plain or typed,
 * registered.  A registration from inside a delta callback is accepted and
 * affects the remaining events.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_EXEC on NULL @session or a
 * refused registration.
 */
WIRELOG_API wirelog_error_t
wirelog_session_set_delta_cb(wirelog_session_t *session,
    wirelog_on_delta_fn callback, void *user_data);

/**
 * wirelog_session_snapshot:
 * @session:   Session.
 * @callback:  Per-tuple callback (must not be NULL).
 * @user_data: Opaque user data passed to @callback.
 *
 * Evaluate the current state and forward every IDB tuple to @callback.
 * Like wirelog_easy_snapshot(), this is an *evaluating* call; do NOT mix
 * with wirelog_session_step() on the same insert batch (step() and
 * snapshot() each derive IDB rows independently and combining them
 * produces duplicates).
 *
 * If an evaluation in this call reaches the fixed-point iteration limit, the
 * call forwards no tuples and returns WIRELOG_ERR_ITERATION_LIMIT.  The input
 * stays pending, so the next call evaluates again; the limit is fixed, so
 * with the same input it is reached again: remove input first.
 *
 * Returns: WIRELOG_OK on success, WIRELOG_ERR_ITERATION_LIMIT as above,
 * WIRELOG_ERR_EXEC on failure.
 */
WIRELOG_API wirelog_error_t
wirelog_session_snapshot(wirelog_session_t *session,
    wirelog_on_tuple_fn callback,
    void *user_data);

/**
 * wirelog_session_make_compound:
 * @session:    Session.
 * @functor:    Compound functor name.
 * @arity:      Number of compound arguments.
 * @args:       Argument values; length = @arity.
 * @handle_out: (out) Session-local compound handle on success;
 *              WIRELOG_COMPOUND_HANDLE_NULL on failure.
 *
 * Allocate a handle-backed side-tier compound and append its row to
 * the auto-created `__compound_<functor>_<arity>` side relation.
 * Handles are valid only for this session; they MUST NOT be persisted
 * across wirelog_session_destroy() / wirelog_session_create() pairs.
 *
 * Returns: WIRELOG_OK on success; WIRELOG_ERR_COMPOUND_SATURATED if
 * the arena epoch saturated; WIRELOG_ERR_COMPOUND_BUSY if the arena is
 * temporarily frozen; WIRELOG_ERR_MEMORY on allocation failure;
 * WIRELOG_ERR_EXEC on invalid arguments or session-side errors.
 */
WIRELOG_API wirelog_error_t
wirelog_session_make_compound(wirelog_session_t *session, const char *functor,
    uint32_t arity, const wirelog_compound_arg_t *args, uint64_t *handle_out);

/** Construct a compound using fixed-width typed argument codes and bit lanes. */
WIRELOG_API wirelog_error_t
wirelog_session_make_compound_typed(wirelog_session_t *session,
    const char *functor, uint32_t arity,
    const wirelog_typed_compound_arg_v1_t *args, uint32_t arg_count,
    uint64_t *handle_out);

/*
 * Host source inspection (Issue #2321, WIRELOG_SOURCE_QUERY_VERSION 1; the
 * visit call, Issue #2487, needs version 2).
 *
 * These calls report what the host has put into a relation through
 * wirelog_session_insert() and not yet taken out through
 * wirelog_session_remove() -- the source, not the model.  They never
 * evaluate, intern a symbol, or change the session, and invoke no callback
 * other than the caller's own row callback of wirelog_session_source_visit().
 *
 * Source: for a rule head, the rows the host inserted into it (never the
 * rows rules derived); for any other relation, its stored rows.  Inserts not
 * yet evaluated count; removed rows do not.  Each stored copy counts once.
 *
 * Supported relations: user-declared, positive width, every column a scalar
 * `int64` or `symbol`/`string` (other integer widths are UNSUPPORTED), and no
 * inline facts for that relation in the program the session was created
 * from.  A relation that had any inline fact stays UNSUPPORTED even after
 * every fact is removed; facts on other relations do not matter.  A typed
 * batch (wirelog_session_insert_typed / _remove_typed) that fails after
 * applying a row also makes its relation UNSUPPORTED for the session's
 * lifetime, because its rollback can leave rows no host call requested.
 * Controlled sessions are UNSUPPORTED, and so is every relation of a session
 * in which any relation has been sealed or is being or has been loaded as
 * cold input, since each closes the whole session to further inserts.
 * Names starting with `$` or `__` are reserved for the engine, which writes
 * some such relations itself, and are UNKNOWN_RELATION even when the program
 * declares them; so are relations without a user `.decl`.
 *
 * Admission: call from the session's owner between operations.  A call made
 * from inside a callback, or while another operation is running, is BUSY and
 * leaves that operation intact.  A step that failed and may be retried
 * leaves the source unchanged and may be inspected.  No lock spans calls:
 * a host that queries and then removes must hold its own ownership across
 * both.
 *
 * Precedence: outputs are reset first (when non-NULL); then NULL handles,
 * pointers and zero arity are INVALID_ARGUMENT; then BUSY / UNSUPPORTED
 * session states; then relation identity (UNKNOWN_RELATION); then full
 * schema and origin (UNSUPPORTED); then arity and STRING-lane IDs
 * (INVALID_ARGUMENT); only then the relation's own storage -- BUSY while
 * that storage is being rewritten, UNSUPPORTED if it is not a plain
 * occurrence list -- its emptiness, and the row limit.
 *
 * Work: @max_rows bounds the physical source rows examined; there is no
 * default.  0 allows only answers that need no row (an empty source); a
 * nonempty source then gives WORK_LIMIT.  UINT64_MAX is effectively
 * unbounded.  Finishing on the last permitted row is OK.  WORK_LIMIT
 * publishes nothing, except a visit's visited count: its callbacks for the
 * permitted rows have already run.  The call is not resumable.  Cost is
 * O(min(rows, max_rows) * width) plus metadata lookups, with O(1) auxiliary
 * memory, except that a visit of rows wider than 64 lanes allocates one
 * buffer of their width; @max_rows is not a time deadline.
 *
 * Values use the representation of wirelog_session_insert(): INT64 lanes
 * as-is, STRING lanes as this session's intern IDs.  IDs are not portable
 * between sessions.
 */

/**
 * wirelog_session_source_count:
 * @session:   Session.
 * @relation:  Relation name.
 * @tuple:     Exactly @ncols lanes.
 * @ncols:     The relation's declared width.
 * @max_rows:  Maximum source rows to examine.
 * @out_count: (out) Number of source occurrences equal to @tuple.  Reset to
 *             0 on entry; meaningful only on WIRELOG_SOURCE_QUERY_OK.
 *
 * Count the host source occurrences of @tuple in @relation, after a complete
 * scan.  See the section comment above for the source, admission,
 * precedence and work contract.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status; a failure is
 * never absence.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_session_source_count(wirelog_session_t *session, const char *relation,
    const int64_t *tuple, uint32_t ncols, uint64_t max_rows,
    uint64_t *out_count);

/**
 * wirelog_session_source_key_exists:
 * @session:    Session.
 * @relation:   Relation name.
 * @first_key:  Value of the relation's first column (an intern ID when that
 *              column is a STRING).
 * @max_rows:   Maximum source rows to examine.
 * @out_exists: (out) True when some source occurrence has @first_key in its
 *              first column.  Reset to false on entry; meaningful only on
 *              WIRELOG_SOURCE_QUERY_OK.
 *
 * Report whether any host source occurrence of @relation has @first_key as
 * its first column.  The whole declared schema is validated first: an
 * integer key never makes the remaining columns safe.  True may be answered
 * at the first match; false only after every source row was examined, so a
 * nonempty source needs @max_rows to reach its end.  Cost is
 * O(min(rows, max_rows)).  See the section comment above for the rest of the
 * contract.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status; a failure is
 * never absence.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_session_source_key_exists(wirelog_session_t *session,
    const char *relation, int64_t first_key, uint64_t max_rows,
    bool *out_exists);

/**
 * wirelog_session_source_validate:
 * @session:        Session.
 * @relation:       Relation name.
 * @expected_ncols: The width the caller will query with; must be positive.
 *
 * Validate, without reading any source row or allocating, everything a
 * count or key query on @relation checks before it reads rows: session
 * state, relation identity, full schema, origin, @expected_ncols, and the
 * relation's source storage.  OK certifies that @relation is a supported
 * scalar relation of that width in this session's current state; it says
 * nothing about which tuples are present.
 *
 * With wirelog_session_lookup_symbol() it establishes absence without
 * interning: if validation is OK and a symbol is not found, the symbol has
 * no ID, so no source occurrence of @relation holds it in a STRING column.
 * Both calls must fall within one uninterrupted ownership interval of the
 * session, with no interning in between.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_session_source_validate(wirelog_session_t *session,
    const char *relation, uint32_t expected_ncols);

/**
 * wirelog_session_source_visit:
 * @session:      Session.
 * @relation:     Relation name.
 * @ncols:        The relation's declared width.
 * @max_rows:     Maximum source rows to visit.
 * @visit:        Called once per source row; see wirelog_source_row_fn.
 * @user_data:    Passed to @visit.
 * @out_visited:  (out) Number of times @visit was called.  Reset to 0 on
 *                entry and set on every return, failures included.
 * @out_complete: (out) True when every source row was passed to @visit and
 *                no call returned false.  Reset to false on entry;
 *                meaningful only on WIRELOG_SOURCE_QUERY_OK.
 *
 * Pass every host source row of @relation to @visit (Issue #2487), with the
 * source, admission, precedence and value contract of the section comment
 * above, without evaluating.  Rows arrive in storage order, which is
 * unspecified; each stored copy is one call, so a row inserted twice is
 * visited twice.
 *
 * Endings:
 *
 * - Completed: WIRELOG_SOURCE_QUERY_OK with *@out_complete true.  An empty
 *   source completes with no call.
 * - Stopped: WIRELOG_SOURCE_QUERY_OK with *@out_complete false, when @visit
 *   returned false; *@out_visited includes that call.  A stop on the last
 *   permitted row wins over the row limit.
 * - Exhausted: WIRELOG_SOURCE_QUERY_WORK_LIMIT, when rows remain after
 *   @max_rows calls that all returned true; *@out_visited is @max_rows.  The
 *   visit is not resumable; call again with a larger bound.
 *
 * Every other status is returned before the first call, with *@out_visited
 * 0.
 *
 * Work: at most @max_rows rows are read and at most @max_rows calls made;
 * cost is O(min(rows, max_rows) * width) plus the callbacks.  Memory: a row
 * of up to 64 lanes is passed from the stack and nothing is allocated; a
 * wider row uses one buffer of @ncols lanes for the call, and failing to
 * allocate it is WIRELOG_SOURCE_QUERY_MEMORY before any call.
 *
 * Re-entry: while @visit runs, the session stays reserved by this call.  Every
 * source inspection call on it with valid arguments, a nested visit included,
 * is WIRELOG_SOURCE_QUERY_BUSY; invalid arguments are still INVALID_ARGUMENT,
 * by the section's precedence rule.  Step, snapshot, insert, remove, the typed
 * variants, compound allocation, delta callback registration, cold input and
 * sealing are refused with an error and change no source row;
 * wirelog_session_destroy() on it aborts the process.  Calls on other
 * sessions, a visit of another session included, are unaffected, and the guard
 * on this session holds throughout them.  The owner contract of the section
 * comment covers the whole call, callbacks included.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status; a failure is
 * never absence.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_session_source_visit(wirelog_session_t *session, const char *relation,
    uint32_t ncols, uint64_t max_rows, wirelog_source_row_fn visit,
    void *user_data, uint64_t *out_visited, bool *out_complete);

/**
 * wirelog_session_lookup_symbol:
 * @session:   Session.
 * @symbol:    NUL-terminated symbol text.
 * @out_id:    (out) The symbol's intern ID.  Reset to -1 on entry;
 *             meaningful only on WIRELOG_SOURCE_QUERY_OK with *@out_found.
 * @out_found: (out) True when the symbol is interned.  Reset to false on
 *             entry; meaningful only on WIRELOG_SOURCE_QUERY_OK.
 *
 * Look @symbol up in the session's intern table without inserting it, so a
 * caller can build a STRING lane for a count or key query, or learn that no
 * such value can be stored.  Not finding a symbol is OK with *@out_found
 * false.  Subject to the same admission as the other inspection calls; it
 * checks no relation.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or the failure status.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_session_lookup_symbol(wirelog_session_t *session, const char *symbol,
    int64_t *out_id, bool *out_found);

/**
 * wirelog_session_symbol_text:
 * @session:   Session.
 * @id:        Symbol ID to resolve.
 * @out_text:  (out) NUL-terminated string owned by the session's intern
 *             table (do not free; valid until the session and its program
 *             are destroyed).  Reset to NULL on entry; meaningful only on
 *             WIRELOG_SOURCE_QUERY_OK with *@out_found.
 * @out_found: (out) True when @id is present in the intern table.  Reset to
 *             false on entry; meaningful only on WIRELOG_SOURCE_QUERY_OK.
 *
 * Reverse-map an interned symbol ID back to its text without interning or
 * triggering evaluation.  Not finding an ID (including negative or
 * out-of-range IDs) returns WIRELOG_SOURCE_QUERY_OK with *@out_found false
 * and *@out_text NULL, distinct from an interned empty string ("").
 * Lock-free and safe to call concurrently with writers or from inside delta,
 * snapshot, and source-visit callbacks without returning
 * WIRELOG_SOURCE_QUERY_BUSY.
 *
 * Returns: WIRELOG_SOURCE_QUERY_OK, or WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT
 *          when required arguments are NULL.
 */
WIRELOG_API wirelog_source_query_status_t
wirelog_session_symbol_text(wirelog_session_t *session, int64_t id,
    const char **out_text, bool *out_found);

#ifdef __cplusplus
}
#endif

#endif /* WIRELOG_ADVANCED_H */
