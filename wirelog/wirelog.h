/*
 * wirelog.h - Embedded-to-Enterprise Datalog Engine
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
 * @file wirelog.h
 * @brief Umbrella header for the wirelog public C API.
 */

#ifndef WIRELOG_H
#define WIRELOG_H

/*
 * wirelog.h is the umbrella header for the wirelog public API.
 * Downstream users should include only this header:
 *
 *     #include <wirelog/wirelog.h>
 *
 * Individual sub-headers (wirelog-types.h, wirelog-parser.h,
 * wirelog-ir.h, wirelog-optimizer.h, wirelog-export.h, wirelog-easy.h,
 * wirelog-advanced.h, wirelog-extension.h, io/io_adapter.h) are still installed for
 * backwards compatibility but should not be included directly in
 * new code.
 */

#ifdef __cplusplus
extern "C" {
#endif

#include "wirelog/wirelog-export.h"
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

/* ======================================================================== */
/* Version Information                                                      */
/* ======================================================================== */

/* WIRELOG_VERSION_MAJOR / _MINOR / _PATCH and WIRELOG_VERSION are
 * generated from meson.build's project_version; see
 * wirelog/wirelog-version.h. */
#include "wirelog/wirelog-version.h"

/* ======================================================================== */
/* Type Definitions                                                         */
/* ======================================================================== */

/**
 * wirelog_program_t:
 *
 * Opaque handle to a parsed Datalog program.
 */
typedef struct wirelog_program wirelog_program_t;

/**
 * wirelog_result_t:
 *
 * Opaque handle to evaluation results. Result-owned relation storage is
 * subject to the session memory governor; parser, IR, and plan allocations
 * remain outside that result lifetime budget.
 */
typedef struct wirelog_result wirelog_result_t;

/**
 * wirelog_executor_t:
 *
 * Opaque handle to the batch execution engine: parse + optimize + run +
 * collect IDB results in one shot via wirelog_evaluate().  For
 * incremental sessions with delta callbacks and z-set semantics, use
 * wirelog_session_t (in wirelog/wirelog-advanced.h) or
 * wirelog_easy_session_t (in wirelog/wirelog-easy.h) instead.  These three
 * facades are independent surfaces; do not mix handles across them.
 */
typedef struct wirelog_executor wirelog_executor_t;

/**
 * wirelog_error_t:
 *
 * Error code enumeration
 *
 * WIRELOG_ERR_ITERATION_LIMIT (#2345): an evaluation in this call reached the
 * fixed-point iteration limit before convergence was established, and the
 * call delivered no snapshot rows.  The limit is fixed, so the same input
 * reaches it again; change the input before retrying.  Returned by
 * wirelog_easy_snapshot(), wirelog_easy_step() (a capped step reports no
 * delta), wirelog_session_snapshot(), wirelog_session_snapshot_typed() and
 * wirelog_session_step() (a capped step reports no delta), and by
 * wirelog_evaluate().
 */
typedef enum {
    WIRELOG_OK = 0,
    WIRELOG_ERR_PARSE = 1,
    WIRELOG_ERR_INVALID_IR = 2,
    WIRELOG_ERR_EXEC = 3,
    WIRELOG_ERR_MEMORY = 4,
    WIRELOG_ERR_IO = 5,
    WIRELOG_ERR_COMPOUND_SATURATED = 6,
    WIRELOG_ERR_COMPOUND_BUSY = 7,
    WIRELOG_ERR_MEMORY_BUDGET = 8,
    WIRELOG_ERR_ITERATION_LIMIT = 9,
    WIRELOG_ERR_UNKNOWN = 255,
} wirelog_error_t;

/**
 * WIRELOG_ITERATION_LIMIT_VERSION:
 *
 * Feature macro for WIRELOG_ERR_ITERATION_LIMIT (#2345).  Its presence means
 * the facades listed with that value report the fixed-point iteration limit
 * instead of WIRELOG_OK and deliver no snapshot rows for the capped call.
 * The macro describes the headers. If the loaded library exports
 * wirelog_error_name(), a non-NULL result for WIRELOG_ERR_ITERATION_LIMIT
 * confirms runtime support. Older libraries may support the code without
 * exporting the lookup.
 */
#define WIRELOG_ITERATION_LIMIT_VERSION 1

/* ======================================================================== */
/* Parser API                                                               */
/* ======================================================================== */

/**
 * wirelog_parse:
 * @filename: Path to .dl file
 * @error: (out) (optional): Error code
 *
 * Parse a Datalog program from a file.
 *
 * Supported Datalog features:
 * - Facts (extensional database)
 * - Rules with recursion
 * - Negation (stratified)
 * - Aggregation (COUNT, SUM, MIN, MAX, AVG). AVG/average requires a float
 *   operand and returns a binary64 mean.
 * - Built-in predicates (=, <, >, <=, >=, !=)
 * - Comments (% line comments)
 *
 * Returns: (transfer full): Parsed program, or NULL on error
 */
WIRELOG_API wirelog_program_t *
wirelog_parse(const char *filename, wirelog_error_t *error);

/**
 * wirelog_parse_string:
 * @program_text: Datalog program as string
 * @error: (out) (optional): Error code
 *
 * Parse a Datalog program from a string.
 *
 * Returns: (transfer full): Parsed program, or NULL on error
 */
WIRELOG_API wirelog_program_t *
wirelog_parse_string(const char *program_text, wirelog_error_t *error);

/**
 * wirelog_program_free:
 * @program: (transfer full): Program to free
 *
 * Free a parsed program and all associated resources.
 */
WIRELOG_API void
wirelog_program_free(wirelog_program_t *program);

/**
 * Return the reason from the most recent execution-plan generation attempt.
 * The returned string is borrowed from @program until its next plan attempt
 * or destruction; an empty string means no diagnostic is available.
 * Program handles are not safe for concurrent plan generation and diagnostic
 * access; callers must serialize those operations.
 */
WIRELOG_API const char *
wirelog_program_get_plan_error(const wirelog_program_t *program);

/* ======================================================================== */
/* Symbol Interning                                                         */
/* ======================================================================== */

/* Public-API typedef for the program's symbol intern table.  The
 * underlying struct (`struct wl_intern`) is internal and remains
 * accessible inside the project tree as `wl_intern_t` via
 * `wirelog/intern.h`; downstream consumers see only the
 * conformant public name. */
typedef struct wl_intern wirelog_intern_t;

/**
 * Get the program's symbol intern table for reverse-mapping
 * interned integer IDs back to their original strings with
 * wirelog_intern_reverse().
 *
 * @param prog  Compiled program
 * @return Intern table (owned by program, do not free), or NULL
 */
WIRELOG_API const wirelog_intern_t *
wirelog_program_get_intern(const wirelog_program_t *prog);

/**
 * Reverse-map an interned symbol ID back to its NUL-terminated text.
 *
 * Read-only: never interns strings and never triggers evaluation.
 * Lock-free and safe to call concurrently with writers or evaluation
 * workers, as well as from inside delta, snapshot, and source-visit
 * callbacks.  An empty string ("") returns a valid non-NULL pointer,
 * distinct from NULL (not found).
 *
 * @param intern  Intern table from wirelog_program_get_intern() (may be NULL)
 * @param id      Symbol ID to resolve
 * @return NUL-terminated string owned by @p intern (do not free; valid until
 *         the owning program and any live session/result pins are freed), or
 *         NULL if @p intern is NULL or @p id is negative, unknown, or out of
 *         range
 */
WIRELOG_API const char *
wirelog_intern_reverse(const wirelog_intern_t *intern, int64_t id);

/* ======================================================================== */
/* Fact Extraction API                                                      */
/* ======================================================================== */

/**
 * Extract inline facts for a relation from the compiled program.
 *
 * Returns a flat row-major int64_t array of all facts declared for
 * the given relation.  Caller must free the returned array.
 *
 * @p num_cols is the PHYSICAL row stride of @p data -- the number of
 * int64_t slots each tuple occupies -- and it is what you must index by.
 * It is not necessarily the declared column count reported by
 * wirelog_program_get_schema(): a column declared as an `inline` compound
 * (`.decl pred(id: int64, payload: f/2 inline)`) is one schema column but
 * occupies its full arity of consecutive slots here, so that relation
 * reports column_count 2 and num_cols 3.  The two agree for every relation
 * that declares no inline compound column.  The signature is unchanged and
 * no ABI break is involved, but this is a semantic change for an embedder
 * that had treated the two as interchangeable: index by @p num_cols (#985).
 *
 * For a zero-column relation (`.decl flag()` with `flag().`) a successful
 * call reports @p num_cols 0 and @p num_rows equal to the number of facts
 * written, repeats included, and still returns a buffer the caller frees.
 *
 * @param prog       Compiled program
 * @param relation   Relation name (e.g., "edge")
 * @param data       Output: allocated array of int64_t values (caller frees)
 * @param num_rows   Output: number of fact tuples
 * @param num_cols   Output: physical slots per tuple (the row stride)
 * @return 0 on success, -1 on error (unknown relation), 1 if no facts
 */
WIRELOG_API int
wirelog_program_get_facts(const wirelog_program_t *prog, const char *relation,
    int64_t **data, uint32_t *num_rows,
    uint32_t *num_cols);

/**
 * Load all inline facts from the program into a batch executor.
 *
 * Iterates over all relations with inline facts (fact_count > 0) and
 * loads each batch into the batch executor created by
 * wirelog_executor_create().  The @worker parameter is retained as
 * void* for ABI compatibility with the legacy DD-era declaration; new
 * callers must pass a wirelog_executor_t*.  Other public handles,
 * including wirelog_session_t*, are rejected.
 *
 * @param prog    Compiled program with inline facts
 * @param worker  wirelog_executor_t* to load facts into
 * @return 0 on success, nonzero on error (NULL args or EDB load failure);
 *         the value is not a wirelog_error_t
 */
WIRELOG_API int
wirelog_load_all_facts(const wirelog_program_t *prog, void *worker);

/**
 * Load CSV files for all relations with .input directives into a batch executor.
 *
 * Iterates over all relations with has_input=true, reads the "filename"
 * and "delimiter" parameters, parses the CSV file, and loads the data
 * into the batch executor created by wirelog_executor_create().  The
 * @worker parameter is retained as void* for ABI compatibility with the
 * legacy DD-era declaration; new callers must pass a wirelog_executor_t*.
 *
 * @param prog    Compiled program with .input directives
 * @param worker  wirelog_executor_t* to load facts into
 * @return 0 on success, nonzero on error (NULL args, missing file, parse
 *         error); the value is not a wirelog_error_t
 */
WIRELOG_API int
wirelog_load_input_files(const wirelog_program_t *prog, void *worker);

/* ======================================================================== */
/* Optimizer API                                                            */
/* ======================================================================== */

WIRELOG_API bool
wirelog_optimize(wirelog_program_t *program, wirelog_error_t *error);

WIRELOG_API void
wirelog_optimizer_debug(const wirelog_program_t *program);

/* ======================================================================== */
/* Executor API                                                             */
/* ======================================================================== */

/**
 * Create a batch executor for a parsed program.
 *
 * The executor BORROWS @program; callers must keep the program alive
 * until after wirelog_executor_free().  The executor owns its execution
 * plan and backend session, and eagerly seeds inline facts and .input
 * directive files before returning.
 */
WIRELOG_API wirelog_executor_t *
wirelog_executor_create(wirelog_program_t *program, wirelog_error_t *error);

WIRELOG_API void
wirelog_executor_free(wirelog_executor_t *executor);

/**
 * Load the rows of a comma-separated file into a relation.
 *
 * Returns false and sets @error on failure: WIRELOG_ERR_MEMORY_BUDGET if the
 * managed-memory budget refuses memory for the symbols or the rows,
 * WIRELOG_ERR_MEMORY if an allocation for them fails,
 * WIRELOG_ERR_INVALID_IR if the program has no such relation, WIRELOG_ERR_IO
 * for any other failure to read the rows, such as a missing file or text that
 * does not parse, and WIRELOG_ERR_EXEC for a NULL argument or if the session
 * refuses the rows for another reason.
 */
WIRELOG_API bool
wirelog_load_facts_from_csv(wirelog_executor_t *executor,
    const char *relation_name, const char *csv_file,
    wirelog_error_t *error);

/**
 * Evaluate the program and collect every IDB relation into a new result.
 *
 * The result has an entry for each relation that was the head of a rule when
 * the executor was created, including one that derived no rows.  A relation
 * that heads no rule, such as one that only holds facts or input, has none.
 *
 * Returns NULL and sets @error on failure.  If an evaluation reaches the
 * fixed-point iteration limit, it returns NULL with
 * WIRELOG_ERR_ITERATION_LIMIT and no partial result; the limit is fixed, so
 * evaluating the same input again reaches it again.  If the managed-memory
 * budget refuses memory for the result, the error is
 * WIRELOG_ERR_MEMORY_BUDGET; if an allocation for it fails, it is
 * WIRELOG_ERR_MEMORY.
 */
WIRELOG_API wirelog_result_t *
wirelog_evaluate(wirelog_executor_t *executor, wirelog_error_t *error);

/* ======================================================================== */
/* Result API                                                               */
/* ======================================================================== */

/**
 * Return the rows of a relation, or NULL if it has no rows or the result has
 * no entry for @relation_name.
 */
WIRELOG_API const void *
wirelog_result_get_relation(const wirelog_result_t *result,
    const char *relation_name);

/**
 * Return the number of rows of a relation.
 *
 * 0 means that the relation has no rows or that the result has no entry for
 * @relation_name: an unknown name, or a relation that heads no rule even if
 * it holds facts.  wirelog_result_write_csv() tells the two apart.
 */
WIRELOG_API uint64_t
wirelog_result_relation_cardinality(const wirelog_result_t *result,
    const char *relation_name);

/**
 * Write the rows of a relation to @output_file, replacing the file.
 *
 * A relation with no rows gives an empty file and returns true.  A row of a
 * relation with no columns is written as a blank line.  If the result has no
 * entry for @relation_name, the call returns false with WIRELOG_ERR_EXEC and
 * does not open the file.
 */
WIRELOG_API bool
wirelog_result_write_csv(const wirelog_result_t *result,
    const char *relation_name, const char *output_file,
    wirelog_error_t *error);

WIRELOG_API void
wirelog_result_free(wirelog_result_t *result);

/* ======================================================================== */
/* Utility API                                                              */
/* ======================================================================== */

WIRELOG_API const char *
wirelog_version_string(void);

/**
 * Return the stable enumerator name for a code defined by this library,
 * including "WIRELOG_OK" and "WIRELOG_ERR_UNKNOWN", or NULL for an
 * undefined value. The returned string is static and must not be freed.
 */
WIRELOG_API const char *
wirelog_error_name(wirelog_error_t error);

/** Return display text for diagnostics. Use wirelog_error_name() for identity. */
WIRELOG_API const char *
wirelog_error_string(wirelog_error_t error);

WIRELOG_API bool
wirelog_config_embedded(void);

WIRELOG_API bool
wirelog_config_ipc(void);

WIRELOG_API bool
wirelog_config_threads(void);

#ifdef __cplusplus
}
#endif

/* ======================================================================== */
/* Umbrella includes                                                        */
/*                                                                          */
/* Pull in the rest of the public API so users only need this header.       */
/* Each sub-header has its own include guard, so this is cycle-safe;        */
/* sub-headers may also reference the opaque types declared above.          */
/* ======================================================================== */

#include "wirelog/wirelog-export.h"
#include "wirelog/wirelog-types.h"
#include "wirelog/wirelog-parser.h"
#include "wirelog/wirelog-ir.h"
#include "wirelog/wirelog-optimizer.h"
#include "wirelog/wirelog-easy.h"
#include "wirelog/wirelog-advanced.h"
#include "wirelog/wirelog-extension.h"
#include "wirelog/io/io_adapter.h"

#endif /* WIRELOG_H */
