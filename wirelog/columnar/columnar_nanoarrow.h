/*
 * backend/columnar_nanoarrow.h - wirelog Nanoarrow Columnar Backend
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * INTERNAL HEADER - not installed, not part of public API.
 *
 * ========================================================================
 * Overview
 * ========================================================================
 *
 * The nanoarrow columnar backend stores relations in row-major int64_t
 * buffers and uses Apache Arrow schemas (via nanoarrow) for type metadata.
 * Evaluation uses a stack-based relational algebra interpreter executing
 * the wl_plan_t operator sequence with semi-naive fixed-point
 * iteration for recursive strata.
 *
 * ========================================================================
 * Evaluation Model
 * ========================================================================
 *
 * Plan operators are emitted in post-order (left child first), forming a
 * stack machine:
 *
 *   VARIABLE(rel)   -> push named relation onto eval stack
 *   MAP(indices)    -> pop, project columns, push result
 *   FILTER(expr)    -> pop, apply predicate, push filtered result
 *   JOIN(right,keys)-> pop left, join with named right, push output
 *   ANTIJOIN(...)   -> pop left, remove rows matching right, push
 *   CONCAT          -> pop top two, concatenate, push union
 *   CONSOLIDATE     -> pop, sort+deduplicate, push
 *   REDUCE(agg)     -> pop, group-by + aggregate, push
 *   SEMIJOIN(...)   -> pop left, semijoin with right, push left cols only
 *
 * Column name tracking: each stack entry carries column names for
 * variable→position resolution in JOIN conditions.
 */

#ifndef WL_BACKEND_COLUMNAR_NANOARROW_H
#define WL_BACKEND_COLUMNAR_NANOARROW_H

#include "../backend.h"
#include "../exec_plan.h"
#include "columnar/memory_governor.h"

/* ======================================================================== */
/* K-Fusion Metadata                                                        */
/* ======================================================================== */

/**
 * wl_plan_op_k_fusion_t:
 *
 * Backend-specific metadata for a WL_PLAN_OP_K_FUSION operator.
 * Stored in wl_plan_op_t.opaque_data and owned by the plan.
 *
 * A K_FUSION operator encapsulates K independent operator sequences
 * (one per semi-naive delta copy) for parallel workqueue execution.
 * Each sequence in k_ops[d] is annotated with appropriate delta_mode
 * values: position d uses FORCE_DELTA; all other IDB positions use
 * FORCE_FULL.
 *
 * @k:          Number of delta copies (>= 2).
 * @k_ops:      Array of K operator sequence pointers (each owned here).
 * @k_op_counts: Number of operators in each sequence k_ops[d].
 */
typedef struct {
    uint32_t k;
    wl_plan_op_t **k_ops;
    uint32_t *k_op_counts;
} wl_plan_op_k_fusion_t;

/* ======================================================================== */
/* LFTJ Metadata (Issue #195)                                               */
/* ======================================================================== */

/**
 * wl_plan_op_lftj_t:
 *
 * Backend-specific metadata for a WL_PLAN_OP_LFTJ operator.
 * Stored in wl_plan_op_t.opaque_data and owned by the plan.
 *
 * Encodes a multi-way leapfrog triejoin over k >= 3 EDB relations,
 * all sharing a single join key column.  The operator produces output
 * in binary-join-compatible format: all columns from each relation
 * concatenated in order (key column duplicated per relation), matching
 * what a cascade of WL_PLAN_OP_JOIN would produce.  This lets the
 * downstream WL_PLAN_OP_MAP use its original project_indices unchanged.
 *
 * @k:         Number of input relations (>= 3).
 * @rel_names: Owned array of k null-terminated relation name strings.
 * @key_cols:  Owned array of k join key column indices (one per relation).
 */
typedef struct {
    uint32_t k;
    char **rel_names;
    uint32_t *key_cols;
} wl_plan_op_lftj_t;

/* Borrowed from the session; callers retaining it must call retain(). */
wl_columnar_memory_governor_ref_t *
col_session_memory_governor_ref(wl_session_t *session);

/* ======================================================================== */
/* Exchange Metadata (Issue #316)                                           */
/* ======================================================================== */

/**
 * wl_plan_op_exchange_t:
 *
 * Backend-specific metadata for a WL_PLAN_OP_EXCHANGE operator.
 * Stored in wl_plan_op_t.opaque_data and owned by the plan.
 *
 * Specifies the key columns used for hash-based redistribution across
 * workers.  The hash function matches col_rel_partition_by_key
 * (XXH3_64bits over concatenated key column values).
 *
 * @num_workers:       Number of target workers (W).
 * @key_col_idxs:      IDB partition key columns (owned array): the columns
 *                      a join of the stratum reads this relation by where
 *                      the relation is a direct operand of that join
 *                      (Issue #2118).
 * @key_col_count:     Number of IDB key columns.
 * @edb_key_col_idxs:  Columns of an EDB that is a direct operand of a join
 *                      against a relation of the stratum (owned), matching
 *                      that relation's columns through the join; NULL
 *                      otherwise.
 * @edb_key_col_count: Number of EDB key columns.
 * @edb_rel_name:      Name of the EDB relation tdd_init_workers_hybrid
 *                      hash-partitions by edb_key_col_idxs (owned string).
 *                      Set only when the stratum relation it is joined
 *                      with is partitioned, by its own key_col_idxs, by
 *                      exactly the columns that join reads it by, and
 *                      every relation of the stratum that reads this EDB
 *                      reads it once and names it with the same keys
 *                      (Issue #2118); all other non-IDB
 *                      relations are replicated for correctness (e.g.
 *                      anti-join tables need full copies).
 */
typedef struct {
    uint32_t num_workers;
    uint32_t *key_col_idxs;     /* owned: IDB partition key columns */
    uint32_t key_col_count;
    uint32_t *edb_key_col_idxs; /* owned: EDB-side join columns */
    uint32_t edb_key_col_count;
    char *edb_rel_name;         /* owned: EDB relation to partition */
} wl_plan_op_exchange_t;

/*
 * NOTE: wl_col_session_t and COL_SESSION() are defined in columnar_nanoarrow.c
 * because col_rel_t (a private implementation type) cannot be declared in this
 * header. See columnar_nanoarrow.c for the full memory layout documentation.
 *
 * Summary of the embedding contract:
 *   - wl_col_session_t embeds wl_session_t as its first field (base)
 *   - (wl_col_session_t *)session is safe per C11 §6.7.2.1 ¶15
 *   - session.c:38 sets (*out)->backend after col_session_create returns
 *   - All col_session_* vtable functions cast via COL_SESSION() internally
 *
 * @see backend_dd.c:35-44 for the embedding pattern reference
 * @see session.h:38-40 for canonical wl_session_t definition
 */

/**
 * col_delta_timestamp_t - Per-row provenance record for delta tracking.
 *
 * Attached to rows in delta relations produced by col_eval_stratum().
 * Records when and where each row was first derived during semi-naive
 * fixed-point evaluation.  Used for debugging row lineage and by Phase 3C
 * frontier tracking.
 *
 * Fields:
 *   iteration    Fixed-point iteration (0-based) that first produced this row.
 *   stratum      Stratum index within the evaluation plan (0-based).
 *   worker       K-fusion worker index (0 = sequential / non-parallel path).
 *   _reserved    Must be zero (reserved for future use).
 *   multiplicity Signed weight in Z-set semantics (1 = insert, -1 = retract,
 *                >1 = bulk insert, <-1 = bulk delete).  All newly derived
 *                rows are stamped with multiplicity=1.
 */
typedef struct {
    uint32_t iteration;
    uint32_t stratum;
    uint32_t worker;
    uint32_t _reserved;
    int64_t multiplicity;
} col_delta_timestamp_t;

/* ======================================================================== */
/* Frontier Tracking (Phase 3B)                                             */
/* ======================================================================== */

/**
 * col_frontier_t - Minimum processed (iteration, stratum) boundary.
 *
 * Frontier tracks the lowest (iteration, stratum) pair that has been fully
 * processed. Data with (iter, strat) <= frontier can be skipped in evaluation.
 *
 * Used to:
 *   - Skip redundant recalculation of old iterations
 *   - Clean up old relation snapshots and arrangement entries
 *   - Enable streaming consolidation (only process new deltas)
 *
 * Ordering: (iter1, strat1) <= (iter2, strat2) iff
 *   iter1 < iter2 OR (iter1 == iter2 AND strat1 <= strat2)
 */
typedef struct {
    uint32_t iteration;
    uint32_t stratum;
} col_frontier_t;

/**
 * col_frontier_2d_t - 2D frontier for epoch-aware incremental evaluation.
 *
 * Issue #103: Tracks both insertion epoch and iteration for convergence.
 * Enables proper skip condition across multiple insertion epochs:
 * an iteration is skipped only if it was ALREADY processed in the
 * SAME outer_epoch.
 *
 * @outer_epoch: Insertion epoch at which convergence occurred.
 *               Incremented by col_session_insert_incremental().
 * @iteration:   Iteration within outer_epoch at which stratum converged
 *               (UINT32_MAX if not yet converged in this epoch).
 */
typedef struct {
    uint32_t outer_epoch;
    uint32_t iteration;
} col_frontier_2d_t;

/* ======================================================================== */
/* Arrangement Layer (Phase 3C)                                             */
/* ======================================================================== */

/**
 * col_arrangement_t - Persistent hash index over a subset of columns.
 *
 * Indexes a col_rel_t on `key_count` columns specified by `key_cols[]`.
 * Rows are hashed into `nbuckets` buckets using FNV-1a over the key values.
 *
 * The hash table uses chaining (separate lists per bucket):
 *   ht_head[bucket]  upper 32 bits = generation, lower 32 bits = row index
 *                    UINT32_MAX row index = empty
 *   ht_next[row]     UINT32_MAX = end of chain; else = next row in chain
 *
 * `indexed_rows` tracks how many rows from the relation are currently
 * indexed.  When indexed_rows < rel->nrows an incremental update is needed.
 *
 * `content_hash` stores a fingerprint of the relation when last rebuilt
 * (reserved for future staleness detection; currently unused).
 *
 * Arrangement rebuild and probe operations are session-owned.  Worker
 * sessions use independent clones, so a rebuild is never concurrent with a
 * probe of the same arrangement; the tagged 64-bit head is not a published
 * cross-thread atomic value.
 */
typedef struct {
    uint32_t *key_cols;    /* owned, column positions in the relation     */
    uint32_t key_count;    /* number of key columns                       */
    uint32_t nbuckets;     /* hash table size (power of 2)                */
    uint64_t *ht_head;     /* owned, tagged generation + row index        */
    uint32_t *ht_next;     /* owned, size=capacity; UINT32_MAX=end        */
    uint32_t ht_cap;       /* allocated size of ht_next[]                 */
    uint32_t indexed_rows; /* rows indexed so far                         */
    uint64_t content_hash; /* fingerprint at last full rebuild (reserved) */
    uint32_t generation;   /* current bucket epoch; zero means unbuilt    */
    /* Issue #1380: when non-NULL, ht_head/ht_next growth and release are
     * reported under WL_MEM_SUBSYS_ARRANGEMENT.  Set by the registry that
     * owns the entry; NULL for arrangements built outside a session. */
    struct wl_mem_ledger *ledger;
    /* Arrangement-owned admission lifetime.  The reservation covers only
     * ht_head/ht_next; the reference survives tombstone rebuilds. */
    wl_columnar_memory_governor_ref_t *memory_governor;
    wl_columnar_memory_reservation_t reservation;
    uint64_t reserved_bytes;
} col_arrangement_t;

/**
 * col_session_get_arrangement:
 *
 * Return (or lazily create) an arrangement for `rel_name` keyed on
 * `key_cols[0..key_count)`. Stale source generations require a full rebuild;
 * a matching generation with additional rows uses an incremental update.
 * If an active lease prevents either operation, mark rebuilding deferred
 * and return NULL. Final lease release invalidates the index; the next
 * lookup rebuilds lazily. A lease protects index storage, not source columns.
 *
 * Returns NULL on allocation failure, invalid input, a missing relation,
 * or when an active lease prevents returning a fresh index.
 *
 * @param sess       A wl_session_t* backed by the columnar backend.
 * @param rel_name   Relation to index.
 * @param key_cols   Column positions to hash on.
 * @param key_count  Number of key columns.
 */
col_arrangement_t *
col_session_get_arrangement(wl_session_t *sess, const char *rel_name,
    const uint32_t *key_cols, uint32_t key_count);

/**
 * col_arrangement_find_first:
 *
 * Return the first row index in `rel` matching the key columns of `key_row`
 * under `arr`.  Returns UINT32_MAX if no match.
 */
uint32_t
col_arrangement_find_first(const col_arrangement_t *arr,
    int64_t *const *columns, uint32_t rel_ncols,
    const int64_t *key_row);

/**
 * col_arrangement_find_next:
 *
 * Given a row index previously returned by col_arrangement_find_first or
 * col_arrangement_find_next, return the next matching row index in the
 * same chain, or UINT32_MAX if there are no more matches.
 *
 * Caller must verify the returned row actually matches the key (there may
 * be false positives from hash collisions).
 */
uint32_t
col_arrangement_find_next(const col_arrangement_t *arr, uint32_t row_idx);

/**
 * col_session_invalidate_arrangements:
 *
 * Mark all arrangements for `rel_name` as stale (indexed_rows = 0).
 * Called after consolidation modifies relation data.
 * Next call to col_session_get_arrangement will trigger a full rebuild.
 */
void
col_session_invalidate_arrangements(wl_session_t *sess, const char *rel_name);

/**
 * col_session_get_iteration_count:
 *
 * Return the number of fixed-point iterations performed during the last
 * evaluation.  Returns 0 if no evaluation has occurred yet.
 *
 * @param sess  A wl_session_t* backed by the columnar backend.
 */
uint32_t
col_session_get_iteration_count(wl_session_t *sess);

/* Type the session records for physical lane @lane of @relation's rows.  The
 * program has no types for a rule head with neither a `.decl` nor facts; this
 * does.  An aggregate's lane is recorded as int64, except for sum(), min(),
 * max() or avg() of an operand the plan knows is a float; min() or max() of
 * symbols is therefore int64 too (#2520).  Returns false and leaves @out
 * alone when the session has no such relation, the relation no such lane, or
 * its rows no recorded types. */
bool
col_session_relation_lane_type(wl_session_t *sess, const char *relation,
    uint32_t lane, wirelog_column_type_t *out);

/* Return the last scalar-expression status recorded by evaluation. */
int
col_session_get_expression_status(wl_session_t *sess);

/*
 * Iteration-cap scope of one public facade call (#2345).
 *
 * Raw wl_session_snapshot() and wl_session_step() return 0 when an evaluation
 * stops at the fixed-point iteration limit, and a raw snapshot still delivers
 * the partial image.  A facade opens a scope before the raw call and closes it
 * after: inside the scope a capped snapshot delivers no rows, and close()
 * reports whether an evaluation in the call reached the limit.  open() saves
 * the previous scope in @saved and close() restores it, so a host callback
 * that re-enters a facade on the same session (outside the facades' contract)
 * does not clobber the outer call.  The scope is facade-private: a raw call
 * made inside it is withheld too.
 */
typedef struct {
    bool withhold;
    bool hit;
} col_session_cap_scope_t;

void
col_session_cap_scope_open(wl_session_t *sess, col_session_cap_scope_t *saved);

bool
col_session_cap_scope_close(wl_session_t *sess,
    const col_session_cap_scope_t *saved);

/**
 * col_session_get_perf_stats:
 *
 * Return accumulated profiling counters (nanoseconds) from the last
 * wl_session_snapshot() call.  Counters reset at evaluation start.
 * All out-parameters are NULL-safe.
 *
 * @param sess                    A wl_session_t* backed by the columnar backend.
 * @param out_consolidation_ns    Time in col_op_consolidate_incremental_delta.
 * @param out_kfusion_ns          Total time in col_op_k_fusion.
 * @param out_kfusion_alloc_ns    Phase: calloc of results/workers/worker_sess.
 * @param out_kfusion_dispatch_ns Phase: submit loop + wl_workqueue_wait_all.
 * @param out_kfusion_merge_ns    Phase: col_rel_merge_k + eval_stack_push.
 * @param out_kfusion_cleanup_ns  Phase: result/mat_cache/arr/darr free loops.
 */
void
col_session_get_perf_stats(wl_session_t *sess, uint64_t *out_consolidation_ns,
    uint64_t *out_kfusion_ns,
    uint64_t *out_kfusion_alloc_ns,
    uint64_t *out_kfusion_dispatch_ns,
    uint64_t *out_kfusion_merge_ns,
    uint64_t *out_kfusion_cleanup_ns);

/**
 * wl_columnar_mem_stats_t:
 *
 * Memory instrumentation snapshot returned by col_session_get_mem_stats()
 * (Issue #1380).  All byte values are exact allocation sizes.
 *
 *   budget_bytes            Ledger budget (0 = unlimited).
 *   current_bytes           Bytes currently charged across all subsystems.
 *   peak_bytes              Session-lifetime high-water mark of current_bytes.
 *   subsys_current_bytes    Per-subsystem current, indexed by WL_MEM_SUBSYS_*.
 *   subsys_peak_bytes       Per-subsystem high-water marks.
 *   rss_peak_bytes          Process peak RSS (getrusage ru_maxrss), 0 if
 *                           the platform does not expose it.
 *   worker_reports          Number of TDD worker ledgers folded in so far.
 *   worker_peak_max_bytes   Largest single worker ledger peak.
 *   worker_peak_sum_bytes   Sum of worker ledger peaks (upper bound on
 *                           concurrent worker footprint).
 */
typedef struct {
    uint64_t budget_bytes;
    uint64_t current_bytes;
    uint64_t peak_bytes;
    uint64_t subsys_current_bytes[8];
    uint64_t subsys_peak_bytes[8];
    uint64_t rss_peak_bytes;
    uint64_t worker_reports;
    uint64_t worker_peak_max_bytes;
    uint64_t worker_peak_sum_bytes;
} wl_columnar_mem_stats_t;

/**
 * col_session_get_mem_stats:
 *
 * Fill @out with the session's memory instrumentation counters.  The
 * subsystem arrays are indexed by WL_MEM_SUBSYS_* (see mem_ledger.h);
 * wl_columnar_mem_subsys_name() maps an index to its name.
 *
 * @param sess  A wl_session_t* backed by the columnar backend.
 * @param out   Receives the stats; zeroed first.  NULL-safe.
 */
void
col_session_get_mem_stats(wl_session_t *sess, wl_columnar_mem_stats_t *out);

/**
 * wl_columnar_mem_subsys_name:
 *
 * Return the human-readable name of subsystem @subsys, or NULL when the
 * index is out of range.  @out_count, when non-NULL, receives the number
 * of subsystems.
 */
const char *
wl_columnar_mem_subsys_name(int subsys, int *out_count);

/**
 * col_session_get_consolidation_stats:
 *
 * Return fast-path and slow-path hit counts for incremental consolidation
 * accumulated across the last wl_session_snapshot() call.
 * All out-parameters are NULL-safe.
 *
 * @param sess           A wl_session_t* backed by the columnar backend.
 * @param out_fast_hits  Calls where all delta > all old (O(D) fast path).
 * @param out_slow_hits  Calls requiring O(N+D) merge walk (interleaved).
 */
void
col_session_get_consolidation_stats(wl_session_t *sess,
    uint64_t *out_fast_hits,
    uint64_t *out_slow_hits);

/**
 * col_session_get_exchange_time_ns:
 *
 * Return legacy coordinator serial time across the last wl_session_snapshot()
 * call.  This includes recursive TDD exchange scatter/gather and the
 * non-recursive TDD coordinator merge path.  out_exchange_ns is NULL-safe.
 *
 * @param sess            A wl_session_t* backed by the columnar backend.
 * @param out_exchange_ns Accumulated exchange wall time in nanoseconds.
 */
void
col_session_get_exchange_time_ns(wl_session_t *sess,
    uint64_t *out_exchange_ns);

/**
 * col_session_get_tdd_perf_stats:
 *
 * Return recursive TDD evaluator profiling counters accumulated across the
 * last wl_session_snapshot() call.  These counters split each sub-pass
 * round into phases, for benchmark measurement only.
 * All out-parameters are NULL-safe.
 *
 * @param sess                 A wl_session_t* backed by the columnar backend.
 * @param out_total_ns         Total recursive TDD evaluator wall time.
 * @param out_dispatch_wait_ns Submit loop plus wait barrier time.
 * @param out_submit_loop_ns   Workqueue submit loop wall time.
 * @param out_wait_barrier_ns  Dispatch through join, with the channel pump.
 * @param out_worker_sum_ns    Sum of worker sub-pass wall runtimes.
 * @param out_worker_max_ns    Sum of per-sub-pass maximum worker runtimes.
 * @param out_idle_estimate_ns Estimated barrier/idle time: max(wait - worker max, 0).
 * @param out_queue_drain_ns   Delta matrix coalesce time after the join.
 * @param out_convergence_ns   Worker empty-delta and convergence checks.
 * @param out_exchange_ns      Recursive TDD exchange scatter/gather time.
 * @param out_final_merge_ns   Final coordinator worker-result merge/dedup time.
 */
void
col_session_get_tdd_perf_stats(wl_session_t *sess, uint64_t *out_total_ns,
    uint64_t *out_dispatch_wait_ns, uint64_t *out_submit_loop_ns,
    uint64_t *out_wait_barrier_ns, uint64_t *out_worker_sum_ns,
    uint64_t *out_worker_max_ns, uint64_t *out_idle_estimate_ns,
    uint64_t *out_queue_drain_ns,
    uint64_t *out_convergence_ns, uint64_t *out_exchange_ns,
    uint64_t *out_final_merge_ns);

/**
 * col_session_get_darr_count:
 *
 * Return the number of delta arrangement cache entries currently held by
 * the session.  On the main session this is expected to be 0 after
 * K-fusion evaluation (delta caches are per-worker and freed on dispatch
 * completion).  Intended for testing the per-worker isolation invariant.
 *
 * @param sess  A wl_session_t* backed by the columnar backend.
 */
uint32_t
col_session_get_darr_count(wl_session_t *sess);

/**
 * col_compute_affected_strata:
 *
 * Identify which strata need re-evaluation after new facts are inserted into
 * `inserted_relation`.  Returns a uint64_t bitmask where bit i is set if
 * stratum i directly or transitively depends on that relation.
 *
 * Uses SIMD (ARM NEON or SSE2) to accelerate bitmask union operations when
 * more than 8 strata are present.  Supports up to 64 strata.
 *
 * @param session           Active session backed by the columnar backend.
 * @param inserted_relation Name of the EDB relation receiving new facts.
 * @return Bitmask of affected stratum indices; 0 on invalid input.
 */
uint64_t
col_compute_affected_strata(wl_session_t *session,
    const char *inserted_relation);

/**
 * col_session_get_frontier:
 *
 * Copy the per-stratum frontier value for stratum index @stratum_idx into
 * @out_frontier.  Returns 0 on success, EINVAL if @session or @out_frontier
 * is NULL, or if @stratum_idx is out of range.
 *
 * This accessor is provided for testing: production code accesses frontiers
 * via the COL_SESSION() cast which is private to columnar_nanoarrow.c.
 *
 * @param session       Active session backed by the columnar backend.
 * @param stratum_idx   Zero-based stratum index.
 * @param out_frontier  Receives a copy of frontiers[stratum_idx].
 * @return 0 on success, EINVAL on bad arguments or out-of-range index.
 */
int
col_session_get_frontier(wl_session_t *session, uint32_t stratum_idx,
    col_frontier_2d_t *out_frontier);

/**
 * col_compute_affected_rules:
 *
 * Identify which rules need re-evaluation after new facts are inserted into
 * `inserted_relation`.  Returns a uint64_t bitmask where bit i is set if
 * rule i directly or transitively depends on that relation.
 *
 * Rules are enumerated globally across all strata in order: stratum 0
 * relations first (in relation order), then stratum 1, etc.  Rule index i
 * corresponds to the i-th relation encountered in this traversal.
 *
 * Uses SIMD (ARM NEON or SSE2) to accelerate bitmask union operations when
 * more than 8 rules are present.  Supports up to 64 rules.
 *
 * @param session           Active session backed by the columnar backend.
 * @param inserted_relation Name of the EDB relation receiving new facts.
 * @return Bitmask of affected rule indices; 0 on invalid input.
 */
uint64_t
col_compute_affected_rules(wl_session_t *session,
    const char *inserted_relation);

/**
 * col_session_insert:
 *
 * Append facts to an EDB relation.
 *
 * This is the primary insert function for the columnar backend.  With a
 * delta callback installed it hands the rows to
 * col_session_insert_incremental(); otherwise the next step or snapshot
 * re-evaluates every stratum.
 *
 * Facts are appended to the existing relation; existing rows are kept.
 * Schema is lazily initialised on the first call.
 *
 * @param session   Active session created by col_session_create.
 * @param relation  Name of the EDB relation to append to.
 * @param data      Row-major int64_t array, num_rows * num_cols elements.
 * @param num_rows  Number of rows to append.
 * @param num_cols  Number of columns per row.
 * @return 0 on success, EINVAL on bad arguments or column-count mismatch,
 *         ENOENT if the relation is not registered, ENOMEM on allocation failure.
 */
int
col_session_insert(wl_session_t *session, const char *relation,
    const int64_t *data, uint32_t num_rows, uint32_t num_cols);

/**
 * col_session_insert_incremental:
 *
 * Append facts to an EDB relation WITHOUT resetting per-stratum frontiers.
 *
 * Unlike col_session_insert() without a delta callback, this does not by
 * itself ask for a full evaluation (an insert into a second relation still
 * does): a later step with a delta callback evaluates the
 * strata the insert affects, and a later snapshot brings the strata it
 * reaches up to date from the appended rows with occurrence-bound instances
 * (#2114).
 *
 * Facts are appended to the existing relation; existing rows are kept.
 * Schema is lazily initialised on the first call (same rule as col_session_insert).
 * An empty insertion (num_rows == 0) is a safe no-op that returns 0.
 *
 * @param session   Active session created by col_session_create.
 * @param relation  Name of the EDB relation to append to.
 * @param data      Row-major int64_t array, num_rows * num_cols elements.
 * @param num_rows  Number of rows to append (0 is a safe no-op).
 * @param num_cols  Number of columns per row.
 * @return 0 on success, EINVAL on bad arguments or column-count mismatch,
 *         ENOENT if the relation is not registered, ENOMEM on allocation failure.
 */
int
col_session_insert_incremental(wl_session_t *session, const char *relation,
    const int64_t *data, uint32_t num_rows,
    uint32_t num_cols);

#endif /* WL_BACKEND_COLUMNAR_NANOARROW_H */
