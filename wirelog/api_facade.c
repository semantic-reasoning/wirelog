/*
 * api_facade.c - legacy umbrella public API facade.
 *
 * Copyright (C) CleverPlant
 * SPDX-License-Identifier: LGPL-3.0-or-later
 */

#include "wirelog/wirelog.h"

#include "backend.h"
#include "columnar/columnar_nanoarrow.h"
#include "exec_plan_gen.h"
#include "io/csv_reader.h"
#include "ir/program.h"
#include "ir/stratify.h"
#include "passes/fusion.h"
#include "passes/jpp.h"
#include "passes/magic_sets.h"
#include "passes/sip.h"
#include "passes/subsumption.h"
#include "session.h"
#include "session_facts.h"
#include "intern.h"
#include "wirelog-config.h"

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>

#define WIRELOG_EXECUTOR_MAGIC UINT64_C(0x574c455845433831)

int wl_facade_session_error_code(int rc, int expr_status);
int wl_facade_session_error_code_with_budget(int rc, int expr_status,
    bool budget_denied);
int wl_facade_session_error_code_with_cap(int rc, int expr_status,
    bool budget_denied, bool capped);
int wl_facade_fact_mutation_error_code(int rc, bool budget_denied);

struct wirelog_executor {
    uint64_t magic;
    wirelog_program_t *program;
    wl_plan_t *plan;
    wl_session_t *session;
};

typedef struct {
    char *name;
    int64_t *data;
    uint64_t rows;
    uint32_t cols;
    wirelog_column_type_t *types;
    uint64_t capacity_rows;
} wl_result_relation_t;

struct wirelog_result {
    wl_result_relation_t *relations;
    uint32_t count;
    uint32_t capacity;
    wl_columnar_memory_governor_ref_t *memory_governor;
    wl_columnar_memory_reservation_t reservation;
    uint64_t charged_bytes;
    /* The last refused admission was a budget denial, not an overflowing or
     * invalid request (#2525). */
    bool budget_denied;
};

static void
set_error(wirelog_error_t *error, wirelog_error_t value)
{
    if (error)
        *error = value;
}

static char *
wl_strdup(const char *s)
{
    if (!s)
        return NULL;
    size_t len = strlen(s) + 1;
    char *copy = (char *)malloc(len);
    if (copy)
        memcpy(copy, s, len);
    return copy;
}

static bool
checked_add_size(uint64_t a, uint64_t b, uint64_t *out)
{
    if (b > UINT64_MAX - a)
        return false;
    *out = a + b;
    return true;
}

static bool
checked_mul_size(uint64_t a, uint64_t b, uint64_t *out)
{
    if (a != 0 && b > UINT64_MAX / a)
        return false;
    *out = a * b;
    return true;
}

static bool
result_admit(wirelog_result_t *result, uint64_t target,
    wl_columnar_memory_reservation_t *pending)
{
    wl_columnar_memory_governor_t *governor;

    if (!result || !pending)
        return false;
    wl_columnar_memory_reservation_init(pending);
    if (target <= result->charged_bytes)
        return true;
    governor = wl_columnar_memory_governor_ref_get(result->memory_governor);
    wl_columnar_memory_admission_status_t status
        = wl_columnar_memory_reserve_checked(governor, target, pending);
    if (status != WL_COLUMNAR_MEMORY_ADMISSION_OK
        && status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY) {
        result->budget_denied = status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED;
        (void)wl_columnar_memory_release(pending);
        return false;
    }
    if (!wl_columnar_memory_commit(pending, result)) {
        result->budget_denied = false;
        (void)wl_columnar_memory_release(pending);
        return false;
    }
    return true;
}

/* Error for a result that could not get its memory: the governor refused the
 * budget, or an allocation or an overflowing request failed. */
static wirelog_error_t
result_memory_error(const wirelog_result_t *result)
{
    return result->budget_denied ? WIRELOG_ERR_MEMORY_BUDGET
                                 : WIRELOG_ERR_MEMORY;
}

static bool
result_publish_admission(wirelog_result_t *result,
    wl_columnar_memory_reservation_t *pending, uint64_t target)
{
    wl_columnar_memory_reservation_t previous;

    if (target == result->charged_bytes)
        return true;
    wl_columnar_memory_reservation_init(&previous);
    if (!wl_columnar_memory_reservation_move(&previous,
        &result->reservation))
        return false;
    if (!wl_columnar_memory_reservation_move(&result->reservation, pending)) {
        (void)wl_columnar_memory_reservation_move(&result->reservation,
            &previous);
        (void)wl_columnar_memory_release(pending);
        return false;
    }
    (void)wl_columnar_memory_release(&previous);
    result->charged_bytes = target;
    return true;
}

static const wl_ir_relation_info_t *
find_relation(const wirelog_program_t *program, const char *name)
{
    if (!program || !name)
        return NULL;
    for (uint32_t i = 0; i < program->relation_count; i++) {
        const wl_ir_relation_info_t *rel = &program->relations[i];
        if (rel->name && strcmp(rel->name, name) == 0)
            return rel;
    }
    return NULL;
}

static wirelog_executor_t *
checked_executor(void *worker)
{
    wirelog_executor_t *executor = (wirelog_executor_t *)worker;
    if (!executor || executor->magic != WIRELOG_EXECUTOR_MAGIC)
        return NULL;
    return executor;
}

static uint32_t
count_ir_nodes(const wirelog_program_t *program)
{
    if (!program || !program->relation_irs)
        return 0;
    uint32_t total = 0;
    for (uint32_t i = 0; i < program->relation_count; i++)
        total += wl_fusion_count_nodes(program->relation_irs[i]);
    return total;
}

static bool
run_optimizer_pass(wirelog_program_t *program, wirelog_opt_pass_t pass,
    wirelog_error_t *error, uint32_t *passes_applied,
    wirelog_opt_stats_t *stats)
{
    int rc = 0;

    switch (pass) {
    case WIRELOG_OPT_LOGIC_FUSION: {
        wl_fusion_stats_t fusion = { 0 };
        rc = wl_fusion_apply(program, &fusion);
        if (stats)
            stats->fusion_count += fusion.fusions_applied;
        break;
    }
    case WIRELOG_OPT_JOIN_PROJECT_PLAN: {
        wl_jpp_stats_t jpp = { 0 };
        rc = wl_jpp_apply(program, &jpp);
        if (stats)
            stats->join_reorders += jpp.joins_reordered;
        break;
    }
    case WIRELOG_OPT_SEMIJOIN:
        rc = wl_sip_apply(program, NULL);
        break;
    case WIRELOG_OPT_SUBPLAN_SHARING:
    case WIRELOG_OPT_BOOLEAN_SPEC:
        rc = 0;
        break;
    default:
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return false;
    }

    if (rc != 0) {
        set_error(error,
            rc == -1 ? WIRELOG_ERR_MEMORY : WIRELOG_ERR_INVALID_IR);
        return false;
    }

    if (passes_applied)
        (*passes_applied)++;
    return true;
}

static bool
rebuild_after_magic_sets(wirelog_program_t *program, wirelog_error_t *error)
{
    if (!program || !program->magic_sets_applied)
        return true;
    if (wl_ir_program_rebuild_relation_irs(program) != 0) {
        set_error(error, WIRELOG_ERR_MEMORY);
        return false;
    }
    wl_ir_program_free_strata(program);
    int rc = wl_ir_stratify_program(program);
    if (rc != 0) {
        set_error(error, rc == -1 ? WIRELOG_ERR_MEMORY : WIRELOG_ERR_PARSE);
        return false;
    }
    return true;
}

static void
free_result_relation(wl_result_relation_t *rel)
{
    if (!rel)
        return;
    free(rel->name);
    free(rel->types);
    free(rel->data);
}

static wl_result_relation_t *
find_result_relation(const wirelog_result_t *result, const char *relation_name)
{
    if (!result || !relation_name)
        return NULL;
    for (uint32_t i = 0; i < result->count; i++) {
        wl_result_relation_t *rel = &result->relations[i];
        if (rel->name && strcmp(rel->name, relation_name) == 0)
            return rel;
    }
    return NULL;
}

static wl_result_relation_t *
ensure_result_relation(wirelog_result_t *result, const char *relation,
    uint32_t cols)
{
    wl_result_relation_t *existing = find_result_relation(result, relation);
    if (existing)
        return existing->cols == cols ? existing : NULL;

    size_t name_len = strlen(relation) + 1;
    if (name_len == 0)
        return NULL;
    if (result->count == result->capacity) {
        uint32_t next = result->capacity ? result->capacity * 2 : 8;
        uint64_t old_bytes, new_bytes, target;
        if (result->capacity > UINT32_MAX / 2)
            return NULL;
        if (next > UINT32_MAX / sizeof(wl_result_relation_t)
            || !checked_mul_size(result->capacity,
            sizeof(wl_result_relation_t), &old_bytes)
            || !checked_mul_size(next, sizeof(wl_result_relation_t),
            &new_bytes)
            || !checked_add_size(result->charged_bytes,
            new_bytes - old_bytes, &target)
            || !checked_add_size(target, name_len, &target))
            return NULL;
        if (new_bytes > SIZE_MAX)
            return NULL;
        wl_columnar_memory_reservation_t pending;
        if (!result_admit(result, target, &pending)) {
            return NULL;
        }
        wl_result_relation_t *rels
            = (wl_result_relation_t *)malloc((size_t)new_bytes);
        char *name = wl_strdup(relation);
        if (!rels || !name) {
            free(rels);
            free(name);
            (void)wl_columnar_memory_release(&pending);
            return NULL;
        }
        if (result->count >= next) {
            free(name);
            free(rels);
            (void)wl_columnar_memory_release(&pending);
            return NULL;
        }
        if (result->relations)
            memcpy(rels, result->relations, (size_t)old_bytes);
        memset(rels + result->capacity, 0,
            (next - result->capacity) * sizeof(wl_result_relation_t));
        if (result->count >= next) {
            free(name);
            free(rels);
            (void)wl_columnar_memory_release(&pending);
            return NULL;
        }
        rels[result->count].name = name;
        rels[result->count].cols = cols;
        if (!result_publish_admission(result, &pending, target)) {
            free(name);
            free(rels);
            return NULL;
        }
        free(result->relations);
        result->relations = rels;
        result->capacity = next;
    } else {
        uint64_t target;
        if (!checked_add_size(result->charged_bytes, name_len, &target))
            return NULL;
        wl_columnar_memory_reservation_t pending;
        if (!result_admit(result, target, &pending))
            return NULL;
        char *name = wl_strdup(relation);
        if (!name) {
            (void)wl_columnar_memory_release(&pending);
            return NULL;
        }
        result->relations[result->count].name = name;
        result->relations[result->count].cols = cols;
        if (!result_publish_admission(result, &pending, target)) {
            free(name);
            return NULL;
        }
    }

    return &result->relations[result->count++];
}

static bool
append_result_row(wirelog_result_t *result, wl_result_relation_t *rel,
    const int64_t *row)
{
    if (rel->rows == rel->capacity_rows) {
        if (rel->capacity_rows > UINT64_MAX / 2)
            return false;
        uint64_t next = rel->capacity_rows ? rel->capacity_rows * 2 : 16;
        uint64_t old_bytes, new_bytes, target;
        if (!checked_mul_size(rel->capacity_rows, rel->cols, &old_bytes)
            || !checked_mul_size(next, rel->cols, &new_bytes)
            || !checked_mul_size(old_bytes, sizeof(int64_t), &old_bytes)
            || !checked_mul_size(new_bytes, sizeof(int64_t), &new_bytes)
            || new_bytes < old_bytes
            || !checked_add_size(result->charged_bytes,
            new_bytes - old_bytes, &target))
            return false;
        if (new_bytes > SIZE_MAX)
            return false;
        wl_columnar_memory_reservation_t pending;
        if (!result_admit(result, target, &pending))
            return false;
        int64_t *data = (int64_t *)malloc((size_t)new_bytes);
        if (!data) {
            (void)wl_columnar_memory_release(&pending);
            return false;
        }
        if (rel->data && old_bytes > 0)
            memcpy(data, rel->data, (size_t)old_bytes);
        if (!result_publish_admission(result, &pending, target)) {
            free(data);
            return false;
        }
        free(rel->data);
        rel->data = data;
        rel->capacity_rows = next;
    }
    uint64_t row_offset;
    uint64_t row_bytes;
    if (!checked_mul_size(rel->rows, rel->cols, &row_offset)
        || !checked_mul_size(rel->cols, sizeof(int64_t), &row_bytes)
        || row_offset > SIZE_MAX / sizeof(int64_t))
        return false;
    memcpy(rel->data + row_offset, row, (size_t)row_bytes);
    rel->rows++;
    return true;
}

/* A relation's types come from the program, which has them from its `.decl` or
 * its facts, or else from what the session records for its rows. */
static bool
result_set_types(wirelog_result_t *result, const wirelog_program_t *program,
    wl_session_t *session)
{
    for (uint32_t i = 0; i < result->count; i++) {
        wl_result_relation_t *out = &result->relations[i];
        const wl_ir_relation_info_t *decl = find_relation(program, out->name);
        if (!decl || out->cols == 0 || out->types)
            continue;
        uint64_t type_bytes, target;
        if (!checked_mul_size(out->cols, sizeof(*out->types), &type_bytes)
            || !checked_add_size(result->charged_bytes, type_bytes, &target))
            return false;
        if (type_bytes > SIZE_MAX)
            return false;
        wl_columnar_memory_reservation_t pending;
        if (!result_admit(result, target, &pending))
            return false;
        wirelog_column_type_t *types
            = (wirelog_column_type_t *)malloc((size_t)type_bytes);
        if (!types) {
            (void)wl_columnar_memory_release(&pending);
            return false;
        }
        for (uint32_t k = 0; k < out->cols; k++) {
            types[k] = WIRELOG_TYPE_INT64;
            if (!wl_ir_relation_lane_type(decl, k, &types[k]))
                (void)col_session_relation_lane_type(session, out->name, k,
                    &types[k]);
        }
        if (!result_publish_admission(result, &pending, target)) {
            free(types);
            return false;
        }
        out->types = types;
    }
    return true;
}

/* Issue #2514: the snapshot reports rows, so a rule head that derived none
 * has no entry yet.  Add one with no rows for each head the plan evaluates.
 * This runs after the snapshot because a head without a `.decl` may have no
 * width in the program: where rows exist, they have set it. */
static bool
result_add_empty_relations(wirelog_result_t *result, const wl_plan_t *plan,
    const wirelog_program_t *program)
{
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        const wl_plan_stratum_t *stratum = &plan->strata[s];
        for (uint32_t r = 0; r < stratum->relation_count; r++) {
            const char *name = stratum->relations[r].name;
            if (find_result_relation(result, name))
                continue;
            if (!ensure_result_relation(result, name,
                wl_ir_relation_physical_width(find_relation(program, name))))
                return false;
        }
    }
    return true;
}

typedef struct {
    wirelog_result_t *result;
    bool failed;
} wl_collect_ctx_t;

static void
collect_tuple(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    wl_collect_ctx_t *ctx = (wl_collect_ctx_t *)user_data;
    if (!ctx || ctx->failed)
        return;
    wl_result_relation_t *rel = ensure_result_relation(ctx->result, relation,
            ncols);
    if (!rel || !append_result_row(ctx->result, rel, row))
        ctx->failed = true;
}

wirelog_opt_config_t
wirelog_optimizer_get_default_config(void)
{
    return (wirelog_opt_config_t) {
               .enable_logic_fusion = true,
               .enable_join_ordering = true,
               .enable_semijoin = true,
               .enable_subplan_sharing = true,
               .enable_boolean_spec = true,
               .max_join_search_space = 1024,
               .debug_trace = false,
    };
}

/*
 * A parsed `.query` currently carries only an adornment (b/f), not the
 * values that seed the corresponding magic relation.  Applying Magic Sets
 * to such a demand creates an empty guard and silently drops every answer.
 * Keep the public optimizer sound until the query API can provide those
 * seed values.  Callers of wl_magic_sets_apply_with_demands() may still
 * supply and seed explicit demands themselves.
 */
static bool
has_unseeded_bound_query(const wirelog_program_t *program)
{
    if (!program)
        return false;

    for (uint32_t i = 0; i < program->demand_count; i++) {
        if (program->demands[i].bound_mask != 0)
            return true;
    }
    return false;
}

bool
wirelog_optimize_with_config(wirelog_program_t *program,
    const wirelog_opt_config_t *config, wirelog_error_t *error)
{
    if (!program) {
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return false;
    }

    wirelog_opt_config_t default_config;
    if (!config) {
        default_config = wirelog_optimizer_get_default_config();
        config = &default_config;
    }

    wirelog_opt_stats_t stats = {
        .original_node_count = count_ir_nodes(program),
    };
    uint32_t applied = 0;

    int rc = wl_subsumption_apply(program, NULL);
    if (rc != 0) {
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return false;
    }

    if (config->enable_logic_fusion
        && !run_optimizer_pass(program, WIRELOG_OPT_LOGIC_FUSION, error,
        &applied, &stats))
        return false;
    if (config->enable_join_ordering
        && !run_optimizer_pass(program, WIRELOG_OPT_JOIN_PROJECT_PLAN, error,
        &applied, &stats))
        return false;
    if (config->enable_semijoin
        && !run_optimizer_pass(program, WIRELOG_OPT_SEMIJOIN, error, &applied,
        &stats))
        return false;
    if (config->enable_subplan_sharing
        && !run_optimizer_pass(program, WIRELOG_OPT_SUBPLAN_SHARING, error,
        &applied, &stats))
        return false;
    if (config->enable_boolean_spec
        && !run_optimizer_pass(program, WIRELOG_OPT_BOOLEAN_SPEC, error,
        &applied, &stats))
        return false;

    if (!has_unseeded_bound_query(program)) {
        rc = wl_magic_sets_apply_with_demands(
            program, program->demands, program->demand_count, NULL);
        if (rc != 0) {
            set_error(error,
                rc == -1 ? WIRELOG_ERR_MEMORY : WIRELOG_ERR_INVALID_IR);
            return false;
        }
        if (!rebuild_after_magic_sets(program, error))
            return false;
    }

    stats.passes_applied = applied;
    stats.optimized_node_count = count_ir_nodes(program);
    program->optimizer_stats_valid = true;
    program->optimizer_original_node_count = stats.original_node_count;
    program->optimizer_optimized_node_count = stats.optimized_node_count;
    program->optimizer_passes_applied = stats.passes_applied;
    program->optimizer_fusion_count = stats.fusion_count;
    program->optimizer_join_reorders = stats.join_reorders;
    program->optimizer_time_ms = stats.optimization_time_ms;
    set_error(error, WIRELOG_OK);
    return true;
}

bool
wirelog_optimize(wirelog_program_t *program, wirelog_error_t *error)
{
    return wirelog_optimize_with_config(program, NULL, error);
}

bool
wirelog_optimize_apply_pass(wirelog_program_t *program, wirelog_opt_pass_t pass,
    wirelog_error_t *error)
{
    if (!program) {
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return false;
    }
    uint32_t applied = 0;
    bool ok = run_optimizer_pass(program, pass, error, &applied, NULL);
    if (ok)
        set_error(error, WIRELOG_OK);
    return ok;
}

bool
wirelog_optimizer_get_stats(const wirelog_program_t *program,
    wirelog_opt_stats_t *stats)
{
    if (!program || !stats)
        return false;
    if (!program->optimizer_stats_valid)
        return false;
    memset(stats, 0, sizeof(*stats));
    stats->original_node_count = program->optimizer_original_node_count;
    stats->optimized_node_count = program->optimizer_optimized_node_count;
    stats->passes_applied = program->optimizer_passes_applied;
    stats->fusion_count = program->optimizer_fusion_count;
    stats->join_reorders = program->optimizer_join_reorders;
    stats->optimization_time_ms = program->optimizer_time_ms;
    return true;
}

void
wirelog_optimizer_debug_print(const wirelog_program_t *program)
{
    if (!program) {
        fprintf(stderr, "wirelog optimizer: NULL program\n");
        return;
    }

    fprintf(stderr, "wirelog optimizer: relations=%u rules=%u strata=%u\n",
        program->relation_count, program->rule_count, program->stratum_count);
    if (!program->relation_irs)
        return;
    for (uint32_t i = 0; i < program->relation_count; i++) {
        if (!program->relation_irs[i])
            continue;
        fprintf(stderr, "relation %s:\n",
            program->relations[i].name ? program->relations[i].name : "(null)");
        wirelog_ir_node_print(program->relation_irs[i], 2);
    }
}

void
wirelog_optimizer_debug(const wirelog_program_t *program)
{
    wirelog_optimizer_debug_print(program);
}

uint64_t
wirelog_optimizer_cost_estimate(const wirelog_program_t *program)
{
    return count_ir_nodes(program);
}

int
wirelog_load_all_facts(const wirelog_program_t *prog, void *worker)
{
    wirelog_executor_t *executor = checked_executor(worker);
    if (!prog || !executor || executor->program != prog)
        return -1;
    return wl_session_load_facts(executor->session, prog);
}

int
wirelog_load_input_files(const wirelog_program_t *prog, void *worker)
{
    wirelog_executor_t *executor = checked_executor(worker);
    if (!prog || !executor || executor->program != prog)
        return -1;
    return wl_session_load_input_files(executor->session, prog);
}

wirelog_executor_t *
wirelog_executor_create(wirelog_program_t *program, wirelog_error_t *error)
{
    if (!program) {
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return NULL;
    }

    wirelog_executor_t *executor
        = (wirelog_executor_t *)calloc(1, sizeof(wirelog_executor_t));
    if (!executor) {
        set_error(error, WIRELOG_ERR_MEMORY);
        return NULL;
    }
    executor->magic = WIRELOG_EXECUTOR_MAGIC;
    executor->program = program;

    if (wl_plan_from_program(program, &executor->plan) != 0) {
        wirelog_executor_free(executor);
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return NULL;
    }
    int session_rc = wl_session_create(wl_backend_columnar(), executor->plan,
            1, &executor->session);
    if (session_rc != 0) {
        wirelog_executor_free(executor);
        /* Session creation reports a budget denial with its own code, apart
         * from an allocation failure (ENOMEM) and from a governor total that
         * overflows (EOVERFLOW). */
        set_error(error, session_rc == WL_INTERN_ERR_MEMORY_BUDGET
            ? WIRELOG_ERR_MEMORY_BUDGET
            : session_rc == ENOMEM ? WIRELOG_ERR_MEMORY
            : WIRELOG_ERR_EXEC);
        return NULL;
    }
    int load_rc = wl_session_load_facts(executor->session, program);
    if (load_rc != 0) {
        wirelog_error_t result = (wirelog_error_t)
            wl_facade_session_error_code_with_budget(load_rc, 0,
                wl_session_budget_denied(executor->session));
        wirelog_executor_free(executor);
        set_error(error, result);
        return NULL;
    }
    load_rc = wl_session_load_input_files(executor->session, program);
    if (load_rc != 0) {
        int mapped = wl_facade_session_error_code_with_budget(load_rc, 0,
                wl_session_budget_denied(executor->session));
        wirelog_error_t result = mapped == WIRELOG_ERR_EXEC
            ? WIRELOG_ERR_IO : (wirelog_error_t)mapped;
        wirelog_executor_free(executor);
        set_error(error, result);
        return NULL;
    }

    set_error(error, WIRELOG_OK);
    return executor;
}

void
wirelog_executor_free(wirelog_executor_t *executor)
{
    if (!executor)
        return;
    executor->magic = 0;
    wl_session_destroy(executor->session);
    wl_plan_free(executor->plan);
    free(executor);
}

bool
wirelog_load_facts_from_csv(wirelog_executor_t *executor,
    const char *relation_name, const char *csv_file, wirelog_error_t *error)
{
    if (!executor || !relation_name || !csv_file) {
        set_error(error, WIRELOG_ERR_EXEC);
        return false;
    }
    const wl_ir_relation_info_t *rel
        = find_relation(executor->program, relation_name);
    if (!rel) {
        set_error(error, WIRELOG_ERR_INVALID_IR);
        return false;
    }

    int64_t *data = NULL;
    uint32_t nrows = 0;
    uint32_t ncols = 0;
    wirelog_column_type_t *types = NULL;
    /* Physical width (#985), and physical-indexed types to match: this is
     * the CSV row stride and the stride the rows are inserted at, so an
     * inline compound column contributes compound_arity slots, each of its
     * declared slot type or int64, rather than one column.  Same expansion
     * as wirelog_io_ctx_create_for_relation() (io/io_ctx.c). */
    uint32_t phys = wl_ir_relation_physical_width(rel);
    if (phys > 0 && rel->columns) {
        types = (wirelog_column_type_t *)malloc(
            phys * sizeof(wirelog_column_type_t));
        if (!types) {
            set_error(error, WIRELOG_ERR_MEMORY);
            return false;
        }
        for (uint32_t k = 0; k < phys; k++) {
            types[k] = WIRELOG_TYPE_INT64;
            (void)wl_ir_relation_lane_type(rel, k, &types[k]);
        }
    }

    int rc = wl_csv_read_file_ex(csv_file, ',', types, phys,
            &data, &nrows, &ncols, executor->program->intern);
    free(types);
    if (rc != 0) {
        /* Interning a symbol is the reader's governed admission. */
        set_error(error, rc == WL_CSV_ERR_MEMORY ? WIRELOG_ERR_MEMORY
                         : rc == WL_CSV_ERR_BUDGET ? WIRELOG_ERR_MEMORY_BUDGET
                                                   : WIRELOG_ERR_IO);
        return false;
    }

    rc = wl_session_insert(executor->session, relation_name, data, nrows,
            ncols);
    free(data);
    if (rc != 0) {
        set_error(error, (wirelog_error_t)wl_facade_fact_mutation_error_code(
                rc, wl_session_budget_denied(executor->session)));
        return false;
    }
    set_error(error, WIRELOG_OK);
    return true;
}

wirelog_result_t *
wirelog_evaluate(wirelog_executor_t *executor, wirelog_error_t *error)
{
    if (!executor || !executor->session) {
        set_error(error, WIRELOG_ERR_EXEC);
        return NULL;
    }

    wirelog_result_t *result
        = (wirelog_result_t *)calloc(1, sizeof(wirelog_result_t));
    if (!result) {
        set_error(error, WIRELOG_ERR_MEMORY);
        return NULL;
    }

    result->memory_governor
        = col_session_memory_governor_ref(executor->session);
    if (!result->memory_governor) {
        free(result);
        set_error(error, WIRELOG_ERR_MEMORY);
        return NULL;
    }
    wl_columnar_memory_governor_ref_retain(result->memory_governor);
    wl_columnar_memory_reservation_init(&result->reservation);
    if (!result_admit(result, sizeof(*result), &result->reservation)) {
        wirelog_error_t code = result_memory_error(result);
        (void)wl_columnar_memory_release(&result->reservation);
        wl_columnar_memory_governor_ref_release(result->memory_governor);
        free(result);
        set_error(error, code);
        return NULL;
    }
    result->charged_bytes = sizeof(*result);

    wl_collect_ctx_t ctx = {
        .result = result,
        .failed = false,
    };
    col_session_cap_scope_t cap_scope;
    col_session_cap_scope_open(executor->session, &cap_scope);
    int snapshot_rc = wl_session_snapshot(executor->session, collect_tuple,
            &ctx);
    bool capped = col_session_cap_scope_close(executor->session, &cap_scope);
    if (snapshot_rc != 0 || ctx.failed || capped) {
        wirelog_error_t code;
        if (ctx.failed)
            code = result_memory_error(result);
        else
            code = (wirelog_error_t)wl_facade_session_error_code_with_cap(
                snapshot_rc,
                col_session_get_expression_status(executor->session),
                wl_session_budget_denied(executor->session), capped);
        wirelog_result_free(result);
        set_error(error, code);
        return NULL;
    }
    if (!result_add_empty_relations(result, executor->plan, executor->program)
        || !result_set_types(result, executor->program, executor->session)) {
        wirelog_error_t code = result_memory_error(result);
        wirelog_result_free(result);
        set_error(error, code);
        return NULL;
    }

    set_error(error, WIRELOG_OK);
    return result;
}

const void *
wirelog_result_get_relation(const wirelog_result_t *result,
    const char *relation_name)
{
    wl_result_relation_t *rel = find_result_relation(result, relation_name);
    if (!rel || rel->rows == 0)
        return NULL;
    return rel->data;
}

uint64_t
wirelog_result_relation_cardinality(const wirelog_result_t *result,
    const char *relation_name)
{
    wl_result_relation_t *rel = find_result_relation(result, relation_name);
    return rel ? rel->rows : 0;
}

bool
wirelog_result_write_csv(const wirelog_result_t *result,
    const char *relation_name, const char *output_file, wirelog_error_t *error)
{
    wl_result_relation_t *rel = find_result_relation(result, relation_name);
    if (!rel || !output_file) {
        set_error(error, WIRELOG_ERR_EXEC);
        return false;
    }

    FILE *out = fopen(output_file, "w");
    if (!out) {
        set_error(error, WIRELOG_ERR_IO);
        return false;
    }

    for (uint64_t r = 0; r < rel->rows; r++) {
        for (uint32_t c = 0; c < rel->cols; c++) {
            if (c > 0)
                fputc(',', out);
            int64_t raw = rel->data[r * rel->cols + c];
            if (rel->types && rel->types[c] == WIRELOG_TYPE_FLOAT) {
                double value;
                memcpy(&value, &raw, sizeof(value));
                fprintf(out, "%.17g", value);
            } else {
                fprintf(out, "%" PRId64, raw);
            }
        }
        fputc('\n', out);
    }

    if (fclose(out) != 0) {
        set_error(error, WIRELOG_ERR_IO);
        return false;
    }
    set_error(error, WIRELOG_OK);
    return true;
}

void
wirelog_result_free(wirelog_result_t *result)
{
    if (!result)
        return;
    for (uint32_t i = 0; i < result->count; i++)
        free_result_relation(&result->relations[i]);
    free(result->relations);
    (void)wl_columnar_memory_release(&result->reservation);
    wl_columnar_memory_governor_ref_release(result->memory_governor);
    free(result);
}

const char *
wirelog_version_string(void)
{
    return WIRELOG_VERSION_STRING;
}

const char *
wirelog_error_name(wirelog_error_t error)
{
    switch (error) {
    case WIRELOG_OK:
        return "WIRELOG_OK";
    case WIRELOG_ERR_PARSE:
        return "WIRELOG_ERR_PARSE";
    case WIRELOG_ERR_INVALID_IR:
        return "WIRELOG_ERR_INVALID_IR";
    case WIRELOG_ERR_EXEC:
        return "WIRELOG_ERR_EXEC";
    case WIRELOG_ERR_MEMORY:
        return "WIRELOG_ERR_MEMORY";
    case WIRELOG_ERR_IO:
        return "WIRELOG_ERR_IO";
    case WIRELOG_ERR_COMPOUND_SATURATED:
        return "WIRELOG_ERR_COMPOUND_SATURATED";
    case WIRELOG_ERR_COMPOUND_BUSY:
        return "WIRELOG_ERR_COMPOUND_BUSY";
    case WIRELOG_ERR_MEMORY_BUDGET:
        return "WIRELOG_ERR_MEMORY_BUDGET";
    case WIRELOG_ERR_ITERATION_LIMIT:
        return "WIRELOG_ERR_ITERATION_LIMIT";
    case WIRELOG_ERR_UNKNOWN:
        return "WIRELOG_ERR_UNKNOWN";
    default:
        return NULL;
    }
}

const char *
wirelog_error_string(wirelog_error_t error)
{
    switch (error) {
    case WIRELOG_OK:
        return "ok";
    case WIRELOG_ERR_PARSE:
        return "parse error";
    case WIRELOG_ERR_INVALID_IR:
        return "invalid IR";
    case WIRELOG_ERR_EXEC:
        return "execution error";
    case WIRELOG_ERR_MEMORY:
        return "out of memory";
    case WIRELOG_ERR_MEMORY_BUDGET:
        return "memory budget exhausted";
    case WIRELOG_ERR_ITERATION_LIMIT:
        return "iteration limit reached";
    case WIRELOG_ERR_IO:
        return "I/O error";
    case WIRELOG_ERR_COMPOUND_SATURATED:
        return "compound arena saturated";
    case WIRELOG_ERR_COMPOUND_BUSY:
        return "compound arena busy";
    case WIRELOG_ERR_UNKNOWN:
    default:
        return "unknown error";
    }
}

bool
wirelog_config_embedded(void)
{
#ifdef WIRELOG_EMBEDDED
    return true;
#else
    return false;
#endif
}

bool
wirelog_config_ipc(void)
{
#ifdef WIRELOG_IPC
    return true;
#else
    return false;
#endif
}

bool
wirelog_config_threads(void)
{
#ifdef WIRELOG_THREADS
    return true;
#else
    return false;
#endif
}
