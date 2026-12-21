/*
 * program.c - wirelog Program Implementation
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * Implements program creation, metadata collection from AST (Pass 1),
 * schema/stratum synthesis.
 */

#include "program.h"
#include "../parser/ast.h"
#include "../passes/magic_sets.h"
#include "../intern.h"
#include "../util/log.h"

#include <ctype.h>
#include <float.h>
#include <inttypes.h>
#include <math.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define INITIAL_CAPACITY 8
#define WL_IR_COMPOUND_INLINE_MAX_ARITY 4u
#define WL_IR_COMPOUND_SIDE_NAME_MAX 96u

/* ======================================================================== */
/* Column Type Mapping                                                      */
/* ======================================================================== */

static wirelog_column_type_t
type_name_to_column_type(const char *type_name)
{
    if (!type_name)
        return WIRELOG_TYPE_INT32;

    if (strcmp(type_name, "int32") == 0)
        return WIRELOG_TYPE_INT32;
    if (strcmp(type_name, "int64") == 0)
        return WIRELOG_TYPE_INT64;
    if (strcmp(type_name, "uint32") == 0)
        return WIRELOG_TYPE_UINT32;
    if (strcmp(type_name, "uint64") == 0)
        return WIRELOG_TYPE_UINT64;
    if (strcmp(type_name, "float") == 0)
        return WIRELOG_TYPE_FLOAT;
    if (strcmp(type_name, "string") == 0)
        return WIRELOG_TYPE_STRING;
    if (strcmp(type_name, "symbol") == 0)
        return WIRELOG_TYPE_STRING;
    if (strcmp(type_name, "bool") == 0)
        return WIRELOG_TYPE_BOOL;

    if (strchr(type_name, '/'))
        return WIRELOG_TYPE_INT64;

    /* Default to int32 for unknown types */
    return WIRELOG_TYPE_INT32;
}

static bool
int64_exact_as_binary64(int64_t value)
{
    if (value == 0)
        return true;
    double converted = (double)value;
    int exponent = 0;
    (void)frexp(fabs(converted), &exponent);
    int shift = exponent - DBL_MANT_DIG;
    if (shift <= 0)
        return true;
    uint64_t magnitude = value < 0
        ? (uint64_t)(-(value + 1)) + UINT64_C(1)
        : (uint64_t)value;
    if (shift >= 64)
        return false;
    return (magnitude & ((UINT64_C(1) << shift) - UINT64_C(1))) == 0;
}

static int64_t
float_lane_bits(double value)
{
    int64_t bits = 0;
    memcpy(&bits, &value, sizeof(bits));
    return bits;
}

/* ======================================================================== */
/* Compound Column Metadata Parsing (Issue #531)                            */
/* ======================================================================== */

typedef struct {
    wirelog_compound_kind_t kind;
    uint32_t functor_id;
    uint32_t arity;
    /* Issue #1037: set only for the f(t1, t2) spelling; false means f/arity,
     * which continues to mean every slot is int64. */
    bool has_slot_types;
    wirelog_column_type_t slot_types[4];
} compound_metadata_t;

/**
 * Parse compound metadata from type_name.
 * Syntax: "functor/arity" or "functor/arity side" or "functor/arity inline"
 * Examples: "f/2", "g/3 side", "h/2 inline"
 *
 * Returns: compound_metadata_t with kind=NONE if not a compound type.
 */
static compound_metadata_t
parse_compound_metadata(const char *type_name, wl_intern_t *intern,
    bool *out_failed)
{
    compound_metadata_t result = {0};
    if (out_failed)
        *out_failed = false;
    result.kind = WIRELOG_COMPOUND_KIND_NONE;
    result.functor_id = 0;
    result.arity = 0;

    if (!type_name || !intern)
        return result;

    /* Look for '/' separator indicating compound syntax */
    const char *slash = strchr(type_name, '/');
    if (!slash)
        return result; /* Not a compound type */

    /* Extract functor name (everything before '/') */
    size_t functor_len = slash - type_name;
    if (functor_len == 0)
        return result;

    char *functor_name = (char *)malloc(functor_len + 1);
    if (!functor_name) {
        if (out_failed)
            *out_failed = true;
        return result;
    }

    memcpy(functor_name, type_name, functor_len);
    functor_name[functor_len] = '\0';

    /* Parse arity after '/' */
    char *arity_str = (char *)(slash + 1);
    char *arity_end = NULL;
    long arity_val = strtol(arity_str, &arity_end, 10);

    if (arity_end == arity_str || arity_val <= 0 || arity_val > UINT32_MAX) {
        free(functor_name);
        return result; /* Invalid arity */
    }

    /* Issue #1037: decode an optional <t1,t2> between the arity and the
     * modifier.  strtol above already stops at '<', so the arity is right
     * either way; without this the modifier compare below sees "<...> inline"
     * and fails, leaving compound_kind NONE. */
    char *kind_str = arity_end;
    if (*kind_str == '<') {
        char *q = kind_str + 1;
        uint32_t n = 0;
        while (*q && *q != '>') {
            const char *tok = q;
            while (*q && *q != ',' && *q != '>')
                q++;
            size_t tlen = (size_t)(q - tok);
            wirelog_column_type_t ty;
            /* `symbol` -> STRING exactly as type_name_to_column_type() does
             * for a whole column; csv_reader.c already interns STRING
             * columns, which is why no new public enum value is needed. */
            if (tlen == 5 && strncmp(tok, "int32",
                5) == 0) ty = WIRELOG_TYPE_INT32;
            else if (tlen == 5 && strncmp(tok, "int64",
                5) == 0) ty = WIRELOG_TYPE_INT64;
            else if (tlen == 6 && (strncmp(tok, "string", 6) == 0
                || strncmp(tok, "symbol", 6) == 0)) ty = WIRELOG_TYPE_STRING;
            else if (tlen == 5 && strncmp(tok, "float", 5) == 0)
                ty = WIRELOG_TYPE_FLOAT;
            else {
                free(functor_name); return result;
            }
            if (n >= 4) {
                free(functor_name); return result;
            }
            result.slot_types[n++] = ty;
            if (*q == ',') q++;
        }
        /* List length and arity validated equal rather than either being
         * trusted: wl_ir_relation_physical_width() (#985) derives the
         * physical width from compound_arity. */
        if (*q != '>' || n == 0 || (uint32_t)arity_val != n) {
            free(functor_name);
            return result;
        }
        result.has_slot_types = true;
        kind_str = q + 1;
    }
    while (*kind_str && isspace((unsigned char)*kind_str))
        kind_str++;

    wirelog_compound_kind_t kind = WIRELOG_COMPOUND_KIND_SIDE;
    if (*kind_str != '\0') {
        if (strcmp(kind_str, "inline") == 0) {
            kind = WIRELOG_COMPOUND_KIND_INLINE;
        } else if (strcmp(kind_str, "side") == 0) {
            kind = WIRELOG_COMPOUND_KIND_SIDE;
        } else {
            free(functor_name);
            return result;
        }
    }

    if (kind == WIRELOG_COMPOUND_KIND_INLINE
        && (uint32_t)arity_val > WL_IR_COMPOUND_INLINE_MAX_ARITY) {
        free(functor_name);
        return result;
    }

    /* Intern the functor name to get ID (default: side-relation). */
    int64_t functor_id = wl_intern_put(intern, functor_name);
    if (functor_id < 0) {
        if (out_failed)
            *out_failed = true;
        free(functor_name);
        return result;
    }
    result.functor_id = (uint32_t)functor_id;
    result.arity = (uint32_t)arity_val;
    result.kind = kind;

    free(functor_name);
    return result;
}

/* ======================================================================== */
/* Program Create / Free                                                    */
/* ======================================================================== */

void
wl_ir_program_set_error(struct wirelog_program *program, const char *fmt, ...)
{
    char buf[512];
    va_list ap;

    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);

    if (n < 0)
        return;

    /* Log unconditionally, exactly as the open-coded WL_LOG at each site did,
    * so WL_LOG=PARSER:1 keeps behaving as before for anyone relying on it. */
    WL_LOG(WL_LOG_SEC_PARSER, WL_LOG_ERROR, "%s", buf);

    /* Defensive only -- all seven current call sites pass a live program.
     * The log line above has already been emitted either way, so a future
     * site that has a message but no program still gets WL_LOG behaviour
     * identical to the open-coded call it replaced. */
    if (!program)
        return;
    if (program->parse_error[0] != '\0')
        return; /* first writer wins */
    snprintf(program->parse_error, sizeof(program->parse_error), "%s", buf);
}

struct wirelog_program *
wl_ir_program_create(void)
{
    struct wirelog_program *prog
        = (struct wirelog_program *)calloc(1, sizeof(struct wirelog_program));
    if (!prog)
        return NULL;

    prog->intern = wl_intern_create();
    if (!prog->intern) {
        free(prog);
        return NULL;
    }

    return prog;
}

static void
relation_info_free(wl_ir_relation_info_t *info)
{
    if (!info)
        return;
    free(info->name);
    if (info->columns) {
        for (uint32_t i = 0; i < info->column_count; i++) {
            free((char *)info->columns[i].name);
        }
        free(info->columns);
    }
    free(info->inferred_types);
    free(info->slot_types); /* Issue #1037 */
    free(info->slot_type_declared);
    if (info->input_param_names) {
        for (uint32_t i = 0; i < info->input_param_count; i++) {
            free(info->input_param_names[i]);
            free(info->input_param_values[i]);
        }
        free((void *)info->input_param_names);
        free((void *)info->input_param_values);
    }
    free(info->input_io_scheme);
    free(info->output_file);
    free(info->fact_data);
}

static void
rule_ir_free(wl_ir_rule_ir_t *rule)
{
    if (!rule)
        return;
    free(rule->head_relation);
    wl_ir_node_free(rule->ir_root);
}

void
wl_ir_program_free(struct wirelog_program *program)
{
    if (!program)
        return;

    /* Free relations */
    if (program->relations) {
        for (uint32_t i = 0; i < program->relation_count; i++) {
            relation_info_free(&program->relations[i]);
        }
        free(program->relations);
    }

    /* Free schemas (column names are shared with relations, don't double-free) */
    if (program->schemas) {
        free(program->schemas);
    }

    /* Free strata */
    if (program->strata) {
        for (uint32_t i = 0; i < program->stratum_count; i++) {
            free((void *)program->strata[i].rule_names);
        }
        free(program->strata);
    }

    /* Free merged relation IRs (UNION wrappers only, before rules) */
    if (program->relation_irs) {
        for (uint32_t i = 0; i < program->relation_count; i++) {
            if (program->relation_irs[i]
                && program->relation_irs[i]->type == WIRELOG_IR_UNION) {
                /* Detach children (rule ir_roots) so they aren't freed here */
                free((void *)program->relation_irs[i]->children);
                program->relation_irs[i]->children = NULL;
                program->relation_irs[i]->child_count = 0;
                wl_ir_node_free(program->relation_irs[i]);
            }
            /* Non-UNION entries are aliases to rule ir_roots, freed below */
        }
        free((void *)program->relation_irs);
    }

    /* Free rules (owns ir_root nodes) */
    if (program->rules) {
        for (uint32_t i = 0; i < program->rule_count; i++) {
            rule_ir_free(&program->rules[i]);
        }
        free(program->rules);
    }

    /* Free AST */
    if (program->ast) {
        wl_parser_ast_node_free(program->ast);
    }

    /* Free intern table */
    wl_intern_free(program->intern);

    /* Free .query demands */
    if (program->demands) {
        for (uint32_t i = 0; i < program->demand_count; i++) {
            free((char *)program->demands[i].relation_name);
        }
        free(program->demands);
    }

    free(program);
}

/* ======================================================================== */
/* Relation Lookup / Add                                                    */
/* ======================================================================== */

static wl_ir_relation_info_t *
find_relation(struct wirelog_program *prog, const char *name)
{
    for (uint32_t i = 0; i < prog->relation_count; i++) {
        if (prog->relations[i].name
            && strcmp(prog->relations[i].name, name) == 0) {
            return &prog->relations[i];
        }
    }
    return NULL;
}

static wl_ir_relation_info_t *
add_relation(struct wirelog_program *prog, const char *name)
{
    if (prog->relation_count >= prog->relation_capacity) {
        uint32_t new_cap = prog->relation_capacity == 0
                               ? INITIAL_CAPACITY
                               : prog->relation_capacity * 2;
        /* Shallow copy of wl_ir_relation_info_t is safe here: input_io_scheme
         * is a strdup'd string owned by the entry, mirroring the existing
         * input_param_names/values pattern. No double-free risk because the
         * old array is freed (not its elements) and the new array takes
         * ownership of all pointers. */
        wl_ir_relation_info_t *new_rels = (wl_ir_relation_info_t *)realloc(
            prog->relations, new_cap * sizeof(wl_ir_relation_info_t));
        if (!new_rels)
            return NULL;
        prog->relations = new_rels;
        prog->relation_capacity = new_cap;
    }

    wl_ir_relation_info_t *rel = &prog->relations[prog->relation_count++];
    memset(rel, 0, sizeof(wl_ir_relation_info_t));
    rel->name = strdup_safe(name);
    return rel;
}

static void
add_rule_placeholder(struct wirelog_program *prog, const char *head_name)
{
    if (prog->rule_count >= prog->rule_capacity) {
        uint32_t new_cap = prog->rule_capacity == 0 ? INITIAL_CAPACITY
                                                    : prog->rule_capacity * 2;
        wl_ir_rule_ir_t *new_rules = (wl_ir_rule_ir_t *)realloc(
            prog->rules, new_cap * sizeof(wl_ir_rule_ir_t));
        if (!new_rules)
            return;
        prog->rules = new_rules;
        prog->rule_capacity = new_cap;
    }

    wl_ir_rule_ir_t *rule = &prog->rules[prog->rule_count++];
    memset(rule, 0, sizeof(wl_ir_rule_ir_t));
    rule->head_relation = strdup_safe(head_name);
}

/* ======================================================================== */
/* Pass 1: Metadata Collection                                              */
/* ======================================================================== */

static int
collect_decl(struct wirelog_program *prog,
    const wl_parser_ast_node_t *decl_node)
{
    if (!decl_node->name)
        return -1;

    /* Issue #535: Validate user declarations of the reserved __graph_metadata
     * relation. The session layer auto-creates __graph_metadata with a fixed
     * 6-column schema (graph_id, tenant, timestamp, location, risk,
     * description); the duplicate guard in col_session_create silently skips
     * auto-creation if the user declared it. A user declaration with a
     * different arity would therefore leave downstream code (which assumes
     * 6 columns) reading out-of-bounds. Reject arity mismatches at parse
     * time. Declarations with exactly 6 typed params are accepted as a
     * compatible alias. */
    if (strcmp(decl_node->name, "__graph_metadata") == 0) {
        uint32_t typed_count = 0;
        for (uint32_t i = 0; i < decl_node->child_count; i++) {
            if (decl_node->children[i]->type
                == WL_PARSER_AST_NODE_TYPED_PARAM)
                typed_count++;
        }
        if (typed_count != 6) {
            wl_ir_program_set_error(prog,
                "'__graph_metadata' is reserved and must have exactly 6"
                " columns (graph_id, tenant, timestamp, location, risk,"
                " description); got %u",
                typed_count);
            return -1;
        }
    }

    wl_ir_relation_info_t *rel = find_relation(prog, decl_node->name);
    if (!rel) {
        rel = add_relation(prog, decl_node->name);
        if (!rel)
            return -1;
    }

    /* Issue #535: Reset graph-column fields for re-entry safety (second .decl
     * for the same relation gets a clean slate for graph-column tracking). */
    rel->has_graph_column = false;
    rel->graph_column_index = 0;

    /* Issue #977: record that this relation carries a declared arity.  Set
     * unconditionally so a second `.decl` for the same relation (#724) is
     * idempotent -- the flag simply stays true while column_count is
     * refreshed from the newest declaration below. */
    rel->has_decl = true;

    /* Extract typed params as columns */
    uint32_t col_count = 0;
    for (uint32_t i = 0; i < decl_node->child_count; i++) {
        if (decl_node->children[i]->type == WL_PARSER_AST_NODE_TYPED_PARAM) {
            col_count++;
        }
    }

    /* Issue #724: a second .decl for the same relation overwrites the
     * columns array.  Reset it even for `.decl r()` so no stale columns or
     * per-slot metadata survive a zero-column redeclaration. */
    if (rel->columns) {
        for (uint32_t i = 0; i < rel->column_count; i++)
            free((char *)rel->columns[i].name);
        free(rel->columns);
        rel->columns = NULL;
        rel->column_count = 0;
    }
    free(rel->slot_types);
    free(rel->slot_type_declared);
    rel->slot_types = NULL;
    rel->slot_type_declared = NULL;
    rel->slot_type_count = 0;
    rel->has_float_compound_slots = false;

    if (col_count > 0) {
        rel->columns
            = (wirelog_column_t *)calloc(col_count, sizeof(wirelog_column_t));
        if (!rel->columns)
            return -1;
        rel->column_count = col_count;

        uint32_t idx = 0;
        for (uint32_t i = 0; i < decl_node->child_count; i++) {
            const wl_parser_ast_node_t *param = decl_node->children[i];
            if (param->type == WL_PARSER_AST_NODE_TYPED_PARAM) {
                rel->columns[idx].name = strdup_safe(param->name);
                rel->columns[idx].type
                    = type_name_to_column_type(param->type_name);

                /* Phase 1B: Extract compound metadata if present */
                bool metadata_failed = false;
                compound_metadata_t meta = parse_compound_metadata(
                    param->type_name, prog->intern, &metadata_failed);
                if (metadata_failed) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while parsing compound metadata "
                        "for relation '%s' column '%s'",
                        decl_node->name, param->name ? param->name : "?");
                    return -1;
                }
                rel->columns[idx].compound_kind = meta.kind;
                rel->columns[idx].compound_functor_id = meta.functor_id;
                rel->columns[idx].compound_arity = meta.arity;
                rel->columns[idx].compound_inline_col_offset = 0;

                if (meta.has_slot_types) {
                    for (uint32_t si = 0; si < meta.arity; si++) {
                        if (meta.slot_types[si] == WIRELOG_TYPE_FLOAT) {
                            rel->has_float_compound_slots = true;
                            break;
                        }
                    }
                }

                /* Issue #1037: fixed stride col*4+slot.  A physically packed
                 * array would have to be built in column order and misaligns
                 * if a scalar column precedes the compound.  Seeded INT64
                 * rather than left at calloc's zero because
                 * WIRELOG_TYPE_INT32 == 0, so a zero cell is otherwise
                 * indistinguishable from an unwritten one. */
                if (meta.has_slot_types
                    && meta.kind == WIRELOG_COMPOUND_KIND_INLINE) {
                    if (!rel->slot_types) {
                        wirelog_column_type_t *slot_types
                            = (wirelog_column_type_t *)calloc(
                                (size_t)rel->column_count * 4,
                                sizeof(wirelog_column_type_t));
                        bool *slot_type_declared = (bool *)calloc(
                            (size_t)rel->column_count * 4, sizeof(bool));
                        if (!slot_types || !slot_type_declared) {
                            free(slot_types);
                            free(slot_type_declared);
                            wl_ir_program_set_error(prog,
                                "allocation failed for inline slot types "
                                "in relation '%s'", decl_node->name);
                            return -1;
                        }
                        rel->slot_types = slot_types;
                        rel->slot_type_declared = slot_type_declared;
                        rel->slot_type_count = rel->column_count * 4;
                        for (uint32_t z = 0; z < rel->slot_type_count; z++)
                            rel->slot_types[z] = WIRELOG_TYPE_INT64;
                    }
                    if (rel->slot_types && rel->slot_type_declared
                        && (idx * 4 + meta.arity) <= rel->slot_type_count) {
                        for (uint32_t si = 0; si < meta.arity; si++) {
                            rel->slot_types[idx * 4 + si] = meta.slot_types[si];
                            rel->slot_type_declared[idx * 4 + si] = true;
                        }
                    }
                }

                /* Issue #535: RDF named-graph support */
                if (strcmp(param->name, "__graph_id") == 0) {
                    if (rel->has_graph_column) {
                        WL_LOG(WL_LOG_SEC_PARSER, WL_LOG_WARN,
                            "duplicate __graph_id column in relation '%s'"
                            " (keeping first at index %u)",
                            rel->name, rel->graph_column_index);
                    } else {
                        rel->has_graph_column = true;
                        rel->graph_column_index = idx;
                    }
                }

                idx++;
            }
        }
    }

    if (rel->column_count > 0 && !rel->columns) {
        wl_ir_program_set_error(prog,
            "missing column metadata for relation '%s'", decl_node->name);
        return -1;
    }

    uint32_t physical_offset = 0;
    for (uint32_t i = 0; i < rel->column_count; i++) {
        wirelog_column_t *col = &rel->columns[i];
        if (col->compound_kind == WIRELOG_COMPOUND_KIND_INLINE) {
            col->compound_inline_col_offset = physical_offset;
            physical_offset += col->compound_arity;
        } else {
            col->compound_inline_col_offset = 0;
            physical_offset++;
        }
    }

    return 0;
}

static int
collect_input(struct wirelog_program *prog,
    const wl_parser_ast_node_t *input_node)
{
    if (!input_node->name)
        return -1;

    wl_ir_relation_info_t *rel = find_relation(prog, input_node->name);
    if (!rel) {
        rel = add_relation(prog, input_node->name);
        if (!rel)
            return -1;
    }

    rel->has_input = true;

    /* Issue #724: a second .input for the same relation overwrites the
     * input_io_scheme and input_param_names/values arrays.  Reclaim the
     * prior allocations so concatenated template bundles that share an
     * .input directive do not leak. */
    free(rel->input_io_scheme);
    rel->input_io_scheme = NULL;
    if (rel->input_param_names) {
        for (uint32_t i = 0; i < rel->input_param_count; i++) {
            free(rel->input_param_names[i]);
            free(rel->input_param_values[i]);
        }
        free((void *)rel->input_param_names);
        free((void *)rel->input_param_values);
        rel->input_param_names = NULL;
        rel->input_param_values = NULL;
        rel->input_param_count = 0;
    }

    /* Extract input parameters.  The "io" key is consumed as a reserved
     * parameter to populate input_io_scheme and is NOT passed through
     * to input_param_names/values. */
    uint32_t param_count = 0;
    for (uint32_t i = 0; i < input_node->child_count; i++) {
        if (input_node->children[i]->type == WL_PARSER_AST_NODE_INPUT_PARAM) {
            if (input_node->children[i]->name
                && strcmp(input_node->children[i]->name, "io") == 0) {
                rel->input_io_scheme
                    = strdup_safe(input_node->children[i]->str_value);
            } else {
                param_count++;
            }
        }
    }

    if (param_count > 0) {
        rel->input_param_names = (char **)calloc(param_count, sizeof(char *));
        rel->input_param_values = (char **)calloc(param_count, sizeof(char *));
        if (!rel->input_param_names || !rel->input_param_values)
            return -1;
        rel->input_param_count = param_count;

        uint32_t idx = 0;
        for (uint32_t i = 0; i < input_node->child_count; i++) {
            const wl_parser_ast_node_t *param = input_node->children[i];
            if (param->type == WL_PARSER_AST_NODE_INPUT_PARAM) {
                if (param->name && strcmp(param->name, "io") == 0)
                    continue;
                /* idx < param_count: this loop walks the same children with
                 * the same "io" predicate the counting loop above used, so
                 * it writes exactly param_count entries.  The analyzer
                 * models each strcmp() call site as an independent opaque
                 * value and so cannot relate the two tallies. */
                // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
                rel->input_param_names[idx] = strdup_safe(param->name);
                rel->input_param_values[idx] = strdup_safe(param->str_value);
                idx++;
            }
        }
    }

    return 0;
}

static int
collect_output(struct wirelog_program *prog,
    const wl_parser_ast_node_t *output_node)
{
    if (!output_node->name)
        return -1;

    wl_ir_relation_info_t *rel = find_relation(prog, output_node->name);
    if (!rel) {
        rel = add_relation(prog, output_node->name);
        if (!rel)
            return -1;
    }

    rel->has_output = true;

    /* Extract optional filename from OUTPUT_PARAM children */
    for (uint32_t i = 0; i < output_node->child_count; i++) {
        const wl_parser_ast_node_t *param = output_node->children[i];
        if (param->type == WL_PARSER_AST_NODE_OUTPUT_PARAM && param->name
            && strcmp(param->name, "filename") == 0 && param->str_value) {
            free(rel->output_file);
            rel->output_file = strdup_safe(param->str_value);
            break;
        }
    }

    return 0;
}

static int
collect_printsize(struct wirelog_program *prog,
    const wl_parser_ast_node_t *ps_node)
{
    if (!ps_node->name)
        return -1;

    wl_ir_relation_info_t *rel = find_relation(prog, ps_node->name);
    if (!rel) {
        rel = add_relation(prog, ps_node->name);
        if (!rel)
            return -1;
    }

    rel->has_printsize = true;
    return 0;
}

static int
collect_query(struct wirelog_program *prog,
    const wl_parser_ast_node_t *query_node)
{
    if (!query_node->name)
        return -1;

    if (prog->demand_count >= prog->demand_capacity) {
        uint32_t new_cap = prog->demand_capacity == 0
                               ? INITIAL_CAPACITY
                               : prog->demand_capacity * 2;
        wl_magic_demand_t *new_demands = (wl_magic_demand_t *)realloc(
            prog->demands, new_cap * sizeof(wl_magic_demand_t));
        if (!new_demands)
            return -1;
        prog->demands = new_demands;
        prog->demand_capacity = new_cap;
    }

    wl_magic_demand_t *d = &prog->demands[prog->demand_count++];
    d->relation_name = strdup_safe(query_node->name);
    d->bound_mask = (uint64_t)query_node->int_value;
    d->arity = query_node->query_arity; /* adornment count from parser */
    return 0;
}

static int
collect_rule(struct wirelog_program *prog,
    const wl_parser_ast_node_t *rule_node)
{
    /* rule_node: children[0] = HEAD, children[1..] = body */
    if (rule_node->child_count < 1)
        return -1;

    const wl_parser_ast_node_t *head = rule_node->children[0];
    if (head->type != WL_PARSER_AST_NODE_HEAD || !head->name)
        return -1;

    /* Ensure relation exists */
    const wl_ir_relation_info_t *rel = find_relation(prog, head->name);
    if (!rel) {
        rel = add_relation(prog, head->name);
        if (!rel)
            return -1;
    }

    /* Add rule placeholder (IR tree will be built in Pass 2) */
    add_rule_placeholder(prog, head->name);

    return 0;
}

static int
collect_fact(struct wirelog_program *prog,
    const wl_parser_ast_node_t *fact_node)
{
    if (!fact_node->name)
        return -1;

    wl_ir_relation_info_t *rel = find_relation(prog, fact_node->name);
    if (!rel) {
        rel = add_relation(prog, fact_node->name);
        if (!rel)
            return -1;
    }

    uint32_t ncols = fact_node->child_count;

    /* Grow fact_data buffer if needed.  A zero-column fact needs no slots,
     * but it still gets a buffer of one: readers take fact_data != NULL to
     * mean the relation has facts, and wl_session_load_facts skips a
     * relation whose buffer is NULL, so an unallocated buffer dropped
     * `flag().` (#2231).  The extra slot is never read. */
    uint32_t needed = (rel->fact_count + 1) * ncols;
    if (needed == 0)
        needed = 1;
    if (needed > rel->fact_capacity) {
        uint32_t new_cap
            = rel->fact_capacity == 0 ? ncols * 8 : rel->fact_capacity * 2;
        if (new_cap < needed)
            new_cap = needed;
        int64_t *new_data
            = (int64_t *)realloc(rel->fact_data, new_cap * sizeof(int64_t));
        if (!new_data)
            return -1;
        if (ncols == 0)
            new_data[0] = 0;
        rel->fact_data = new_data;
        rel->fact_capacity = new_cap;
    }

    /* Copy fact values into row-major layout */
    uint32_t offset = rel->fact_count * ncols;
    for (uint32_t i = 0; i < ncols; i++) {
        const wl_parser_ast_node_t *arg = fact_node->children[i];
        if (arg->type == WL_PARSER_AST_NODE_INTEGER) {
            /* An integer in a float lane is stored raw here and rewritten
             * by validate_fact_arities() once every `.decl` is known
             * (#2231). */
            rel->fact_data[offset + i] = arg->int_value;
        } else if (arg->type == WL_PARSER_AST_NODE_FLOAT) {
            rel->fact_data[offset + i] = float_lane_bits(arg->float_value);
            rel->has_float_facts = true;
        } else if (arg->type == WL_PARSER_AST_NODE_STRING) {
            rel->fact_data[offset + i]
                = wl_intern_put(prog->intern, arg->str_value);
        }
    }

    rel->fact_count++;
    return 0;
}

/* Both defined further down, next to the rule-lowering code that is their
 * other caller.  Forward-declared here so the validation passes below can
 * measure an atom exactly the way lowering does, rather than growing a
 * second, drifting definition of "physical width". */
static wl_ir_relation_info_t *
find_relation_info(const struct wirelog_program *prog, const char *name);
static uint32_t
atom_physical_column_count(const wl_parser_ast_node_t *atom,
    const wl_ir_relation_info_t *rel_info, const struct wirelog_program *prog);
/* Defined next to wl_ir_program_rename_positional_vars(). */
static const char *
user_var_name(const char *name);

bool
wl_ir_relation_lane_type(const wl_ir_relation_info_t *rel, uint32_t lane,
    wirelog_column_type_t *out)
{
    uint32_t phys = 0;

    for (uint32_t c = 0; rel->columns && c < rel->column_count; c++) {
        const wirelog_column_t *col = &rel->columns[c];
        if (col->compound_kind != WIRELOG_COMPOUND_KIND_INLINE) {
            if (phys == lane) {
                *out = col->compound_kind == WIRELOG_COMPOUND_KIND_NONE
                    ? col->type : WIRELOG_TYPE_INT64;
                return true;
            }
            phys++;
            continue;
        }
        for (uint32_t s = 0; s < col->compound_arity; s++, phys++) {
            if (phys != lane)
                continue;
            uint32_t idx = c * 4u + s;
            *out = WIRELOG_TYPE_INT64;
            if (s < 4 && rel->slot_types && rel->slot_type_declared
                && idx < rel->slot_type_count && rel->slot_type_declared[idx])
                *out = rel->slot_types[idx];
            return true;
        }
    }
    return false;
}

/* Issue #977: validate every inline fact against its relation's declared
 * arity.
 *
 * collect_fact() packs fact_data with the *fact's own* child_count as the
 * row stride, but both readers of that buffer -- wl_session_load_facts()
 * (session_facts.c) and the public wirelog_program_get_facts() (ir/api.c),
 * the latter reachable by an embedder with no session at all -- stride by
 * the relation's PHYSICAL width.  (exec_plan_gen.c only tests
 * fact_data != NULL; it never reads the contents.)  Nothing reconciled the
 * two, so a mismatch produced, depending on direction:
 *
 *   - a heap over-read (fact narrower than the .decl, crashing in
 *     col_rel_row_copy_in via col_session_insert);
 *   - an uninitialised read inside the allocation when facts of mixed
 *     arity left interior slots never written (realloc does not zero);
 *   - a silently fabricated tuple present in no source fact, plus dropped
 *     values, when the fact was wider than the .decl.
 *
 * This must be a separate pass rather than a check inside collect_fact()
 * for two reasons.  wl_ir_program_collect_metadata() walks the AST in
 * source order, so a `.decl` that follows its facts has not been seen when
 * collect_fact() runs on them; and collect_fact() discards each fact's
 * arity, leaving only fact_count and a mixed-stride buffer, so the
 * information is gone by the time the loop ends.  Hence the re-walk.
 *
 * Relations with no `.decl` are skipped: undeclared derived heads are
 * widespread and legitimate (bench/workloads/doop.dl has ~90 of them).
 * Facts on an undeclared relation are handled by infer_fact_schemas()
 * below, which takes the relation's width from its facts and each column's
 * type from their literals, and rejects facts that disagree on either
 * (#2231).  The guard keys off has_decl rather than
 * `column_count > 0` because `.decl p()` parses and leaves column_count
 * == 0, and those relations must be checked, not skipped.
 *
 * PHYSICAL width, not logical (#985).  A fact is a row of the relation's
 * storage, so its argument count is a stride, and the stride an `inline`
 * compound column contributes is its full arity.  This used to compare
 * against the logical rel->column_count, on the reasoning that the readers
 * strided by column_count too -- but that was the defect, not a constraint:
 * both readers now stride physically, and while they did not, the accepted
 * `pred(1, 99).` against `.decl pred(id: int64, payload: f/2 inline)` left
 * the second inline slot never written, and a body pattern that
 * destructures the column read it regardless.
 * `outr(id, p, q) :- pred(id, f(p, q)).` evaluated to outr(1, 99, 0) with
 * exit 0 and ASAN silent -- a fabricated value in no source data.
 *
 * Nothing is taken away by tightening.  The flat spelling `pred(1,10,20).`
 * is the redirect, and it is the *only* spelling that ever worked: the fact
 * grammar admits numeric and string constants only, so `pred(1, f(10,20)).`
 * and `pred(1, [10,20]).` are parse errors, and the head grammar likewise
 * has no compound-term production.  Before this change the flat spelling was
 * rejected and the broken one accepted, which is to say the relation had no
 * working fact syntax at all.  Rejecting a wrong-width fact rather than
 * zero-filling is forced: 0 is a valid int64 and a valid intern id, so there
 * is no value that could stand for "not written", and the rule-head
 * analogue is already rejected by validate_head_arities() below. */
static int
validate_fact_arities(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    uint32_t *rows_seen = (uint32_t *)calloc(
        program->relation_count ? program->relation_count : 1u,
        sizeof(*rows_seen));
    int rc = 0;

    if (!rows_seen) {
        wl_ir_program_set_error(program,
            "out of memory checking inline facts");
        return -1;
    }
    for (uint32_t i = 0; rc == 0 && i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_FACT || !node->name)
            continue;

        wl_ir_relation_info_t *rel = NULL;
        uint32_t rel_index = 0;
        for (uint32_t r = 0; r < program->relation_count; r++) {
            if (program->relations[r].name
                && strcmp(program->relations[r].name, node->name) == 0) {
                rel = &program->relations[r];
                rel_index = r;
                break;
            }
        }
        if (!rel || !rel->has_decl)
            continue;

        uint32_t declared = wl_ir_relation_physical_width(rel);
        if (node->child_count != declared) {
            if (declared != rel->column_count)
                wl_ir_program_set_error(program,
                    "fact for relation '%s' has %u argument(s) but '%s'"
                    " occupies %u column(s) (%u declared, inline compound"
                    " column(s) expanded to their slots) (line %u)",
                    rel->name, node->child_count, rel->name, declared,
                    rel->column_count, node->line);
            else
                wl_ir_program_set_error(program,
                    "fact for relation '%s' has %u argument(s) but '%s' is"
                    " declared with %u column(s) (line %u)",
                    rel->name, node->child_count, rel->name, declared,
                    node->line);
            rc = -1;
            break;
        }
        /* Every earlier fact of this relation passed the width check above
         * and collect_fact() appended the facts in AST order, so this fact
         * is row @row of fact_data at stride @declared. */
        uint32_t row = rows_seen[rel_index]++;

        /* Each literal must fit its lane's declared type (#2231).  An
         * integer literal in a float lane is converted here, to the
         * binary64 value of the integer: collect_fact() cannot do it,
         * because the `.decl` may follow the fact.  An integer that
         * binary64 cannot represent exactly is rejected, and so is a
         * float literal in a lane that is not float, an integer outside
         * 32 bits in an int32 lane, and a string literal in a float lane.
         * Any other integer or string in a symbol or integer lane is
         * stored as written (#963). */
        for (uint32_t c = 0; rc == 0 && c < node->child_count; c++) {
            const wl_parser_ast_node_t *arg = node->children[c];
            wirelog_column_type_t lane_type;
            if (!wl_ir_relation_lane_type(rel, c, &lane_type))
                continue;
            if (arg->type == WL_PARSER_AST_NODE_FLOAT
                && lane_type != WIRELOG_TYPE_FLOAT) {
                wl_ir_program_set_error(program,
                    "float fact for non-float column %u of relation '%s'"
                    " is not allowed (line %u)", c, rel->name, node->line);
                rc = -1;
            } else if (arg->type == WL_PARSER_AST_NODE_INTEGER
                && lane_type == WIRELOG_TYPE_INT32
                && (arg->int_value < INT32_MIN
                || arg->int_value > INT32_MAX)) {
                wl_ir_program_set_error(program,
                    "integer fact %" PRId64 " for int32 column %u of"
                    " relation '%s' is out of range (line %u)",
                    arg->int_value, c, rel->name, node->line);
                rc = -1;
            } else if (arg->type == WL_PARSER_AST_NODE_STRING
                && lane_type == WIRELOG_TYPE_FLOAT) {
                wl_ir_program_set_error(program,
                    "string fact for float column %u of relation '%s'"
                    " is not allowed (line %u)", c, rel->name, node->line);
                rc = -1;
            } else if (arg->type == WL_PARSER_AST_NODE_INTEGER
                && lane_type == WIRELOG_TYPE_FLOAT) {
                if (!int64_exact_as_binary64(arg->int_value)) {
                    wl_ir_program_set_error(program,
                        "integer fact for float column %u of relation '%s' "
                        "is not exactly representable (line %u)", c,
                        rel->name, node->line);
                    rc = -1;
                } else if (rel->fact_data && row < rel->fact_count) {
                    rel->fact_data[(size_t)row * declared + c]
                        = float_lane_bits((double)arg->int_value);
                    rel->has_float_facts = true;
                }
            }
        }
    }

    free(rows_seen);
    return rc;
}

/* #2231: the schema of a relation that has inline facts and no `.decl`.
 *
 * Such a relation had column_count 0, so session load inserted each fact
 * as a zero-width row: `g(5).` lost its 5 and `p(x) :- g(x).` derived p(0).
 * Its width now comes from its first fact and each column's type from that
 * fact's literals: an integer gives int64, a float float, a string string.
 * Every later fact must have the same number of arguments and the same
 * kind of literal in each column; collect_fact() packs fact_data at each
 * fact's own argument count, so a fact of another width would also shift
 * every row after it.  The redirect for mixed facts is a `.decl`. */
static const char *
fact_literal_word(const wl_parser_ast_node_t *arg)
{
    switch (arg->type) {
    case WL_PARSER_AST_NODE_FLOAT:
        return "a float";
    case WL_PARSER_AST_NODE_STRING:
        return "a string";
    default:
        return "an integer";
    }
}

static wirelog_column_type_t
fact_literal_column_type(const wl_parser_ast_node_t *arg)
{
    switch (arg->type) {
    case WL_PARSER_AST_NODE_FLOAT:
        return WIRELOG_TYPE_FLOAT;
    case WL_PARSER_AST_NODE_STRING:
        return WIRELOG_TYPE_STRING;
    default:
        return WIRELOG_TYPE_INT64;
    }
}

static const char *
column_type_fact_word(wirelog_column_type_t type)
{
    switch (type) {
    case WIRELOG_TYPE_FLOAT:
        return "a float";
    case WIRELOG_TYPE_STRING:
        return "a string";
    case WIRELOG_TYPE_INT32:
    case WIRELOG_TYPE_INT64:
    case WIRELOG_TYPE_UINT32:
    case WIRELOG_TYPE_UINT64:
    case WIRELOG_TYPE_BOOL:
        break;
    }
    return "an integer";
}

static int
infer_fact_schemas(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_FACT || !node->name)
            continue;
        wl_ir_relation_info_t *rel = find_relation_info(program, node->name);
        if (!rel || rel->has_decl
            || (rel->columns && !rel->schema_from_facts))
            continue;

        if (!rel->schema_from_facts) {
            rel->schema_from_facts = true;
            rel->column_count = node->child_count;
            if (node->child_count == 0)
                continue;
            rel->columns = (wirelog_column_t *)calloc(node->child_count,
                    sizeof(*rel->columns));
            if (!rel->columns) {
                rel->column_count = 0;
                wl_ir_program_set_error(program,
                    "out of memory inferring the schema of '%s'", rel->name);
                return -1;
            }
            for (uint32_t c = 0; c < node->child_count; c++) {
                char col_name[32];
                snprintf(col_name, sizeof(col_name), "c%u", c);
                rel->columns[c].name = strdup_safe(col_name);
                if (!rel->columns[c].name) {
                    wl_ir_program_set_error(program,
                        "out of memory inferring the schema of '%s'",
                        rel->name);
                    return -1;
                }
                rel->columns[c].type
                    = fact_literal_column_type(node->children[c]);
            }
            continue;
        }

        if (node->child_count != rel->column_count) {
            wl_ir_program_set_error(program,
                "fact for relation '%s' has %u argument(s) but an earlier"
                " fact of '%s' has %u; '%s' has no .decl, so its facts must"
                " agree (line %u)", rel->name, node->child_count, rel->name,
                rel->column_count, rel->name, node->line);
            return -1;
        }
        for (uint32_t c = 0; c < node->child_count; c++) {
            const wl_parser_ast_node_t *arg = node->children[c];
            if (fact_literal_column_type(arg) != rel->columns[c].type) {
                wl_ir_program_set_error(program,
                    "fact for relation '%s' has %s in column %u where an"
                    " earlier fact has %s; '%s' has no .decl, so its facts"
                    " must agree (line %u)", rel->name,
                    fact_literal_word(arg), c,
                    column_type_fact_word(rel->columns[c].type), rel->name,
                    node->line);
                return -1;
            }
        }
    }
    return 0;
}

/* Issue #977: validate every rule head against its relation's declared
 * arity.
 *
 * A head whose arity disagrees with its `.decl` was accepted silently.  In a
 * recursive stratum that is a heap over-read: col_op_reduce()
 * (columnar/ops.c) sizes its output region as group_by_count + 1, while
 * col_rel_append_all() (columnar/relation.c) copies dst->ncols columns out of
 * it with no clamp against src->ncols.  dst->ncols comes from the declared
 * width -- the facts materialised the relation at it -- so a narrower head
 * reads past the region:
 *
 *   .decl cc(n: int64, lo: int64, hi: int64)
 *   cc(1,10,10).
 *   cc(y, min(c)) :- cc(x, c, d), edge(x, y).   -> SIGSEGV (exit 139)
 *
 * ASAN reports "heap-buffer-overflow READ of size 8" in col_rel_append_all()
 * under col_eval_stratum() (columnar/eval_serial.c).  Issue #973 rejects the
 * multi-aggregate spelling of the same crash; this is the single-aggregate
 * one, which that check cannot see because nothing about its aggregate count
 * is wrong.
 *
 * Recursion is not the precondition -- a producer at the declared width is.
 * The non-recursive `t(g) :- val(g, v).` against `.decl t/3` is the same
 * over-read once a `t(9,9,9).` fact fixes the relation's width, reached via
 * col_op_map() rather than col_op_reduce().  With no such producer the
 * relation just materialises narrower and the mismatch is a silent wrong
 * answer instead: one column emitted with exit 0, or four for `t(g,v,g,v)`
 * against `.decl t/2`.
 *
 * PHYSICAL width, not logical -- this is the one thing that must not be
 * "simplified".  Since #985 the fact pass above measures physically too, so
 * the two agree; before it the fact pass compared logically and this comment
 * had to argue the divergence was intentional.  It was not a divergence
 * worth keeping: the head grammar has no compound-term production at all --
 * parse_head_arg() (parser/parser.c) dispatches only to aggregate and
 * arithmetic expressions, so `pred(x, f(y, z))` is a parse error -- which
 * leaves the flattened spelling as the only way to write an inline-compound
 * relation from a rule:
 *
 *   .decl pred(id: int64, payload: f/2 inline)
 *   pred(x, y, z) :- src(x, y, z).              -> pred(1, 10, 20)
 *
 * Three head arguments against a two-column .decl.  `child_count !=
 * column_count` would reject that working program.  The three arguments are
 * three physical columns, and the declaration describes three physical
 * columns, so measured physically it agrees.
 *
 * The head side is measured with atom_physical_column_count() rather than
 * head->child_count.  Today the two are identical for heads, precisely
 * because no head argument can be a COMPOUND_TERM; using the shared helper
 * keeps one definition of "physical width of this atom against this
 * relation" for heads, body scans (build_atom_scan) and any future head
 * compound support, instead of two that can drift apart.
 *
 * The two-argument handle form -- `pred(x, y)` against the same .decl -- is
 * rejected, and since #985 so is the corresponding *fact* `pred(1, 99).`.
 * The reason is the same for both: the handle form leaves the second inline
 * slot never written, and a body pattern that destructures the column reads
 * it regardless, so `outr(id, p, q) :- pred(id, f(p, q)).` evaluated to
 * outr(1, 99, 0) with exit 0 and ASAN silent -- a fabricated value, the
 * failure mode this issue exists to remove.  The three-argument spelling of
 * the same program yields outr(1, 10, 20), which is correct.
 *
 * Aggregate heads need no special case.  parse_aggregate_expr() has exactly
 * one caller, parse_head_arg(), so an AGGREGATE node is always a direct
 * top-level head child and counts as one argument -- `t(g, min(v))` has
 * child_count 2 and lowers to group_by_count + 1 == 2 emitted columns.  The
 * check is also position-independent, so `t(min(v), g)`, whose columns are
 * emitted in head order (issue #980), is checked the same way.
 *
 * Like the fact pass this runs after the whole collection loop, so a `.decl`
 * may legally follow its rules, and it keys off has_decl rather than
 * `column_count > 0` so that `.decl p()` is checked instead of skipped.
 * Undeclared heads are skipped: they are widespread and legitimate
 * (bench/workloads/doop.dl has ~90), unless the relation's width was fixed
 * by its facts (schema_from_facts, #2231).  Body atoms are checked by
 * validate_body_arities(). */
static int
validate_head_arities(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_RULE || node->child_count < 1)
            continue;

        const wl_parser_ast_node_t *head = node->children[0];
        if (!head || head->type != WL_PARSER_AST_NODE_HEAD || !head->name)
            continue;

        const wl_ir_relation_info_t *rel
            = find_relation_info(program, head->name);
        if (!rel || (!rel->has_decl && !rel->schema_from_facts))
            continue;

        uint32_t emitted = atom_physical_column_count(head, rel, program);
        uint32_t declared = wl_ir_relation_physical_width(rel);
        if (emitted != declared) {
            if (!rel->has_decl)
                wl_ir_program_set_error(program,
                    "rule head for relation '%s' emits %u column(s) but its"
                    " facts have %u argument(s) ('%s' has no .decl) (line %u)",
                    rel->name, emitted, declared, rel->name, head->line);
            else if (declared != rel->column_count)
                wl_ir_program_set_error(program,
                    "rule head for relation '%s' emits %u column(s) but '%s'"
                    " occupies %u column(s) (%u declared, inline compound"
                    " column(s) expanded to their slots) (line %u)",
                    rel->name, emitted, rel->name, declared,
                    rel->column_count, head->line);
            else
                wl_ir_program_set_error(program,
                    "rule head for relation '%s' emits %u column(s) but '%s'"
                    " is declared with %u column(s) (line %u)",
                    rel->name, emitted, rel->name, declared, head->line);
            return -1;
        }
    }

    return 0;
}

/* #2231: reject a rule that mixes symbol and numeric values.
 *
 * Symbols are stored as intern ids, so a variable bound to a `symbol`
 * column and to an `int64` one joins by id, a comparison of a symbol with
 * a number compares the id, and a number written into a `symbol` column
 * reads back as the string holding that id, if any.  These ran without a
 * diagnostic, on ids rather than values.  So a rule is rejected when,
 * within it:
 *
 *   E1  a variable is bound to a string/symbol column and to a column of
 *       another type (body atoms, positive or negated);
 *   E2  a comparison has a string/symbol operand and a number one;
 *   E3  a constant has the other kind from its column, in a body atom or
 *       in the head; in a body atom an integer constant in a `float`
 *       column and a float constant in another column count as the other
 *       kind too: in `p(x) :- g(x), g(2).` with g `float`, or
 *       `g(2.5)` with g `int64`, such a constant was not applied as a
 *       filter; `g(2, k)` and a single-atom body failed at plan time;
 *   E4  a head column receives a value of the other kind, or a float
 *       value lands in a column that is not `float`, whose bits it would
 *       be stored as, or an integer other than a literal lands in a
 *       `float` column, which would hold its bits the same way; an
 *       aggregate's column is checked by its result's kind.
 *
 * Relation columns are checked only for relations typed by a `.decl` or
 * by inline facts (schema_from_facts), with no compound column and used at
 * their declared width; a comparison
 * is checked when both of its operand types are known from a column, a
 * literal, a string function, arithmetic or an `=` binding.  A variable
 * whose only binding is an `=` with a typed expression takes that
 * expression's type, which is the binding U4 gives it.  Not checked:
 * inline facts and host inserts (#963), a min(), max() or sum() whose
 * operand's kind is not known, the operands of string and arithmetic
 * functions, the results of scalar extension calls, which a plan may route
 * into a string column (test_plan_gen's `text.keep`), and a float against a
 * number in a body comparison or join. */

typedef struct {
    const char *name;
    wl_ir_coltype_t domain;
    const wl_ir_coltype_t *source; /* borrowed rule lane during inference */
    const char *rel;
    uint32_t col;
    wirelog_column_type_t type;
} domain_binding_t;

typedef struct {
    domain_binding_t *vars;
    uint32_t count;
    uint32_t capacity;
    bool inferring;
} domain_env_t;

static const char *
column_type_word(wirelog_column_type_t type)
{
    switch (type) {
    case WIRELOG_TYPE_INT32:
        return "int32";
    case WIRELOG_TYPE_INT64:
        return "int64";
    case WIRELOG_TYPE_UINT32:
        return "uint32";
    case WIRELOG_TYPE_UINT64:
        return "uint64";
    case WIRELOG_TYPE_FLOAT:
        return "float";
    case WIRELOG_TYPE_STRING:
        return "string/symbol";
    case WIRELOG_TYPE_BOOL:
        return "bool";
    }
    return "unknown";
}

static const char *
domain_word(wl_ir_coltype_t domain)
{
    switch (domain) {
    case WL_IR_COLTYPE_STRING:
        return "string/symbol";
    case WL_IR_COLTYPE_FLOAT:
        return "float";
    case WL_IR_COLTYPE_SCALAR:
        return "numeric";
    case WL_IR_COLTYPE_MIXED:
    case WL_IR_COLTYPE_UNKNOWN:
        break;
    }
    return "untyped";
}

static const char *
cmp_op_word(wirelog_cmp_op_t op)
{
    switch (op) {
    case WIRELOG_CMP_EQ:
        return "=";
    case WIRELOG_CMP_NEQ:
        return "!=";
    case WIRELOG_CMP_LT:
        return "<";
    case WIRELOG_CMP_GT:
        return ">";
    case WIRELOG_CMP_LTE:
        return "<=";
    case WIRELOG_CMP_GTE:
        return ">=";
    }
    return "?";
}

/* True when exactly one of two known domains is string/symbol. */
static bool
domains_mix_symbol(wl_ir_coltype_t a, wl_ir_coltype_t b)
{
    if (a == WL_IR_COLTYPE_UNKNOWN || b == WL_IR_COLTYPE_UNKNOWN)
        return false;
    return (a == WL_IR_COLTYPE_STRING) != (b == WL_IR_COLTYPE_STRING);
}

/* True when @value cannot be stored in a column of @column's domain.  An
 * integer is stored in a float column as its int64 bits, so only an integer
 * literal, which lowering converts to its binary64 value, may go there; the
 * caller lets that one through. */
static bool
domain_head_conflict(wl_ir_coltype_t value, wl_ir_coltype_t column)
{
    if (domains_mix_symbol(value, column))
        return true;
    if (value == WL_IR_COLTYPE_SCALAR && column == WL_IR_COLTYPE_FLOAT)
        return true;
    return value == WL_IR_COLTYPE_FLOAT && column != WL_IR_COLTYPE_FLOAT
           && column != WL_IR_COLTYPE_UNKNOWN;
}

/* True when a body-atom constant of @value cannot equal a value of a
 * @column column: the other kind, or a number against a float lane. */
static bool
body_constant_conflict(wl_ir_coltype_t value, wl_ir_coltype_t column)
{
    if (domains_mix_symbol(value, column))
        return true;
    if (value == WL_IR_COLTYPE_UNKNOWN || column == WL_IR_COLTYPE_UNKNOWN)
        return false;
    return (value == WL_IR_COLTYPE_FLOAT) != (column == WL_IR_COLTYPE_FLOAT);
}

/* The relation @atom names when its columns can be checked: typed by a
 * `.decl` or by its inline facts (schema_from_facts), no compound column,
 * used at its declared width. */
static const wl_ir_relation_info_t *
domain_checked_relation(const struct wirelog_program *program,
    const wl_parser_ast_node_t *atom)
{
    if (!atom || !atom->name)
        return NULL;
    const wl_ir_relation_info_t *rel = find_relation_info(program,
            atom->name);
    if (!rel || (!rel->has_decl && !rel->schema_from_facts) || !rel->columns
        || atom->child_count != rel->column_count)
        return NULL;
    for (uint32_t c = 0; c < rel->column_count; c++)
        if (rel->columns[c].compound_kind != WIRELOG_COMPOUND_KIND_NONE)
            return NULL;
    return rel;
}

static uint32_t
count_variable_nodes(const wl_parser_ast_node_t *node)
{
    if (!node)
        return 0;
    uint32_t n = node->type == WL_PARSER_AST_NODE_VARIABLE ? 1u : 0u;
    for (uint32_t i = 0; i < node->child_count; i++)
        n += count_variable_nodes(node->children[i]);
    return n;
}

static domain_binding_t *
domain_env_find(domain_env_t *env, const char *name)
{
    for (uint32_t i = 0; name && i < env->count; i++)
        if (strcmp(env->vars[i].name, name) == 0)
            return &env->vars[i];
    return NULL;
}

static wl_ir_coltype_t
domain_of_value(const wl_parser_ast_node_t *node, domain_env_t *env)
{
    if (!node)
        return WL_IR_COLTYPE_UNKNOWN;
    switch (node->type) {
    case WL_PARSER_AST_NODE_VARIABLE: {
        domain_binding_t *b = domain_env_find(env, node->name);
        if (!b)
            return WL_IR_COLTYPE_UNKNOWN;
        wl_ir_coltype_t result = b->source ? *b->source : b->domain;
        /* Inference sees every positive binding. A raw symbol/integer
         * join must not give downstream aggregates a domain chosen by
         * the order of the atoms. */
        if (env->inferring) {
            for (uint32_t i = 0; i < env->count; i++) {
                const domain_binding_t *other = &env->vars[i];
                if (other == b || strcmp(other->name, node->name) != 0)
                    continue;
                wl_ir_coltype_t type = other->source ? *other->source
                                                    : other->domain;
                if (type == WL_IR_COLTYPE_UNKNOWN || type == result)
                    continue;
                if (result == WL_IR_COLTYPE_UNKNOWN)
                    result = type;
                else
                    return WL_IR_COLTYPE_MIXED;
            }
        }
        return result;
    }
    case WL_PARSER_AST_NODE_INTEGER:
        return WL_IR_COLTYPE_SCALAR;
    case WL_PARSER_AST_NODE_FLOAT:
        return WL_IR_COLTYPE_FLOAT;
    case WL_PARSER_AST_NODE_STRING:
        return WL_IR_COLTYPE_STRING;
    case WL_PARSER_AST_NODE_BINARY_EXPR: {
        /* As the plan generator types it: float only when every operand
         * is; no arithmetic yields a symbol. */
        bool all_float = node->child_count > 0;
        for (uint32_t i = 0; i < node->child_count; i++) {
            wl_ir_coltype_t type = domain_of_value(node->children[i], env);
            if (env->inferring && type == WL_IR_COLTYPE_UNKNOWN)
                return WL_IR_COLTYPE_UNKNOWN;
            if (type != WL_IR_COLTYPE_FLOAT)
                all_float = false;
        }
        return all_float ? WL_IR_COLTYPE_FLOAT : WL_IR_COLTYPE_SCALAR;
    }
    case WL_PARSER_AST_NODE_STR_FUNCTION:
        switch (node->str_fn) {
        case WIRELOG_STR_FN_CAT:
        case WIRELOG_STR_FN_SUBSTR:
        case WIRELOG_STR_FN_TO_UPPER:
        case WIRELOG_STR_FN_TO_LOWER:
        case WIRELOG_STR_FN_STR_REPLACE:
        case WIRELOG_STR_FN_TRIM:
        case WIRELOG_STR_FN_TO_STRING:
        case WIRELOG_STR_FN_UUID5_RFC:
            return WL_IR_COLTYPE_STRING;
        case WIRELOG_STR_FN_STRLEN:
        case WIRELOG_STR_FN_CONTAINS:
        case WIRELOG_STR_FN_STR_PREFIX:
        case WIRELOG_STR_FN_STR_SUFFIX:
        case WIRELOG_STR_FN_STR_ORD:
        case WIRELOG_STR_FN_TO_NUMBER:
            return WL_IR_COLTYPE_SCALAR;
        }
        return WL_IR_COLTYPE_UNKNOWN;
    case WL_PARSER_AST_NODE_AGGREGATE: {
        /* #2231: count is an integer; min and max yield a value of their
         * operand's kind; sum adds its operand's values, binary64 for a
         * float operand and int64 otherwise (a symbol's ids); average is a
         * binary64 mean of a float operand, and lowering rejects any other
         * operand, so that one is left to it. */
        wl_ir_coltype_t operand = node->child_count > 0
            ? domain_of_value(node->children[0], env)
            : WL_IR_COLTYPE_UNKNOWN;
        switch (node->agg_fn) {
        case WIRELOG_AGG_COUNT:
            return WL_IR_COLTYPE_SCALAR;
        case WIRELOG_AGG_MIN:
        case WIRELOG_AGG_MAX:
            return operand;
        case WIRELOG_AGG_SUM:
            if (operand == WL_IR_COLTYPE_UNKNOWN
                || operand == WL_IR_COLTYPE_FLOAT)
                return operand;
            return WL_IR_COLTYPE_SCALAR;
        case WIRELOG_AGG_AVG:
            return operand == WL_IR_COLTYPE_FLOAT
                   ? WL_IR_COLTYPE_FLOAT : WL_IR_COLTYPE_UNKNOWN;
        }
        return WL_IR_COLTYPE_UNKNOWN;
    }
    default:
        return WL_IR_COLTYPE_UNKNOWN;
    }
}

static bool
node_is_constant(const wl_parser_ast_node_t *node)
{
    return node && (node->type == WL_PARSER_AST_NODE_INTEGER
           || node->type == WL_PARSER_AST_NODE_FLOAT
           || node->type == WL_PARSER_AST_NODE_STRING);
}

/* Pass A over one body atom.  Returns -1 after setting the error. */
static int
domain_check_body_atom(struct wirelog_program *program,
    const wl_parser_ast_node_t *atom, const char *head_name,
    domain_env_t *env)
{
    const wl_ir_relation_info_t *rel = domain_checked_relation(program,
            atom);
    if (!rel)
        return 0;
    for (uint32_t c = 0; c < atom->child_count; c++) {
        const wl_parser_ast_node_t *arg = atom->children[c];
        wirelog_column_type_t type = rel->columns[c].type;
        wl_ir_coltype_t col = wl_ir_coltype_from_column_type(type);
        if (arg->type == WL_PARSER_AST_NODE_VARIABLE && arg->name) {
            domain_binding_t *b = domain_env_find(env, arg->name);
            if (!b) {
                if (env->count >= env->capacity)
                    continue;
                b = &env->vars[env->count++];
                b->name = arg->name;
                b->domain = col;
                b->rel = rel->name;
                b->col = c;
                b->type = type;
                continue;
            }
            if (b->domain == WL_IR_COLTYPE_UNKNOWN) {
                b->domain = col;
                b->rel = rel->name;
                b->col = c;
                b->type = type;
                continue;
            }
            if (domains_mix_symbol(b->domain, col)) {
                wl_ir_program_set_error(program,
                    "variable '%s' in a rule for '%s' is bound to %s column"
                    " %u of '%s' and to %s column %u of '%s'; symbols are"
                    " stored as intern ids, so the two would match by id"
                    " (line %u)", arg->name, head_name,
                    column_type_word(b->type), b->col, b->rel,
                    column_type_word(type), c, rel->name, atom->line);
                return -1;
            }
        } else if (node_is_constant(arg)
            && body_constant_conflict(domain_of_value(arg, env), col)) {
            wl_ir_program_set_error(program,
                "%s constant in column %u of '%s', which is declared %s,"
                " in a rule for '%s' (line %u)",
                domain_word(domain_of_value(arg, env)), c, rel->name,
                column_type_word(type), head_name, atom->line);
            return -1;
        }
    }
    return 0;
}

static void
bind_head_inputs(struct wirelog_program *program,
    const wl_parser_ast_node_t *rule, domain_env_t *env);

static int
domain_check_rule(struct wirelog_program *program,
    const wl_parser_ast_node_t *rule)
{
    const wl_parser_ast_node_t *head = rule->children[0];
    const char *head_name = head && head->name ? head->name : "?";
    domain_env_t env = { 0 };
    int rc = 0;

    env.capacity = count_variable_nodes(rule);
    if (env.capacity > 0) {
        env.vars = (domain_binding_t *)calloc(env.capacity,
                sizeof(*env.vars));
        if (!env.vars) {
            wl_ir_program_set_error(program,
                "out of memory checking a rule for '%s'", head_name);
            return -1;
        }
    }

    /* Pass A: body atoms bind their variables to column types. */
    for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++) {
        const wl_parser_ast_node_t *b = rule->children[i];
        if (b->type == WL_PARSER_AST_NODE_ATOM)
            rc = domain_check_body_atom(program, b, head_name, &env);
        else if (b->type == WL_PARSER_AST_NODE_NEGATION
            && b->child_count > 0)
            rc = domain_check_body_atom(program, b->children[0],
                    head_name, &env);
    }

    /* Include inferred and inline operands before checking a declared
     * arithmetic result. Otherwise a float expression looks integral. */
    if (rc == 0)
        bind_head_inputs(program, rule, &env);

    /* Pass B: a variable bound by nothing else takes the type of the
     * expression an `=` gives it.  Two rounds cover one chained `=`. */
    for (int round = 0; rc == 0 && round < 2; round++) {
        for (uint32_t i = 1; i < rule->child_count; i++) {
            const wl_parser_ast_node_t *b = rule->children[i];
            if (b->type != WL_PARSER_AST_NODE_COMPARISON
                || b->cmp_op != WIRELOG_CMP_EQ || b->child_count != 2)
                continue;
            for (int side = 0; side < 2; side++) {
                const wl_parser_ast_node_t *var = b->children[side];
                const wl_parser_ast_node_t *val = b->children[1 - side];
                if (var->type != WL_PARSER_AST_NODE_VARIABLE || !var->name)
                    continue;
                wl_ir_coltype_t d = domain_of_value(val, &env);
                if (d == WL_IR_COLTYPE_UNKNOWN)
                    continue;
                domain_binding_t *bind = domain_env_find(&env, var->name);
                if (!bind && env.count < env.capacity) {
                    bind = &env.vars[env.count++];
                    bind->name = var->name;
                    bind->domain = WL_IR_COLTYPE_UNKNOWN;
                }
                if (bind && bind->domain == WL_IR_COLTYPE_UNKNOWN) {
                    bind->domain = d;
                    bind->rel = NULL;
                }
            }
        }
    }

    /* Pass C: comparisons. */
    for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++) {
        const wl_parser_ast_node_t *b = rule->children[i];
        if (b->type != WL_PARSER_AST_NODE_COMPARISON || b->child_count != 2)
            continue;
        if (domains_mix_symbol(domain_of_value(b->children[0], &env),
            domain_of_value(b->children[1], &env))) {
            wl_ir_program_set_error(program,
                "'%s' comparison in a rule for '%s' compares a"
                " string/symbol with a number (line %u)",
                cmp_op_word(b->cmp_op), head_name, b->line);
            rc = -1;
        }
    }

    /* Pass D: the head.  REDUCE emits its columns in head order, so a
     * group-by key's head position is its column and keys are checked like
     * any head argument, and so is an aggregate whose result kind
     * domain_of_value() knows.  An integer literal in a float column is
     * converted to its binary64 value (validate_head_constants() checks it
     * is exact), so it is the one integer such a column accepts. */
    const wl_ir_relation_info_t *rel = rc == 0
        ? domain_checked_relation(program, head) : NULL;
    for (uint32_t c = 0; rel && rc == 0 && c < head->child_count; c++) {
        const wl_parser_ast_node_t *arg = head->children[c];
        wirelog_column_type_t type = rel->columns[c].type;
        wl_ir_coltype_t column = wl_ir_coltype_from_column_type(type);
        wl_ir_coltype_t value = domain_of_value(arg, &env);
        if (arg->type == WL_PARSER_AST_NODE_INTEGER
            && column == WL_IR_COLTYPE_FLOAT)
            continue;
        if (!domain_head_conflict(value, column))
            continue;
        const char *word = value == WL_IR_COLTYPE_SCALAR
            && column == WL_IR_COLTYPE_FLOAT
            ? "non-float (integer or mixed-arithmetic)" : domain_word(value);
        if (node_is_constant(arg))
            wl_ir_program_set_error(program,
                "%s constant in column %u of '%s', which is declared %s,"
                " in a rule for '%s' (line %u)", word, c,
                rel->name, column_type_word(type), head_name, head->line);
        else
            wl_ir_program_set_error(program,
                "rule head for '%s' puts a %s value into column %u, which"
                " is declared %s (line %u)", rel->name, word,
                c, column_type_word(type), head->line);
        rc = -1;
    }

    free(env.vars);
    return rc;
}

static int
validate_rule_value_domains(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_RULE || node->child_count < 1)
            continue;
        if (domain_check_rule(program, node) != 0)
            return -1;
    }
    return 0;
}

/* #2231: a literal written as a rule-head argument follows the rules an
 * inline fact follows (validate_fact_arities()).  A head has no compound
 * term grammar, so head position k is physical lane k, typed by
 * wl_ir_relation_lane_type().  An integer in a float lane is converted when
 * the rule is lowered; this pass rejects what cannot be stored: an integer
 * binary64 cannot represent exactly, a float in a lane that is not float, a
 * string in a float lane, and an integer outside 32 bits in an int32 lane.
 * In a head with an aggregate this checks the literal group-by keys: REDUCE
 * emits its columns in head order, so a key's head position is its lane, and
 * the aggregate argument is not a literal. */
static int
validate_head_constants(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_RULE || node->child_count < 1)
            continue;
        const wl_parser_ast_node_t *head = node->children[0];
        if (!head || head->type != WL_PARSER_AST_NODE_HEAD || !head->name)
            continue;
        const wl_ir_relation_info_t *rel
            = find_relation_info(program, head->name);
        if (!rel || (!rel->has_decl && !rel->schema_from_facts))
            continue;
        for (uint32_t c = 0; c < head->child_count; c++) {
            const wl_parser_ast_node_t *arg = head->children[c];
            wirelog_column_type_t lane_type;
            const char *why = NULL;
            if (!wl_ir_relation_lane_type(rel, c, &lane_type))
                continue;
            if (arg->type == WL_PARSER_AST_NODE_FLOAT
                && lane_type != WIRELOG_TYPE_FLOAT)
                why = "a float constant in a column that is not float";
            else if (arg->type == WL_PARSER_AST_NODE_STRING
                && lane_type == WIRELOG_TYPE_FLOAT)
                why = "a string constant in a float column";
            else if (arg->type == WL_PARSER_AST_NODE_INTEGER
                && lane_type == WIRELOG_TYPE_FLOAT
                && !int64_exact_as_binary64(arg->int_value))
                why = "an integer constant that a float column cannot"
                    " represent exactly";
            else if (arg->type == WL_PARSER_AST_NODE_INTEGER
                && lane_type == WIRELOG_TYPE_INT32
                && (arg->int_value < INT32_MIN
                || arg->int_value > INT32_MAX))
                why = "an integer constant outside 32 bits in an int32"
                    " column";
            if (why) {
                wl_ir_program_set_error(program,
                    "rule head for relation '%s' puts %s, column %u (line"
                    " %u)", rel->name, why, c, head->line);
                return -1;
            }
        }
    }
    return 0;
}

/* #2231: a compound term in a body atom must sit at a compound column.
 * Lowering matched a compound term against the column at its argument's
 * index and read it as `_` at any other column, so
 * `o(i, z) :- e(i, box(z)).` against `.decl e(i: int64, x: int64)` holding
 * e(1, 9) derived o(1, 1), with z not bound to the column's value.  In an
 * atom that writes its inline columns one argument per slot, arguments
 * keep their columns' indexes only up to the first inline column of arity
 * greater than 1; a compound term from there on is rejected, and that
 * column must be written as a compound term instead.  Before it, and in
 * every other atom, a compound term must be at an inline or side column.
 * Compound terms nested inside one are not checked here. */
static int
check_body_atom_compounds(struct wirelog_program *program,
    const wl_ir_relation_info_t *rel, const wl_parser_ast_node_t *atom,
    bool logical, const char *kind)
{
    uint32_t aligned = atom->child_count;
    for (uint32_t c = 0; !logical && rel->columns && c < rel->column_count;
        c++)
        if (rel->columns[c].compound_kind == WIRELOG_COMPOUND_KIND_INLINE
            && rel->columns[c].compound_arity > 1) {
            aligned = c;
            break;
        }
    for (uint32_t a = 0; a < atom->child_count; a++) {
        if (atom->children[a]->type != WL_PARSER_AST_NODE_COMPOUND_TERM)
            continue;
        if (a >= aligned) {
            const char *flat = rel->columns[aligned].name;
            wl_ir_program_set_error(program,
                "%s for relation '%s' has a compound term at argument %u,"
                " after inline column '%s' written one argument per slot;"
                " write that column as a compound term (line %u)", kind,
                rel->name, a + 1, flat ? flat : "", atom->line);
            return -1;
        }
        if (!rel->columns || a >= rel->column_count
            || rel->columns[a].compound_kind == WIRELOG_COMPOUND_KIND_NONE) {
            /* Columns inferred from facts carry generated names. */
            const char *name = rel->has_decl && rel->columns
                && a < rel->column_count ? rel->columns[a].name : NULL;
            if (name)
                wl_ir_program_set_error(program,
                    "%s for relation '%s' has a compound term at argument %u,"
                    " but column '%s' of '%s' is not a compound column"
                    " (line %u)", kind, rel->name, a + 1, name, rel->name,
                    atom->line);
            else
                wl_ir_program_set_error(program,
                    "%s for relation '%s' has a compound term at argument %u,"
                    " but column %u of '%s' is not a compound column"
                    " (line %u)", kind, rel->name, a + 1, a + 1, rel->name,
                    atom->line);
            return -1;
        }
    }
    return 0;
}

/* #2231: a compound term in a positive body atom whose functor or arity
 * its column does not hold matches no row, and lowering gives the
 * variables inside it no column.  A variable bound by nothing else but
 * used in the head, a condition or a negated atom therefore has no value;
 * it is rejected here, naming the pattern, since lowering cannot give it
 * a column.  A variable of such a term that is used nowhere else, or that
 * a positive atom binds outside such a term, is left alone: the term just
 * matches no row, as before. */
static bool
compound_arg_functor_matches(const wl_parser_ast_node_t *arg,
    const wirelog_column_t *col, const struct wirelog_program *prog);

/* The column of @atom's argument @a when that argument is a compound term
 * the column cannot hold, else NULL. */
static const wirelog_column_t *
mismatched_term_column(struct wirelog_program *program,
    const wl_parser_ast_node_t *atom, uint32_t a)
{
    if (atom->children[a]->type != WL_PARSER_AST_NODE_COMPOUND_TERM)
        return NULL;
    const wl_ir_relation_info_t *rel = atom->name
        ? find_relation_info(program, atom->name) : NULL;
    if (!rel || !rel->columns || a >= rel->column_count
        || rel->columns[a].compound_kind == WIRELOG_COMPOUND_KIND_NONE)
        return NULL;
    return compound_arg_functor_matches(atom->children[a], &rel->columns[a],
               program) ? NULL : &rel->columns[a];
}

/* Whether @name occurs under @node outside every mismatched compound
 * term. */
static bool
var_outside_mismatched(struct wirelog_program *program,
    const wl_parser_ast_node_t *node, const char *name)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE)
        return node->name && strcmp(node->name, name) == 0;
    for (uint32_t i = 0; i < node->child_count; i++) {
        if (node->type == WL_PARSER_AST_NODE_ATOM
            && mismatched_term_column(program, node, i))
            continue;
        if (var_outside_mismatched(program, node->children[i], name))
            return true;
    }
    return false;
}

static int
check_mismatched_term_vars(struct wirelog_program *program,
    const wl_parser_ast_node_t *rule, const wl_parser_ast_node_t *atom,
    uint32_t a, const wl_parser_ast_node_t *node)
{
    if (node->type != WL_PARSER_AST_NODE_VARIABLE) {
        for (uint32_t i = 0; i < node->child_count; i++)
            if (check_mismatched_term_vars(program, rule, atom, a,
                node->children[i]) != 0)
                return -1;
        return 0;
    }
    if (!node->name)
        return 0;
    bool bound = false;
    bool used = false;
    for (uint32_t i = 0; i < rule->child_count; i++) {
        const wl_parser_ast_node_t *c = rule->children[i];
        if (!var_outside_mismatched(program, c, node->name))
            continue;
        if (i > 0 && c->type == WL_PARSER_AST_NODE_ATOM)
            bound = true;
        else
            used = true;
    }
    if (bound || !used)
        return 0;
    const wirelog_column_t *col = mismatched_term_column(program, atom, a);
    const wl_parser_ast_node_t *term = atom->children[a];
    const char *functor = program->intern
        ? wl_intern_reverse(program->intern,
            (int64_t)col->compound_functor_id) : NULL;
    const char *head = rule->children[0]->name;
    wl_ir_program_set_error(program,
        "variable '%s' in a rule for '%s' is bound only by compound term"
        " %s/%u at argument %u of '%s', but column '%s' of '%s' holds %s/%u,"
        " so it can match no row (line %u)", node->name, head ? head : "?",
        term->name ? term->name : "?", term->child_count, a + 1, atom->name,
        col->name ? col->name : "", atom->name, functor ? functor : "?",
        col->compound_arity, atom->line);
    return -1;
}

static int
check_mismatched_terms(struct wirelog_program *program,
    const wl_parser_ast_node_t *rule)
{
    for (uint32_t b = 1; b < rule->child_count; b++) {
        const wl_parser_ast_node_t *atom = rule->children[b];
        if (atom->type != WL_PARSER_AST_NODE_ATOM)
            continue;
        for (uint32_t a = 0; a < atom->child_count; a++)
            if (mismatched_term_column(program, atom, a)
                && check_mismatched_term_vars(program, rule, atom, a,
                atom->children[a]) != 0)
                return -1;
    }
    return 0;
}

/* #2231: a body atom, positive or negated, must have its relation's width.
 * An atom wider than its relation read the missing columns as 0, so
 * `p(x, y) :- g(x, y).` against a one-column `g` holding g(5) derived
 * p(5, 0).  A narrower one read a prefix of the row, so `g(x, _)` for the
 * whole inline column of `g(id, p: f/2 inline)` bound nothing to the
 * column's second slot and any later column shifted by one.
 *
 * An atom is written in one of two forms.  If any argument at an `inline`
 * compound column is a compound term, the atom is in logical form: it has
 * one argument per declared column, and every `inline` column of arity
 * greater than 1 takes a compound term (`pred(a, f(b, c))`); a one-slot
 * `inline` column may also take a variable or `_`, which reads that slot.
 * Otherwise it is in flat form, one argument per physical slot
 * (`pred(a, b, c)`), as facts and heads are written.  A compound term
 * whose functor or arity differs from the declaration is accepted in
 * logical form and matches no row, as before, unless check_mismatched_terms()
 * rejects a variable bound only by it.
 *
 * A relation typed neither by a `.decl` nor by inline facts takes its width
 * from its rule heads when they all agree, @heads holding that width plus 1
 * per relation (see validate_body_arities()).  Its atoms read a missing
 * column as 0 too: `o(x, y) :- q(x, y).` with `q(x) :- e(x).` holding e(1)
 * derived o(1, 0).  A rule head cannot contain a compound term, so such a
 * relation has no compound column and a compound term in its atoms is
 * rejected as well.  Relations whose heads disagree, or with no head, are
 * skipped. */
static int
check_body_atom_width(struct wirelog_program *program,
    const wl_parser_ast_node_t *atom, bool negated, const uint32_t *heads)
{
    if (!atom || atom->type != WL_PARSER_AST_NODE_ATOM || !atom->name)
        return 0;
    const wl_ir_relation_info_t *rel = find_relation_info(program,
            atom->name);
    if (!rel)
        return 0;
    const char *kind = negated ? "negated body atom" : "body atom";
    if (!rel->has_decl && !rel->schema_from_facts) {
        uint32_t width = heads[rel - program->relations];
        if (width == 0 || width == UINT32_MAX)
            return 0;
        width--;
        if (atom->child_count == width)
            return check_body_atom_compounds(program, rel, atom, false, kind);
        wl_ir_program_set_error(program,
            "%s for relation '%s' has %u argument(s) but its rule heads have"
            " %u ('%s' has no .decl) (line %u)", kind, rel->name,
            atom->child_count, width, rel->name, atom->line);
        return -1;
    }

    bool logical = false;
    for (uint32_t c = 0; rel->columns && c < rel->column_count
        && c < atom->child_count; c++)
        if (rel->columns[c].compound_kind == WIRELOG_COMPOUND_KIND_INLINE
            && atom->children[c]->type == WL_PARSER_AST_NODE_COMPOUND_TERM)
            logical = true;

    uint32_t physical = wl_ir_relation_physical_width(rel);
    bool ok;
    uint32_t bare = UINT32_MAX;
    if (logical) {
        ok = atom->child_count == rel->column_count;
        for (uint32_t c = 0; ok && c < rel->column_count; c++)
            if (rel->columns[c].compound_kind == WIRELOG_COMPOUND_KIND_INLINE
                && rel->columns[c].compound_arity > 1
                && atom->children[c]->type
                != WL_PARSER_AST_NODE_COMPOUND_TERM) {
                ok = false;
                bare = c;
            }
    } else {
        ok = atom->child_count == physical;
    }
    if (ok)
        return check_body_atom_compounds(program, rel, atom, logical, kind);

    if (!rel->has_decl)
        wl_ir_program_set_error(program,
            "%s for relation '%s' has %u argument(s) but its facts have %u"
            " ('%s' has no .decl) (line %u)", kind, rel->name,
            atom->child_count, physical, rel->name, atom->line);
    else if (bare != UINT32_MAX)
        wl_ir_program_set_error(program,
            "%s for relation '%s' writes an inline column as a compound term,"
            " so argument %u, for inline column '%s' of arity %u, must be"
            " one too (line %u)", kind, rel->name, bare + 1,
            rel->columns[bare].name ? rel->columns[bare].name : "",
            rel->columns[bare].compound_arity, atom->line);
    else if (logical)
        wl_ir_program_set_error(program,
            "%s for relation '%s' has %u argument(s) with a compound term"
            " but '%s' is declared with %u column(s), each inline compound"
            " written as a compound term, or occupies %u without one"
            " (line %u)", kind, rel->name, atom->child_count, rel->name,
            rel->column_count, physical, atom->line);
    else if (physical != rel->column_count)
        wl_ir_program_set_error(program,
            "%s for relation '%s' has %u argument(s) but '%s' occupies %u"
            " column(s) (%u declared, inline compound column(s) expanded to"
            " their slots) (line %u)", kind, rel->name, atom->child_count,
            rel->name, physical, rel->column_count, atom->line);
    else
        wl_ir_program_set_error(program,
            "%s for relation '%s' has %u argument(s) but '%s' is declared"
            " with %u column(s) (line %u)", kind, rel->name,
            atom->child_count, rel->name, physical, atom->line);
    return -1;
}

static wl_ir_coltype_t
declared_inline_slot_coltype(const wl_ir_relation_info_t *rel_info,
    uint32_t logical_idx, uint32_t slot_idx)
{
    if (!rel_info || !rel_info->slot_types || !rel_info->slot_type_declared
        || logical_idx >= rel_info->column_count || slot_idx >= 4)
        return WL_IR_COLTYPE_UNKNOWN;

    uint32_t index = logical_idx * 4u + slot_idx;
    if (index >= rel_info->slot_type_count
        || !rel_info->slot_type_declared[index])
        return WL_IR_COLTYPE_UNKNOWN;
    return wl_ir_coltype_from_column_type(rel_info->slot_types[index]);
}

/* A flat atom indexes physical slots. In logical form the explicit
 * compound terms expand separately, so the other arguments stay logical. */
static wl_ir_coltype_t
atom_coltype(const wl_ir_relation_info_t *rel, const wl_parser_ast_node_t *atom,
    uint32_t arg)
{
    if (!rel)
        return WL_IR_COLTYPE_UNKNOWN;
    if (arg < rel->inferred_width)
        return rel->inferred_types[arg];
    if (!rel->columns)
        return WL_IR_COLTYPE_UNKNOWN;
    if (atom->child_count > rel->column_count) {
        uint32_t lane = arg;
        for (uint32_t c = 0; c < rel->column_count; c++) {
            const wirelog_column_t *col = &rel->columns[c];
            if (col->compound_kind == WIRELOG_COMPOUND_KIND_INLINE) {
                if (lane < col->compound_arity)
                    return declared_inline_slot_coltype(rel, c, lane);
                lane -= col->compound_arity;
            } else {
                if (lane == 0)
                    return col->compound_kind == WIRELOG_COMPOUND_KIND_NONE
                           ? wl_ir_coltype_from_column_type(col->type)
                           : WL_IR_COLTYPE_UNKNOWN;
                lane--;
            }
        }
    }
    if (arg >= rel->column_count)
        return WL_IR_COLTYPE_UNKNOWN;
    const wirelog_column_t *col = &rel->columns[arg];
    if (col->compound_kind == WIRELOG_COMPOUND_KIND_NONE)
        return wl_ir_coltype_from_column_type(col->type);
    if (col->compound_kind == WIRELOG_COMPOUND_KIND_INLINE &&
        col->compound_arity == 1)
        return declared_inline_slot_coltype(rel, arg, 0);
    return WL_IR_COLTYPE_UNKNOWN;
}

/* Bind positive body variables using the same physical positions as SCAN.
 * Equality bindings have already been substituted by the parser. */
static void
bind_head_input(domain_env_t *env, const wl_parser_ast_node_t *arg,
    wl_ir_coltype_t type, const wl_ir_coltype_t *source)
{
    if ((!source && type == WL_IR_COLTYPE_UNKNOWN) || !arg->name
        || arg->type != WL_PARSER_AST_NODE_VARIABLE
        || (!env->inferring && domain_env_find(env, arg->name)))
        return;
    domain_binding_t *binding = &env->vars[env->count++];
    binding->name = arg->name;
    binding->domain = type;
    binding->source = source;
}

static void
bind_head_inputs(struct wirelog_program *program,
    const wl_parser_ast_node_t *rule, domain_env_t *env)
{
    for (uint32_t i = 1; i < rule->child_count; i++) {
        const wl_parser_ast_node_t *atom = rule->children[i];
        if (atom->type != WL_PARSER_AST_NODE_ATOM || !atom->name)
            continue;
        const wl_ir_relation_info_t *rel = find_relation_info(program,
                atom->name);
        if (!rel)
            continue;
        for (uint32_t c = 0; c < atom->child_count; c++) {
            const wl_parser_ast_node_t *arg = atom->children[c];
            if (arg->type == WL_PARSER_AST_NODE_COMPOUND_TERM
                && c < rel->column_count && rel->columns
                && rel->columns[c].compound_kind ==
                WIRELOG_COMPOUND_KIND_INLINE) {
                for (uint32_t k = 0; k < arg->child_count; k++)
                    bind_head_input(env, arg->children[k],
                        declared_inline_slot_coltype(rel, c, k), NULL);
            } else {
                bind_head_input(env, arg, atom_coltype(rel, atom, c),
                    c < rel->inferred_width ? &rel->inferred_types[c] : NULL);
            }
        }
    }
}

typedef struct {
    const wl_parser_ast_node_t *head;
    wl_ir_relation_info_t *rel;
    domain_env_t env;
} head_rule_t;

/* #2520. Resolve names once. The bindings point at the producing lanes,
 * so every pass sees new information even in recursive components. A lane
 * moves from unknown to a concrete domain at most once, then possibly to
 * mixed integer/symbol (legacy raw IDs). FLOAT cannot share those bits. */
static int
infer_head_domains(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast, const uint32_t *heads)
{
    bool needed = false;
    for (uint32_t i = 0; i < program->relation_count; i++) {
        if (heads[i] <= 1 || heads[i] == UINT32_MAX)
            continue;
        wl_ir_relation_info_t *rel = &program->relations[i];
        rel->inferred_width = heads[i] - 1;
        rel->inferred_types = calloc(rel->inferred_width,
                sizeof(*rel->inferred_types));
        if (!rel->inferred_types)
            return -1;
        needed = true;
    }
    if (!needed)
        return 0;

    uint32_t count = 0;
    int rc = -1;
    head_rule_t *rules = calloc(program->rule_count, sizeof(*rules));
    if (!rules)
        return -1;
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *rule = ast->children[i];
        if (rule->type != WL_PARSER_AST_NODE_RULE || !rule->child_count)
            continue;
        const wl_parser_ast_node_t *head = rule->children[0];
        wl_ir_relation_info_t *rel = find_relation_info(program, head->name);
        if (!rel || !rel->inferred_types)
            continue;
        if (count >= program->rule_count)
            goto done;
        head_rule_t *r = &rules[count++];
        r->head = head;
        r->rel = rel;
        r->env.inferring = true;
        r->env.capacity = count_variable_nodes(rule);
        if (r->env.capacity) {
            r->env.vars = calloc(r->env.capacity, sizeof(*r->env.vars));
            if (!r->env.vars)
                goto done;
        }
        bind_head_inputs(program, rule, &r->env);
    }

    bool changed;
    do {
        changed = false;
        for (uint32_t i = 0; i < count; i++) {
            head_rule_t *r = &rules[i];
            for (uint32_t c = 0; c < r->rel->inferred_width; c++) {
                wl_ir_coltype_t next = domain_of_value(r->head->children[c],
                        &r->env);
                wl_ir_coltype_t *lane = &r->rel->inferred_types[c];
                if (next == WL_IR_COLTYPE_UNKNOWN || next == *lane)
                    continue;
                if (*lane != WL_IR_COLTYPE_UNKNOWN) {
                    if (next == WL_IR_COLTYPE_FLOAT
                        || *lane == WL_IR_COLTYPE_FLOAT) {
                        wl_ir_program_set_error(program,
                            "conflicting float and non-float rules for column %u"
                            " of '%s'. Specify a consistent .decl", c,
                            r->rel->name);
                        goto done;
                    }
                    next = WL_IR_COLTYPE_MIXED;
                }
                if (next != *lane) {
                    *lane = next;
                    changed = true;
                }
            }
        }
    } while (changed);
    for (uint32_t i = 0; i < program->relation_count; i++) {
        wl_ir_relation_info_t *rel = &program->relations[i];
        for (uint32_t c = 0; c < rel->inferred_width; c++)
            if (rel->inferred_types[c] == WL_IR_COLTYPE_MIXED)
                rel->inferred_types[c] = WL_IR_COLTYPE_UNKNOWN;
    }
    rc = 0;
done:
    for (uint32_t i = 0; i < count; i++)
        free(rules[i].env.vars);
    free(rules);
    return rc;
}

/* The head width of each relation typed neither by a `.decl` nor by inline
 * facts is recorded as width + 1, so that 0 means "no head" and UINT32_MAX
 * "heads of different widths".  An aggregate is one head argument and one
 * column (see validate_head_arities()). */
static int
validate_body_arities(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    uint32_t *heads = (uint32_t *)calloc(
        program->relation_count ? program->relation_count : 1u,
        sizeof(*heads));
    int rc = 0;

    if (!heads) {
        wl_ir_program_set_error(program, "out of memory checking body atoms");
        return -1;
    }
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_RULE || node->child_count < 1)
            continue;
        const wl_parser_ast_node_t *head = node->children[0];
        if (!head || head->type != WL_PARSER_AST_NODE_HEAD || !head->name)
            continue;
        const wl_ir_relation_info_t *rel
            = find_relation_info(program, head->name);
        if (!rel || rel->has_decl || rel->schema_from_facts)
            continue;
        uint32_t *slot = &heads[rel - program->relations];
        if (*slot == 0)
            *slot = head->child_count + 1;
        else if (*slot != head->child_count + 1)
            *slot = UINT32_MAX;
    }
    for (uint32_t i = 0; rc == 0 && i < ast->child_count; i++) {
        const wl_parser_ast_node_t *node = ast->children[i];
        if (node->type != WL_PARSER_AST_NODE_RULE)
            continue;
        for (uint32_t b = 1; rc == 0 && b < node->child_count; b++) {
            const wl_parser_ast_node_t *lit = node->children[b];
            if (lit->type == WL_PARSER_AST_NODE_ATOM)
                rc = check_body_atom_width(program, lit, false, heads);
            else if (lit->type == WL_PARSER_AST_NODE_NEGATION
                && lit->child_count > 0)
                rc = check_body_atom_width(program, lit->children[0], true,
                        heads);
        }
        if (rc == 0)
            rc = check_mismatched_terms(program, node);
    }
    if (rc == 0)
        rc = infer_head_domains(program, ast, heads);
    free(heads);
    return rc;
}

int
wl_ir_program_collect_metadata(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    if (!program || !ast || ast->type != WL_PARSER_AST_NODE_PROGRAM)
        return -1;

    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *child = ast->children[i];
        int rc = 0;

        switch (child->type) {
        case WL_PARSER_AST_NODE_DECL:
            rc = collect_decl(program, child);
            break;
        case WL_PARSER_AST_NODE_INPUT:
            rc = collect_input(program, child);
            break;
        case WL_PARSER_AST_NODE_OUTPUT:
            rc = collect_output(program, child);
            break;
        case WL_PARSER_AST_NODE_PRINTSIZE:
            rc = collect_printsize(program, child);
            break;
        case WL_PARSER_AST_NODE_QUERY:
            rc = collect_query(program, child);
            break;
        case WL_PARSER_AST_NODE_RULE:
            rc = collect_rule(program, child);
            break;
        case WL_PARSER_AST_NODE_FACT:
            rc = collect_fact(program, child);
            break;
        default:
            /* Ignore unknown node types */
            break;
        }

        if (rc != 0)
            return rc;
    }

    /* Issue #977: run after the loop so that every `.decl` in the program
     * has been seen, regardless of where it sits relative to its facts and
     * rules.  Facts first only because that pass landed first; the two are
     * independent and a program failing both is reported by whichever runs
     * first. */
    if (validate_fact_arities(program, ast) != 0)
        return -1;
    if (infer_fact_schemas(program, ast) != 0)
        return -1;
    if (validate_head_arities(program, ast) != 0)
        return -1;
    if (validate_head_constants(program, ast) != 0)
        return -1;
    if (validate_body_arities(program, ast) != 0)
        return -1;
    return validate_rule_value_domains(program, ast);
}

/* ======================================================================== */
/* Schema / Stratum Synthesis                                               */
/* ======================================================================== */

void
wl_ir_program_build_schemas(struct wirelog_program *program)
{
    if (!program || program->relation_count == 0)
        return;

    /* Free existing schemas */
    free(program->schemas);

    program->schemas = (wirelog_schema_t *)calloc(program->relation_count,
            sizeof(wirelog_schema_t));
    if (!program->schemas)
        return;

    for (uint32_t i = 0; i < program->relation_count; i++) {
        wl_ir_relation_info_t *rel = &program->relations[i];
        program->schemas[i].relation_name = rel->name; /* shared pointer */
        program->schemas[i].columns = rel->columns;    /* shared pointer */
        program->schemas[i].column_count = rel->column_count;
    }
}

void
wl_ir_program_build_default_stratum(struct wirelog_program *program)
{
    if (!program)
        return;

    /* Free existing strata */
    if (program->strata) {
        for (uint32_t i = 0; i < program->stratum_count; i++) {
            free((void *)program->strata[i].rule_names);
        }
        free(program->strata);
    }

    program->stratum_count = 1;
    program->strata = (wirelog_stratum_t *)calloc(1, sizeof(wirelog_stratum_t));
    if (!program->strata) {
        program->stratum_count = 0;
        return;
    }

    program->strata[0].stratum_id = 0;
    program->strata[0].rule_count = program->rule_count;

    if (program->rule_count > 0) {
        program->strata[0].rule_names
            = (const char **)calloc(program->rule_count, sizeof(const char *));
        if (program->strata[0].rule_names) {
            for (uint32_t i = 0; i < program->rule_count; i++) {
                program->strata[0].rule_names[i]
                    = program->rules[i].head_relation;
            }
        }
    }
}

/* ======================================================================== */
/* Pass 2: AST-to-IR Rule Conversion                                        */
/* ======================================================================== */

/* ---- Expression Conversion (AST expr -> IR expr) ---- */

static bool
ir_expr_attach(wl_ir_expr_t *parent, wl_ir_expr_t *child)
{
    if (wl_ir_expr_add_child(parent, child) == 0)
        return true;
    wl_ir_expr_free(child);
    return false;
}

static wl_ir_expr_t *
convert_expr(const wl_parser_ast_node_t *node)
{
    if (!node)
        return NULL;

    switch (node->type) {
    case WL_PARSER_AST_NODE_VARIABLE: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_VAR);
        if (e) {
            e->var_name = strdup_safe(node->name);
            if (!e->var_name) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    case WL_PARSER_AST_NODE_INTEGER: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_CONST_INT);
        if (e)
            e->int_value = node->int_value;
        return e;
    }
    case WL_PARSER_AST_NODE_FLOAT: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_CONST_FLOAT);
        if (e)
            e->float_value = node->float_value;
        return e;
    }
    case WL_PARSER_AST_NODE_STRING: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_CONST_STR);
        if (e) {
            e->str_value = strdup_safe(node->str_value);
            if (!e->str_value) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    case WL_PARSER_AST_NODE_BINARY_EXPR: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_ARITH);
        if (!e)
            return NULL;
        e->arith_op = node->arith_op;
        for (uint32_t ci = 0; ci < node->child_count; ci++) {
            if (!ir_expr_attach(e, convert_expr(node->children[ci]))) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    case WL_PARSER_AST_NODE_COMPARISON: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_CMP);
        if (!e)
            return NULL;
        e->cmp_op = node->cmp_op;
        if (node->child_count >= 2) {
            if (!ir_expr_attach(e, convert_expr(node->children[0]))
                || !ir_expr_attach(e, convert_expr(node->children[1]))) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    case WL_PARSER_AST_NODE_AGGREGATE: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_AGG);
        if (!e)
            return NULL;
        e->agg_fn = node->agg_fn;
        if (node->child_count >= 1) {
            if (!ir_expr_attach(e, convert_expr(node->children[0]))) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    case WL_PARSER_AST_NODE_BOOLEAN: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_BOOL);
        if (e)
            e->bool_value = node->bool_value;
        return e;
    }
    case WL_PARSER_AST_NODE_STR_FUNCTION: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_STR_FN);
        if (!e)
            return NULL;
        e->str_fn = node->str_fn;
        for (uint32_t ci = 0; ci < node->child_count; ci++) {
            wl_ir_expr_t *child = convert_expr(node->children[ci]);
            if (!child) {
                wl_ir_expr_free(e); return NULL;
            }
            if (!ir_expr_attach(e, child)) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    case WL_PARSER_AST_NODE_EXTENSION_CALL: {
        wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_EXTENSION_CALL);
        if (!e)
            return NULL;
        e->extension_name = strdup_safe(node->name);
        if (!e->extension_name) {
            wl_ir_expr_free(e);
            return NULL;
        }
        for (uint32_t ci = 0; ci < node->child_count; ci++) {
            wl_ir_expr_t *child = convert_expr(node->children[ci]);
            if (!child || !ir_expr_attach(e, child)) {
                wl_ir_expr_free(e);
                return NULL;
            }
        }
        return e;
    }
    default:
        return NULL;
    }
}

static bool
rewrite_expr_vars_to_columns(wl_ir_expr_t *expr, char **vars,
    uint32_t var_count)
{
    if (!expr)
        return false;

    if (expr->type == WL_IR_EXPR_VAR && expr->var_name) {
        for (uint32_t i = 0; i < var_count; i++) {
            if (vars[i] && strcmp(vars[i], expr->var_name) == 0) {
                char col[32];
                snprintf(col, sizeof(col), "col%u", i);
                char *next = strdup_safe(col);
                if (!next)
                    return false;
                free(expr->var_name);
                expr->var_name = next;
                return true;
            }
        }
    }

    for (uint32_t i = 0; i < expr->child_count; i++) {
        if (!rewrite_expr_vars_to_columns(expr->children[i], vars, var_count))
            return false;
    }
    return true;
}

/* ---- Variable Name Tracking Helpers ---- */

static void
free_var_names(char **names, uint32_t count)
{
    if (!names)
        return;
    for (uint32_t i = 0; i < count; i++) {
        free(names[i]);
    }
    free((void *)names);
}

/* A NULL source denotes an intentional anonymous slot.  Callers use this
 * helper only for names that must be present; strdup_safe() returning NULL is
 * therefore an allocation failure, not an absent variable. */
static char *
dup_required_name(const char *src)
{
    return src ? strdup_safe(src) : NULL;
}

static char **
merge_var_names(char **left, uint32_t left_count, char **right,
    uint32_t right_count, uint32_t *out_count)
{
    uint32_t max_count = left_count + right_count;
    char **merged
        = (char **)calloc(max_count > 0 ? max_count : 1, sizeof(char *));
    if (!merged) {
        *out_count = 0;
        return NULL;
    }

    for (uint32_t i = 0; i < left_count; i++) {
        if (left && left[i]) {
            // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
            merged[i] = dup_required_name(left[i]);
            if (!merged[i])
                goto fail;
        }
    }

    for (uint32_t i = 0; i < right_count; i++) {
        /* left_count + i < max_count by construction.  The analyzer reaches
         * this store only along a path where max_count == 0 while
         * left_count > 0, i.e. where the uint32_t sum above wrapped; that
         * needs ~2^32 variable slots, each already backed by a char * in
         * these arrays and by a parsed token upstream. */
        // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
        char **slot = &merged[left_count + i];
        if (right && right[i]) {
            char *copy = dup_required_name(right[i]);
            if (!copy)
                goto fail;
            memcpy((void *)slot, (const void *)&copy, sizeof(copy));
        }
    }

    *out_count = max_count;
    return merged;

fail:
    free_var_names(merged, max_count);
    *out_count = 0;
    return NULL;
}

/* ---- Join Key Extraction ---- */

static int
setup_join_keys(char **left_vars, uint32_t left_count, char **right_vars,
    uint32_t right_count, wirelog_ir_node_t *join)
{
    /* Count shared variables (exclude NULL = wildcard/constant) */
    uint32_t key_count = 0;
    for (uint32_t i = 0; i < left_count; i++) {
        if (!left_vars[i])
            continue;
        bool seen_left = false;
        for (uint32_t prev = 0; prev < i; prev++) {
            if (left_vars[prev] && strcmp(left_vars[prev], left_vars[i]) == 0) {
                seen_left = true;
                break;
            }
        }
        if (seen_left)
            continue;
        for (uint32_t j = 0; j < right_count; j++) {
            if (!right_vars[j])
                continue;
            if (strcmp(left_vars[i], right_vars[j]) == 0) {
                key_count++;
                break;
            }
        }
    }

    if (key_count == 0)
        return 0;

    join->join_left_keys = (char **)calloc(key_count, sizeof(char *));
    join->join_right_keys = (char **)calloc(key_count, sizeof(char *));
    if (!join->join_left_keys || !join->join_right_keys)
        goto fail;
    join->join_key_count = key_count;

    uint32_t k = 0;
    for (uint32_t i = 0; i < left_count; i++) {
        if (!left_vars[i])
            continue;
        bool seen_left = false;
        for (uint32_t prev = 0; prev < i; prev++) {
            if (left_vars[prev] && strcmp(left_vars[prev], left_vars[i]) == 0) {
                seen_left = true;
                break;
            }
        }
        if (seen_left)
            continue;
        for (uint32_t j = 0; j < right_count; j++) {
            if (!right_vars[j])
                continue;
            if (strcmp(left_vars[i], right_vars[j]) == 0) {
                /* k < key_count: this loop is the counting loop above run
                 * again over the same arrays with the same predicate, so it
                 * takes this branch exactly key_count times.  The analyzer
                 * models each strcmp() call site as an independent opaque
                 * value and so cannot relate the two tallies. */
                // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
                join->join_left_keys[k] = dup_required_name(left_vars[i]);
                join->join_right_keys[k] = dup_required_name(right_vars[j]);
                if (!join->join_left_keys[k] || !join->join_right_keys[k])
                    goto fail;
                k++;
                break;
            }
        }
    }
    return 0;

fail:
    if (join->join_left_keys) {
        for (uint32_t i = 0; i < key_count; i++)
            free(join->join_left_keys[i]);
    }
    if (join->join_right_keys) {
        for (uint32_t i = 0; i < key_count; i++)
            free(join->join_right_keys[i]);
    }
    free((void *)join->join_left_keys);
    free((void *)join->join_right_keys);
    join->join_left_keys = NULL;
    join->join_right_keys = NULL;
    join->join_key_count = 0;
    return -1;
}

/* ---- Scan Building with Intra-atom Filters ---- */

static wl_ir_relation_info_t *
find_relation_info(const struct wirelog_program *prog, const char *name)
{
    if (!prog || !name)
        return NULL;
    for (uint32_t i = 0; i < prog->relation_count; i++) {
        if (prog->relations[i].name
            && strcmp(prog->relations[i].name, name) == 0)
            return &prog->relations[i];
    }
    return NULL;
}

static bool
compound_arg_matches_decl(const wl_parser_ast_node_t *arg,
    const wirelog_column_t *col)
{
    if (!arg || !col || arg->type != WL_PARSER_AST_NODE_COMPOUND_TERM)
        return false;
    if (col->compound_kind == WIRELOG_COMPOUND_KIND_NONE)
        return false;
    if (!arg->name || arg->child_count != col->compound_arity)
        return false;
    return true;
}

static bool
compound_arg_functor_matches(const wl_parser_ast_node_t *arg,
    const wirelog_column_t *col, const struct wirelog_program *prog)
{
    if (!compound_arg_matches_decl(arg, col) || !prog || !prog->intern)
        return false;
    int64_t functor_id = wl_intern_get(prog->intern, arg->name);
    return functor_id >= 0 && (uint32_t)functor_id == col->compound_functor_id;
}

/* #2231: whether @arg, a compound term for `inline` column @col, has a
 * compound term among its arguments.  The slots of an inline compound hold
 * scalars (WL_COMPOUND_INLINE_MAX_DEPTH is 1), so such a pattern matches no
 * row, as a nested pattern in a `side` column does (see
 * build_side_compound_scan()).  It used to be read as an anonymous slot,
 * so `pred(a, f(b, g(c, _)))` matched every row. */
static bool
inline_term_nests_compound(const wl_parser_ast_node_t *arg,
    const wirelog_column_t *col)
{
    if (col->compound_kind != WIRELOG_COMPOUND_KIND_INLINE)
        return false;
    for (uint32_t c = 0; c < arg->child_count; c++)
        if (arg->children[c]->type == WL_PARSER_AST_NODE_COMPOUND_TERM)
            return true;
    return false;
}

static uint32_t
atom_physical_column_count(const wl_parser_ast_node_t *atom,
    const wl_ir_relation_info_t *rel_info, const struct wirelog_program *prog)
{
    uint32_t count = atom ? atom->child_count : 0;
    if (!atom || !rel_info || !rel_info->columns)
        return count;

    for (uint32_t i = 0; i < atom->child_count && i < rel_info->column_count;
        i++) {
        const wl_parser_ast_node_t *arg = atom->children[i];
        const wirelog_column_t *col = &rel_info->columns[i];
        if (col->compound_kind == WIRELOG_COMPOUND_KIND_INLINE
            && compound_arg_functor_matches(arg, col, prog)
            && col->compound_arity > 0) {
            count += col->compound_arity - 1;
        }
    }
    return count;
}

static wirelog_ir_node_t *
wrap_false_filter(wirelog_ir_node_t *child)
{
    wirelog_ir_node_t *filter = wl_ir_node_create(WIRELOG_IR_FILTER);
    if (!filter) {
        wl_ir_node_free(child);
        return NULL;
    }

    wl_ir_expr_t *expr = wl_ir_expr_create(WL_IR_EXPR_BOOL);
    if (!expr) {
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }
    expr->bool_value = false;
    filter->filter_expr = expr;
    if (wl_ir_node_add_child(filter, child) != 0) {
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }
    return filter;
}

static wirelog_ir_node_t *
wrap_column_cmp_filter(wirelog_ir_node_t *child, uint32_t left_col,
    const wl_ir_expr_t *right_expr)
{
    if (!right_expr) {
        wl_ir_node_free(child);
        return NULL;
    }

    wirelog_ir_node_t *filter = wl_ir_node_create(WIRELOG_IR_FILTER);
    if (!filter) {
        wl_ir_expr_free((wl_ir_expr_t *)right_expr);
        wl_ir_node_free(child);
        return NULL;
    }

    wl_ir_expr_t *cmp = wl_ir_expr_create(WL_IR_EXPR_CMP);
    wl_ir_expr_t *lhs = wl_ir_expr_create(WL_IR_EXPR_VAR);
    if (!cmp || !lhs) {
        wl_ir_expr_free(cmp);
        wl_ir_expr_free(lhs);
        wl_ir_expr_free((wl_ir_expr_t *)right_expr);
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }

    cmp->cmp_op = WIRELOG_CMP_EQ;
    char col[32];
    snprintf(col, sizeof(col), "col%u", left_col);
    lhs->var_name = strdup_safe(col);
    if (!lhs->var_name) {
        wl_ir_expr_free(lhs);
        wl_ir_expr_free((wl_ir_expr_t *)right_expr);
        wl_ir_expr_free(cmp);
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }
    if (!ir_expr_attach(cmp, lhs)) {
        wl_ir_expr_free((wl_ir_expr_t *)right_expr);
        wl_ir_expr_free(cmp);
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }
    if (wl_ir_expr_add_child(cmp, (wl_ir_expr_t *)right_expr) != 0) {
        wl_ir_expr_free((wl_ir_expr_t *)right_expr);
        wl_ir_expr_free(cmp);
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }
    filter->filter_expr = cmp;
    if (wl_ir_node_add_child(filter, child) != 0) {
        wl_ir_node_free(filter);
        wl_ir_node_free(child);
        return NULL;
    }
    return filter;
}

static wirelog_ir_node_t *
wrap_duplicate_var_filters(wirelog_ir_node_t *child, char **var_names,
    uint32_t var_count)
{
    wirelog_ir_node_t *result = child;
    if (!result || !var_names)
        return result;

    for (uint32_t i = 0; i < var_count; i++) {
        if (!var_names[i])
            continue;
        for (uint32_t j = i + 1; j < var_count; j++) {
            if (!var_names[j])
                continue;
            if (strcmp(var_names[i], var_names[j]) != 0)
                continue;

            wirelog_ir_node_t *f = wl_ir_node_create(WIRELOG_IR_FILTER);
            if (!f) {
                wl_ir_node_free(result);
                return NULL;
            }

            wl_ir_expr_t *cmp = wl_ir_expr_create(WL_IR_EXPR_CMP);
            wl_ir_expr_t *lhs = wl_ir_expr_create(WL_IR_EXPR_VAR);
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_VAR);
            if (!cmp || !lhs || !rhs) {
                wl_ir_expr_free(cmp);
                wl_ir_expr_free(lhs);
                wl_ir_expr_free(rhs);
                wl_ir_node_free(f);
                wl_ir_node_free(result);
                return NULL;
            }
            cmp->cmp_op = WIRELOG_CMP_EQ;
            char col[32];
            snprintf(col, sizeof(col), "col%u", i);
            lhs->var_name = strdup_safe(col);
            snprintf(col, sizeof(col), "col%u", j);
            rhs->var_name = strdup_safe(col);
            if (!lhs->var_name || !rhs->var_name) {
                wl_ir_expr_free(lhs);
                wl_ir_expr_free(rhs);
                wl_ir_expr_free(cmp);
                wl_ir_node_free(f);
                wl_ir_node_free(result);
                return NULL;
            }
            if (!ir_expr_attach(cmp, lhs)) {
                wl_ir_expr_free(rhs);
                wl_ir_expr_free(cmp);
                wl_ir_node_free(f);
                wl_ir_node_free(result);
                return NULL;
            }
            if (wl_ir_expr_add_child(cmp, rhs) != 0) {
                wl_ir_expr_free(rhs);
                wl_ir_expr_free(cmp);
                wl_ir_node_free(f);
                wl_ir_node_free(result);
                return NULL;
            }
            f->filter_expr = cmp;
            if (wl_ir_node_add_child(f, result) != 0) {
                wl_ir_node_free(f);
                wl_ir_node_free(result);
                return NULL;
            }
            result = f;
        }
    }

    return result;
}

typedef struct {
    const wl_parser_ast_node_t *arg;
    char *handle_var;
} side_compound_binding_t;

static void
free_side_binding_arrays(side_compound_binding_t **bindings,
    uint32_t *counts, uint32_t capacity)
{
    if (!bindings) {
        free(counts);
        return;
    }
    for (uint32_t i = 0; i < capacity; i++) {
        if (!bindings[i])
            continue;
        for (uint32_t j = 0; j < (counts ? counts[i] : 0); j++)
            free(bindings[i][j].handle_var);
        free(bindings[i]);
    }
    free((void *)bindings);
    free(counts);
}

static char *
make_side_handle_var(const wl_parser_ast_node_t *atom, uint32_t col_idx)
{
    char buf[96];
    snprintf(buf, sizeof(buf), "$compound_handle_%p_%u",
        (const void *)atom, col_idx);
    return strdup_safe(buf);
}

static char *
make_side_relation_name(const char *functor, uint32_t arity)
{
    if (!functor || arity == 0)
        return NULL;
    char buf[WL_IR_COMPOUND_SIDE_NAME_MAX];
    int n = snprintf(buf, sizeof(buf), "__compound_%s_%u", functor, arity);
    if (n < 0 || (size_t)n >= sizeof(buf))
        return NULL;
    return strdup_safe(buf);
}

static char **
concat_var_names_positional(char **left, uint32_t left_count, char **right,
    uint32_t right_count, uint32_t *out_count)
{
    return merge_var_names(left, left_count, right, right_count, out_count);
}

static wirelog_ir_node_t *
build_side_compound_scan(const wl_parser_ast_node_t *compound_arg,
    const char *handle_var, char ***out_var_names, uint32_t *out_var_count)
{
    if (out_var_names)
        *out_var_names = NULL;
    if (out_var_count)
        *out_var_count = 0;
    if (!compound_arg || !compound_arg->name || !handle_var || !out_var_names
        || !out_var_count)
        return NULL;

    char *side_name = make_side_relation_name(compound_arg->name,
            compound_arg->child_count);
    if (!side_name)
        return NULL;

    uint32_t count = compound_arg->child_count + 1u;
    char **var_names = NULL;
    wirelog_ir_node_t *scan = wl_ir_node_create(WIRELOG_IR_SCAN);
    if (!scan) {
        free(side_name);
        return NULL;
    }
    wl_ir_node_set_relation(scan, side_name);
    if (side_name && !scan->relation_name) {
        free(side_name);
        wl_ir_node_free(scan);
        return NULL;
    }
    free(side_name);

    scan->column_names = (char **)calloc(count, sizeof(char *));
    var_names = (char **)calloc(count, sizeof(char *));
    /* __compound_<f>_<n> is (handle: int64, arg0..arg{n-1}: int64) -- see
     * docs/COMPOUND_TERMS.md, "Side-relation tier".  The argument columns
     * hold values whose original type the side relation does not record, so
     * they stay UNKNOWN; only the handle is known to be an integer. */
    scan->column_types = (wl_ir_coltype_t *)calloc(count,
            sizeof(wl_ir_coltype_t));
    if (!scan->column_names || !var_names || !scan->column_types) {
        free_var_names(var_names, count);
        wl_ir_node_free(scan);
        return NULL;
    }
    scan->column_count = count;
    scan->column_types[0] = WL_IR_COLTYPE_SCALAR;

    scan->column_names[0] = dup_required_name(handle_var);
    var_names[0] = dup_required_name(handle_var);
    if (!scan->column_names[0] || !var_names[0])
        goto fail;
    for (uint32_t i = 0; i < compound_arg->child_count; i++) {
        const wl_parser_ast_node_t *child = compound_arg->children[i];
        if (child && child->type == WL_PARSER_AST_NODE_VARIABLE) {
            scan->column_names[i + 1u] = dup_required_name(child->name);
            var_names[i + 1u] = dup_required_name(child->name);
            if (!scan->column_names[i + 1u] || !var_names[i + 1u])
                goto fail;
        }
    }

    wirelog_ir_node_t *result = scan;
    result = wrap_duplicate_var_filters(result, var_names, count);
    if (!result) {
        scan = NULL;
        goto fail;
    }
    scan = result;
    bool unsupported_nested_pattern = false;
    for (uint32_t i = 0; i < compound_arg->child_count; i++) {
        const wl_parser_ast_node_t *child = compound_arg->children[i];
        if (!child)
            continue;
        if (child->type == WL_PARSER_AST_NODE_INTEGER) {
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_CONST_INT);
            if (!rhs)
                goto fail;
            rhs->int_value = child->int_value;
            result = wrap_column_cmp_filter(result, i + 1u, rhs);
            if (!result) {
                scan = NULL;
                goto fail;
            }
            scan = result;
        } else if (child->type == WL_PARSER_AST_NODE_FLOAT) {
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_CONST_FLOAT);
            if (!rhs)
                goto fail;
            rhs->float_value = child->float_value;
            result = wrap_column_cmp_filter(result, i + 1u, rhs);
            if (!result) {
                scan = NULL;
                goto fail;
            }
            scan = result;
        } else if (child->type == WL_PARSER_AST_NODE_STRING) {
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_CONST_STR);
            if (!rhs)
                goto fail;
            rhs->str_value = strdup_safe(child->str_value);
            if (!rhs->str_value) {
                wl_ir_expr_free(rhs);
                goto fail;
            }
            result = wrap_column_cmp_filter(result, i + 1u, rhs);
            if (!result) {
                scan = NULL;
                goto fail;
            }
            scan = result;
        } else if (child->type == WL_PARSER_AST_NODE_COMPOUND_TERM) {
            unsupported_nested_pattern = true;
        }
    }
    if (unsupported_nested_pattern)
        result = wrap_false_filter(result);
    if (!result) {
        scan = NULL;
        goto fail;
    }

    *out_var_names = var_names;
    *out_var_count = count;
    return result;

fail:
    free_var_names(var_names, count);
    wl_ir_node_free(scan);
    return NULL;
}

/* Splice an atom's side-compound scans onto the existing left spine.  The
 * caller owns left_vars; this helper returns a newly merged variable list on
 * success and consumes left on failure. */
static wirelog_ir_node_t *
attach_side_compound_joins(wirelog_ir_node_t *left, char **left_vars,
    uint32_t left_count, const side_compound_binding_t *bindings,
    uint32_t binding_count, char ***out_vars, uint32_t *out_count)
{
    *out_vars = NULL;
    *out_count = 0;
    if (!left || !bindings || binding_count == 0) {
        wl_ir_node_free(left);
        return NULL;
    }

    wirelog_ir_node_t *result = left;
    char **result_vars = left_vars;
    uint32_t result_count = left_count;
    bool owns_vars = false;

    for (uint32_t i = 0; i < binding_count; i++) {
        char **side_vars = NULL;
        uint32_t side_count = 0;
        wirelog_ir_node_t *side_scan = build_side_compound_scan(
            bindings[i].arg, bindings[i].handle_var, &side_vars,
            &side_count);
        wirelog_ir_node_t *join = wl_ir_node_create(WIRELOG_IR_JOIN);
        if (!side_scan || !join
            || setup_join_keys(result_vars, result_count, side_vars,
            side_count, join) != 0
            || join->join_key_count == 0) {
            wl_ir_node_free(side_scan);
            wl_ir_node_free(join);
            free_var_names(side_vars, side_count);
            goto fail;
        }

        if (wl_ir_node_add_child(join, result) != 0) {
            wl_ir_node_free(join);
            wl_ir_node_free(side_scan);
            free_var_names(side_vars, side_count);
            goto fail;
        }
        if (wl_ir_node_add_child(join, side_scan) != 0) {
            join->children[0] = NULL;
            join->child_count = 0;
            wl_ir_node_free(join);
            wl_ir_node_free(side_scan);
            free_var_names(side_vars, side_count);
            goto fail;
        }
        result = join;

        uint32_t merged_count = 0;
        char **merged = concat_var_names_positional(result_vars,
                result_count, side_vars, side_count, &merged_count);
        if (owns_vars) {
            free_var_names(result_vars, result_count);
            result_vars = NULL;
            result_count = 0;
            owns_vars = false;
        }
        free_var_names(side_vars, side_count);
        if (!merged)
            goto fail;
        result_vars = merged;
        result_count = merged_count;
        owns_vars = true;
    }

    *out_vars = result_vars;
    *out_count = result_count;
    return result;

fail:
    if (owns_vars)
        free_var_names(result_vars, result_count);
    wl_ir_node_free(result);
    return NULL;
}

static bool
atom_has_declared_side_compound_pattern(const wl_parser_ast_node_t *atom,
    const struct wirelog_program *prog)
{
    if (!atom || !prog)
        return false;

    wl_ir_relation_info_t *rel_info = find_relation_info(prog, atom->name);
    if (!rel_info || !rel_info->columns)
        return false;

    for (uint32_t i = 0; i < atom->child_count && i < rel_info->column_count;
        i++) {
        const wl_parser_ast_node_t *arg = atom->children[i];
        const wirelog_column_t *col = &rel_info->columns[i];
        if (arg && arg->type == WL_PARSER_AST_NODE_COMPOUND_TERM
            && col->compound_kind == WIRELOG_COMPOUND_KIND_SIDE)
            return true;
    }
    return false;
}

static wirelog_ir_node_t *
build_atom_scan(const wl_parser_ast_node_t *atom,
    const struct wirelog_program *prog, char ***out_var_names,
    uint32_t *out_var_count, side_compound_binding_t **out_side_bindings,
    uint32_t *out_side_count)
{
    /* Validate required arguments. atom, out_var_names, and out_var_count
     * are dereferenced unconditionally below; prog is tolerated as NULL
     * (skips compound annotation). */
    if (!atom || !out_var_names || !out_var_count || !out_side_bindings
        || !out_side_count) {
        WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_ERROR,
            "build_atom_scan: invalid arguments atom=%p "
            "out_var_names=%p out_var_count=%p",
            (const void *)atom, (void *)out_var_names,
            (void *)out_var_count);
        if (out_var_names)
            *out_var_names = NULL;
        if (out_var_count)
            *out_var_count = 0;
        if (out_side_bindings)
            *out_side_bindings = NULL;
        if (out_side_count)
            *out_side_count = 0;
        return NULL;
    }

    *out_var_names = NULL;
    *out_var_count = 0;
    *out_side_bindings = NULL;
    *out_side_count = 0;

    WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_DEBUG,
        "build_atom_scan: enter relation=%s arity=%u",
        atom->name ? atom->name : "?", atom->child_count);

    wirelog_ir_node_t *scan = wl_ir_node_create(WIRELOG_IR_SCAN);
    if (!scan) {
        WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_ERROR,
            "build_atom_scan: wl_ir_node_create(SCAN) failed for relation=%s",
            atom->name ? atom->name : "?");
        return NULL;
    }

    wl_ir_node_set_relation(scan, atom->name);
    if (atom->name && !scan->relation_name) {
        wl_ir_node_free(scan);
        return NULL;
    }

    uint32_t arg_count = atom->child_count;
    wl_ir_relation_info_t *rel_info = find_relation_info(prog, atom->name);
    /* Preserve every original use before optimizer cloning/removal and before
     * physical lowering turns unsupported nested children into anonymous lanes. */
    for (uint32_t i = 0; rel_info && i < rel_info->column_count; i++) {
        const wirelog_column_t *col = &rel_info->columns[i];
        if (col->compound_kind != WIRELOG_COMPOUND_KIND_INLINE) continue;
        const wl_parser_ast_node_t *arg = i <
            atom->child_count ? atom->children[i] : NULL;
        if (!compound_arg_functor_matches(arg, col, prog)) {
            rel_info->has_unsupported_inline_cold_use = true;
            continue;
        }
        for (uint32_t c = 0; c < arg->child_count; c++) {
            wl_parser_ast_node_type_t type = arg->children[c]->type;
            if (type != WL_PARSER_AST_NODE_VARIABLE &&
                type != WL_PARSER_AST_NODE_WILDCARD &&
                type != WL_PARSER_AST_NODE_INTEGER &&
                type != WL_PARSER_AST_NODE_FLOAT &&
                type != WL_PARSER_AST_NODE_STRING)
                rel_info->has_unsupported_inline_cold_use = true;
        }
    }
    uint32_t physical_count
        = atom_physical_column_count(atom, rel_info, prog);
    scan->column_names
        = (char **)calloc(physical_count > 0 ? physical_count : 1,
            sizeof(char *));
    /* calloc leaves every entry WL_IR_COLTYPE_UNKNOWN, which is what an
     * undeclared or partially declared relation must read as (Issue #962). */
    scan->column_types
        = (wl_ir_coltype_t *)calloc(physical_count > 0 ? physical_count : 1,
            sizeof(wl_ir_coltype_t));
    scan->column_count = physical_count;

    char **var_names
        = (char **)calloc(physical_count > 0 ? physical_count : 1,
            sizeof(char *));
    const wl_parser_ast_node_t **physical_args
        = (const wl_parser_ast_node_t **)calloc(
            physical_count > 0 ? physical_count : 1,
            sizeof(wl_parser_ast_node_t *));
    side_compound_binding_t *side_bindings
        = (side_compound_binding_t *)calloc(
            arg_count > 0 ? arg_count : 1, sizeof(side_compound_binding_t));
    if (!scan->column_names || !scan->column_types || !var_names
        || !physical_args || !side_bindings) {
        free(side_bindings);
        free((void *)physical_args);
        free((void *)var_names);
        wl_ir_node_free(scan);
        return NULL;
    }

    /*
     * Collect column names from atom arguments.
     *
     * This loop IS the logical -> physical column mapping: an inline
     * compound argument that matches its declaration expands into
     * arg->child_count physical slots, everything else takes one.  Column
     * types are assigned here, in lockstep with phys_idx, for exactly that
     * reason.  Deriving them anywhere else -- in particular by indexing
     * rel_info->columns[] with a physical position -- shifts every type
     * after the first inline compound and reads past column_count on the
     * last one, and the resulting mistype is silent: a physical integer
     * column that inherits `string` makes wl_intern_reverse return NULL, and
     * WL_PLAN_EXPR_CMP_STR_LT then drops every row (Issue #962).
     *
     * phys_idx stays below physical_count, and reaches exactly it, because
     * atom_physical_column_count() runs this same walk: it starts at
     * arg_count and adds compound_arity - 1 for precisely the arguments the
     * INLINE arm below expands, and compound_arg_matches_decl() has already
     * established arg->child_count == compound_arity for those.  Every other
     * arm advances by one, matching the one slot the count started with.
     * The `compound_arity > 0` guard the count walk carries and this one does
     * not is not a divergence: INLINE implies compound_arity >= 1, for the
     * reason declared_physical_column_count() sets out above.
     * The four stores below therefore cannot run off physical_args; the
     * NOLINTs are there because the analyzer does not inline
     * atom_physical_column_count() and so explores paths where its result is
     * unrelated to arg_count (physical_count == 0 with arg_count > 0).
     */
    uint32_t phys_idx = 0;
    uint32_t side_binding_count = 0;
    for (uint32_t i = 0; i < arg_count; i++) {
        const wl_parser_ast_node_t *arg = atom->children[i];
        if (arg->type == WL_PARSER_AST_NODE_VARIABLE) {
            // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
            physical_args[phys_idx] = arg;
            scan->column_names[phys_idx] = dup_required_name(arg->name);
            var_names[phys_idx] = dup_required_name(arg->name);
            if (!scan->column_names[phys_idx] || !var_names[phys_idx])
                goto fail_scan_build;
            scan->column_types[phys_idx] = atom_coltype(rel_info, atom, i);
            phys_idx++;
        } else if (rel_info && i < rel_info->column_count
            && rel_info->columns[i].compound_kind
            == WIRELOG_COMPOUND_KIND_INLINE
            && compound_arg_functor_matches(arg, &rel_info->columns[i], prog)) {
            for (uint32_t c = 0; c < arg->child_count; c++) {
                const wl_parser_ast_node_t *child = arg->children[c];
                // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
                physical_args[phys_idx] = child;
                if (child->type == WL_PARSER_AST_NODE_VARIABLE) {
                    scan->column_names[phys_idx] = dup_required_name(
                        child->name);
                    var_names[phys_idx] = dup_required_name(child->name);
                    if (!scan->column_names[phys_idx]
                        || !var_names[phys_idx])
                        goto fail_scan_build;
                } else {
                    scan->column_names[phys_idx] = NULL;
                    var_names[phys_idx] = NULL;
                }
                /* Legacy functor/arity declarations remain UNKNOWN, while
                 * #1037's explicit per-slot types reach comparison planning.
                 * The metadata uses logical-column stride (col*4+slot),
                 * whereas phys_idx is the packed physical position. */
                scan->column_types[phys_idx]
                    = declared_inline_slot_coltype(rel_info, i, c);
                phys_idx++;
            }
        } else if (rel_info && i < rel_info->column_count
            && rel_info->columns[i].compound_kind
            == WIRELOG_COMPOUND_KIND_SIDE
            && compound_arg_functor_matches(arg, &rel_info->columns[i], prog)) {
            char *handle_var = make_side_handle_var(atom, i);
            // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
            physical_args[phys_idx] = arg;
            if (!handle_var)
                goto fail_scan_build;
            scan->column_names[phys_idx] = dup_required_name(handle_var);
            var_names[phys_idx] = dup_required_name(handle_var);
            if (!scan->column_names[phys_idx]
                || !var_names[phys_idx]) {
                free(handle_var);
                goto fail_scan_build;
            }
            {
                side_bindings[side_binding_count].arg = arg;
                side_bindings[side_binding_count].handle_var = handle_var;
                side_binding_count++;
            }
            /* The physical slot holds a side-relation handle, an int64. */
            scan->column_types[phys_idx] = WL_IR_COLTYPE_SCALAR;
            phys_idx++;
        } else {
            /* Wildcard, integer, string -> NULL (anonymous position) */
            // NOLINTNEXTLINE(clang-analyzer-security.ArrayBound)
            physical_args[phys_idx] = arg;
            scan->column_names[phys_idx] = NULL;
            scan->column_types[phys_idx] = atom_coltype(rel_info, atom, i);
            var_names[phys_idx] = NULL;
            phys_idx++;
        }
    }

    goto scan_build_complete;

fail_scan_build:
    for (uint32_t i = 0; i < side_binding_count; i++)
        free(side_bindings[i].handle_var);
    free(side_bindings);
    free((void *)physical_args);
    free_var_names(var_names, physical_count);
    wl_ir_node_free(scan);
    *out_var_names = NULL;
    *out_var_count = 0;
    return NULL;

scan_build_complete:

    wirelog_ir_node_t *result = scan;

    /*
     * Phase 2B: Compound column IR lowering (Issue #531).
     *
     * Annotate the SCAN node directly rather than wrapping it. Wrapping
     * placed a COMPOUND node above the SCAN, which broke downstream passes
     * (sip.c, magic_sets.c, exec_plan_gen.c) that descend to a SCAN leaf
     * by checking node->type == WIRELOG_IR_SCAN. The annotation approach
     * preserves the leaf's relation_name / column_names while flagging
     * the compound kind via the node type and metadata fields.
     *
     * Multi-compound-column atoms: the first compound column drives the
     * annotation (the compound_inline struct holds metadata for one
     * column). Additional compound columns retain the same scan-leaf
     * shape; richer multi-column lowering is deferred to Phase 2C.
     */
    bool compound_mismatch = false;
    if (prog && atom->name) {
        if (rel_info && rel_info->columns) {
            for (uint32_t i = 0; i < arg_count && i < rel_info->column_count;
                i++) {
                const wl_parser_ast_node_t *arg = atom->children[i];
                const wirelog_column_t *col = &rel_info->columns[i];

                if (arg->type != WL_PARSER_AST_NODE_COMPOUND_TERM)
                    continue;
                if (col->compound_kind == WIRELOG_COMPOUND_KIND_NONE)
                    continue;
                if (!compound_arg_functor_matches(arg, col, prog)
                    || inline_term_nests_compound(arg, col)) {
                    compound_mismatch = true;
                    WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_WARN,
                        "compound pattern mismatch for relation=%s col=%u, "
                        "forcing empty match",
                        atom->name, i);
                    break;
                }

                /* Validate compound_kind is a known annotatable value.
                 * Defensive: unknown kinds (from corrupt metadata) are
                 * skipped rather than producing a malformed SCAN type. */
                if (col->compound_kind != WIRELOG_COMPOUND_KIND_INLINE
                    && col->compound_kind != WIRELOG_COMPOUND_KIND_SIDE) {
                    WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_WARN,
                        "invalid compound_kind=%d for relation=%s col=%u, "
                        "skipping annotation",
                        (int)col->compound_kind, atom->name, i);
                    continue;
                }

                /* INLINE compounds require a non-zero arity. A zero arity
                 * indicates missing/corrupt metadata — skip rather than
                 * annotate, so downstream passes don't see a compound
                 * with no payload. */
                if (col->compound_kind == WIRELOG_COMPOUND_KIND_INLINE
                    && col->compound_arity == 0) {
                    WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_WARN,
                        "inline compound with arity=0 for relation=%s "
                        "col=%u, skipping annotation",
                        atom->name, i);
                    continue;
                }

                /* First compound column annotates the SCAN. */
                if (scan->type == WIRELOG_IR_SCAN) {
                    WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_DEBUG,
                        "compound metadata: relation=%s col=%u kind=%d "
                        "functor_id=%u arity=%u inline_offset=%u",
                        atom->name, i, (int)col->compound_kind,
                        col->compound_functor_id, col->compound_arity,
                        col->compound_inline_col_offset);

                    scan->type = (col->compound_kind
                        == WIRELOG_COMPOUND_KIND_INLINE)
                        ? WIRELOG_IR_COMPOUND_INLINE
                        : WIRELOG_IR_COMPOUND_SIDE;
                    scan->compound_inline.functor_id
                        = col->compound_functor_id;
                    scan->compound_inline.arity = col->compound_arity;
                    scan->compound_inline.inline_col_offset
                        = col->compound_inline_col_offset;

                    WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_INFO,
                        "SCAN annotated as %s for relation=%s col=%u",
                        scan->type == WIRELOG_IR_COMPOUND_INLINE
                            ? "COMPOUND_INLINE" : "COMPOUND_SIDE",
                        atom->name, i);
                }
            }
        }
    }

    if (compound_mismatch)
        result = wrap_false_filter(result);
    if (!result) {
        scan = NULL;
        free_var_names(var_names, physical_count);
        for (uint32_t i = 0; i < side_binding_count; i++)
            free(side_bindings[i].handle_var);
        free(side_bindings);
        free((void *)physical_args);
        *out_var_names = NULL;
        *out_var_count = 0;
        return NULL;
    }

    /* Step 1a: Intra-atom FILTER for duplicate variables */
    result = wrap_duplicate_var_filters(result, var_names, physical_count);
    if (!result) {
        for (uint32_t i = 0; i < side_binding_count; i++)
            free(side_bindings[i].handle_var);
        free(side_bindings);
        free((void *)physical_args);
        free_var_names(var_names, physical_count);
        return NULL;
    }

    /* Step 1b: Intra-atom FILTER for constants */
    for (uint32_t i = 0; i < physical_count; i++) {
        const wl_parser_ast_node_t *arg = physical_args[i];
        /* Every slot below physical_count was written by the mapping loop
         * above -- see the note on physical_count there -- so no calloc'd
         * NULL survives.  The analyzer does not inline
         * atom_physical_column_count(), so it explores the infeasible
         * physical_count > 0 with arg_count == 0. */
        // NOLINTNEXTLINE(clang-analyzer-core.NullDereference)
        if (arg->type == WL_PARSER_AST_NODE_INTEGER) {
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_CONST_INT);
            if (rhs) {
                rhs->int_value = arg->int_value;
                result = wrap_column_cmp_filter(result, i, rhs);
                if (!result) {
                    wl_ir_node_free(result);
                    for (uint32_t j = 0; j < side_binding_count; j++)
                        free(side_bindings[j].handle_var);
                    free(side_bindings);
                    free((void *)physical_args);
                    free_var_names(var_names, physical_count);
                    return NULL;
                }
            }else {
                wl_ir_node_free(result);
                for (uint32_t j = 0; j < side_binding_count; j++)
                    free(side_bindings[j].handle_var);
                free(side_bindings);
                free((void *)physical_args);
                free_var_names(var_names, physical_count);
                return NULL;
            }
        } else if (arg->type == WL_PARSER_AST_NODE_FLOAT) {
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_CONST_FLOAT);
            if (rhs) {
                rhs->float_value = arg->float_value;
                result = wrap_column_cmp_filter(result, i, rhs);
                if (!result) {
                    wl_ir_node_free(result);
                    for (uint32_t j = 0; j < side_binding_count; j++)
                        free(side_bindings[j].handle_var);
                    free(side_bindings);
                    free((void *)physical_args);
                    free_var_names(var_names, physical_count);
                    return NULL;
                }
            } else {
                wl_ir_node_free(result);
                for (uint32_t j = 0; j < side_binding_count; j++)
                    free(side_bindings[j].handle_var);
                free(side_bindings);
                free((void *)physical_args);
                free_var_names(var_names, physical_count);
                return NULL;
            }
        } else if (arg->type == WL_PARSER_AST_NODE_STRING) {
            wl_ir_expr_t *rhs = wl_ir_expr_create(WL_IR_EXPR_CONST_STR);
            if (rhs) {
                rhs->str_value = strdup_safe(arg->str_value);
                if (!rhs->str_value) {
                    wl_ir_expr_free(rhs);
                    wl_ir_node_free(result);
                    for (uint32_t j = 0; j < side_binding_count; j++)
                        free(side_bindings[j].handle_var);
                    free(side_bindings);
                    free((void *)physical_args);
                    free_var_names(var_names, physical_count);
                    return NULL;
                }
                result = wrap_column_cmp_filter(result, i, rhs);
                if (!result) {
                    wl_ir_node_free(result);
                    for (uint32_t j = 0; j < side_binding_count; j++)
                        free(side_bindings[j].handle_var);
                    free(side_bindings);
                    free((void *)physical_args);
                    free_var_names(var_names, physical_count);
                    return NULL;
                }
            }else {
                wl_ir_node_free(result);
                for (uint32_t j = 0; j < side_binding_count; j++)
                    free(side_bindings[j].handle_var);
                free(side_bindings);
                free((void *)physical_args);
                free_var_names(var_names, physical_count);
                return NULL;
            }
        }
    }
    free((void *)physical_args);
    if (!result) {
        for (uint32_t i = 0; i < side_binding_count; i++)
            free(side_bindings[i].handle_var);
        free(side_bindings);
        free_var_names(var_names, physical_count);
        return NULL;
    }
    *out_var_names = var_names;
    *out_var_count = physical_count;
    *out_side_bindings = side_bindings;
    *out_side_count = side_binding_count;
    return result;
}

static bool
wl_ir_program_ast_is_constant(const wl_parser_ast_node_t *node)
{
    return node && (node->type == WL_PARSER_AST_NODE_INTEGER
           || node->type == WL_PARSER_AST_NODE_FLOAT
           || node->type == WL_PARSER_AST_NODE_STRING);
}

static bool
wl_ir_program_extract_var_const_eq(const wl_parser_ast_node_t *node,
    const char **out_var, const wl_parser_ast_node_t **out_const)
{
    if (!node || node->type != WL_PARSER_AST_NODE_COMPARISON
        || node->cmp_op != WIRELOG_CMP_EQ || node->child_count < 2)
        return false;

    const wl_parser_ast_node_t *left = node->children[0];
    const wl_parser_ast_node_t *right = node->children[1];
    if (!left || !right)
        return false;

    if (left->type == WL_PARSER_AST_NODE_VARIABLE
        && wl_ir_program_ast_is_constant(right)) {
        *out_var = left->name;
        *out_const = right;
        return *out_var != NULL;
    }

    if (right->type == WL_PARSER_AST_NODE_VARIABLE
        && wl_ir_program_ast_is_constant(left)) {
        *out_var = right->name;
        *out_const = left;
        return *out_var != NULL;
    }

    return false;
}

static wl_ir_expr_t *
wl_ir_program_constant_expr(const wl_parser_ast_node_t *node)
{
    if (!node)
        return NULL;
    if (node->type == WL_PARSER_AST_NODE_INTEGER) {
        wl_ir_expr_t *expr = wl_ir_expr_create(WL_IR_EXPR_CONST_INT);
        if (expr)
            expr->int_value = node->int_value;
        return expr;
    }
    if (node->type == WL_PARSER_AST_NODE_FLOAT) {
        wl_ir_expr_t *expr = wl_ir_expr_create(WL_IR_EXPR_CONST_FLOAT);
        if (expr)
            expr->float_value = node->float_value;
        return expr;
    }
    if (node->type == WL_PARSER_AST_NODE_STRING) {
        wl_ir_expr_t *expr = wl_ir_expr_create(WL_IR_EXPR_CONST_STR);
        if (expr) {
            expr->str_value = strdup_safe(node->str_value);
            if (!expr->str_value) {
                wl_ir_expr_free(expr);
                return NULL;
            }
        }
        return expr;
    }
    return NULL;
}

static bool
wl_ir_program_push_constant_filter_to_scan(wirelog_ir_node_t **scan,
    char **vars, uint32_t var_count, const char *var_name,
    const wl_parser_ast_node_t *constant)
{
    if (!scan || !*scan || !vars || !var_name || !constant)
        return false;

    for (uint32_t i = 0; i < var_count; i++) {
        if (!vars[i] || strcmp(vars[i], var_name) != 0)
            continue;

        wl_ir_expr_t *rhs = wl_ir_program_constant_expr(constant);
        if (!rhs)
            return false;
        wirelog_ir_node_t *filtered = wrap_column_cmp_filter(*scan, i, rhs);
        if (!filtered) {
            *scan = NULL;
            return false;
        }
        *scan = filtered;
    }
    return true;
}

static bool
wl_ir_program_push_constant_filters(const wl_parser_ast_node_t *rule_node,
    wirelog_ir_node_t **scans, char ***scan_vars, uint32_t *scan_vcounts,
    uint32_t scan_count)
{
    if (!rule_node || !scans || !scan_vars || !scan_vcounts)
        return false;

    for (uint32_t i = 1; i < rule_node->child_count; i++) {
        const wl_parser_ast_node_t *body = rule_node->children[i];
        const char *var_name = NULL;
        const wl_parser_ast_node_t *constant = NULL;
        if (!wl_ir_program_extract_var_const_eq(body, &var_name, &constant))
            continue;

        for (uint32_t scan_idx = 0; scan_idx < scan_count; scan_idx++) {
            if (!wl_ir_program_push_constant_filter_to_scan(&scans[scan_idx],
                scan_vars[scan_idx], scan_vcounts[scan_idx], var_name,
                constant))
                return false;
        }
    }
    return true;
}

static bool
ast_has_extension_call(const wl_parser_ast_node_t *node)
{
    if (!node)
        return false;
    if (node->type == WL_PARSER_AST_NODE_EXTENSION_CALL)
        return true;
    for (uint32_t i = 0; i < node->child_count; i++)
        if (ast_has_extension_call(node->children[i]))
            return true;
    return false;
}

/* The body column of a head argument that is a body variable, or
 * UINT32_MAX for any other argument. */
static uint32_t
head_arg_body_column(const wl_parser_ast_node_t *arg, char **cur_vars,
    uint32_t cur_vcount)
{
    if (arg->type != WL_PARSER_AST_NODE_VARIABLE || !arg->name)
        return UINT32_MAX;
    for (uint32_t j = 0; j < cur_vcount; j++)
        if (cur_vars[j] && strcmp(arg->name, cur_vars[j]) == 0)
            return j;
    return UINT32_MAX;
}

/* #2231: a group-by key that is not a body variable -- a constant or an
 * expression -- has no body column to group by.  Lowering used the column
 * at the key's head position, so `t(g * 10, count(x)) :- n(g, x).` with
 * n(1, 1), n(1, 2) and n(2, 3) grouped by g and derived t(1, 2) and
 * t(2, 1).  Such keys are computed by a PROJECT below the AGGREGATE: its
 * first @key_count lanes are the keys in head order, a body column for a
 * body variable and an expression otherwise, named "$gk<i>" (no identifier
 * the lexer produces starts with `$`), and the rest carry every body
 * column, so the AGGREGATE sees the same rows as before, one per body row.
 * An integer constant key in a float column is its binary64 value, as in a
 * rule head without an aggregate.  Returns the PROJECT, which owns
 * @current, or NULL with @current untouched. */
static wirelog_ir_node_t *
build_group_key_project(const wl_parser_ast_node_t *head,
    wirelog_ir_node_t *current, char **cur_vars, uint32_t cur_vcount,
    const wl_ir_relation_info_t *head_rel, uint32_t key_count)
{
    uint32_t width = key_count + cur_vcount;
    wirelog_ir_node_t *p = wl_ir_node_create(WIRELOG_IR_PROJECT);
    if (!p)
        return NULL;
    p->project_count = width;
    p->column_count = width;
    p->project_indices = (uint32_t *)calloc(width, sizeof(uint32_t));
    p->project_exprs = (wl_ir_expr_t **)calloc(width, sizeof(wl_ir_expr_t *));
    p->column_names = (char **)calloc(width, sizeof(char *));
    bool ok = p->project_indices && p->project_exprs && p->column_names;
    uint32_t k = 0;
    for (uint32_t i = 0; ok && i < head->child_count; i++) {
        const wl_parser_ast_node_t *arg = head->children[i];
        if (arg->type == WL_PARSER_AST_NODE_AGGREGATE)
            continue;
        uint32_t col = head_arg_body_column(arg, cur_vars, cur_vcount);
        wirelog_column_type_t lane_type;
        if (col != UINT32_MAX) {
            p->project_indices[k] = col;
        } else if (arg->type == WL_PARSER_AST_NODE_INTEGER && head_rel
            && wl_ir_relation_lane_type(head_rel, i, &lane_type)
            && lane_type == WIRELOG_TYPE_FLOAT) {
            p->project_exprs[k] = wl_ir_expr_create(WL_IR_EXPR_CONST_FLOAT);
            if (p->project_exprs[k])
                p->project_exprs[k]->float_value = (double)arg->int_value;
            ok = p->project_exprs[k] != NULL;
        } else {
            p->project_exprs[k] = convert_expr(arg);
            ok = p->project_exprs[k] != NULL;
        }
        char name[32];
        snprintf(name, sizeof(name), "$gk%u", k);
        p->column_names[k] = strdup_safe(name);
        ok = ok && p->column_names[k];
        k++;
    }
    for (uint32_t j = 0; ok && j < cur_vcount; j++) {
        p->project_indices[key_count + j] = j;
        if (cur_vars[j]) {
            p->column_names[key_count + j] = strdup_safe(cur_vars[j]);
            ok = p->column_names[key_count + j] != NULL;
        }
    }
    if (!ok || wl_ir_node_add_child(p, current) != 0) {
        wl_ir_node_free(p);
        return NULL;
    }
    return p;
}

/* ---- Single Rule Conversion ---- */

static wirelog_ir_node_t *
convert_rule(const wl_parser_ast_node_t *rule_node,
    struct wirelog_program *prog)
{
    if (!rule_node || rule_node->child_count < 1)
        return NULL;

    wl_parser_ast_node_t *head = rule_node->children[0];
    if (head->type != WL_PARSER_AST_NODE_HEAD)
        return NULL;

    /* Issue #973: at most one aggregate per rule head.  Memory safety, not
     * just diagnostics.
     *
     * The AGGREGATE IR node carries one agg_fn and one agg_expr, so
     * t(g, min(v), max(v)) has nowhere to put the second aggregate.  Step 5
     * used to overwrite agg_node per aggregate child and set
     * group_by_count = non_agg_count, keeping only the last and emitting a
     * tuple narrower than the .decl.  col_op_reduce() (columnar/ops.c) then
     * sizes its output region as group_by_count + 1 while col_rel_append_all()
     * (columnar/relation.c) copies dst->ncols columns from it, unclamped -- an
     * out-of-bounds read under col_eval_stratum() (columnar/eval_serial.c):
     *   .decl cc(n:int64, lo:int64, hi:int64)
     *   cc(y, min(c), max(c)) :- cc(x, c, d), edge(x, y).   -> SIGSEGV
     *
     * This check does not close that crash class on its own.  The trigger is
     * emitted arity != declared arity in a recursive stratum; multiple
     * aggregates are one route to it.  A single-aggregate head is another and
     * crashes identically:
     *   cc(y, min(c)) :- cc(x, c, d), edge(x, y).           -> SIGSEGV
     * That route is closed by validate_head_arities() (issue #977), which
     * runs earlier, in wl_ir_program_collect_metadata().  Neither fix
     * subsumes the other: an arity check passes t(g, min(v), max(v)), which
     * has three textual arguments against a 3-arity .decl, so by the time
     * control reaches here the head arity is already known to match and only
     * the aggregate count can still be wrong.
     * See docs/SEMANTICS.md for why this rejects rather than supports
     * multiple aggregates.
     *
     * Counting direct HEAD children suffices because parse_aggregate_expr()
     * has exactly one caller, parse_head_arg() (parser/parser.c), so an
     * AGGREGATE node can only ever be a direct top-level head argument.
     * The check precedes the first allocation, so return NULL cannot leak.
     *
     * Scope: the parser path only.  A caller building a WIRELOG_IR_AGGREGATE
     * node directly still reaches the crash -- neither wirelog_optimize(),
     * wl_plan_from_program() nor the columnar REDUCE validates that
     * group_by_count + 1 matches the head arity.  Nor does this constrain
     * aggregate *position*: t(min(v), g) emits its columns in head order
     * (issue #980). */
    uint32_t head_agg_count = 0;
    for (uint32_t i = 0; i < head->child_count; i++) {
        if (head->children[i]->type == WL_PARSER_AST_NODE_AGGREGATE)
            head_agg_count++;
    }
    if (head_agg_count > 1) {
        wl_ir_program_set_error(prog,
            "relation '%s' has %u aggregates in one rule head; at most one is "
            "supported. Derive each aggregate in its own rule and join the "
            "results (e.g. tmin(g, min(v)) :- val(g, v); "
            "tmax(g, max(v)) :- val(g, v); "
            "t(g, a, b) :- tmin(g, a), tmax(g, b))",
            head->name ? head->name : "?", head_agg_count);
        return NULL;
    }

    uint32_t body_count = rule_node->child_count - 1;

    /* ---- Step 1: Collect positive atoms -> SCANs ---- */

    uint32_t scan_cap = body_count > 0 ? body_count : 1;
    wirelog_ir_node_t **scans
        = (wirelog_ir_node_t **)calloc(scan_cap, sizeof(wirelog_ir_node_t *));
    char ***scan_vars = (char ***)calloc(scan_cap, sizeof(char **));
    uint32_t *scan_vcounts = (uint32_t *)calloc(scan_cap, sizeof(uint32_t));
    side_compound_binding_t **scan_side
        = (side_compound_binding_t **)calloc(scan_cap,
            sizeof(side_compound_binding_t *));
    uint32_t *scan_side_counts
        = (uint32_t *)calloc(scan_cap, sizeof(uint32_t));
    if (!scans || !scan_vars || !scan_vcounts || !scan_side
        || !scan_side_counts) {
        wl_ir_program_set_error(prog,
            "allocation failed while preparing rule '%s'",
            head->name ? head->name : "?");
        free_side_binding_arrays(scan_side, scan_side_counts, scan_cap);
        free((void *)scans);
        free((void *)scan_vars);
        free(scan_vcounts);
        return NULL;
    }

    uint32_t scan_count = 0;
    wirelog_ir_node_t *current = NULL;
    char **cur_vars = NULL;
    uint32_t cur_vcount = 0;
    bool cur_vars_is_merged = false;
    for (uint32_t i = 1; i < rule_node->child_count; i++) {
        const wl_parser_ast_node_t *b = rule_node->children[i];
        if (!b)
            continue;
        if (b->type == WL_PARSER_AST_NODE_EXTENSION_CALL) {
            if (scan_count == 0) {
                wl_ir_program_set_error(prog,
                    "scalar extension call '%s' appears before any relation "
                    "scan in rule '%s'; place it after a positive relation "
                    "atom", b->name ? b->name : "?",
                    head->name ? head->name : "?");
                goto conversion_failed;
            }
            /* Extension calls are predicates.  They do not contribute a
             * relation scan; Step 3 lowers them into a FILTER expression. */
            continue;
        }
        if (b->type == WL_PARSER_AST_NODE_ATOM) {
            WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_DEBUG,
                "convert_rule: build scan for body atom relation=%s",
                b->name ? b->name : "?");
            scans[scan_count] = build_atom_scan(b, prog,
                    &scan_vars[scan_count], &scan_vcounts[scan_count],
                    &scan_side[scan_count], &scan_side_counts[scan_count]);
            if (!scans[scan_count]) {
                wl_ir_program_set_error(prog,
                    "allocation failed while lowering body atom '%s' in rule "
                    "'%s'", b->name ? b->name : "?",
                    head->name ? head->name : "?");
                WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_ERROR,
                    "convert_rule: build_atom_scan returned NULL for "
                    "body atom index=%u relation=%s",
                    i, b->name ? b->name : "?");
                for (uint32_t s = 0; s <= scan_count; s++)
                    free_var_names(scan_vars[s], scan_vcounts[s]);
                for (uint32_t s = 0; s < scan_count; s++)
                    wl_ir_node_free(scans[s]);
                free((void *)scans);
                free((void *)scan_vars);
                free(scan_vcounts);
                free_side_binding_arrays(scan_side, scan_side_counts,
                    scan_cap);
                return NULL;
            }
            scan_count++;
        }
    }

    if (!wl_ir_program_push_constant_filters(rule_node, scans, scan_vars,
        scan_vcounts, scan_count)) {
        wl_ir_program_set_error(prog,
            "allocation failed while pushing constant filters in rule '%s'",
            head->name ? head->name : "?");
        for (uint32_t s = 0; s < scan_count; s++) {
            free_var_names(scan_vars[s], scan_vcounts[s]);
            wl_ir_node_free(scans[s]);
        }
        free((void *)scans);
        free((void *)scan_vars);
        free(scan_vcounts);
        free_side_binding_arrays(scan_side, scan_side_counts, scan_cap);
        return NULL;
    }

    /* ---- Step 2: JOIN across multiple scans ---- */

    if (scan_count == 1) {
        current = scans[0];
        cur_vars = scan_vars[0];
        cur_vcount = scan_vcounts[0];
        if (scan_side_counts[0] > 0) {
            char **spliced_vars = NULL;
            uint32_t spliced_count = 0;
            wirelog_ir_node_t *spliced = attach_side_compound_joins(
                current, cur_vars, cur_vcount, scan_side[0],
                scan_side_counts[0], &spliced_vars, &spliced_count);
            if (!spliced) {
                current = NULL;
                goto conversion_failed;
            }
            current = spliced;
            cur_vars = spliced_vars;
            cur_vcount = spliced_count;
            cur_vars_is_merged = true;
        }
    } else if (scan_count > 1) {
        current = scans[0];
        cur_vars = scan_vars[0];
        cur_vcount = scan_vcounts[0];
        if (scan_side_counts[0] > 0) {
            char **spliced_vars = NULL;
            uint32_t spliced_count = 0;
            wirelog_ir_node_t *spliced = attach_side_compound_joins(
                current, cur_vars, cur_vcount, scan_side[0],
                scan_side_counts[0], &spliced_vars, &spliced_count);
            if (!spliced) {
                current = NULL;
                goto conversion_failed;
            }
            current = spliced;
            cur_vars = spliced_vars;
            cur_vcount = spliced_count;
            cur_vars_is_merged = true;
        }

        for (uint32_t i = 1; i < scan_count; i++) {
            wirelog_ir_node_t *join = wl_ir_node_create(WIRELOG_IR_JOIN);
            if (!join) {
                for (uint32_t j = i; j < scan_count; j++) {
                    wl_ir_node_free(scans[j]);
                    scans[j] = NULL;
                }
                wl_ir_program_set_error(prog,
                    "allocation failed while constructing a join for rule '%s'",
                    head->name ? head->name : "?");
                goto conversion_failed;
            }

            if (setup_join_keys(cur_vars, cur_vcount, scan_vars[i],
                scan_vcounts[i], join) != 0) {
                wl_ir_node_free(join);
                wl_ir_node_free(current);
                for (uint32_t j = i; j < scan_count; j++)
                    wl_ir_node_free(scans[j]);
                for (uint32_t s = 0; s < scan_count; s++)
                    free_var_names(scan_vars[s], scan_vcounts[s]);
                if (cur_vars_is_merged)
                    free_var_names(cur_vars, cur_vcount);
                free((void *)scans);
                free((void *)scan_vars);
                free(scan_vcounts);
                free_side_binding_arrays(scan_side, scan_side_counts,
                    scan_cap);
                return NULL;
            }

            if (wl_ir_node_add_child(join, current) != 0) {
                wl_ir_node_free(join);
                for (uint32_t j = i; j < scan_count; j++) {
                    wl_ir_node_free(scans[j]);
                    scans[j] = NULL;
                }
                wl_ir_program_set_error(prog,
                    "allocation failed while attaching the left join input "
                    "for rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }
            if (wl_ir_node_add_child(join, scans[i]) != 0) {
                join->children[0] = NULL;
                join->child_count = 0;
                wl_ir_node_free(join);
                for (uint32_t j = i; j < scan_count; j++) {
                    wl_ir_node_free(scans[j]);
                    scans[j] = NULL;
                }
                wl_ir_program_set_error(prog,
                    "allocation failed while attaching the right join input "
                    "for rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }

            uint32_t merged_count;
            char **merged = merge_var_names(cur_vars, cur_vcount, scan_vars[i],
                    scan_vcounts[i], &merged_count);
            if (!merged && merged_count == 0
                && cur_vcount + scan_vcounts[i] > 0) {
                /* join owns both current and scans[i] after the two child
                 * attachments above. */
                wl_ir_node_free(join);
                for (uint32_t j = i + 1; j < scan_count; j++)
                    wl_ir_node_free(scans[j]);
                for (uint32_t s = 0; s < scan_count; s++)
                    free_var_names(scan_vars[s], scan_vcounts[s]);
                if (cur_vars_is_merged)
                    free_var_names(cur_vars, cur_vcount);
                free((void *)scans);
                free((void *)scan_vars);
                free(scan_vcounts);
                free_side_binding_arrays(scan_side, scan_side_counts,
                    scan_cap);
                return NULL;
            }
            if (cur_vars_is_merged) {
                free_var_names(cur_vars, cur_vcount);
            }

            cur_vars = merged;
            cur_vcount = merged_count;
            cur_vars_is_merged = true;
            current = join;

            if (scan_side_counts[i] > 0) {
                char **spliced_vars = NULL;
                uint32_t spliced_count = 0;
                wirelog_ir_node_t *spliced = attach_side_compound_joins(
                    current, cur_vars, cur_vcount, scan_side[i],
                    scan_side_counts[i], &spliced_vars, &spliced_count);
                if (!spliced) {
                    current = NULL;
                    goto conversion_failed;
                }
                free_var_names(cur_vars, cur_vcount);
                current = spliced;
                cur_vars = spliced_vars;
                cur_vcount = spliced_count;
            }
        }
    }

    /* ---- Step 3: FILTER for explicit comparisons ---- */

    for (uint32_t i = 1; i < rule_node->child_count; i++) {
        const wl_parser_ast_node_t *b = rule_node->children[i];
        /* Parser child attachment rejects NULL children before they reach the
         * IR conversion boundary.  Keep this guard for malformed ASTs loaded
         * by internal callers. */
        // NOLINTNEXTLINE(clang-analyzer-core.NullDereference)
        if (b->type == WL_PARSER_AST_NODE_COMPARISON && current) {
            wirelog_ir_node_t *f = wl_ir_node_create(WIRELOG_IR_FILTER);
            if (!f) {
                wl_ir_program_set_error(prog,
                    "allocation failed while creating an explicit filter in "
                    "rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }
            f->filter_expr = convert_expr(b);
            if (!f->filter_expr) {
                wl_ir_node_free(f);
                wl_ir_program_set_error(prog,
                    "allocation failed while converting an explicit filter "
                    "in rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }
            if (wl_ir_node_add_child(f, current) != 0) {
                wl_ir_node_free(f);
                wl_ir_program_set_error(prog,
                    "allocation failed while attaching an explicit filter "
                    "in rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            } else {
                current = f;
            }
        } else if (b->type == WL_PARSER_AST_NODE_BOOLEAN) {
            if (!b->bool_value && current) {
                wirelog_ir_node_t *f = wl_ir_node_create(WIRELOG_IR_FILTER);
                if (!f) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while creating a false filter in "
                        "rule '%s'", head->name ? head->name : "?");
                    goto conversion_failed;
                }
                wl_ir_expr_t *e = wl_ir_expr_create(WL_IR_EXPR_BOOL);
                if (!e) {
                    wl_ir_node_free(f);
                    goto conversion_failed;
                }
                e->bool_value = false;
                f->filter_expr = e;
                if (wl_ir_node_add_child(f, current) != 0) {
                    wl_ir_node_free(f);
                    goto conversion_failed;
                } else
                    current = f;
            }
            /* Boolean True -> no-op */
        } else if (b->type == WL_PARSER_AST_NODE_STR_FUNCTION && current) {
            /* Standalone string predicate: contains(x, y), str_prefix(x, y), etc. */
            wirelog_ir_node_t *f = wl_ir_node_create(WIRELOG_IR_FILTER);
            if (!f) {
                wl_ir_program_set_error(prog,
                    "allocation failed while creating a string filter in "
                    "rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }
            f->filter_expr = convert_expr(b);
            if (!f->filter_expr) {
                wl_ir_node_free(f);
                goto conversion_failed;
            }
            if (wl_ir_node_add_child(f, current) != 0) {
                wl_ir_node_free(f);
                goto conversion_failed;
            } else {
                current = f;
            }
        } else if (b->type == WL_PARSER_AST_NODE_EXTENSION_CALL && current) {
            wirelog_ir_node_t *f = wl_ir_node_create(WIRELOG_IR_FILTER);
            if (!f) {
                wl_ir_program_set_error(prog,
                    "allocation failed while creating an extension filter in "
                    "rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }
            f->filter_expr = convert_expr(b);
            if (!f->filter_expr) {
                wl_ir_node_free(f);
                wl_ir_program_set_error(prog,
                    "allocation failed while converting extension filter in "
                    "rule '%s'", head->name ? head->name : "?");
                goto conversion_failed;
            }
            if (wl_ir_node_add_child(f, current) != 0) {
                wl_ir_node_free(f);
                goto conversion_failed;
            }
            current = f;
        }
    }

    /* ---- Step 4: ANTIJOIN for negations ---- */

    for (uint32_t i = 1; i < rule_node->child_count; i++) {
        const wl_parser_ast_node_t *b = rule_node->children[i];
        if (b->type == WL_PARSER_AST_NODE_NEGATION && b->child_count >= 1
            && b->children[0]->type == WL_PARSER_AST_NODE_EXTENSION_CALL) {
            wl_ir_program_set_error(prog,
                "negated scalar extension call '%s' is not executable yet "
                "in rule '%s'", b->children[0]->name
                    ? b->children[0]->name : "?",
                head->name ? head->name : "?");
            goto conversion_failed;
        }
        if (b->type == WL_PARSER_AST_NODE_NEGATION && b->child_count >= 1
            && current) {
            const wl_parser_ast_node_t *neg_atom = b->children[0];
            if (neg_atom->type != WL_PARSER_AST_NODE_ATOM)
                continue;
            if (atom_has_declared_side_compound_pattern(neg_atom, prog)) {
                WL_LOG(WL_LOG_SEC_COMPOUND, WL_LOG_ERROR,
                    "negated side compound body pattern is unsupported "
                    "for relation=%s; extract the compound fields in a "
                    "positive rule first, then negate the resulting flat "
                    "relation (see docs/COMPOUND_TERMS.md, \"Negation and "
                    "side compounds\")",
                    neg_atom->name ? neg_atom->name : "?");
                for (uint32_t s = 0; s < scan_count; s++)
                    free_var_names(scan_vars[s], scan_vcounts[s]);
                if (cur_vars_is_merged)
                    free_var_names(cur_vars, cur_vcount);
                wl_ir_node_free(current);
                free((void *)scans);
                free((void *)scan_vars);
                free(scan_vcounts);
                free_side_binding_arrays(scan_side, scan_side_counts,
                    scan_cap);
                return NULL;
            }

            char **neg_vars = NULL;
            uint32_t neg_vcount = 0;
            side_compound_binding_t *neg_side = NULL;
            uint32_t neg_side_count = 0;
            wirelog_ir_node_t *neg_scan
                = build_atom_scan(neg_atom, prog, &neg_vars, &neg_vcount,
                    &neg_side, &neg_side_count);
            for (uint32_t k = 0; k < neg_side_count; k++)
                free(neg_side[k].handle_var);
            free(neg_side);

            if (!neg_scan) {
                wl_ir_program_set_error(prog,
                    "allocation failed while lowering negated atom '%s' in "
                    "rule '%s'", neg_atom->name ? neg_atom->name : "?",
                    head->name ? head->name : "?");
                free_var_names(neg_vars, neg_vcount);
                goto conversion_failed;
            }

            /* Safety / range restriction (issue #920): every named variable in
             * a negated atom must also be bound by a positive body atom. A
             * variable that occurs only under negation has an unbounded range,
             * so the rule is unsafe and is rejected. build_atom_scan normalizes
             * wildcards and constants to NULL, so only non-NULL entries are
             * named variables that require a positive binding. */
            for (uint32_t j = 0; j < neg_vcount; j++) {
                if (!neg_vars[j])
                    continue;
                bool bound = false;
                for (uint32_t c = 0; c < cur_vcount; c++) {
                    if (cur_vars[c]
                        && strcmp(cur_vars[c], neg_vars[j]) == 0) {
                        bound = true;
                        break;
                    }
                }
                if (bound)
                    continue;

                wl_ir_program_set_error(prog,
                    "unsafe variable '%s' appears only in negated atom '%s'; "
                    "bind it in a positive body atom (e.g. project the negated "
                    "relation first: key(...) :- %s(...); "
                    "head :- ..., !key(...))",
                    user_var_name(neg_vars[j]),
                    neg_atom->name ? neg_atom->name : "?",
                    neg_atom->name ? neg_atom->name : "rel");
                free_var_names(neg_vars, neg_vcount);
                wl_ir_node_free(neg_scan);
                for (uint32_t s = 0; s < scan_count; s++)
                    free_var_names(scan_vars[s], scan_vcounts[s]);
                if (cur_vars_is_merged)
                    free_var_names(cur_vars, cur_vcount);
                wl_ir_node_free(current);
                free((void *)scans);
                free((void *)scan_vars);
                free(scan_vcounts);
                free_side_binding_arrays(scan_side, scan_side_counts,
                    scan_cap);
                return NULL;
            }

            wirelog_ir_node_t *aj = wl_ir_node_create(WIRELOG_IR_ANTIJOIN);
            if (!aj) {
                wl_ir_program_set_error(prog,
                    "allocation failed while creating an anti-join for rule "
                    "'%s'", head->name ? head->name : "?");
                wl_ir_node_free(neg_scan);
                free_var_names(neg_vars, neg_vcount);
                goto conversion_failed;
            }
            if (setup_join_keys(cur_vars, cur_vcount, neg_vars, neg_vcount,
                aj) != 0) {
                wl_ir_program_set_error(prog,
                    "allocation failed while building anti-join keys for "
                    "rule '%s'", head->name ? head->name : "?");
                wl_ir_node_free(aj);
                wl_ir_node_free(neg_scan);
                free_var_names(neg_vars, neg_vcount);
                goto conversion_failed;
            }
            if (wl_ir_node_add_child(aj, current) != 0) {
                wl_ir_program_set_error(prog,
                    "allocation failed while attaching the positive anti-join "
                    "input for rule '%s'", head->name ? head->name : "?");
                wl_ir_node_free(aj);
                wl_ir_node_free(neg_scan);
                free_var_names(neg_vars, neg_vcount);
                goto conversion_failed;
            }
            if (wl_ir_node_add_child(aj, neg_scan) != 0) {
                wl_ir_node_free(aj);
                aj = NULL;
                wl_ir_node_free(neg_scan);
                current = NULL;
                wl_ir_program_set_error(prog,
                    "allocation failed while attaching the negated anti-join "
                    "input for rule '%s'", head->name ? head->name : "?");
                free_var_names(neg_vars, neg_vcount);
                goto conversion_failed;
            }

            current = aj;

            free_var_names(neg_vars, neg_vcount);
        }
    }

    /* ---- Step 5: PROJECT or AGGREGATE for head ---- */

    bool has_agg = false;
    const wl_parser_ast_node_t *agg_node = NULL;
    uint32_t non_agg_count = 0;

    for (uint32_t i = 0; i < head->child_count; i++) {
        if (head->children[i]->type == WL_PARSER_AST_NODE_AGGREGATE) {
            has_agg = true;
            agg_node = head->children[i];
        } else {
            non_agg_count++;
        }
    }

    wirelog_ir_node_t *root = NULL;

    if (has_agg && agg_node) {
        root = wl_ir_node_create(WIRELOG_IR_AGGREGATE);
        if (root) {
            wl_ir_node_set_relation(root, head->name);
            if (head->name && !root->relation_name) {
                wl_ir_node_free(root);
                root = NULL;
                goto conversion_failed;
            }
            root->agg_fn = agg_node->agg_fn;
            for (uint32_t i = 0; i < head->child_count; i++) {
                if (head->children[i]->type == WL_PARSER_AST_NODE_AGGREGATE) {
                    root->aggregate_index = i;
                    break;
                }
            }

            bool computed_keys = false;
            for (uint32_t i = 0; i < head->child_count; i++) {
                const wl_parser_ast_node_t *arg = head->children[i];
                if (arg->type == WL_PARSER_AST_NODE_AGGREGATE)
                    continue;
                if (ast_has_extension_call(arg)) {
                    wl_ir_program_set_error(prog,
                        "scalar extension call in a group-by key of rule '%s'"
                        " is not supported; compute it in a separate rule"
                        " first", head->name ? head->name : "?");
                    wl_ir_node_free(root);
                    root = NULL;
                    goto conversion_failed;
                }
                if (head_arg_body_column(arg, cur_vars, cur_vcount)
                    == UINT32_MAX && arg->type != WL_PARSER_AST_NODE_VARIABLE)
                    computed_keys = true;
            }
            /* Lanes the AGGREGATE reads: the body's, or the key PROJECT's. */
            char **lane_names = cur_vars;
            uint32_t lane_count = cur_vcount;
            if (computed_keys && current) {
                const wl_ir_relation_info_t *head_rel
                    = find_relation_info(prog, head->name);
                if (head_rel && !head_rel->has_decl
                    && !head_rel->schema_from_facts)
                    head_rel = NULL;
                wirelog_ir_node_t *keyed = build_group_key_project(head,
                        current, cur_vars, cur_vcount, head_rel,
                        non_agg_count);
                if (!keyed) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while computing the group-by keys"
                        " of rule '%s'", head->name ? head->name : "?");
                    wl_ir_node_free(root);
                    root = NULL;
                    goto conversion_failed;
                }
                current = keyed;
                lane_names = current->column_names;
                lane_count = current->column_count;
            }

            if (agg_node->child_count >= 1) {
                root->agg_expr = convert_expr(agg_node->children[0]);
                if (!root->agg_expr) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while converting an aggregate "
                        "expression in rule '%s'",
                        head->name ? head->name : "?");
                    wl_ir_node_free(root);
                    root = NULL;
                    goto conversion_failed;
                }
                if (!rewrite_expr_vars_to_columns(root->agg_expr, lane_names,
                    lane_count)) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while rewriting an aggregate "
                        "expression in rule '%s'",
                        head->name ? head->name : "?");
                    wl_ir_node_free(root);
                    root = NULL;
                    goto conversion_failed;
                }
            }

            root->column_count = lane_count;
            bool root_names_ok = true;
            if (lane_count > 0) {
                root->column_names
                    = (char **)calloc(lane_count, sizeof(char *));
                if (root->column_names) {
                    for (uint32_t j = 0; j < lane_count; j++) {
                        if (lane_names[j]) {
                            root->column_names[j]
                                = dup_required_name(lane_names[j]);
                            if (!root->column_names[j]) {
                                root_names_ok = false;
                                break;
                            }
                        }
                    }
                } else {
                    root_names_ok = false;
                }
            }

            if (!root_names_ok) {
                wl_ir_program_set_error(prog,
                    "allocation failed while copying aggregate column names "
                    "in rule '%s'", head->name ? head->name : "?");
                wl_ir_node_free(root);
                wl_ir_node_free(current);
                root = NULL;
                current = NULL;
                goto conversion_failed;
            }

            if (root)
                root->group_by_count = non_agg_count;
            if (root && non_agg_count > 0) {
                root->group_by_indices
                    = (uint32_t *)calloc(non_agg_count, sizeof(uint32_t));
                if (!root->group_by_indices) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while building aggregate grouping "
                        "indices in rule '%s'",
                        head->name ? head->name : "?");
                    wl_ir_node_free(root);
                    root = NULL;
                    goto conversion_failed;
                }
                uint32_t gi = 0;
                for (uint32_t i = 0; i < head->child_count; i++) {
                    if (head->children[i]->type
                        != WL_PARSER_AST_NODE_AGGREGATE) {
                        /* The key PROJECT puts key gi in lane gi. */
                        uint32_t col_idx = gi;
                        if (lane_names == cur_vars) {
                            /* Resolve head variable name to body column
                             * index.  #2231: a key with no body column used
                             * to take the column at its head position. */
                            col_idx = head_arg_body_column(head->children[i],
                                    cur_vars, cur_vcount);
                            if (col_idx == UINT32_MAX) {
                                const char *key = head->children[i]->name;
                                wl_ir_program_set_error(prog,
                                    "group-by key '%s' of rule '%s' names no"
                                    " column of the rule body",
                                    key ? user_var_name(key) : "?",
                                    head->name ? head->name : "?");
                                wl_ir_node_free(root);
                                root = NULL;
                                goto conversion_failed;
                            }
                        }
                        if (root->group_by_indices)
                            root->group_by_indices[gi++] = col_idx;
                    }
                }
            }

            if (current && wl_ir_node_add_child(root, current) != 0) {
                wl_ir_node_free(root);
                wl_ir_node_free(current);
                root = NULL;
            }
        } else {
            wl_ir_program_set_error(prog,
                "allocation failed while creating an aggregate root for rule "
                "'%s'", head->name ? head->name : "?");
            goto conversion_failed;
        }
    } else {
        root = wl_ir_node_create(WIRELOG_IR_PROJECT);
        if (root) {
            wl_ir_node_set_relation(root, head->name);
            if (head->name && !root->relation_name) {
                wl_ir_node_free(root);
                root = NULL;
                goto conversion_failed;
            }
            root->project_count = head->child_count;

            if (head->child_count > 0) {
                root->project_exprs = (wl_ir_expr_t **)calloc(
                    head->child_count, sizeof(wl_ir_expr_t *));
                if (!root->project_exprs) {
                    wl_ir_program_set_error(prog,
                        "allocation failed while building project expressions "
                        "in rule '%s'", head->name ? head->name : "?");
                    wl_ir_node_free(root);
                    root = NULL;
                    goto conversion_failed;
                }
                const wl_ir_relation_info_t *head_rel = head->name
                    ? find_relation_info(prog, head->name) : NULL;
                if (head_rel && !head_rel->has_decl
                    && !head_rel->schema_from_facts)
                    head_rel = NULL;
                for (uint32_t i = 0; i < head->child_count; i++) {
                    root->project_exprs[i] = convert_expr(head->children[i]);
                    wirelog_column_type_t lane_type;
                    /* #2231: an integer constant in a float lane is the
                     * binary64 value of that integer, as in an inline fact;
                     * validate_head_constants() has checked it is exact. */
                    if (root->project_exprs[i] && head_rel
                        && head->children[i]->type
                        == WL_PARSER_AST_NODE_INTEGER
                        && wl_ir_relation_lane_type(head_rel, i, &lane_type)
                        && lane_type == WIRELOG_TYPE_FLOAT) {
                        wl_ir_expr_t *f = wl_ir_expr_create(
                            WL_IR_EXPR_CONST_FLOAT);
                        if (f)
                            f->float_value
                                = (double)head->children[i]->int_value;
                        wl_ir_expr_free(root->project_exprs[i]);
                        root->project_exprs[i] = f;
                    }
                    if (!root->project_exprs[i]) {
                        wl_ir_program_set_error(prog,
                            "allocation failed while converting a project "
                            "expression in rule '%s'",
                            head->name ? head->name : "?");
                        wl_ir_node_free(root);
                        root = NULL;
                        goto conversion_failed;
                    }
                }
            }

            if (current && wl_ir_node_add_child(root, current) != 0) {
                wl_ir_node_free(root);
                wl_ir_node_free(current);
                root = NULL;
            }
        } else {
            wl_ir_program_set_error(prog,
                "allocation failed while creating a project root for rule "
                "'%s'", head->name ? head->name : "?");
            goto conversion_failed;
        }
    }

    /* ---- Cleanup ---- */

    goto conversion_cleanup;

conversion_failed:
    wl_ir_node_free(current);
    current = NULL;
    root = NULL;

conversion_cleanup:

    for (uint32_t i = 0; i < scan_count; i++) {
        free_var_names(scan_vars[i], scan_vcounts[i]);
    }
    if (cur_vars_is_merged) {
        free_var_names(cur_vars, cur_vcount);
    }

    free((void *)scans);
    free((void *)scan_vars);
    free(scan_vcounts);
    free_side_binding_arrays(scan_side, scan_side_counts, scan_cap);

    return root;
}

/* #2231: body equality bindings.  An `=` in a rule body with a lone
 * variable on one side that no positive atom binds, and only bound
 * variables on the other side, binds that variable to the expression: the
 * comparison is removed and the expression is written in place of each use
 * of the variable, so the rule means what it would with the expression
 * written there.  Before this, lowering read such a variable as the first
 * body column: `m(y) :- n(x), y = x + 1.` derived nothing, and `y = 2`
 * kept only the rows whose first column was 2.  The pass rewrites the AST
 * before wl_ir_program_collect_metadata(), so its checks of heads and
 * comparisons see the substituted expressions. */

#define WL_IR_EQ_BINDING_MAX_NODES 4096u

typedef struct {
    const char *name;           /* the bound variable; owned by the AST */
    wl_parser_ast_node_t *expr; /* owned; earlier bindings substituted */
    uint32_t nodes;             /* AST nodes in expr */
    uint32_t body_index;        /* the consumed comparison */
} eq_binding_t;

typedef struct {
    const char **atom_vars; /* variables of the positive body atoms */
    uint32_t atom_count;
    eq_binding_t *bindings;
    uint32_t binding_count;
} eq_scope_t;

static void
eq_collect_atom_vars(const wl_parser_ast_node_t *node, eq_scope_t *scope,
    uint32_t cap)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE && node->name
        && scope->atom_count < cap)
        scope->atom_vars[scope->atom_count++] = node->name;
    for (uint32_t i = 0; i < node->child_count; i++)
        eq_collect_atom_vars(node->children[i], scope, cap);
}

static const eq_binding_t *
eq_find_binding(const eq_scope_t *scope, const char *name)
{
    for (uint32_t i = 0; i < scope->binding_count; i++)
        if (strcmp(scope->bindings[i].name, name) == 0)
            return &scope->bindings[i];
    return NULL;
}

static bool
eq_is_known(const eq_scope_t *scope, const char *name)
{
    for (uint32_t i = 0; i < scope->atom_count; i++)
        if (strcmp(scope->atom_vars[i], name) == 0)
            return true;
    return eq_find_binding(scope, name) != NULL;
}

/* The first variable under @node that is neither in a positive atom nor
 * bound, or NULL. */
static const char *
eq_first_unknown_var(const wl_parser_ast_node_t *node,
    const eq_scope_t *scope)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE && node->name)
        return eq_is_known(scope, node->name) ? NULL : node->name;
    for (uint32_t i = 0; i < node->child_count; i++) {
        const char *v = eq_first_unknown_var(node->children[i], scope);
        if (v)
            return v;
    }
    return NULL;
}

static bool
eq_mentions_var(const wl_parser_ast_node_t *node, const char *name)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE && node->name)
        return strcmp(node->name, name) == 0;
    for (uint32_t i = 0; i < node->child_count; i++)
        if (eq_mentions_var(node->children[i], name))
            return true;
    return false;
}

static bool
eq_mentions_binding(const wl_parser_ast_node_t *node,
    const eq_scope_t *scope)
{
    for (uint32_t i = 0; i < scope->binding_count; i++)
        if (eq_mentions_var(node, scope->bindings[i].name))
            return true;
    return false;
}

/* The scalar extension call under @node that takes @name, or NULL. */
static const wl_parser_ast_node_t *
eq_call_taking(const wl_parser_ast_node_t *node, const char *name)
{
    if (node->type == WL_PARSER_AST_NODE_EXTENSION_CALL
        && eq_mentions_var(node, name))
        return node;
    for (uint32_t i = 0; i < node->child_count; i++) {
        const wl_parser_ast_node_t *c = eq_call_taking(node->children[i],
                name);
        if (c)
            return c;
    }
    return NULL;
}

static bool
eq_contains_uuid4(const wl_parser_ast_node_t *node)
{
    if (node->type == WL_PARSER_AST_NODE_BINARY_EXPR
        && node->arith_op == WIRELOG_ARITH_UUID4)
        return true;
    for (uint32_t i = 0; i < node->child_count; i++)
        if (eq_contains_uuid4(node->children[i]))
            return true;
    return false;
}

/* Nodes in @node once the bindings are substituted, or one past the cap
 * when there are more.  It is computed before anything is copied, so a
 * chain of doublings is rejected without being built. */
static uint32_t
eq_substituted_size(const wl_parser_ast_node_t *node,
    const eq_scope_t *scope)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE && node->name) {
        const eq_binding_t *b = eq_find_binding(scope, node->name);
        if (b)
            return b->nodes;
    }
    uint32_t n = 1;
    for (uint32_t i = 0; i < node->child_count; i++) {
        n += eq_substituted_size(node->children[i], scope);
        if (n > WL_IR_EQ_BINDING_MAX_NODES)
            return WL_IR_EQ_BINDING_MAX_NODES + 1;
    }
    return n;
}

static bool
eq_copy_string(char **dst, const char *src)
{
    if (!src)
        return true;
    *dst = strdup_safe(src);
    return *dst != NULL;
}

/* A copy of @node with each bound variable replaced by its expression;
 * NULL when out of memory. */
static wl_parser_ast_node_t *
eq_clone_substituted(const wl_parser_ast_node_t *node,
    const eq_scope_t *scope)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE && node->name) {
        const eq_binding_t *b = eq_find_binding(scope, node->name);
        if (b)
            return eq_clone_substituted(b->expr, scope);
    }
    wl_parser_ast_node_t *copy = wl_parser_ast_node_create(node->type,
            node->line, node->col);
    if (!copy)
        return NULL;
    copy->int_value = node->int_value;
    copy->float_value = node->float_value;
    copy->bool_value = node->bool_value;
    copy->is_planning = node->is_planning;
    copy->cmp_op = node->cmp_op;
    copy->arith_op = node->arith_op;
    copy->agg_fn = node->agg_fn;
    copy->str_fn = node->str_fn;
    copy->query_arity = node->query_arity;
    if (!eq_copy_string(&copy->name, node->name)
        || !eq_copy_string(&copy->str_value, node->str_value)
        || !eq_copy_string(&copy->type_name, node->type_name)) {
        wl_parser_ast_node_free(copy);
        return NULL;
    }
    for (uint32_t i = 0; i < node->child_count; i++) {
        wl_parser_ast_node_t *child = eq_clone_substituted(node->children[i],
                scope);
        if (!child || wl_parser_ast_node_add_child(copy, child) != 0) {
            wl_parser_ast_node_free(child);
            wl_parser_ast_node_free(copy);
            return NULL;
        }
    }
    return copy;
}

/* Replaces *@slot by its substituted copy when it uses a binding. */
static bool
eq_substitute_slot(wl_parser_ast_node_t **slot, const eq_scope_t *scope)
{
    if (!eq_mentions_binding(*slot, scope))
        return true;
    wl_parser_ast_node_t *copy = eq_clone_substituted(*slot, scope);
    if (!copy)
        return false;
    wl_parser_ast_node_free(*slot);
    *slot = copy;
    return true;
}

/* Each use of a bound variable copies its expression, so the head
 * arguments and body elements that use bindings are capped together as a
 * binding is.  Adds @site's substituted size to *@total; returns 0, or -1
 * with an error set once *@total exceeds the cap. */
static int
eq_check_use_site(struct wirelog_program *program,
    const wl_parser_ast_node_t *site, const eq_scope_t *scope,
    const char *rule_name, uint32_t *total)
{
    if (!eq_mentions_binding(site, scope))
        return 0;
    *total += eq_substituted_size(site, scope);
    if (*total <= WL_IR_EQ_BINDING_MAX_NODES)
        return 0;
    wl_ir_program_set_error(program,
        "the expressions that use bound variables in rule '%s' exceed %u"
        " nodes together once they are substituted", rule_name,
        WL_IR_EQ_BINDING_MAX_NODES);
    return -1;
}

/* Returns 0, -1 with an error set when the rule is rejected, or -2 when
 * out of memory. */
static int
resolve_rule_eq_bindings(struct wirelog_program *program,
    wl_parser_ast_node_t *rule)
{
    wl_parser_ast_node_t *head = rule->children[0];
    const char *rule_name = head->name ? head->name : "?";
    bool any_eq = false;
    for (uint32_t i = 1; i < rule->child_count; i++)
        if (rule->children[i]->type == WL_PARSER_AST_NODE_COMPARISON
            && rule->children[i]->cmp_op == WIRELOG_CMP_EQ)
            any_eq = true;
    if (!any_eq)
        return 0;

    uint32_t var_cap = count_variable_nodes(rule);
    eq_scope_t scope = { NULL, 0, NULL, 0 };
    bool *consumed = (bool *)calloc(rule->child_count, sizeof(bool));
    scope.atom_vars = (const char **)calloc(var_cap > 0 ? var_cap : 1,
            sizeof(const char *));
    scope.bindings = (eq_binding_t *)calloc(rule->child_count,
            sizeof(eq_binding_t));
    int rc = 0;
    if (!consumed || !scope.atom_vars || !scope.bindings) {
        rc = -2;
        goto done;
    }
    for (uint32_t i = 1; i < rule->child_count; i++)
        if (rule->children[i]->type == WL_PARSER_AST_NODE_ATOM)
            eq_collect_atom_vars(rule->children[i], &scope, var_cap);

    /* Bind until nothing changes, so a chain binds in any body order. */
    for (bool changed = true; changed && rc == 0;) {
        changed = false;
        for (uint32_t i = 1; i < rule->child_count && rc == 0; i++) {
            const wl_parser_ast_node_t *b = rule->children[i];
            if (consumed[i] || b->type != WL_PARSER_AST_NODE_COMPARISON
                || b->cmp_op != WIRELOG_CMP_EQ || b->child_count != 2)
                continue;
            for (int side = 0; side < 2; side++) {
                const wl_parser_ast_node_t *var = b->children[side];
                const wl_parser_ast_node_t *val = b->children[1 - side];
                if (var->type != WL_PARSER_AST_NODE_VARIABLE || !var->name
                    || eq_is_known(&scope, var->name)
                    || eq_first_unknown_var(val, &scope))
                    continue;
                uint32_t nodes = eq_substituted_size(val, &scope);
                if (nodes > WL_IR_EQ_BINDING_MAX_NODES) {
                    wl_ir_program_set_error(program,
                        "the expression bound to '%s' in rule '%s' exceeds"
                        " %u nodes after substitution", var->name,
                        rule_name, WL_IR_EQ_BINDING_MAX_NODES);
                    rc = -1;
                    break;
                }
                wl_parser_ast_node_t *expr = eq_clone_substituted(val,
                        &scope);
                if (!expr) {
                    rc = -2;
                    break;
                }
                if (eq_contains_uuid4(expr)) {
                    wl_parser_ast_node_free(expr);
                    wl_ir_program_set_error(program,
                        "variable '%s' is bound to an expression containing"
                        " uuid4() in rule '%s'; uuid4() would be evaluated"
                        " separately at each use, so write uuid4() where the"
                        " value is used", var->name, rule_name);
                    rc = -1;
                    break;
                }
                eq_binding_t *bind = &scope.bindings[scope.binding_count++];
                bind->name = var->name;
                bind->expr = expr;
                bind->nodes = nodes;
                bind->body_index = i;
                consumed[i] = true;
                changed = true;
                break;
            }
        }
    }

    for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++) {
        const wl_parser_ast_node_t *b = rule->children[i];
        if (consumed[i] || b->type != WL_PARSER_AST_NODE_COMPARISON
            || b->cmp_op != WIRELOG_CMP_EQ || b->child_count != 2)
            continue;
        /* Name a variable of the expression side, which is what keeps a
         * lone variable on the other side from being bound. */
        const char *v = NULL;
        for (int side = 0; !v && side < 2; side++)
            if (b->children[side]->type != WL_PARSER_AST_NODE_VARIABLE)
                v = eq_first_unknown_var(b->children[side], &scope);
        if (!v)
            v = eq_first_unknown_var(b, &scope);
        if (v) {
            wl_ir_program_set_error(program,
                "unsafe variable '%s' in equality in rule '%s'; bind it in a"
                " positive body atom or by an equality whose other side is"
                " bound", v, rule_name);
            rc = -1;
        }
    }

    for (uint32_t k = 0; rc == 0 && k < scope.binding_count; k++) {
        const char *name = scope.bindings[k].name;
        bool used = eq_mentions_var(head, name);
        const wl_parser_ast_node_t *call = eq_call_taking(head, name);
        for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++) {
            const wl_parser_ast_node_t *b = rule->children[i];
            if (i == scope.bindings[k].body_index
                || !eq_mentions_var(b, name))
                continue;
            used = true;
            if (!call)
                call = eq_call_taking(b, name);
            if (b->type == WL_PARSER_AST_NODE_NEGATION) {
                wl_ir_program_set_error(program,
                    "variable '%s' is bound by a body equality in rule '%s'"
                    " and cannot key negated atom '%s' yet; derive it in a"
                    " positive rule first", name, rule_name,
                    b->child_count > 0 && b->children[0]->name
                    ? b->children[0]->name : "?");
                rc = -1;
            }
        }
        if (rc == 0 && call) {
            wl_ir_program_set_error(program,
                "variable '%s' is bound by a body equality in rule '%s' and"
                " cannot be passed to scalar extension call '%s' yet", name,
                rule_name, call->name ? call->name : "?");
            rc = -1;
        }
        if (rc == 0 && !used) {
            wl_ir_program_set_error(program,
                "variable '%s' is bound by an equality but never used in"
                " rule '%s'", name, rule_name);
            rc = -1;
        }
    }

    uint32_t use_nodes = 0;
    for (uint32_t i = 0; rc == 0 && i < head->child_count; i++)
        rc = eq_check_use_site(program, head->children[i], &scope,
                rule_name, &use_nodes);
    for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++)
        if (!consumed[i])
            rc = eq_check_use_site(program, rule->children[i], &scope,
                    rule_name, &use_nodes);

    /* Substitute, then drop the consumed comparisons, which own the bound
     * names. */
    for (uint32_t i = 0; rc == 0 && i < head->child_count; i++)
        if (!eq_substitute_slot(&head->children[i], &scope))
            rc = -2;
    for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++)
        if (!consumed[i] && !eq_substitute_slot(&rule->children[i], &scope))
            rc = -2;
    if (rc == 0) {
        uint32_t kept = 1;
        for (uint32_t i = 1; i < rule->child_count; i++) {
            if (consumed[i])
                wl_parser_ast_node_free(rule->children[i]);
            else
                rule->children[kept++] = rule->children[i];
        }
        rule->child_count = kept;
    }

done:
    if (rc == -2)
        wl_ir_program_set_error(program,
            "out of memory resolving body equalities in rule '%s'",
            rule_name);
    for (uint32_t k = 0; scope.bindings && k < scope.binding_count; k++)
        wl_parser_ast_node_free(scope.bindings[k].expr);
    free(scope.bindings);
    free((void *)scope.atom_vars);
    free(consumed);
    return rc;
}

int
wl_ir_program_resolve_eq_bindings(struct wirelog_program *program,
    wl_parser_ast_node_t *ast)
{
    if (!program || !ast)
        return -1;
    for (uint32_t i = 0; i < ast->child_count; i++) {
        wl_parser_ast_node_t *child = ast->children[i];
        if (child->type != WL_PARSER_AST_NODE_RULE || child->child_count < 1
            || child->children[0]->type != WL_PARSER_AST_NODE_HEAD)
            continue;
        int rc = resolve_rule_eq_bindings(program, child);
        if (rc != 0)
            return rc;
    }
    return 0;
}

/* #2231: rule safety.  Every variable in the head, in a comparison, in a
 * string predicate or in a scalar extension call must occur in a positive
 * body atom; wl_ir_program_resolve_eq_bindings() has already replaced the
 * variables a body equality binds.  Lowering used to read any other
 * variable as the first body column: `m(y) :- n(x).` derived m(1), and
 * `m(x) :- n(x), z < 4.` acted as `x < 4`.  A rule needs a positive body
 * atom too: one without failed at evaluation.  Negated atoms keep their
 * own check in convert_rule() (issue #920). */

#define RULE_SAFETY_HINT "; bind it in a positive body atom or by a body" \
        " equality (`%s = <expr>`)"

/* Returns 0, -1 with an error set when the rule is rejected, or -2 when
 * out of memory. */
static int
check_rule_safety(struct wirelog_program *program,
    const wl_parser_ast_node_t *rule)
{
    const wl_parser_ast_node_t *head = rule->children[0];
    const char *rule_name = head->name ? head->name : "?";
    uint32_t var_cap = count_variable_nodes(rule);
    eq_scope_t scope = { NULL, 0, NULL, 0 };
    scope.atom_vars = (const char **)calloc(var_cap > 0 ? var_cap : 1,
            sizeof(const char *));
    if (!scope.atom_vars) {
        wl_ir_program_set_error(program,
            "out of memory checking rule '%s'", rule_name);
        return -2;
    }
    uint32_t atoms = 0;
    for (uint32_t i = 1; i < rule->child_count; i++) {
        if (rule->children[i]->type == WL_PARSER_AST_NODE_ATOM) {
            atoms++;
            eq_collect_atom_vars(rule->children[i], &scope, var_cap);
        }
    }

    int rc = 0;
    if (atoms == 0) {
        wl_ir_program_set_error(program,
            "rule for '%s' has no positive body atom; write a ground rule"
            " as a fact, or guard it with a nullary relation (`.decl"
            " unit()`, `unit().`, `%s(...) :- unit(), ...`)", rule_name,
            rule_name);
        rc = -1;
    }
    for (uint32_t i = 0; rc == 0 && i < head->child_count; i++) {
        const char *v = eq_first_unknown_var(head->children[i], &scope);
        if (v) {
            wl_ir_program_set_error(program,
                "unsafe variable '%s' in the head of rule '%s'"
                RULE_SAFETY_HINT, v, rule_name, v);
            rc = -1;
        }
    }
    for (uint32_t i = 1; rc == 0 && i < rule->child_count; i++) {
        const wl_parser_ast_node_t *b = rule->children[i];
        if (b->type != WL_PARSER_AST_NODE_COMPARISON
            && b->type != WL_PARSER_AST_NODE_STR_FUNCTION
            && b->type != WL_PARSER_AST_NODE_EXTENSION_CALL)
            continue;
        const char *v = eq_first_unknown_var(b, &scope);
        if (!v)
            continue;
        if (b->type == WL_PARSER_AST_NODE_EXTENSION_CALL)
            wl_ir_program_set_error(program,
                "unsafe variable '%s' in scalar extension call '%s' in rule"
                " '%s'" RULE_SAFETY_HINT, v, b->name ? b->name : "?",
                rule_name, v);
        else
            wl_ir_program_set_error(program,
                "unsafe variable '%s' in %s in rule '%s'" RULE_SAFETY_HINT,
                v, b->type == WL_PARSER_AST_NODE_COMPARISON
                ? "a comparison" : "a string predicate", rule_name, v);
        rc = -1;
    }
    free((void *)scope.atom_vars);
    return rc;
}

int
wl_ir_program_check_rule_safety(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    if (!program || !ast)
        return -1;
    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *child = ast->children[i];
        if (child->type != WL_PARSER_AST_NODE_RULE || child->child_count < 1
            || child->children[0]->type != WL_PARSER_AST_NODE_HEAD)
            continue;
        int rc = check_rule_safety(program, child);
        if (rc != 0)
            return rc;
    }
    return 0;
}

/* #2231: lowering refers to a column by position with a synthesised
 * variable named `col` and the column's index -- the operand of an
 * aggregate (rewrite_expr_vars_to_columns()), the filter for a constant in
 * a body atom or for an equality with a constant pushed into one
 * (wrap_column_cmp_filter()) and the filter for a repeated variable
 * (wrap_duplicate_var_filters()) -- and plan generation
 * resolves a variable by name before it reads such a name as a position.
 * A rule variable spelled the same way therefore captured the reference:
 * with n(9, 1, 1) and n(3, 7, 3), `m(a) :- n(col1, a, a).` derived m(7)
 * where `m(a) :- n(z, a, a).` derives m(1).  Such a variable is renamed
 * here with a `$` prefix, which no identifier the lexer produces starts
 * with; user_var_name() strips it again for messages. */
static bool
is_positional_name(const char *name)
{
    if (strncmp(name, "col", 3) != 0 || name[3] == '\0')
        return false;
    for (const char *p = name + 3; *p; p++)
        if (*p < '0' || *p > '9')
            return false;
    return true;
}

static const char *
user_var_name(const char *name)
{
    return name[0] == '$' && is_positional_name(name + 1) ? name + 1 : name;
}

const char *
wl_ir_program_user_var_name(const char *name)
{
    return name ? user_var_name(name) : name;
}

static int
rename_positional_vars(wl_parser_ast_node_t *node)
{
    if (node->type == WL_PARSER_AST_NODE_VARIABLE && node->name
        && is_positional_name(node->name)) {
        size_t len = strlen(node->name);
        char *renamed = (char *)malloc(len + 2);
        if (!renamed)
            return -1;
        renamed[0] = '$';
        memcpy(renamed + 1, node->name, len + 1);
        free(node->name);
        node->name = renamed;
    }
    for (uint32_t i = 0; i < node->child_count; i++)
        if (node->children[i]
            && rename_positional_vars(node->children[i]) != 0)
            return -1;
    return 0;
}

int
wl_ir_program_rename_positional_vars(struct wirelog_program *program,
    wl_parser_ast_node_t *ast)
{
    if (!program || !ast)
        return -1;
    for (uint32_t i = 0; i < ast->child_count; i++) {
        wl_parser_ast_node_t *child = ast->children[i];
        if (child->type == WL_PARSER_AST_NODE_RULE
            && rename_positional_vars(child) != 0) {
            wl_ir_program_set_error(program,
                "out of memory renaming rule variables");
            return -1;
        }
    }
    return 0;
}

/* ---- Public Entry Point for Pass 2 ---- */

int
wl_ir_program_convert_rules(struct wirelog_program *program,
    const wl_parser_ast_node_t *ast)
{
    if (!program || !ast || ast->type != WL_PARSER_AST_NODE_PROGRAM)
        return -1;

    uint32_t rule_idx = 0;

    for (uint32_t i = 0; i < ast->child_count; i++) {
        const wl_parser_ast_node_t *child = ast->children[i];
        if (child->type != WL_PARSER_AST_NODE_RULE)
            continue;

        if (rule_idx >= program->rule_count)
            return -1;

        wirelog_ir_node_t *ir = convert_rule(child, program);
        if (!ir)
            return -1;

        program->rules[rule_idx].ir_root = ir;
        rule_idx++;
    }

    return 0;
}

/* ======================================================================== */
/* UNION Merging                                                            */
/* ======================================================================== */

int
wl_ir_program_merge_unions(struct wirelog_program *program)
{
    if (!program || program->relation_count == 0)
        return 0;

    program->relation_irs = (wirelog_ir_node_t **)calloc(
        program->relation_count, sizeof(wirelog_ir_node_t *));
    if (!program->relation_irs)
        return -1;

    for (uint32_t r = 0; r < program->relation_count; r++) {
        const char *rel_name = program->relations[r].name;
        if (!rel_name)
            continue;

        /* Count rules targeting this relation */
        uint32_t count = 0;
        for (uint32_t i = 0; i < program->rule_count; i++) {
            if (program->rules[i].head_relation
                && strcmp(program->rules[i].head_relation, rel_name) == 0) {
                count++;
            }
        }

        if (count == 0) {
            program->relation_irs[r] = NULL;
        } else if (count == 1) {
            /* Single rule: use directly (no UNION wrapper) */
            for (uint32_t i = 0; i < program->rule_count; i++) {
                if (program->rules[i].head_relation
                    && strcmp(program->rules[i].head_relation, rel_name) == 0) {
                    program->relation_irs[r] = program->rules[i].ir_root;
                    break;
                }
            }
        } else {
            /* Multiple rules: wrap in UNION */
            wirelog_ir_node_t *u = wl_ir_node_create(WIRELOG_IR_UNION);
            if (!u)
                return -1;
            wl_ir_node_set_relation(u, rel_name);

            for (uint32_t i = 0; i < program->rule_count; i++) {
                if (program->rules[i].head_relation
                    && strcmp(program->rules[i].head_relation, rel_name) == 0) {
                    if (wl_ir_node_add_child(u,
                        program->rules[i].ir_root) != 0) {
                        u->child_count = 0;
                        wl_ir_node_free(u);
                        return -1;
                    }
                }
            }

            program->relation_irs[r] = u;
        }
    }

    return 0;
}

/* ======================================================================== */
/* Magic Sets Support API                                                   */
/* ======================================================================== */

int
wl_ir_program_add_magic_relation(struct wirelog_program *prog, const char *name,
    uint32_t column_count)
{
    if (!prog || !name)
        return -1;

    /* No-op if already exists */
    if (find_relation(prog, name))
        return 0;

    wl_ir_relation_info_t *rel = add_relation(prog, name);
    if (!rel)
        return -1;

    /* Keep relation_irs in sync with relation_count so wl_ir_program_free
    * doesn't walk past the end of the array.  The new entry is NULL; it
    * will be filled in by the subsequent wl_ir_program_rebuild_relation_irs
    * call.  If realloc fails, NULL out relation_irs so free() is safe. */
    if (prog->relation_irs) {
        void *new_irs_v
            = realloc((void *)prog->relation_irs,
                prog->relation_count * sizeof(wirelog_ir_node_t *));
        if (new_irs_v) {
            prog->relation_irs = (wirelog_ir_node_t **)new_irs_v;
            prog->relation_irs[prog->relation_count - 1] = NULL;
        } else {
            free((void *)prog->relation_irs);
            prog->relation_irs = NULL;
        }
    }

    if (column_count > 0) {
        rel->columns = (wirelog_column_t *)calloc(column_count,
                sizeof(wirelog_column_t));
        if (!rel->columns)
            return -1;
        rel->column_count = column_count;
        for (uint32_t i = 0; i < column_count; i++) {
            char col_name[32];
            snprintf(col_name, sizeof(col_name), "c%u", i);
            rel->columns[i].name = strdup_safe(col_name);
            rel->columns[i].type = WIRELOG_TYPE_INT64;
        }
    }

    return 0;
}

int
wl_ir_program_add_magic_rule(struct wirelog_program *prog,
    const char *head_relation,
    wirelog_ir_node_t *ir_root)
{
    if (!prog || !head_relation || !ir_root)
        return -1;

    if (prog->rule_count >= prog->rule_capacity) {
        uint32_t new_cap = prog->rule_capacity == 0 ? INITIAL_CAPACITY
                                                    : prog->rule_capacity * 2;
        wl_ir_rule_ir_t *new_rules = (wl_ir_rule_ir_t *)realloc(
            prog->rules, new_cap * sizeof(wl_ir_rule_ir_t));
        if (!new_rules)
            return -1;
        prog->rules = new_rules;
        prog->rule_capacity = new_cap;
    }

    wl_ir_rule_ir_t *rule = &prog->rules[prog->rule_count++];
    memset(rule, 0, sizeof(wl_ir_rule_ir_t));
    rule->head_relation = strdup_safe(head_relation);
    rule->ir_root = ir_root;
    return 0;
}

int
wl_ir_program_rebuild_relation_irs(struct wirelog_program *prog)
{
    if (!prog)
        return -1;

    /* Free old relation_irs: UNION wrappers only, not rule ir_roots */
    if (prog->relation_irs) {
        for (uint32_t i = 0; i < prog->relation_count; i++) {
            if (prog->relation_irs[i]
                && prog->relation_irs[i]->type == WIRELOG_IR_UNION) {
                free((void *)prog->relation_irs[i]->children);
                prog->relation_irs[i]->children = NULL;
                prog->relation_irs[i]->child_count = 0;
                wl_ir_node_free(prog->relation_irs[i]);
            }
        }
        free((void *)prog->relation_irs);
        prog->relation_irs = NULL;
    }

    return wl_ir_program_merge_unions(prog);
}

void
wl_ir_program_free_strata(struct wirelog_program *prog)
{
    if (!prog || !prog->strata)
        return;

    for (uint32_t i = 0; i < prog->stratum_count; i++)
        free((void *)prog->strata[i].rule_names);

    free(prog->strata);
    prog->strata = NULL;
    prog->stratum_count = 0;
    prog->is_stratified = false;
}
