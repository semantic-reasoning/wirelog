/*
 * test_wirelog_public_api.c - public umbrella API regression tests (#841).
 *
 * Copyright (C) CleverPlant
 * SPDX-License-Identifier: LGPL-3.0-or-later
 */

/* setenv/unsetenv for the invalid-budget case (#1473). */
#define _POSIX_C_SOURCE 200809L

#include "wirelog/wirelog.h"

#include "test_tmpdir.h"

#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#  include <process.h>
#  define test_getpid _getpid
#else
#  include <unistd.h>
#  define test_getpid getpid
#endif

#ifdef _WIN32
/* MSVC's CRT lacks POSIX setenv / unsetenv; route through _putenv_s, as
 * tests/test_wirelog_easy.c and tests/test_wirelog_advanced.c do. */
static int
wl_test_setenv_(const char *name, const char *value, int overwrite)
{
    (void)overwrite;
    return _putenv_s(name, (value && *value) ? value : "1");
}

static int
wl_test_unsetenv_(const char *name)
{
    return _putenv_s(name, "");
}

#  define setenv   wl_test_setenv_
#  define unsetenv wl_test_unsetenv_
#endif

static int metadata_probe_reads;

static int
metadata_probe_read(wirelog_io_ctx_t *ctx, int64_t **out_data,
    uint32_t *out_nrows, void *user_data)
{
    (void)ctx;
    (void)out_data;
    (void)out_nrows;
    (void)user_data;
    metadata_probe_reads++;
    return -1;
}

static int
test_utility_api(void)
{
    if (!wirelog_version_string() || wirelog_version_string()[0] == '\0') {
        fprintf(stderr, "version string is empty\n");
        return 1;
    }
    /* check-error-model.py checks these cases against the installed enum. */
#define ERROR_CASE(code, value, text) { code, value, #code, text }
    static const struct {
        wirelog_error_t code;
        int value;
        const char *name;
        const char *text;
    } errors[] = {
        ERROR_CASE(WIRELOG_OK, 0, "ok"),
        ERROR_CASE(WIRELOG_ERR_PARSE, 1, "parse error"),
        ERROR_CASE(WIRELOG_ERR_INVALID_IR, 2, "invalid IR"),
        ERROR_CASE(WIRELOG_ERR_EXEC, 3, "execution error"),
        ERROR_CASE(WIRELOG_ERR_MEMORY, 4, "out of memory"),
        ERROR_CASE(WIRELOG_ERR_IO, 5, "I/O error"),
        ERROR_CASE(WIRELOG_ERR_COMPOUND_SATURATED, 6,
            "compound arena saturated"),
        ERROR_CASE(WIRELOG_ERR_COMPOUND_BUSY, 7, "compound arena busy"),
        ERROR_CASE(WIRELOG_ERR_MEMORY_BUDGET, 8, "memory budget exhausted"),
        ERROR_CASE(WIRELOG_ERR_ITERATION_LIMIT, 9, "iteration limit reached"),
        ERROR_CASE(WIRELOG_ERR_UNKNOWN, 255, "unknown error"),
    };
#undef ERROR_CASE
    for (size_t i = 0; i < sizeof(errors) / sizeof(errors[0]); ++i) {
        wirelog_error_t code = errors[i].code;
        const char *name = wirelog_error_name(code);
        const char *text = wirelog_error_string(code);
        if ((int)code != errors[i].value || !name || strcmp(name,
            errors[i].name)
            || !text || strcmp(text, errors[i].text)
            || (code != WIRELOG_ERR_UNKNOWN && !strcmp(text,
            "unknown error"))) {
            fprintf(stderr, "incorrect error mapping for %s\n", errors[i].name);
            return 1;
        }
    }
    const int undefined[] = {10, 254};
    for (size_t i = 0; i < sizeof(undefined) / sizeof(undefined[0]); ++i) {
        wirelog_error_t code = (wirelog_error_t)undefined[i];
        const char *text = wirelog_error_string(code);
        if (wirelog_error_name(code) || !text || strcmp(text,
            "unknown error")) {
            fprintf(stderr, "incorrect undefined code %d\n", undefined[i]);
            return 1;
        }
    }
    if (!wirelog_config_threads()) {
        fprintf(stderr, "threads config should be enabled in this build\n");
        return 1;
    }
    if (wirelog_config_embedded() != WL_TEST_EXPECT_EMBEDDED) {
        fprintf(stderr, "embedded config disagrees with Meson option\n");
        return 1;
    }
    if (wirelog_config_ipc() != WL_TEST_EXPECT_IPC) {
        fprintf(stderr, "IPC config disagrees with Meson option\n");
        return 1;
    }
    return 0;
}

static int
test_program_input_metadata_api(void)
{
    static const char source[] =
        "# .input Commented(filename=\"ignored.csv\")\n"
        ".decl NoInput(x: int32)\n"
        ".decl Text(s: string)\n"
        "Text(\".input Fake(...)\").\n"
        ".input Declared(IO=\"file\", filename=\"/definitely/missing/.input\")\n"
        ".input Declared(IO=\"metadata_probe\", filename=\"relative.csv\")\n"
        ".input Undeclared(IO=\"metadata_probe\", filename=\"/definitely/missing/undeclared.csv\")\n"
        ".input session_state(IO=\"metadata_probe\", filename=\"/definitely/missing/session.csv\")\n"
        ".input session_state(IO=\"metadata_probe\", filename=\"/definitely/missing/session2.csv\")\n"
        ".input CamelCase(IO=\"metadata_probe\", filename=\"camel.csv\")\n"
        ".input camelcase(IO=\"metadata_probe\", filename=\"lower.csv\")\n";
    wirelog_io_adapter_t adapter = {
        .abi_version = WIRELOG_IO_ABI_VERSION,
        .scheme = "metadata_probe",
        .read = metadata_probe_read,
    };

    if (wirelog_io_register_adapter(&adapter) != 0) {
        fprintf(stderr, "metadata probe adapter registration failed: %s\n",
            wirelog_io_last_error());
        return 1;
    }

    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(source, &err);
    int failures = 0;
    if (!program || err != WIRELOG_OK) {
        fprintf(stderr, "input metadata parse failed err=%d\n", err);
        failures = 1;
        goto cleanup;
    }

    const struct {
        const char *name;
        bool expected;
    } cases[] = {
        { "Declared", true },
        { "Undeclared", true },
        { "session_state", true },
        { "CamelCase", true },
        { "camelcase", true },
        { "CAMELCASE", false },
        { "Commented", false },
        { "literal .input", false },
        { "Fake", false },
        { "Unknown", false },
        { "NoInput", false },
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (wirelog_program_relation_has_input(program, cases[i].name)
            != cases[i].expected) {
            fprintf(stderr, "unexpected .input metadata for '%s'\n",
                cases[i].name);
            failures = 1;
        }
    }
    if (wirelog_program_relation_has_input(program, NULL)) {
        fprintf(stderr, "NULL relation name should return false\n");
        failures = 1;
    }
    if (wirelog_program_relation_has_input(NULL, "Declared")) {
        fprintf(stderr, "NULL program should return false\n");
        failures = 1;
    }
    if (metadata_probe_reads != 0) {
        fprintf(stderr, "metadata query opened an adapter (%d reads)\n",
            metadata_probe_reads);
        failures = 1;
    }

cleanup:
    wirelog_program_free(program);
    if (wirelog_io_unregister_adapter("metadata_probe") != 0) {
        fprintf(stderr, "metadata probe adapter unregister failed\n");
        failures = 1;
    }
    return failures;
}

static int
test_optimizer_api(void)
{
    const char *src =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        "edge(1,2).\n"
        "path(X,Y) :- edge(X,Y).\n";
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    if (!program || err != WIRELOG_OK) {
        fprintf(stderr, "parse failed err=%d\n", err);
        return 1;
    }

    wirelog_opt_config_t config = wirelog_optimizer_get_default_config();
    if (!config.enable_logic_fusion || !config.enable_join_ordering
        || !config.enable_semijoin) {
        fprintf(stderr, "default optimizer config is incomplete\n");
        wirelog_program_free(program);
        return 1;
    }
    if (!wirelog_optimize(program, &err) || err != WIRELOG_OK) {
        fprintf(stderr, "optimize failed err=%d\n", err);
        wirelog_program_free(program);
        return 1;
    }
    wirelog_opt_stats_t stats = { 0 };
    if (!wirelog_optimizer_get_stats(program, &stats)
        || stats.optimized_node_count == 0 || stats.passes_applied == 0) {
        fprintf(stderr, "optimizer stats were not recorded\n");
        wirelog_program_free(program);
        return 1;
    }
    if (wirelog_optimizer_cost_estimate(program) == 0) {
        fprintf(stderr, "cost estimate should be non-zero\n");
        wirelog_program_free(program);
        return 1;
    }

    wirelog_program_free(program);
    return 0;
}

static int
test_optimizer_config_disable_passes(void)
{
    const char *src =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        "edge(1,2).\n"
        "path(X,Y) :- edge(X,Y).\n";
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    if (!program || err != WIRELOG_OK) {
        fprintf(stderr, "parse failed err=%d\n", err);
        return 1;
    }

    wirelog_opt_config_t config = wirelog_optimizer_get_default_config();
    config.enable_logic_fusion = false;
    config.enable_join_ordering = false;
    config.enable_semijoin = false;
    config.enable_subplan_sharing = false;
    config.enable_boolean_spec = false;

    if (!wirelog_optimize_with_config(program, &config, &err)
        || err != WIRELOG_OK) {
        fprintf(stderr, "optimize_with_config failed err=%d\n", err);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_opt_stats_t stats = { 0 };
    if (!wirelog_optimizer_get_stats(program, &stats)
        || stats.passes_applied != 0) {
        fprintf(stderr, "disabled optimizer config applied %" PRIu32
            " pass(es)\n",
            stats.passes_applied);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_program_free(program);
    return 0;
}

static int
test_bound_query_without_seed_preserves_answers(void)
{
    const char *src =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        ".output path\n"
        ".query path(b,f) .\n"
        "edge(1,2).\n"
        "edge(2,3).\n"
        "edge(3,4).\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,y) :- edge(x,z), path(z,y).\n";
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    if (!program || err != WIRELOG_OK) {
        fprintf(stderr, "bound query parse failed err=%d\n", err);
        return 1;
    }

    if (!wirelog_optimize(program, &err) || err != WIRELOG_OK) {
        fprintf(stderr, "bound query optimize failed err=%d\n", err);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_executor_t *executor = wirelog_executor_create(program, &err);
    if (!executor || err != WIRELOG_OK) {
        fprintf(stderr, "bound query executor create failed err=%d\n", err);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_result_t *result = wirelog_evaluate(executor, &err);
    uint64_t rows = result
        ? wirelog_result_relation_cardinality(result, "path") : 0;
    if (!result || err != WIRELOG_OK || rows != 6) {
        fprintf(stderr,
            "bound query changed unseeded result: rows=%" PRIu64 " err=%d\n",
            rows, err);
        wirelog_result_free(result);
        wirelog_executor_free(executor);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_result_free(result);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    return 0;
}

static int
test_executor_result_api(void)
{
    const char *src =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        "edge(1,2).\n"
        "path(X,Y) :- edge(X,Y).\n";
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    if (!program || err != WIRELOG_OK) {
        fprintf(stderr, "parse failed err=%d\n", err);
        return 1;
    }

    wirelog_executor_t *executor = wirelog_executor_create(program, &err);
    if (!executor || err != WIRELOG_OK) {
        fprintf(stderr, "executor create failed err=%d\n", err);
        wirelog_program_free(program);
        return 1;
    }
    if (wirelog_load_all_facts(program, program) != -1
        || wirelog_load_input_files(program, program) != -1) {
        fprintf(stderr, "legacy loaders accepted a non-executor worker\n");
        wirelog_executor_free(executor);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_result_t *result = wirelog_evaluate(executor, &err);
    if (!result || err != WIRELOG_OK) {
        fprintf(stderr, "evaluate failed err=%d\n", err);
        wirelog_executor_free(executor);
        wirelog_program_free(program);
        return 1;
    }

    uint64_t rows = wirelog_result_relation_cardinality(result, "path");
    const int64_t *path
        = (const int64_t *)wirelog_result_get_relation(result, "path");
    if (rows != 1 || !path || path[0] != 1 || path[1] != 2) {
        fprintf(stderr, "unexpected path result rows=%" PRIu64 "\n", rows);
        wirelog_result_free(result);
        wirelog_executor_free(executor);
        wirelog_program_free(program);
        return 1;
    }

    wirelog_result_free(result);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    return 0;
}

static int
test_result_outlives_executor(void)
{
    const char *src =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        "edge(7,8).\n"
        "path(X,Y) :- edge(X,Y).\n";
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    wirelog_executor_t *executor;
    wirelog_result_t *result;

    if (!program || err != WIRELOG_OK)
        return 1;
    executor = wirelog_executor_create(program, &err);
    if (!executor || err != WIRELOG_OK) {
        wirelog_program_free(program);
        return 1;
    }
    result = wirelog_evaluate(executor, &err);
    if (!result || err != WIRELOG_OK) {
        wirelog_result_free(result);
        wirelog_executor_free(executor);
        wirelog_program_free(program);
        return 1;
    }
    wirelog_executor_free(executor);
    if (wirelog_result_relation_cardinality(result, "path") != 1) {
        wirelog_result_free(result);
        wirelog_program_free(program);
        return 1;
    }
    wirelog_result_free(result);
    wirelog_program_free(program);
    return 0;
}

/* Issue #1473: an invalid WIRELOG_MEMORY_BUDGET is a configuration error
 * (EINVAL at session creation), reported by the executor facade as
 * WIRELOG_ERR_EXEC rather than the memory verdict, matching the easy and
 * advanced facades. */
static int
test_executor_invalid_memory_budget_is_exec_error(void)
{
    const char *src =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        "path(X,Y) :- edge(X,Y).\n";
    wirelog_error_t err = WIRELOG_OK;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    wirelog_executor_t *executor;
    if (!program || err != WIRELOG_OK) {
        fprintf(stderr, "invalid budget: parse failed err=%d\n", err);
        return 1;
    }
    setenv("WIRELOG_MEMORY_BUDGET", "0", 1);
    executor = wirelog_executor_create(program, &err);
    unsetenv("WIRELOG_MEMORY_BUDGET");
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    if (executor || err != WIRELOG_ERR_EXEC) {
        fprintf(stderr,
            "invalid budget: expected NULL executor and ERR_EXEC, got %p err=%d\n",
            (void *)executor, err);
        return 1;
    }
    return 0;
}

/* Issue #2514: a relation the rules derive is part of the result even with
 * no rows, so writing it gives an empty file.  A relation that heads no rule
 * and a name the program does not have keep failing. */

/* Marks the output file before each write, so that a refused write is seen
 * to leave it alone and an empty result is seen to truncate it. */
static const char csv_marker[] = "STALE\n";

static char csv_path[512];

static bool
csv_put(const char *path, const char *text)
{
    FILE *f = fopen(path, "w");
    if (!f)
        return false;
    bool ok = fputs(text, f) >= 0;
    return fclose(f) == 0 && ok;
}

/* Text mode, as the writer uses, so that Windows line ends compare equal. */
static bool
csv_holds(const char *path, const char *want)
{
    char got[256];
    FILE *f = fopen(path, "r");
    if (!f)
        return false;
    size_t n = fread(got, 1, sizeof(got) - 1, f);
    fclose(f);
    got[n] = '\0';
    if (strcmp(got, want) == 0)
        return true;
    fprintf(stderr, "csv is '%s', expected '%s'\n", got, want);
    return false;
}

/* @rows is the text write_csv must produce, or NULL if it must refuse. */
typedef struct {
    const char *relation;
    uint64_t cardinality;
    const char *rows;
} csv_expect_t;

static int
check_result(const char *label, const wirelog_result_t *result,
    const csv_expect_t *expect, size_t count)
{
    int failures = 0;
    for (size_t i = 0; i < count; i++) {
        const csv_expect_t *want = &expect[i];
        wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
        uint64_t rows = wirelog_result_relation_cardinality(result,
                want->relation);
        const void *data = wirelog_result_get_relation(result,
                want->relation);
        bool marked = csv_put(csv_path, csv_marker);
        bool wrote = wirelog_result_write_csv(result, want->relation,
                csv_path, &err);
        if (!marked || rows != want->cardinality
            || (data != NULL) != (want->cardinality > 0)
            || wrote != (want->rows != NULL)
            || err != (want->rows ? WIRELOG_OK : WIRELOG_ERR_EXEC)
            || !csv_holds(csv_path, want->rows ? want->rows : csv_marker)) {
            fprintf(stderr, "%s: '%s' rows=%" PRIu64 " data=%d write=%d "
                "err=%d\n", label, want->relation, rows, data != NULL,
                wrote, (int)err);
            failures = 1;
        }
    }
    remove(csv_path);
    return failures;
}

static int
check_program(const char *label, const char *source, bool optimize,
    const csv_expect_t *expect, size_t count)
{
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(source, &err);
    wirelog_executor_t *executor = NULL;
    wirelog_result_t *result = NULL;
    int failures = 1;

    if (program && (!optimize || wirelog_optimize(program, &err)))
        executor = wirelog_executor_create(program, &err);
    if (executor)
        result = wirelog_evaluate(executor, &err);
    if (result && err == WIRELOG_OK)
        failures = check_result(label, result, expect, count);
    else
        fprintf(stderr, "%s: no result, err=%d\n", label, (int)err);

    wirelog_result_free(result);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    return failures;
}

#define CHECK_PROGRAM(label, source, expect)                          \
        (check_program(label, source, false, expect,                      \
        sizeof(expect) / sizeof((expect)[0]))                         \
        + check_program(label " (optimized)", source, true, expect,       \
        sizeof(expect) / sizeof((expect)[0])))

static int
test_empty_derived_relations_are_in_the_result(void)
{
    static const char filtered[] =
        ".decl n(a: int64)\nn(1).\n"
        ".decl o(a: int64)\no(X) :- n(X), X > 5.\n"
        ".decl p(a: int64)\np(X) :- n(X).\n";
    static const csv_expect_t filtered_want[] = {
        { "p", 1, "1\n" },
        { "o", 0, "" },
        { "n", 0, NULL },
        { "typo", 0, NULL },
    };
    static const char no_facts[] =
        ".decl n(a: int64, b: int64)\n"
        ".decl o(a: int64, b: int64)\no(X, Y) :- n(X, Y).\n"
        ".decl q(a: int64)\nq(X) :- o(X, _).\n";
    static const csv_expect_t no_facts_want[] = {
        { "o", 0, "" },
        { "q", 0, "" },
        { "n", 0, NULL },
        { "typo", 0, NULL },
    };
    static const char floats[] =
        ".decl n(a: int64, b: float)\nn(1, 2.5).\n"
        ".decl o(a: int64, b: float)\no(X, Y) :- n(X, Y), X > 5.\n"
        ".decl p(a: int64, b: float)\np(X, Y) :- n(X, Y).\n";
    static const csv_expect_t floats_want[] = {
        { "o", 0, "" },
        { "p", 1, "1,2.5\n" },
    };
    /* u and v have no .decl, so the program records no width for them and
     * only the rows of v do.  t and f have no columns: a true one writes a
     * blank line. */
    static const char shapes[] =
        ".decl n(a: int64, b: int64)\nn(1, 2).\n"
        "u(X, Y) :- n(X, Y), X > 5.\n"
        "v(X, Y) :- n(X, Y).\n"
        ".decl t()\nt() :- n(X, _), X > 0.\n"
        ".decl f()\nf() :- n(X, _), X > 5.\n"
        ".decl i(a: int64, c: pair/2 inline)\n"
        "i(X, X, Y) :- n(X, Y).\n"
        ".decl j(a: int64, c: pair/2 inline)\n"
        "j(X, X, Y) :- n(X, Y), X > 5.\n"
        ".decl g(a: int64)\ng(9).\ng(X) :- n(X, _), X > 5.\n"
        ".decl w(a: int64)\nw(X) :- u(X, _).\n";
    static const csv_expect_t shapes_want[] = {
        { "u", 0, "" },
        { "v", 1, "1,2\n" },
        { "t", 1, "\n" },
        { "f", 0, "" },
        { "i", 1, "1,1,2\n" },
        { "j", 0, "" },
        { "g", 1, "9\n" },
        { "w", 0, "" },
    };

    return CHECK_PROGRAM("filtered", filtered, filtered_want)
           + CHECK_PROGRAM("no facts", no_facts, no_facts_want)
           + CHECK_PROGRAM("floats", floats, floats_want)
           + CHECK_PROGRAM("shapes", shapes, shapes_want);
}

static int
test_empty_relation_fills_on_a_later_evaluation(void)
{
    static const char source[] =
        ".decl n(a: int64, b: float)\n"
        ".decl o(a: int64, b: float)\no(X, Y) :- n(X, Y).\n";
    static const csv_expect_t empty_want[] = { { "o", 0, "" } };
    static const csv_expect_t filled_want[] = { { "o", 1, "1,2.5\n" } };
    wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(source, &err);
    wirelog_executor_t *executor
        = program ? wirelog_executor_create(program, &err) : NULL;
    wirelog_result_t *before
        = executor ? wirelog_evaluate(executor, &err) : NULL;
    wirelog_result_t *after = NULL;

    if (before && csv_put(csv_path, "1,2.5\n")
        && wirelog_load_facts_from_csv(executor, "n", csv_path, &err))
        after = wirelog_evaluate(executor, &err);
    int failures = !after;
    if (after)
        failures = check_result("before loading", before, empty_want, 1)
            + check_result("after loading", after, filled_want, 1);
    else
        fprintf(stderr, "later evaluation failed err=%d\n", (int)err);

    wirelog_result_free(after);
    wirelog_result_free(before);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    return failures;
}

/* Issue #1037 lets an inline compound name its slot types.  The CSV loader
 * and writer use them: a float slot is a float, and a symbol slot holds the
 * id of the interned text, which the writer prints as it does for a symbol
 * column. */
static int
test_inline_slot_types_reach_csv(void)
{
    static const struct {
        const char *compound;
        const char *vars;
        const char *in;
        const char *out; /* NULL: the loader refuses @in.  <abc> stands for
                          * the id of that symbol. */
    } cases[] = {
        { "pair(float, float)", "A, B", "1,2.5,3.5,4.5\n", "1,2.5,3.5,4.5\n" },
        { "pair(float, float)", "A, B", "1,2,3,4\n", "1,2,3,4\n" },
        { "box(float)", "A", "1,2.5,4.5\n", "1,2.5,4.5\n" },
        { "pair(int64, float)", "A, B", "1,2,3.5,4.5\n", "1,2,3.5,4.5\n" },
        { "pair(symbol, float)", "A, B", "1,abc,3.5,4.5\n",
          "1,<abc>,3.5,4.5\n" },
        { "pair/2", "A, B", "1,2,3,4.5\n", "1,2,3,4.5\n" },
        { "pair/2", "A, B", "1,2.5,3,4.5\n", NULL },
        { "pair/2", "A, B", "1,abc,3,4.5\n", NULL },
    };
    int failures = 0;

    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        char source[512];
        snprintf(source, sizeof(source),
            ".decl n(i: int64, c: %s inline, z: float)\n"
            ".decl o(i: int64, c: %s inline, z: float)\n"
            "o(I, %s, Z) :- n(I, %s, Z).\n"
            ".decl k(s: symbol)\nk(\"abc\").\n"
            ".decl id(s: symbol)\nid(S) :- k(S).\n",
            cases[i].compound, cases[i].compound, cases[i].vars,
            cases[i].vars);
        wirelog_error_t err = WIRELOG_ERR_UNKNOWN;
        wirelog_program_t *program = wirelog_parse_string(source, &err);
        wirelog_executor_t *executor
            = program ? wirelog_executor_create(program, &err) : NULL;
        bool loaded = executor && csv_put(csv_path, cases[i].in)
            && wirelog_load_facts_from_csv(executor, "n", csv_path, &err);
        if (!executor || loaded != (cases[i].out != NULL)
            || (!loaded && err != WIRELOG_ERR_IO)) {
            fprintf(stderr, "inline case %zu: loaded=%d err=%d\n", i, loaded,
                (int)err);
            failures++;
        } else if (loaded) {
            wirelog_result_t *result = wirelog_evaluate(executor, &err);
            const int64_t *id = (const int64_t *)
                wirelog_result_get_relation(result, "id");
            const char *symbol = strstr(cases[i].out, "<abc>");
            char rows[64];
            snprintf(rows, sizeof(rows), "%s", cases[i].out);
            if (symbol && id)
                snprintf(rows, sizeof(rows), "%.*s%" PRId64 "%s",
                    (int)(symbol - cases[i].out), cases[i].out, *id,
                    symbol + strlen("<abc>"));
            csv_expect_t want = { "o", 1, rows };
            failures += result && id
                ? check_result(cases[i].compound, result, &want, 1) : 1;
            wirelog_result_free(result);
        }
        remove(csv_path);
        wirelog_executor_free(executor);
        wirelog_program_free(program);
    }
    return failures;
}

/* The columns of a rule head with neither a .decl nor facts print by the type
 * the session records for its rows. */
static int
test_undeclared_head_types_reach_csv(void)
{
    static const char source[] =
        ".decl n(a: int64, b: float)\nn(1, 2.5).\nn(2, 0.5).\n"
        "copy(X, Y) :- n(X, Y), X < 2.\n"
        "swap(Y, X) :- copy(X, Y).\n"
        "total(sum(Y)) :- n(_, Y).\n"
        "both(Y) :- copy(_, Y).\nboth(Y) :- n(2, Y), Y > 9.0.\n"
        "none(Y) :- n(_, Y), Y > 9.0.\n";
    static const csv_expect_t want[] = {
        { "copy", 1, "1,2.5\n" },
        { "swap", 1, "2.5,1\n" },
        { "total", 1, "3\n" },
        { "both", 1, "2.5\n" },
        { "none", 0, "" },
    };
    return CHECK_PROGRAM("undeclared heads", source, want);
}

int
main(void)
{
    int failures = 0;
    char csv_name[64];
    snprintf(csv_name, sizeof(csv_name), "wirelog_public_api_%d.csv",
        (int)test_getpid());
    test_tmppath(csv_path, sizeof(csv_path), csv_name);
    failures += test_utility_api();
    failures += test_program_input_metadata_api();
    failures += test_optimizer_api();
    failures += test_optimizer_config_disable_passes();
    failures += test_bound_query_without_seed_preserves_answers();
    failures += test_executor_result_api();
    failures += test_result_outlives_executor();
    failures += test_executor_invalid_memory_budget_is_exec_error();
    failures += test_empty_derived_relations_are_in_the_result();
    failures += test_empty_relation_fills_on_a_later_evaluation();
    failures += test_inline_slot_types_reach_csv();
    failures += test_undeclared_head_types_reach_csv();
    if (failures == 0)
        printf("test_wirelog_public_api: OK\n");
    return failures == 0 ? 0 : 1;
}
