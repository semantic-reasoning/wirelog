/*
 * tests/test_crdt_perf_gate.c
 *
 * Release-mode wall-time gate for the CRDT verification workload
 * (Kleppmann sequence CRDT, 23 rules across 8 strata).  Drives the
 * same Datalog source as bench_flowlog --workload crdt and measures
 * CRDT W=1 median wall time over a small fixed-size trial buffer.
 *
 * Failure semantics (mirrors tests/test_log_perf_gate.c plus an
 * explicit FAIL-LOUD mode for misconfigured CI runners):
 *
 *   - WIRELOG_PERF_GATE != "1"           -> SKIP (exit 77)
 *   - WL_LOG_COMPILE_MAX_LEVEL > ERROR:
 *       WIRELOG_PERF_REQUIRE != "1"      -> SKIP (default; un-stripped
 *                                           log sites pessimize the
 *                                           inner loop, so the gate
 *                                           would measure the wrong
 *                                           thing)
 *       WIRELOG_PERF_REQUIRE == "1"      -> FAIL (loud; mirrors the
 *                                           governor escalator -- the
 *                                           merge runner that asserts
 *                                           REQUIRE must be on the
 *                                           perf-gate measurement
 *                                           build, not a default
 *                                           trace-level build)
 *   - cpufreq governor != performance:
 *       WIRELOG_PERF_REQUIRE != "1"      -> SKIP (default; lets dev
 *                                           hosts and unconfigured
 *                                           runners opt out)
 *       WIRELOG_PERF_REQUIRE == "1"      -> FAIL (loud, for the merge
 *                                           runner where the operator
 *                                           is asserting the host is
 *                                           configured)
 *   - result count != expected -> FAIL (correctness sentinel, checked
 *                                  BEFORE the timing assertion so a
 *                                  wrong-output bug never trips the timing
 *                                  gate spuriously)
 *   - baseline CoV > 3%                  -> SKIP (measurement noise
 *                                           exceeds the budget)
 *   - median wall > target               -> FAIL (the gate fires)
 *
 * Diagnostic mode (Issue #2022): WIRELOG_CRDT_PROBE=1 runs exactly one
 * complete run_crdt_once_ call with the existing wall timer and emits one
 * JSON record on stdout. It bypasses opt-in, log/governor checks, and the
 * median/CoV/target verdict while preserving pipeline and result failures.
 * Diagnostics remain on stderr. The fixture and compiled gold are selected
 * with the same WIRELOG_CRDT_SMALL setting as correctness-only mode.
 *
 * Correctness-only mode (Issue #947):
 *   WIRELOG_GATE_CORRECTNESS_ONLY=1 runs the result-count sentinel and
 *   exits, requiring neither a stripped log ceiling nor a pinned cpufreq
 *   governor.  Output validation is deterministic, so neither is relevant to
 *   it; gating it behind them meant the sentinel never executed anywhere --
 *   not on a developer machine and not in CI, where the perf workflows
 *   configure a trace ceiling and skip before the governor check is even
 *   reached.
 *
 *   The full fixture additionally needs WIRELOG_CRDT_FULL_CORRECTNESS=1
 *   (or the existing WIRELOG_PERF_GATE=1 opt-in),
 *   because one run costs ~23s (and ~126s in the -O0 sanitizer legs); see
 *   the check at the top of main().  WIRELOG_CRDT_SMALL=1 selects the
 *   closure-derived subset fixture instead (bench/data/crdt-small, see
 *   scripts/perf/make_crdt_subset.py), which is cheap enough to validate on
 *   every default test run and needs no opt-in.
 *
 *   Both gold values are compiled in, never taken from the environment, so a
 *   run cannot be made to pass by changing what a runner exports.
 *
 * The CRDT data fixtures live in bench/data/crdt/.  meson registers
 * the test with WIRELOG_CRDT_DATA_DIR pointing at the project source
 * tree so the relative path is stable regardless of CWD.
 */

#define _POSIX_C_SOURCE 200809L

#include "test_perf_util.h"

#include "../bench/bench_crdt_workload.h"
#include "../wirelog/backend.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/passes/fusion.h"
#include "../wirelog/passes/jpp.h"
#include "../wirelog/passes/sip.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/util/log.h"
#include "../wirelog/wirelog.h"

#include <inttypes.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>

extern uint32_t
col_session_get_iteration_count(wl_session_t *sess);

enum {
    TRIALS = 9,                 /* odd -> median is a real sample */
    SKIP_EXIT = 77,
};

/* Median budget, in milliseconds.  The post-#914 n=9 baseline median is
* 36,303.0 ms; a 5% envelope rounded up to the next 10 ms gives 38,120 ms.
* See docs/CRDT_PERF_BASELINE.md for the fixture and host provenance. */
#define WL_CRDT_PERF_GATE_TARGET_MS 38120

/* Coefficient-of-variation ceiling for the trial buffer.  3% mirrors
 * the WL_LOG perf gate's tolerance; CRDT runs ~36 s per trial so even
 * 3% is ~1.1 s of jitter, well within "still meaningful" if the
 * cpufreq governor is pinned. */
#define MAX_BASELINE_COV 0.03

struct count_ctx {
    int64_t aggregate;
    int64_t result;
};

static void
count_cb(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    (void)row;
    (void)ncols;
    struct count_ctx *ctx = (struct count_ctx *)user_data;
    ctx->aggregate++;
    if (relation && strcmp(relation, "result") == 0)
        ctx->result++;
}

static int
parse_bool_env_(const char *name, int default_val)
{
    const char *v = getenv(name);
    if (!v || !*v)
        return default_val;
    if (v[0] == '0' || v[0] == 'n' || v[0] == 'N' || v[0] == 'f' || v[0] == 'F')
        return 0;
    return 1;
}

/* Resolve the CRDT data directory.  Order:
 *   1. WIRELOG_CRDT_DATA_DIR (set by meson at test time).
 *   2. Relative-from-build-dir candidates so a hand-run binary still
 *      finds the data when meson did not export the env var.
 * Returns NULL if no candidate resolves to a directory containing
 * Insert_input.csv. */
static const char *
resolve_crdt_data_dir_(void)
{
    static char buf[1024];

    /* Issue #947: the subset fixture is small enough to validate on every
     * default test run; the full one takes ~23s (and roughly eight times
     * that in the -O0 sanitizer legs). */
    const int small = parse_bool_env_("WIRELOG_CRDT_SMALL", 0);
    const char *env = getenv("WIRELOG_CRDT_DATA_DIR");
    const char *candidates[8];
    int nc = 0;
    if (env && *env)
        candidates[nc++] = env;
    if (small) {
        candidates[nc++] = "../bench/data/crdt-small";
        candidates[nc++] = "bench/data/crdt-small";
        candidates[nc++] = "../../bench/data/crdt-small";
    }
    candidates[nc++] = "../bench/data/crdt";
    candidates[nc++] = "bench/data/crdt";
    candidates[nc++] = "../../bench/data/crdt";

    /* Probe provenance requires the exact requested fixture, never fallback. */
    if (parse_bool_env_("WIRELOG_CRDT_PROBE", 0) && env && *env)
        nc = 1;

    char path[1280];
    for (int i = 0; i < nc; i++) {
        snprintf(path, sizeof(path), "%s/Insert_input.csv", candidates[i]);
        struct stat st;
        if (stat(path, &st) == 0) {
            snprintf(buf, sizeof(buf), "%s", candidates[i]);
            return buf;
        }
    }
    return NULL;
}

/* Run the CRDT pipeline once.  Returns 0 on success and writes the
 * aggregate snapshot count, result-relation count, and iteration count
 * to the out-pointers; -1 on any pipeline error.  Mirrors
 * run_pipeline_count() in
 * bench/bench_flowlog.c, kept independent so this test does not depend
 * on the bench driver as a library. */
static int
run_crdt_once_(const char *source, uint32_t num_workers,
    int64_t *out_aggregate, int64_t *out_result, uint32_t *out_iters)
{
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(source, &err);
    if (!prog) {
        fprintf(stderr, "CRDT parse failed (error=%d)\n", (int)err);
        return -1;
    }

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    if (rc != 0 || !plan) {
        fprintf(stderr, "CRDT plan construction failed (rc=%d)\n", rc);
        wirelog_program_free(prog);
        return -1;
    }

    wl_session_t *sess = NULL;
    rc = wl_session_create(wl_backend_columnar(), plan, num_workers, &sess);
    if (rc != 0) {
        fprintf(stderr, "CRDT session creation failed (rc=%d)\n", rc);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        return -1;
    }

    rc = wl_session_load_facts(sess, prog);
    if (rc != 0) {
        fprintf(stderr, "CRDT fact loading failed (rc=%d)\n", rc);
        wl_session_destroy(sess);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        return -1;
    }

    rc = wl_session_load_input_files(sess, prog);
    if (rc != 0) {
        fprintf(stderr, "CRDT input file loading failed (rc=%d)\n", rc);
        wl_session_destroy(sess);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        return -1;
    }

    struct count_ctx ctx = { 0 };
    rc = wl_session_snapshot(sess, count_cb, &ctx);
    uint32_t iters = col_session_get_iteration_count(sess);

    wl_session_destroy(sess);
    wl_plan_free(plan);
    wirelog_program_free(prog);

    if (rc != 0) {
        fprintf(stderr,
            "CRDT snapshot failed (rc=%d, iterations=%" PRIu32 ")\n",
            rc, iters);
        return -1;
    }

    if (out_aggregate)
        *out_aggregate = ctx.aggregate;
    if (out_result)
        *out_result = ctx.result;
    if (out_iters)
        *out_iters = iters;
    return 0;
}

int
main(void)
{
    /* Diagnostic single run: the timer below includes the complete pipeline. */
    const int probe = parse_bool_env_("WIRELOG_CRDT_PROBE", 0);
    const int correctness_only
        = parse_bool_env_("WIRELOG_GATE_CORRECTNESS_ONLY", 0);

    /* The subset fixture is cheap enough to validate unconditionally; the
     * full one takes ~23s (and ~126s in the -O0 sanitizer legs), so
     * full-fixture correctness needs its own opt-in (or the timing opt-in).
     * Note suite membership does not gate anything here -- there is no
     * add_test_setup in this project, so a perf-suite entry still runs in a
     * default `meson test` and must opt out at runtime. */
    if (!probe && correctness_only && !parse_bool_env_("WIRELOG_CRDT_SMALL", 0)
        && !parse_bool_env_("WIRELOG_PERF_GATE", 0)
        && !parse_bool_env_("WIRELOG_CRDT_FULL_CORRECTNESS", 0)) {
        fprintf(stderr,
            "test_crdt_perf_gate: SKIP: full-fixture correctness needs "
            "WIRELOG_CRDT_FULL_CORRECTNESS=1 (~23s); WIRELOG_CRDT_SMALL=1 runs the "
            "subset instead\n");
        return SKIP_EXIT;
    }

    if (!probe && !correctness_only && !parse_bool_env_("WIRELOG_PERF_GATE",
        0)) {
        fprintf(stderr,
            "test_crdt_perf_gate: SKIP: set WIRELOG_PERF_GATE=1 to run "
            "(designed for dedicated perf hardware, not shared CI runners)\n");
        return SKIP_EXIT;
    }

    /* Issue #948: a trace ceiling no longer skips this gate.
     *
     * The requirement existed so inner-loop WL_LOG sites are stripped at
     * compile time before anything is timed.  Measured on this workload it
     * makes no difference: two release builds of the same tree, best of
     * three, gave 13417 ms at -Dwirelog_log_max_level=error against
     * 13312 ms at =trace -- 0.8% apart, with the trace build marginally
     * *faster*.  That is noise, not a reason to refuse to measure.
     *
     * It was also not merely a lost gate.  Both perf workflows configure
     * -Dwirelog_log_max_level=trace so that log_perf_gate (which requires
     * the opposite, >= TRACE) can run, and one suite invocation means one
     * build directory -- so this arm skipped on every perf run there has
     * ever been, and perf-nightly being green meant these three gates did
     * not execute.
     *
     * The ceiling is still reported, because if a target is ever missed on
     * a trace build it is the first thing worth ruling out, and
     * WIRELOG_PERF_REQUIRE still makes it fatal for anyone who wants the
     * strict measurement build. */
    if (!probe && !correctness_only &&
        WL_LOG_COMPILE_MAX_LEVEL > WL_LOG_ERROR) {
        if (parse_bool_env_("WIRELOG_PERF_REQUIRE", 0)) {
            fprintf(stderr,
                "test_crdt_perf_gate: FAIL: WIRELOG_PERF_REQUIRE=1 but "
                "WL_LOG_COMPILE_MAX_LEVEL=%d > ERROR.  The build is not the "
                "perf-gate measurement build (reconfigure with "
                "-Dwirelog_log_max_level=error so inner-loop log sites "
                "are stripped).\n",
                (int)WL_LOG_COMPILE_MAX_LEVEL);
            return 1;
        }
        fprintf(stderr,
            "test_crdt_perf_gate: NOTE: WL_LOG_COMPILE_MAX_LEVEL=%d > ERROR; inner-loop log "
            "sites are not stripped.  Measured at under 1%% on this "
            "workload (#948), so the gate runs anyway; rule this out first "
            "if a target is missed.\n",
            (int)WL_LOG_COMPILE_MAX_LEVEL);
    }

    if (!probe && !correctness_only && !wl_perf_stability_env_ok()) {
        if (parse_bool_env_("WIRELOG_PERF_REQUIRE", 0)) {
            fprintf(stderr,
                "test_crdt_perf_gate: FAIL: WIRELOG_PERF_REQUIRE=1 but the "
                "host is not configured for stable timing (cpufreq governor "
                "must be 'performance').  Refusing to skip.\n");
            return 1;
        }
        return SKIP_EXIT;
    }

    const char *data_dir = resolve_crdt_data_dir_();
    if (!data_dir) {
        fprintf(stderr,
            "test_crdt_perf_gate: %s: CRDT data dir not found.  Set "
            "WIRELOG_CRDT_DATA_DIR or run from a CWD where "
            "bench/data/crdt/Insert_input.csv resolves.\n",
            probe ? "FAIL" : "SKIP");
        return probe ? 1 : SKIP_EXIT;
    }

    char *source = (char *)malloc(WL_BENCH_CRDT_SRC_BUFSZ);
    if (!source) {
        fprintf(stderr,
            "test_crdt_perf_gate: FAIL: out of memory allocating CRDT source\n");
        return 1;
    }
    int n = snprintf(source, WL_BENCH_CRDT_SRC_BUFSZ, wl_bench_crdt_template,
            data_dir, data_dir);
    if (n < 0 || (size_t)n >= WL_BENCH_CRDT_SRC_BUFSZ) {
        fprintf(stderr,
            "test_crdt_perf_gate: FAIL: CRDT source buffer overflow "
            "(data_dir too long?)\n");
        free(source);
        return 1;
    }

    /* One untimed warm-up to amortize page cache + first-run engine
     * lazy init.  CRDT is too long to median-of-9 with no warm-up
     * without paying it as the worst trial. */
    int64_t warm_aggregate = 0;
    int64_t warm_result = 0;
    uint32_t warm_iters = 0;
    wl_perf_ns_t warm_t0 = wl_perf_now_ns();
    int warm_rc = run_crdt_once_(source, 1, &warm_aggregate, &warm_result,
            &warm_iters);
    wl_perf_ns_t warm_t1 = wl_perf_now_ns();
    double warmup_ms = (double)(warm_t1 - warm_t0) / 1.0e6;
    if (warm_rc != 0) {
        fprintf(stderr,
            "test_crdt_perf_gate: FAIL: CRDT pipeline error on warm-up\n");
        free(source);
        return 1;
    }
    const int64_t gold = parse_bool_env_("WIRELOG_CRDT_SMALL", 0)
        ? WL_BENCH_CRDT_SMALL_RESULT_TUPLES
        : WL_BENCH_CRDT_RESULT_TUPLES;

    if (warm_result != gold) {
        fprintf(stderr,
            "test_crdt_perf_gate: FAIL: warm-up result count %" PRId64
            " != expected %" PRId64
            " (correctness regression; refusing to time)\n",
            warm_result, gold);
        free(source);
        return 1;
    }

    if (probe) {
        printf(
            "{\"schema_version\":1,\"measurement\":\"crdt_perf_gate_single_run\","
            "\"workload\":\"crdt\",\"fixture\":\"%s\",\"workers\":1,"
            "\"elapsed_ms\":%.9f,\"result\":%" PRId64 ",\"expected\":%" PRId64
            ",\"aggregate\":%" PRId64 ",\"iterations\":%u,\"status\":\"OK\"}\n",
            parse_bool_env_("WIRELOG_CRDT_SMALL", 0) ? "small" : "full",
            warmup_ms, warm_result, gold, warm_aggregate, warm_iters);
        free(source);
        return 0;
    }

    if (correctness_only) {
        printf("test_crdt_perf_gate: correctness OK\n"
            "  fixture    = %s\n"
            "  result     = %" PRId64 " (expected %" PRId64 ")\n"
            "  aggregate  = %" PRId64 "\n"
            "  iterations = %u\n"
            "  elapsed    = %.1f ms\n",
            data_dir, warm_result, gold, warm_aggregate, warm_iters,
            warmup_ms);
        free(source);
        return 0;
    }

    double trials_ms[TRIALS];
    int64_t last_aggregate = 0;
    int64_t last_result = 0;
    uint32_t last_iters = 0;

    for (int i = 0; i < TRIALS; i++) {
        wl_perf_ns_t t0 = wl_perf_now_ns();
        int64_t aggregate = 0;
        int64_t result = 0;
        uint32_t iters = 0;
        int rc = run_crdt_once_(source, 1, &aggregate, &result, &iters);
        wl_perf_ns_t t1 = wl_perf_now_ns();

        if (rc != 0) {
            fprintf(stderr,
                "test_crdt_perf_gate: FAIL: CRDT pipeline error on trial %d\n",
                i);
            free(source);
            return 1;
        }
        if (result != gold) {
            fprintf(stderr,
                "test_crdt_perf_gate: FAIL: trial %d result count %" PRId64
                " != expected %" PRId64 "\n",
                i, result, gold);
            free(source);
            return 1;
        }
        trials_ms[i] = (double)(t1 - t0) / 1.0e6;
        last_aggregate = aggregate;
        last_result = result;
        last_iters = iters;
    }
    free(source);

    double mean = wl_perf_mean_ms(trials_ms, (size_t)TRIALS);
    double stdev = wl_perf_stdev_ms(trials_ms, (size_t)TRIALS, mean);
    double cov = (mean > 0.0) ? stdev / mean : 0.0;
    fprintf(stderr, "test_crdt_perf_gate: raw_ms =");
    for (int i = 0; i < TRIALS; i++)
        fprintf(stderr, " %.1f", trials_ms[i]);
    fputc('\n', stderr);
    double median = wl_perf_median_ms_inplace(trials_ms, (size_t)TRIALS);

    fprintf(stderr,
        "test_crdt_perf_gate: trials=%d workers=1\n"
        "  data_dir   = %s\n"
        "  warmup_ms  = %.1f\n"
        "  aggregate  = %" PRId64 " (diagnostic only)\n"
        "  result     = %" PRId64 " (expected %" PRId64 ")\n"
        "  iterations = %" PRIu32 "\n"
        "  mean_ms    = %.1f\n"
        "  stdev_ms   = %.2f (CoV %.3f%%)\n"
        "  median_ms  = %.1f (target %d)\n",
        TRIALS, data_dir,
        warmup_ms,
        last_aggregate,
        last_result, gold,
        last_iters, mean, stdev, cov * 100.0,
        median, WL_CRDT_PERF_GATE_TARGET_MS);

    if (cov > MAX_BASELINE_COV) {
        fprintf(stderr,
            "test_crdt_perf_gate: SKIP: baseline CoV %.3f%% exceeds %.1f%% "
            "ceiling; measurement too noisy to gate at %d ms\n",
            cov * 100.0, MAX_BASELINE_COV * 100.0,
            WL_CRDT_PERF_GATE_TARGET_MS);
        return SKIP_EXIT;
    }

    if (median > (double)WL_CRDT_PERF_GATE_TARGET_MS) {
        fprintf(stderr,
            "test_crdt_perf_gate: FAIL: median %.1f ms exceeds target %d ms "
            "(regression)\n",
            median, WL_CRDT_PERF_GATE_TARGET_MS);
        return 1;
    }

    puts("test_crdt_perf_gate OK");
    return 0;
}
