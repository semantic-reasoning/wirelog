/* Failure-injection coverage for issue #1418 public result admission, the
 * empty relations of #2514, and the error a refused admission reports
 * (#2525). */

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include "wirelog/columnar/memory_governor.h"
#include "wirelog/io/io_adapter.h"
#include "wirelog/wirelog.h"

void *__real_malloc(size_t size);
void *__real_calloc(size_t count, size_t size);
void *__real_realloc(void *ptr, size_t size);
wl_columnar_memory_admission_status_t
__real_wl_columnar_memory_reserve_checked(
    wl_columnar_memory_governor_t *governor, uint64_t bytes,
    wl_columnar_memory_reservation_t *reservation);

static long fail_at = -1;
static long allocation_calls;
static long deny_at = -1;
static long reserve_calls;
/* Report the denied call as a budget denial instead of the overflow it is. */
static bool deny_as_budget;

void *
__wrap_malloc(size_t size)
{
    if (allocation_calls++ == fail_at)
        return NULL;
    return __real_malloc(size);
}

void *
__wrap_calloc(size_t count, size_t size)
{
    if (allocation_calls++ == fail_at)
        return NULL;
    return __real_calloc(count, size);
}

void *
__wrap_realloc(void *ptr, size_t size)
{
    if (allocation_calls++ == fail_at)
        return NULL;
    return __real_realloc(ptr, size);
}

/* A denied call asks the governor for more than any budget holds, so the
 * refusal is its own.  The governor calls that an overflow; with
 * deny_as_budget it is reported as the denial an exhausted budget gives,
 * with the reservation left released either way. */
wl_columnar_memory_admission_status_t
__wrap_wl_columnar_memory_reserve_checked(
    wl_columnar_memory_governor_t *governor, uint64_t bytes,
    wl_columnar_memory_reservation_t *reservation)
{
    if (reserve_calls++ != deny_at)
        return __real_wl_columnar_memory_reserve_checked(governor, bytes,
                   reservation);
    wl_columnar_memory_admission_status_t status
        = __real_wl_columnar_memory_reserve_checked(governor, UINT64_MAX,
            reservation);
    if (deny_as_budget && status != WL_COLUMNAR_MEMORY_ADMISSION_OK
        && status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY)
        return WL_COLUMNAR_MEMORY_ADMISSION_DENIED;
    return status;
}

/* One relation with a row and nine without.  The nine outgrow the first
 * relation table, so adding them covers its growth, the names and the type
 * arrays. */
static const char *const empty_names[] = {
    "e0", "e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8",
};
#define EMPTY_COUNT (sizeof(empty_names) / sizeof(empty_names[0]))
#define EMPTY_HEAD(name) \
        ".decl " name "(x: int64, y: float)\n" \
        name "(X, Y) :- n(X, Y), X > 5.\n"

static int
check_denied(wirelog_executor_t *executor, const char *what, long call,
    wirelog_error_t expected)
{
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    allocation_calls = 0;
    reserve_calls = 0;
    wirelog_result_t *result = wirelog_evaluate(executor, &error);
    if (!result && error == expected)
        return 0;
    fprintf(stderr, "%s %ld: result=%d error=%d\n", what, call,
        result != NULL, (int)error);
    wirelog_result_free(result);
    return 1;
}

static int
test_empty_relation_denial(void)
{
    static const char source[] =
        ".decl n(x: int64, y: float)\nn(1, 2.5).\n"
        ".decl p(x: int64, y: float)\np(X, Y) :- n(X, Y).\n"
        EMPTY_HEAD("e0") EMPTY_HEAD("e1") EMPTY_HEAD("e2")
        EMPTY_HEAD("e3") EMPTY_HEAD("e4") EMPTY_HEAD("e5")
        EMPTY_HEAD("e6") EMPTY_HEAD("e7") EMPTY_HEAD("e8");

    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wirelog_executor_t *executor
        = program ? wirelog_executor_create(program, &error) : NULL;
    int failures = 1;
    if (!executor)
        goto done;

    /* Evaluated twice: the first run also allocates for the evaluation
     * itself, and the second, with nothing new to evaluate, allocates for
     * the result. */
    wirelog_result_free(wirelog_evaluate(executor, &error));
    allocation_calls = 0;
    reserve_calls = 0;
    wirelog_result_t *clean = wirelog_evaluate(executor, &error);
    long allocations = allocation_calls;
    long reservations = reserve_calls;
    bool complete = clean && error == WIRELOG_OK;
    wirelog_result_free(clean);
    /* Every empty relation has at least a name to allocate and admit. */
    if (!complete || allocations < (long)EMPTY_COUNT
        || reservations < (long)EMPTY_COUNT) {
        fprintf(stderr, "clean run: complete=%d allocations=%ld "
            "reservations=%ld\n", complete, allocations, reservations);
        goto done;
    }

    failures = 0;
    for (fail_at = 0; fail_at < allocations; fail_at++)
        failures += check_denied(executor, "allocation", fail_at,
                WIRELOG_ERR_MEMORY);
    fail_at = -1;
    /* A request the governor cannot represent is a memory error; a budget
     * that refuses one is a budget error (#2525). */
    for (deny_at = 0; deny_at < reservations; deny_at++)
        failures += check_denied(executor, "overflowing reservation",
                deny_at, WIRELOG_ERR_MEMORY);
    deny_as_budget = true;
    for (deny_at = 0; deny_at < reservations; deny_at++)
        failures += check_denied(executor, "denied reservation", deny_at,
                WIRELOG_ERR_MEMORY_BUDGET);
    deny_as_budget = false;
    deny_at = -1;

    /* Nothing stays denied: a clean run still has every relation. */
    wirelog_result_t *after = wirelog_evaluate(executor, &error);
    for (size_t i = 0; i < EMPTY_COUNT; i++)
        if (!wirelog_result_write_csv(after, empty_names[i], "/dev/null",
            &error)) {
            fprintf(stderr, "%s is missing after the sweep\n",
                empty_names[i]);
            failures++;
        }
    if (wirelog_result_relation_cardinality(after, "p") != 1)
        failures++;
    wirelog_result_free(after);

done:
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    return failures;
}

static int
read_no_rows(wirelog_io_ctx_t *ctx, int64_t **out_data, uint32_t *out_nrows,
    void *user_data)
{
    (void)ctx;
    (void)user_data;
    *out_data = NULL;
    *out_nrows = 0;
    return 0;
}

/* Nothing is wrong with this input, so no allocation that fails while an
 * executor loads it is an I/O error (#2525). */
static int
test_input_context_denial(void)
{
    static const wirelog_io_adapter_t adapter = {
        .abi_version = WIRELOG_IO_ABI_VERSION,
        .scheme = "norows2525",
        .description = "no rows",
        .read = read_no_rows,
    };
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl e(x: int64)\n.input e(io=\"norows2525\")\n"
        ".decl p(x: int64)\np(X) :- e(X).\n", &error);
    int failures = 0;
    if (!program || wirelog_io_register_adapter(&adapter) != 0) {
        wirelog_program_free(program);
        return 1;
    }
    for (fail_at = 0;; fail_at++) {
        allocation_calls = 0;
        error = WIRELOG_ERR_UNKNOWN;
        wirelog_executor_t *executor = wirelog_executor_create(program,
                &error);
        bool reached = allocation_calls > fail_at;
        wirelog_executor_free(executor);
        if (!executor && error == WIRELOG_ERR_IO) {
            fprintf(stderr, "executor allocation %ld: error=%d\n", fail_at,
                (int)error);
            failures++;
        }
        if (!reached) {
            failures += executor == NULL;
            break;
        }
    }
    fail_at = -1;
    (void)wirelog_io_unregister_adapter("norows2525");
    wirelog_program_free(program);
    return failures;
}

int
main(void)
{
    const char *source =
        ".decl edge(x:int32,y:int32)\n"
        ".decl path(x:int32,y:int32)\n"
        "edge(1,2).\n"
        "edge(2,3).\n"
        "edge(3,4).\n"
        "edge(4,5).\n"
        "edge(5,6).\n"
        "edge(6,7).\n"
        "edge(7,8).\n"
        "edge(8,9).\n"
        "edge(9,10).\n"
        "edge(10,11).\n"
        "edge(11,12).\n"
        "edge(12,13).\n"
        "edge(13,14).\n"
        "edge(14,15).\n"
        "edge(15,16).\n"
        "edge(16,17).\n"
        "edge(17,18).\n"
        "edge(18,19).\n"
        "edge(19,20).\n"
        "edge(20,21).\n"
        "edge(21,22).\n"
        "edge(22,23).\n"
        "edge(23,24).\n"
        "edge(24,25).\n"
        "edge(25,26).\n"
        "edge(26,27).\n"
        "edge(27,28).\n"
        "edge(28,29).\n"
        "edge(29,30).\n"
        "edge(30,31).\n"
        "edge(31,32).\n"
        "edge(32,33).\n"
        "path(X,Y) :- edge(X,Y).\n";
    wirelog_error_t error = WIRELOG_ERR_UNKNOWN;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wirelog_executor_t *executor;

    if (!program || error != WIRELOG_OK)
        return 1;
    executor = wirelog_executor_create(program, &error);
    if (!executor || error != WIRELOG_OK) {
        wirelog_program_free(program);
        return 1;
    }

    /* Each injected failure must either be reported or leave a complete,
     * valid result.  In particular, no allocation failure may be returned as
     * a successful result with truncated rows. */
    for (fail_at = 0; fail_at < 256; fail_at++) {
        wirelog_result_t *result;
        allocation_calls = 0;
        error = WIRELOG_ERR_UNKNOWN;
        result = wirelog_evaluate(executor, &error);
        if (!result) {
            if (error != WIRELOG_ERR_MEMORY && error != WIRELOG_ERR_EXEC)
                goto fail;
            continue;
        }
        if (error != WIRELOG_OK
            || wirelog_result_relation_cardinality(result, "path") != 32) {
            wirelog_result_free(result);
            goto fail;
        }
        wirelog_result_free(result);
    }

    fail_at = -1;
    allocation_calls = 0;
    error = WIRELOG_ERR_UNKNOWN;
    wirelog_result_t *result = wirelog_evaluate(executor, &error);
    if (!result || error != WIRELOG_OK
        || wirelog_result_relation_cardinality(result, "path") != 32) {
        wirelog_result_free(result);
        goto fail;
    }
    wirelog_result_free(result);
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    if (test_empty_relation_denial() != 0
        || test_input_context_denial() != 0)
        return 1;
    puts("test_wirelog_result_oom: OK");
    return 0;

fail:
    wirelog_executor_free(executor);
    wirelog_program_free(program);
    return 1;
}
