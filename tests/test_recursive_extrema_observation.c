/* A recursive writer must observe the controller that funds its SNAPSHOT. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/intern.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #x); abort(); } } while (0)

extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);
extern void (*wl_columnar_session_test_retirement_checkpoint)(
    wl_evaluation_control_t *, unsigned, unsigned, uint32_t, const col_rel_t *);
extern void (*wl_session_test_extrema_snapshot_observed)(const wl_session_t *,
    wl_evaluation_control_t *, uint64_t, bool);

extern int wl_columnar_session_test_main_view(const wl_col_session_t *,
    uint64_t [16]);
extern unsigned wl_columnar_session_test_main_role(const wl_col_session_t *);
extern int wl_columnar_session_test_retirement_view(const wl_col_session_t *,
    uint64_t [16]);

extern int wl_evaluation_control_test_active_consumed(wl_evaluation_control_t *,
    uint64_t, uint64_t *);

extern void (*wl_columnar_expr_test_checkpoint)(wl_evaluation_control_t *,
    unsigned, uint64_t, bool);

extern wl_evaluation_control_t *wl_session_test_extrema_host_native(
    const wl_session_t *, uint64_t *);

extern void (*wl_session_test_extrema_retirement_financial)(
    wl_evaluation_control_t *, uint64_t, wl_evaluation_control_t *, uint64_t);
typedef enum {
    STOP_SNAPSHOT_SOURCE,
    STOP_PUBLIC_ORIGINAL,
    STOP_PUBLIC_THEN_MAIN_SOURCE
} snapshot_stop_t;

typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *original, *stopped;
    uint64_t original_id, stopped_id, replacement_id;
    wl_evaluation_control_t *host_native;
    uint64_t host_native_id;
    bool require_host_native;
    snapshot_stop_t snapshot_stop;
    uint64_t stopped_consumed;
    unsigned actions, plus, minus, rows;
    unsigned retire_phase, contention, intern_phase;
    uint64_t first_grant;
    wl_columnar_source_access_reader_t reader;
    bool final_ready, exhaust_original;
    bool arm_snapshot, lexical, in_extrema, prefix, unretained_donor;
} observation_t;

static observation_t *current;
extern void (*wl_columnar_ops_test_reduce_attempt_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint64_t);

static void
action(wl_evaluation_control_t *control, unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index;
    (void)bindings;
    current->in_extrema = phase == 150;
    if (!current->in_extrema) return;
    CHECK(current->original == control);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    if (!current->actions) current->original_id = id;
    CHECK(id && id == current->original_id);
    ++current->actions;
    /* A newly entered extrema action must reach its own Source cut. */
    if (current->arm_snapshot &&
        !current->lexical) CHECK(current->actions == 1);
}

static void
stop_main_financier(wl_evaluation_control_t *source, uint64_t id,
    wl_evaluation_control_t *native, uint64_t native_id)
{
    observation_t *o = current;
    if (!o->actions || o->stopped_id) return;
    CHECK(source != native && native != o->original && source != o->original);
    CHECK(wl_evaluation_control_active_attempt_id(native) == native_id &&
        wl_evaluation_control_active_attempt_id(source) == id);
    CHECK(!wl_evaluation_control_test_active_consumed(source, id,
        &o->stopped_consumed));
    CHECK(!wl_evaluation_control_retain(source));
    o->stopped = source; o->stopped_id = id;
    o->host_native = native; o->host_native_id = native_id;
    wl_evaluation_control_request_cancel(source);
}

static void
outer(const wl_session_t *session, wl_evaluation_control_t *control,
    uint64_t id, bool replaced)
{
    observation_t *o = current;
    CHECK(session == o->session && control != o->original && id &&
        wl_evaluation_control_active_attempt_id(control) == id);
    if (o->require_host_native) {
        uint64_t native_id = 0;
        wl_evaluation_control_t *native = wl_session_test_extrema_host_native(
            session, &native_id);
        if (replaced) {
            CHECK(native && native == o->host_native &&
                native_id == o->host_native_id);
        } else if (!o->stopped_id) {
            if (!native) return;
            CHECK(native != control && native != o->original);
            o->host_native = native;
            o->host_native_id = native_id;
            o->original_id =
                wl_evaluation_control_active_attempt_id(o->original);
            CHECK(o->original_id);
        }
    }
    if (o->snapshot_stop != STOP_SNAPSHOT_SOURCE && o->actions) {
        if (!replaced) return;
        CHECK(o->snapshot_stop == STOP_PUBLIC_THEN_MAIN_SOURCE &&
            o->host_native &&
            wl_evaluation_control_active_attempt_id(o->host_native) ==
            o->host_native_id);
    }
    if (o->retire_phase && !replaced && !o->stopped) {
        uint64_t retire[16], main_view[16];
        wl_col_session_t *sess = COL_SESSION(o->session);
        if (wl_columnar_session_test_retirement_view(sess, retire) ||
            retire[3] != o->retire_phase) return;
        CHECK(!wl_columnar_session_test_main_view(sess, main_view));
        if (o->final_ready) {
            if (!main_view[0] || main_view[1] != 4 || !main_view[3] ||
                main_view[14] || wl_columnar_session_test_main_role(sess) != 2)
                return;
            CHECK(!retire[0]);
        } else if (main_view[0] || retire[0]) return;
        ++o->actions;
        o->original_id = wl_evaluation_control_active_attempt_id(o->original);
        CHECK(o->original_id);
        if (o->snapshot_stop != STOP_SNAPSHOT_SOURCE) {
            /* Public callers hold only the Original. The private financier
            * keeps its two exclusive references through its own FINISH. */
            wl_evaluation_control_request_cancel(o->original);
            return;
        }
    }
    if (replaced) {
        CHECK(o->stopped_id && !o->replacement_id &&
            (o->unretained_donor || (o->stopped && control != o->stopped)));
        uint64_t used = UINT64_MAX;
        CHECK(!wl_evaluation_control_test_active_consumed(control, id, &used) &&
            !used);
        o->replacement_id = id;
        if (o->unretained_donor) return;
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_active_attempt_id(o->stopped) &&
            !wl_evaluation_control_report(o->stopped, &report) &&
            report.attempt_id == o->stopped_id &&
            report.result == WL_EVALUATION_CONTROL_CANCELLED &&
            report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
            report.limit == 240 && report.consumed == o->stopped_consumed &&
            !report.cleanup_status);
    } else if ((o->actions || o->host_native_id) &&
        (!o->lexical || o->prefix) && !o->stopped_id){
        if (!o->unretained_donor) {
            CHECK(!wl_evaluation_control_retain(control));
            o->stopped = control;
        }
        o->stopped_id = id;
        wl_evaluation_control_request_cancel(control);
    }
}

static unsigned
bit(const int64_t *row, uint32_t width)
{
    CHECK(width == 2 && row[0] >= 1 && row[0] <= 3 &&
        (row[1] == -7 || row[1] == -2));
    return 1u << (unsigned)(2 * (row[0] - 1) + (row[1] == -2));
}

static void
collect(const char *name, const int64_t *row, uint32_t width, void *data)
{
    if (strcmp(name, "out")) return;
    unsigned *rows = data;
    unsigned mask = bit(row, width);
    CHECK(!(*rows & mask));
    *rows |= mask;
}

static void
delta(const char *name, const int64_t *row, uint32_t width, int32_t diff,
    void *data)
{
    observation_t *o = data;
    CHECK(diff == 1 || diff == -1);
    collect(name, row, width, diff == 1 ? &o->plus : &o->minus);
}

static int
step(wl_session_t *session)
{
    int rc;
    do {
        rc = wl_session_step(session);
    } while (rc == EAGAIN);
    return rc;
}

static void
check_route(bool snapshot, bool join, bool require_host_native)
{
    const char *src = join ?
        ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,v:int64)\n"
        ".decl reach(v:int64,x:int64)\n.decl out(x:int64,v:int64)\n"
        "edge(1,3). edge(2,3). seed(1,-7). seed(2,-2).\n"
        "reach(min(v),x) :- seed(x,v).\n"
        "reach(min(v),y) :- reach(v,x),edge(x,y).\n"
        "out(x,v) :- reach(v,x).\n" :
        ".decl seed(x:int64,v:int64)\n.decl reach(v:int64,x:int64)\n"
        ".decl out(x:int64,v:int64)\n"
        "seed(1,-7). seed(1,-2). seed(2,-2).\n"
        "reach(min(v),x) :- seed(x,v).\n"
        "reach(min(v),x) :- reach(v,x).\n"
        "out(x,v) :- reach(v,x).\n";
    wirelog_error_t err;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    observation_t o = {.arm_snapshot = snapshot && !require_host_native,
                       .require_host_native = require_host_native};
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    CHECK(!wl_evaluation_control_create(0, &o.original));
    opts.evaluation_control = o.original;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &opts, &o.session) && !wl_session_load_facts(o.session, program));
    wl_session_set_delta_cb(o.session, delta, &o);
    const unsigned before = join ? (1u | 8u | 16u) : 0;
    const unsigned after = join ? (8u | 32u) : (1u | 8u);
    if (join) {
        CHECK(!step(o.session) && o.plus == before && !o.minus);
        const int64_t winner[] = {1, -7};
        CHECK(!wl_session_remove(o.session, "seed", winner, 1, 2));
        o.plus = 0;
    }
    current = &o;
    wl_columnar_session_test_observed_transaction_checkpoint = action;
    int rc;
    if (snapshot) {
        wl_session_test_extrema_snapshot_observed = outer;
        rc = wl_session_snapshot(o.session, collect, &o.rows);
        wl_session_test_extrema_snapshot_observed = NULL;
        CHECK(o.stopped && o.replacement_id);
    } else {
        do {
            rc = wl_session_step(o.session);
            CHECK(rc == EAGAIN);
        } while (!o.actions);
        CHECK(wl_evaluation_control_active_attempt_id(o.original) ==
            o.original_id);
        /* Cancel between distinct calls while the writer has a private row. */
        wl_evaluation_control_request_cancel(o.original);
        unsigned previous_actions = o.actions;
        rc = step(o.session);
        CHECK(o.actions == previous_actions);
    }
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    current = NULL;
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && !o.rows && !o.plus &&
        !o.minus);
    wl_evaluation_control_report_t original;
    CHECK(!wl_evaluation_control_report(o.original, &original) &&
        original.attempt_id == o.original_id && original.result == rc &&
        !original.cleanup_status);
    const col_rel_t *published = session_find_rel(COL_SESSION(o.session),
            "out");
    CHECK(join ? (published && published->nrows == 3) :
        (!published || !published->nrows));
    for (uint32_t r = 0; published && r < published->nrows; ++r) {
        int64_t row[] = {published->columns[0][r], published->columns[1][r]};
        collect("out", row, 2, &o.rows);
    }
    CHECK(o.rows == before);
    o.rows = 0;
    CHECK(!wl_evaluation_control_reset(o.original));
    if (!snapshot) CHECK(!step(o.session));
    CHECK(!wl_session_snapshot(o.session, collect, &o.rows));
    CHECK(o.rows == after && o.plus == (after & ~before) &&
        o.minus == (before & ~after));
    o.rows = o.plus = o.minus = 0;
    CHECK(!step(o.session) && !wl_session_snapshot(o.session, collect,
        &o.rows));
    CHECK(o.rows == after && !o.plus && !o.minus);
    if (snapshot) {
        wl_evaluation_control_report_t frozen;
        CHECK(!wl_evaluation_control_report(o.stopped, &frozen) &&
            frozen.attempt_id == o.stopped_id && frozen.result == rc &&
            !frozen.consumed && !frozen.cleanup_status);
        wl_evaluation_control_release(o.stopped);
    }
    CHECK(!wl_session_try_destroy(&o.session));
    wl_evaluation_control_release(o.original);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
prefix_comparison(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress, bool failed)
{
    if (failed || !current->in_extrema || phase != 42) return;
    CHECK(current->original == control);
    if (progress == 1024) current->prefix = true;
    /* A cancelled lexical financier cannot advance another byte. */
    if (current->prefix) CHECK(progress <= 1024);
}

typedef struct {
    const wl_intern_t *intern;
    const char *high, *low;
    unsigned rows, events;
} labels_t;

static unsigned
label_bit(const char *name, const int64_t *row, uint32_t width,
    const labels_t *labels)
{
    if (strcmp(name, "out")) return 0;
    CHECK(width == 2 && row[1] >= 1 && row[1] <= 4);
    const char *value = wl_intern_reverse(labels->intern, row[0]);
    CHECK(value && !strcmp(value, row[1] <= 2 ? labels->high : labels->low));
    return 1u << (unsigned)(row[1] - 1);
}

static void
label_row(const char *name, const int64_t *row, uint32_t width, void *ctx)
{
    labels_t *labels = ctx;
    unsigned mask = label_bit(name, row, width, labels);
    CHECK(!(labels->rows & mask));
    labels->rows |= mask;
}

static void
label_delta(const char *name, const int64_t *row, uint32_t width, int32_t diff,
    void *ctx)
{
    labels_t *labels = ctx;
    unsigned mask = label_bit(name, row, width, labels);
    if (mask) CHECK(diff == 1 && !(labels->events & mask));
    labels->events |= mask;
}

static void
check_long_prefix(bool join)
{
    char high[4098], low[4098];
    memset(high, 's', sizeof(high) - 2);
    high[4096] = 'z'; high[4097] = '\0';
    memcpy(low, high, sizeof(low)); low[4096] = 'a';
    char src[9000];
    int n = snprintf(src, sizeof(src), join ?
            ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,v:symbol)\n"
            ".decl out(v:symbol,x:int64)\n"
            "edge(1,2). edge(2,3). edge(4,3). seed(1,\"%s\"). seed(4,\"%s\").\n"
            "out(min(v),x) :- seed(x,v).\n"
            "out(min(v),y) :- out(v,x),edge(x,y).\n" :
            ".decl leftseed(x:int64,v:symbol)\n.decl rightseed(x:int64,v:symbol)\n"
            ".decl out(v:symbol,x:int64)\n"
            "leftseed(3,\"%s\"). rightseed(3,\"%s\").\n"
            "out(min(v),x) :- leftseed(x,v).\n"
            "out(min(v),x) :- rightseed(x,v).\n"
            "out(min(v),x) :- out(v,x).\n", high, low);
    CHECK(n > 0 && (size_t)n < sizeof(src));
    wirelog_error_t err;
    wirelog_program_t *program = wirelog_parse_string(src, &err);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    observation_t o = {.arm_snapshot = true, .lexical = true};
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    CHECK(!wl_evaluation_control_create(0, &o.original));
    opts.evaluation_control = o.original;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &opts, &o.session) && !wl_session_load_facts(o.session, program));
    labels_t labels = {.intern = wirelog_program_get_intern(program),
                       .high = high, .low = low};
    wl_session_set_delta_cb(o.session, label_delta, &labels);
    current = &o;
    wl_columnar_session_test_observed_transaction_checkpoint = action;
    wl_columnar_expr_test_checkpoint = prefix_comparison;
    wl_session_test_extrema_snapshot_observed = outer;
    int rc = wl_session_snapshot(o.session, label_row, &labels);
    wl_session_test_extrema_snapshot_observed = NULL;
    wl_columnar_expr_test_checkpoint = NULL;
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    current = NULL;
    CHECK(o.prefix && o.stopped && o.replacement_id && !labels.rows &&
        !labels.events && rc == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!wl_evaluation_control_reset(o.original));
    unsigned expected = join ? 15u : 4u;
    CHECK(!wl_session_snapshot(o.session, label_row, &labels) &&
        labels.rows == expected && labels.events == expected);
    labels.rows = labels.events = 0;
    CHECK(!step(o.session) && !wl_session_snapshot(o.session, label_row,
        &labels) && labels.rows == expected && !labels.events);
    wl_evaluation_control_release(o.stopped);
    CHECK(!wl_session_try_destroy(&o.session));
    wl_evaluation_control_release(o.original);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
group_slot(wl_evaluation_control_t *control, unsigned phase, uint64_t slot)
{
    if (phase != 35) return;
    CHECK(current->original == control && !current->stopped);
    if (slot == 1) {
        ++current->actions;
        if (current->exhaust_original)
            CHECK(wl_evaluation_control_charge_attempt(control,
                wl_evaluation_control_active_attempt_id(control), UINT64_MAX) ==
                WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

static void
check_nonrecursive_sum(bool exhaust, bool unretained)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl seed(k:int64,v:int64)\n.decl out(k:int64,v:int64)\n"
        "seed(1,-3). seed(1,-4). seed(2,-2).\n"
        "out(k,sum(v)) :- seed(k,v).\n", &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    observation_t o = {.exhaust_original = exhaust,
                       .unretained_donor = unretained};
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    CHECK(!wl_evaluation_control_create(exhaust ? UINT64_C(10000000) : 0,
        &o.original));
    opts.evaluation_control = o.original;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &opts, &o.session) && !wl_session_load_facts(o.session, program));
    wl_session_set_delta_cb(o.session, delta, &o);
    current = &o;
    wl_columnar_ops_test_reduce_attempt_checkpoint = group_slot;
    if (!exhaust) wl_session_test_extrema_snapshot_observed = outer;
    int rc = wl_session_snapshot(o.session, collect, &o.rows);
    wl_session_test_extrema_snapshot_observed = NULL;
    wl_columnar_ops_test_reduce_attempt_checkpoint = NULL;
    current = NULL;
    CHECK(rc == (exhaust ? WL_EVALUATION_CONTROL_WORK_LIMIT :
        WL_EVALUATION_CONTROL_CANCELLED) && o.actions == 1 &&
        (!!o.stopped_id == !exhaust) && (!!o.replacement_id == !exhaust) &&
        !o.rows && !o.plus && !o.minus);
    CHECK(!wl_evaluation_control_reset(o.original));
    CHECK(!wl_session_snapshot(o.session, collect, &o.rows) &&
        o.rows == 9 && o.plus == 9 && !o.minus);
    wl_evaluation_control_release(o.stopped);
    CHECK(!wl_session_try_destroy(&o.session));
    wl_evaluation_control_release(o.original);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

/* Hold only the storage gate. The first descriptor-first attempt must leave
 * its descriptor unclaimed on return and preserve this real competing reader. */
static void
contend(wl_evaluation_control_t *grant, unsigned role, unsigned action,
    uint32_t index, const col_rel_t *target)
{
    (void)index;
    observation_t *o = current;
    if (!o->final_ready || o->contention == 2 || role != 2 || action != 8 ||
        !target) return;
    uint64_t retire[16];
    CHECK(!wl_columnar_session_test_retirement_view(COL_SESSION(o->session),
        retire));
    if (retire[3] != o->retire_phase || retire[13]) return;
    CHECK(!wl_columnar_source_access_gate_busy(&target->descriptor_access));
    uint64_t id = wl_evaluation_control_active_attempt_id(grant);
    CHECK(id && grant != o->original);
    if (!o->contention) {
        CHECK(!wl_columnar_source_access_reader_acquire(
                &((col_rel_t *)target)->source_access, &o->reader));
        o->first_grant = id;
    } else {
        CHECK(o->first_grant != id &&
            o->reader.owner == &target->source_access);
        CHECK(!wl_columnar_source_access_reader_release(&o->reader));
    }
    ++o->contention;
}

static void
crc_byte(wl_evaluation_control_t *control, unsigned phase, uint64_t progress,
    bool scalar)
{
    (void)scalar;
    if (phase != 25) return;
    CHECK(control == current->original && progress == 1 && !current->actions);
    ++current->actions;
}

static void
crc_row(const char *name, const int64_t *row, uint32_t width, void *data)
{
    if (strcmp(name, "out")) return;
    CHECK(width == 1 && row[0] == INT64_C(1696784233));
    ++*(unsigned *)data;
}

static void
check_crc_operand(void)
{
    wirelog_error_t err;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl seed(v:int64)\n.decl out(v:int64)\nseed(0).\n"
        "out(sum(crc32_ethernet(v))) :- seed(v).\n", &err);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    observation_t o = {0};
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    CHECK(!wl_evaluation_control_create(0, &o.original));
    opts.evaluation_control = o.original;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &opts, &o.session) && !wl_session_load_facts(o.session, program));
    current = &o;
    wl_columnar_expr_test_checkpoint = crc_byte;
    wl_session_test_extrema_snapshot_observed = outer;
    int rc = wl_session_snapshot(o.session, crc_row, &o.rows);
    wl_session_test_extrema_snapshot_observed = NULL;
    wl_columnar_expr_test_checkpoint = NULL;
    current = NULL;
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && o.actions == 1 &&
        !o.rows && o.stopped && o.replacement_id);
    CHECK(!wl_evaluation_control_reset(o.original));
    CHECK(!wl_session_snapshot(o.session, crc_row, &o.rows) && o.rows == 1);
    wl_evaluation_control_release(o.stopped);
    CHECK(!wl_session_try_destroy(&o.session));
    wl_evaluation_control_release(o.original);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

extern void (*wl_intern_control_test_checkpoint)(wl_evaluation_control_t *,
    unsigned, uint64_t);
static wl_columnar_memory_reservation_t intern_peer;
static void
intern_admitted(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    if (phase != current->intern_phase ||
        (phase == 8 && progress != 23)) return;
    CHECK(control == current->original && !current->actions);
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(
        COL_SESSION(current->session)->memory_governor);
    CHECK(wl_columnar_memory_reserve(governor, 31, &intern_peer));
    ++current->actions;
}

typedef struct {
    wl_intern_t *intern;
    unsigned rows;
} intern_result_t;

static void
intern_row(const char *name, const int64_t *row, uint32_t width, void *data)
{
    if (strcmp(name, "out")) return;
    intern_result_t *result = data;
    CHECK(width == 1 && !strcmp(wl_intern_reverse(result->intern, row[0]),
        "alpha!"));
    ++result->rows;
}

static void
check_intern_operand(unsigned phase)
{
    wirelog_error_t err;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl seed(v:symbol)\n.decl out(v:symbol)\nseed(\"alpha\").\n"
        "out(min(cat(v,\"!\"))) :- seed(v).\n", &err);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    observation_t o = {.intern_phase = phase};
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    wl_columnar_memory_resolution_t limit = {
        .budget_bytes = 16u << 20, .usable_bytes = 16u << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    opts.memory_governor = wl_columnar_memory_governor_ref_create(&limit);
    CHECK(opts.memory_governor && !wl_evaluation_control_create(0,
        &o.original));
    opts.evaluation_control = o.original;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &opts, &o.session) && !wl_session_load_facts(o.session, program));
    uint32_t first = wl_intern_count(plan->intern);
    if (phase == 8) {
        /* The next insertion must rehash 48 symbols into 128 slots. */
        CHECK(first < 48);
        for (uint32_t i = first; i < 48; ++i) {
            char symbol[32];
            snprintf(symbol, sizeof(symbol), "seed-%u", (unsigned)i);
            CHECK(wl_intern_put(plan->intern, symbol) == (int64_t)i);
        }
    }
    uint32_t initial_count = wl_intern_count(plan->intern);
    intern_result_t result = {.intern = plan->intern};
    current = &o;
    wl_columnar_memory_reservation_init(&intern_peer);
    wl_intern_control_test_checkpoint = intern_admitted;
    wl_session_test_extrema_snapshot_observed = outer;
    int rc = wl_session_snapshot(o.session, intern_row, &result);
    wl_session_test_extrema_snapshot_observed = NULL;
    wl_intern_control_test_checkpoint = NULL;
    current = NULL;
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && o.actions == 1 &&
        !result.rows && o.stopped && o.replacement_id &&
        wl_intern_get(plan->intern, "alpha!") < 0 &&
        wl_intern_count(plan->intern) == initial_count);
    CHECK(!wl_evaluation_control_reset(o.original));
    CHECK(!wl_session_snapshot(o.session, intern_row,
        &result) && result.rows == 1);
    CHECK(wl_intern_count(plan->intern) == initial_count + 1);
    if (phase == 8) {
        for (uint32_t i = first; i < 48; ++i) {
            char symbol[32];
            snprintf(symbol, sizeof(symbol), "seed-%u", (unsigned)i);
            CHECK(wl_intern_get(plan->intern, symbol) == (int64_t)i);
        }
    }
    wl_evaluation_control_release(o.stopped);
    CHECK(!wl_session_try_destroy(&o.session));
    wl_evaluation_control_release(o.original);
    wl_plan_free(plan);
    wirelog_program_free(program);
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(opts.memory_governor);
    CHECK(wl_columnar_memory_reserved(governor) == 31 &&
        wl_columnar_memory_rollback(&intern_peer) &&
        !wl_columnar_memory_reserved(governor));
    wl_columnar_memory_governor_ref_release(opts.memory_governor);
}

static void
check_retire(unsigned phase, bool final_ready, bool step_stop,
    snapshot_stop_t snapshot_stop)
{
    const char *source = phase == 151 ?
        ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,v:int64)\n"
        ".decl reach(v:int64,x:int64)\n.decl out(x:int64,v:int64)\n"
        "edge(1,3). edge(2,3). seed(1,-7). seed(2,-2).\n"
        "reach(min(v),x) :- seed(x,v).\n"
        "reach(min(v),y) :- reach(v,x),edge(x,y).\nout(x,v) :- reach(v,x).\n" :
        ".decl edge(x:int64,y:int64)\n.decl seed(x:int64,v:int64)\n"
        ".decl out(x:int64,v:int64)\nedge(1,3). edge(2,3).\n"
        "reach(min(v),x) :- seed(x,v).\n"
        "reach(min(v),y) :- reach(v,x),edge(x,y).\nout(x,v) :- reach(v,x).\n";
    wirelog_error_t err;
    wirelog_program_t *program = wirelog_parse_string(source, &err);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    observation_t o = {.retire_phase = phase, .final_ready = final_ready,
                       .snapshot_stop = snapshot_stop};
    wl_session_options_t opts;
    wl_session_options_init(&opts);
    CHECK(!wl_evaluation_control_create(0, &o.original));
    opts.evaluation_control = o.original;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &opts, &o.session) && !wl_session_load_facts(o.session, program));
    wl_session_set_delta_cb(o.session, delta, &o);
    current = &o;
    wl_columnar_session_test_retirement_checkpoint = contend;
    int rc;
    if (step_stop) {
        for (;;) {
            rc = wl_session_step(o.session);
            CHECK(rc == EAGAIN);
            uint64_t retire[16], main_view[16];
            wl_col_session_t *sess = COL_SESSION(o.session);
            CHECK(!wl_columnar_session_test_retirement_view(sess, retire));
            if (retire[3] != phase) continue;
            CHECK(!wl_columnar_session_test_main_view(sess, main_view));
            if (!main_view[0] || main_view[1] != 4 || !main_view[3] ||
                main_view[14] || wl_columnar_session_test_main_role(sess) != 2)
                continue;
            CHECK(!retire[0] && !o.actions && o.contention == 2);
            o.original_id = wl_evaluation_control_active_attempt_id(o.original);
            CHECK(o.original_id);
            ++o.actions;
            wl_evaluation_control_request_cancel(o.original);
            break;
        }
        rc = step(o.session);
    } else {
        if (snapshot_stop == STOP_PUBLIC_THEN_MAIN_SOURCE)
            wl_session_test_extrema_retirement_financial = stop_main_financier;
        wl_session_test_extrema_snapshot_observed = outer;
        rc = wl_session_snapshot(o.session, collect, &o.rows);
        wl_session_test_extrema_snapshot_observed = NULL;
        wl_session_test_extrema_retirement_financial = NULL;
    }
    wl_columnar_session_test_retirement_checkpoint = NULL;
    current = NULL;
    CHECK(o.contention == (final_ready ? 2u : 0u));
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && o.actions == 1 &&
        !o.rows && !o.plus && !o.minus);
    if (step_stop ||
        snapshot_stop == STOP_PUBLIC_ORIGINAL) CHECK(!o.stopped &&
            !o.replacement_id);
    else CHECK(o.stopped && o.replacement_id);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(o.original, &report) &&
        report.attempt_id == o.original_id && report.result == rc &&
        !report.cleanup_status);
    CHECK(!wl_evaluation_control_reset(o.original));
    if (step_stop) CHECK(!step(o.session));
    unsigned expected = phase == 151 ? 25u : 0u;
    CHECK(!wl_session_snapshot(o.session, collect, &o.rows) &&
        o.rows == expected && o.plus == expected && !o.minus);
    o.rows = o.plus = 0;
    if (phase == 152) {
        const int64_t inserted[] = {1, -7};
        CHECK(!wl_session_insert(o.session, "seed", inserted, 1, 2));
        expected = 17;
    }
    CHECK(!step(o.session) && !wl_session_snapshot(o.session, collect, &o.rows)
        && o.rows == expected && o.plus == (phase == 152 ? 17u : 0u) &&
        !o.minus);
    wl_evaluation_control_release(o.stopped);
    CHECK(!wl_session_try_destroy(&o.session));
    wl_evaluation_control_release(o.original);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

/* The retirement peer must be the generation born at the registered Native
 * REBEGIN. A callable control with the same numeric id grants no authority. */
static void
check_retirement_grant_lineage(void)
{
    int owner = 0, other = 0;
    wl_evaluation_control_source_bank_t *bank = NULL;
    wl_evaluation_control_t *native = NULL, *original = NULL;
    CHECK(!wl_evaluation_control_source_bank_create(&bank));
    CHECK(!wl_evaluation_control_create(0, &native));
    CHECK(!wl_evaluation_control_create(0, &original));
    CHECK(!wl_evaluation_control_attach(native, &owner));
    CHECK(!wl_evaluation_control_attach(original, &other));
    CHECK(!wl_evaluation_control_begin(native, &owner));
    CHECK(!wl_evaluation_control_begin(original, &other));
    uint64_t old = wl_evaluation_control_active_attempt_id(native);
    uint64_t id = wl_evaluation_control_active_attempt_id(original);
    CHECK(!wl_evaluation_control_finish(native, &owner, 0, 0));
    wl_evaluation_control_extrema_bank_t lease = {0};
    const wl_evaluation_control_source_status_attempt_t idle = {original,
                                                                &other, 0};
    wl_evaluation_control_extrema_bank_begin(&lease, bank, &idle, true, NULL,
        0);
    CHECK(!lease.bank);
    const wl_evaluation_control_source_status_attempt_t attempt = {original,
                                                                   &other, id};
    wl_evaluation_control_extrema_bank_begin(&lease, bank, &attempt, true,
        native, 0);
    CHECK(lease.bank == bank && !lease.native);
    wl_evaluation_control_extrema_grant_t grant;
    CHECK(!wl_evaluation_control_extrema_retirement_grant_begin(&grant, native,
        &owner, old, original, id));
    wl_evaluation_control_attempt_begin_result_t next =
        wl_evaluation_control_extrema_retirement_rebegin(native, &owner,
            wl_evaluation_control_identity(native), old, 256, original, id);
    CHECK(!next.protocol && next.attempt_id != old);
    CHECK(!wl_evaluation_control_extrema_retirement_grant_begin(&grant, native,
        &other, next.attempt_id, original, id));
    CHECK(!wl_evaluation_control_extrema_retirement_grant_begin(&grant, native,
        &owner, old, original, id));
    CHECK(!wl_evaluation_control_extrema_retirement_grant_begin(&grant, native,
        &owner, next.attempt_id, original, id + 1));
    CHECK(wl_evaluation_control_extrema_retirement_grant_begin(&grant, native,
        &owner, next.attempt_id, original, id));
    CHECK(!wl_evaluation_control_extrema_grant_charge(native, next.attempt_id,
        9));
    wl_evaluation_control_extrema_grant_end(&grant);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_extrema_retirement_finish(native, &owner,
        next.attempt_id, &report));
    CHECK(report.attempt_id == next.attempt_id && report.consumed == 9 &&
        !lease.native);
    CHECK(!wl_evaluation_control_extrema_retirement_grant_begin(&grant, native,
        &owner, next.attempt_id, original, id));
    wl_evaluation_control_extrema_bank_end(&lease);
    CHECK(!wl_evaluation_control_finish(original, &other, 0, 0));
    CHECK(!wl_evaluation_control_report(original, &report) && !report.consumed);
    CHECK(!wl_evaluation_control_detach(native, &owner));
    CHECK(!wl_evaluation_control_detach(original, &other));
    wl_evaluation_control_release(native);
    wl_evaluation_control_release(original);
    CHECK(!wl_evaluation_control_source_bank_destroy(&bank));
}

/* A Native loan is synchronous and exclusive. A caller with a different
 * handle or ID cannot use it. The public Original may finish and rebegin
 * while the loan exists; a late cleanup still belongs to its old ID. */
static void
check_gateway_source_lifetime(void)
{
    int public_owner = 0;
    wl_evaluation_control_t *original = NULL;
    wl_session_source_finance_t source = {0};
    CHECK(!wl_evaluation_control_create(0, &original));
    CHECK(!wl_evaluation_control_attach(original, &public_owner));
    CHECK(!wl_evaluation_control_begin(original, &public_owner));
    uint64_t id = wl_evaluation_control_active_attempt_id(original);
    CHECK(!wl_evaluation_control_create(0, &source.control));
    CHECK(!wl_evaluation_control_attach(source.control, &source));
    CHECK(!wl_evaluation_control_begin(source.control, &source));
    source.id = wl_evaluation_control_active_attempt_id(source.control);
    wl_evaluation_control_extrema_bridge_t bridge = {
        .original = original, .original_id = id, .source = &source.control,
        .id = &source.id, .owner = &source
    };
    CHECK(!wl_evaluation_control_extrema_bridge_exchange(&bridge));
    CHECK(wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(!wl_evaluation_control_extrema_bridge_cut(original, id + 1));
    CHECK(!wl_evaluation_control_extrema_bridge_cut(source.control, id));
    wl_evaluation_control_extrema_bridge_t foreign = bridge;
    foreign.owner = &public_owner;
    CHECK(wl_evaluation_control_extrema_bridge_exchange(&foreign) == &bridge);
    CHECK(!wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(wl_evaluation_control_extrema_bridge_exchange(&bridge) == &foreign);
    /* A saved id without a Source allocation is not a live bridge. */
    wl_evaluation_control_t *absent = NULL;
    wl_evaluation_control_extrema_bridge_t vacant = bridge;
    vacant.source = &absent;
    CHECK(wl_evaluation_control_extrema_bridge_exchange(&vacant) == &bridge);
    CHECK(!wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(wl_evaluation_control_extrema_bridge_exchange(&bridge) == &vacant);
    CHECK(wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(!wl_evaluation_control_finish(source.control, &source, 0, 0));
    CHECK(!wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(!wl_evaluation_control_begin(source.control, &source));
    CHECK(!wl_evaluation_control_extrema_bridge_cut(original, id));
    source.id = wl_evaluation_control_active_attempt_id(source.control);
    CHECK(wl_evaluation_control_extrema_bridge_cut(original, id));
    uint64_t previous = source.id;
    CHECK(wl_evaluation_control_begin_record(source.control, &source,
        &source.id) == EBUSY);
    CHECK(source.id == previous);
    CHECK(!wl_evaluation_control_finish(source.control, &source, 0, 0));
    CHECK(!wl_evaluation_control_begin_record(source.control, &source,
        &source.id));
    CHECK(source.id > previous);
    CHECK(wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(wl_evaluation_control_extrema_bridge_exchange(NULL) == &bridge);
    CHECK(!wl_evaluation_control_extrema_bridge_cut(original, id));
    CHECK(!wl_evaluation_control_finish(source.control, &source, 0, 0));
    CHECK(!wl_evaluation_control_detach(source.control, &source));
    wl_evaluation_control_release(source.control);
    CHECK(!wl_evaluation_control_finish(original, &public_owner, 0, 0));
    CHECK(!wl_evaluation_control_detach(original, &public_owner));
    wl_evaluation_control_release(original);
}

static void
check_cleanup_grant_lifetime(void)
{
    int owner = 0, foreign = 0;
    wl_evaluation_control_t *native = NULL, *original = NULL;
    CHECK(!wl_evaluation_control_create(0, &native));
    CHECK(!wl_evaluation_control_create(0, &original));
    CHECK(!wl_evaluation_control_attach(native, &owner));
    CHECK(!wl_evaluation_control_attach(original, &foreign));
    CHECK(!wl_evaluation_control_begin(native, &owner));
    CHECK(!wl_evaluation_control_begin(original, &foreign));
    uint64_t id = wl_evaluation_control_active_attempt_id(native);
    uint64_t saved = wl_evaluation_control_active_attempt_id(original);
    wl_evaluation_control_extrema_grant_t loan;
    CHECK(!wl_evaluation_control_extrema_grant_begin(&loan, native, &foreign,
        id, original, saved));
    CHECK(!wl_evaluation_control_extrema_grant_begin(&loan, native, &owner,
        id + 1, original, saved));
    CHECK(wl_evaluation_control_extrema_grant_begin(&loan, native, &owner,
        id, original, saved));
    loan.original = original;
    loan.original_id = saved;
    CHECK(!wl_evaluation_control_extrema_grant_cut(original, saved));
    CHECK(!wl_evaluation_control_extrema_grant_cut(native, id + 1));
    CHECK(wl_evaluation_control_extrema_grant_cut(native, id));
    wl_evaluation_control_t *old = NULL, *fresh = NULL;
    CHECK(!wl_evaluation_control_create(0, &old));
    CHECK(!wl_evaluation_control_create(0, &fresh));
    CHECK(!wl_evaluation_control_attach(old, &loan));
    CHECK(!wl_evaluation_control_attach(fresh, &loan));
    CHECK(!wl_evaluation_control_begin(old, &loan));
    wl_evaluation_control_t *binding = old;
    uint64_t financial_id = wl_evaluation_control_active_attempt_id(old);
    /* Model a previously sealed donor, then let the same production host
     * handoff follow its actual binding. No test reference survives release. */
    loan.financial = old;
    loan.financial_id = financial_id;
    wl_evaluation_control_extrema_grant_follow(&loan, &binding);
    CHECK(!loan.financial && !loan.financial_id);
    CHECK(wl_evaluation_control_extrema_grant_cut(native, id));
    binding = NULL;
    CHECK(!wl_evaluation_control_finish(old, &loan, 0, 0));
    CHECK(!wl_evaluation_control_detach(old, &loan));
    wl_evaluation_control_release(old);
    CHECK(wl_evaluation_control_extrema_grant_cut(native, id));
    CHECK(!wl_evaluation_control_begin(fresh, &loan));
    binding = fresh;
    CHECK(wl_evaluation_control_active_attempt_id(fresh));
    CHECK(wl_evaluation_control_extrema_grant_cut(native, id));
    CHECK(!wl_evaluation_control_finish(original, &foreign, 0, 0));
    CHECK(!wl_evaluation_control_begin(original, &foreign));
    uint64_t successor = wl_evaluation_control_active_attempt_id(original);
    CHECK(successor != saved);
    CHECK(wl_evaluation_control_extrema_grant_cut(native, id));
    CHECK(!wl_evaluation_control_charge_attempt(original, successor, 3));
    wl_evaluation_control_extrema_grant_end(&loan);
    CHECK(!wl_evaluation_control_finish(fresh, &loan, 0, 0));
    CHECK(!wl_evaluation_control_detach(fresh, &loan));
    wl_evaluation_control_release(fresh);
    CHECK(!wl_evaluation_control_extrema_grant_cut(native, id));
    CHECK(!wl_evaluation_control_finish(native, &owner, 0, 0));
    CHECK(!wl_evaluation_control_finish(original, &foreign, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(original,
        &report) && report.consumed == 3);
    CHECK(!wl_evaluation_control_report(native, &report) && !report.consumed);
    CHECK(!wl_evaluation_control_detach(native, &owner));
    CHECK(!wl_evaluation_control_detach(original, &foreign));
    wl_evaluation_control_release(native);
    wl_evaluation_control_release(original);
}

int
main(void)
{
    check_retirement_grant_lineage();
    check_gateway_source_lifetime();
    check_cleanup_grant_lifetime();
    check_retire(151, false, false, STOP_SNAPSHOT_SOURCE);
    check_retire(151, false, false, STOP_PUBLIC_ORIGINAL);
    check_retire(151, true, false, STOP_SNAPSHOT_SOURCE);
    check_retire(151, true, false, STOP_PUBLIC_ORIGINAL);
    check_retire(151, true, true, STOP_SNAPSHOT_SOURCE);
    check_retire(152, false, false, STOP_SNAPSHOT_SOURCE);
    check_retire(152, false, false, STOP_PUBLIC_ORIGINAL);
    check_retire(152, false, false, STOP_PUBLIC_THEN_MAIN_SOURCE);
    check_retire(152, true, false, STOP_SNAPSHOT_SOURCE);
    check_retire(152, true, false, STOP_PUBLIC_ORIGINAL);
    check_retire(152, true, true, STOP_SNAPSHOT_SOURCE);
    check_nonrecursive_sum(false, false);
    check_nonrecursive_sum(false, true);
    check_nonrecursive_sum(true, false);
    check_crc_operand();
    check_intern_operand(5);
    check_intern_operand(8);
    check_route(true, true, true);
    check_route(true, true, false);
    check_route(false, true, false);
    check_route(true, false, false);
    check_long_prefix(true);
    check_long_prefix(false);
    return 0;
}
