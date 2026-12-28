/* Linked only by scripts/ci/check-k3-success.py. Keep consecutive EAGAIN
 * calls on the same thread connected. Candidate boundaries include even
 * rejected samples so this trace cannot grant any observation credit. */
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Standalone serial success histories only. A controller address denotes
 * one occurrence from publication to retirement, even if a private slot
 * repeatedly publishes id 1. Only its own accesses delimit its spans. */
typedef struct {
    const void *control;
    const char *issuer;
    unsigned long long key, id, serial, last, peak, marks, terminal, payments;
    unsigned long long amount;
    int reconciled;
    unsigned terminal_reads;
} wl_k3_attempt_t;

/* The public diagnostic resets its CALL at a terminal return. In fault
* builds the measurement is per invocation, but a parked grant can outlive
* that invocation. Keep its actual occurrence on this actor's clock. */
typedef unsigned long long wl_k3_units_t;
static _Thread_local struct {
    wl_k3_attempt_t live[64];
    unsigned active;
    wl_k3_units_t clock, serial, turn;
    struct {
        wl_k3_units_t key, id, serial, tail, ended, terminal, payments;
    } retired[32];
    unsigned cursor;
} ledger;

static _Thread_local struct {
    const void *root;
    wl_k3_attempt_t original, longest;
    unsigned issued, action, exchanged;
    struct {
        wl_k3_units_t closed, empty, stores, paid, reported;
    } receipt[3];
    wl_k3_attempt_t *access, *pending;
    wl_k3_units_t terminals, samples, longest_terminal;
    wl_k3_units_t next_birth, next_key, next_id;
    wl_k3_units_t from_tick, work[6], high[6], switch_at;
    int fault;
    const char *api, *previous, *from, *to;
    unsigned long long total, gap, peak, prefix, marks, turns;
    unsigned depth;
    const char *rotation;
    unsigned long long before, after, identity, generation;
    int split;
    /* A live Original closes the swap before the recovery grant exists.
    * Independently retain the next opening through its first sample. */
    int recovery_pending;
    const char *crossing, *peak_crossing;
} trace;

void
wl_k3_enter(const char *api, const void *root)
{
    if (trace.depth++) return;
    if (trace.api && (strcmp(trace.api, api) || trace.root != root)) abort();
    ++ledger.turn;
    trace.root = root;
    trace.fault = getenv("WL_K3_FAULT_TRACE") != NULL;
    trace.api = api;
    if (!trace.turns++) trace.previous = "entry";
}

static void
wl_k3_interval(wl_k3_attempt_t *a)
{
    unsigned long long interval = ledger.clock - a->last;
    if (interval > a->terminal) a->terminal = interval;
    if (interval > a->peak) a->peak = interval;
    a->last = ledger.clock;
}

/* A change of membership ends a disjoint slice. It never ends a
 * surviving attempt's independent observation interval. */
static void
wl_k3_slice(void)
{
    unsigned root = 0;
    for (unsigned i = 0; i < ledger.active; ++i)
        if (ledger.live[i].control == trace.root) root = 1;
    unsigned other = ledger.active - root;
    unsigned bucket = 3 * root + (other > 2 ? 2 : other);
    wl_k3_units_t span = trace.total - trace.from_tick;
    trace.work[bucket] += span;
    if (span > trace.high[bucket]) trace.high[bucket] = span;
    trace.from_tick = trace.total;
}

/* Check the actual registered occurrence even across other controllers'
 * accesses, reentry and a recycled numeric attempt ID. */
void
wl_k3_terminal(const void *control, wl_k3_units_t allocation, wl_k3_units_t id)
{
    if (!trace.depth || trace.fault) return;
    if (trace.pending || control == trace.root) abort();
    for (unsigned i = 0; i < ledger.active; ++i) {
        wl_k3_attempt_t *a = &ledger.live[i];
        if (a->control != control) continue;
        if (a->key != allocation || a->id != id || a->reconciled) abort();
        if (!a->terminal_reads) ++trace.terminals;
        trace.pending = a;
        return;
    }
    abort();
}

void
wl_k3_access(const void *control)
{
    if (!trace.depth) return;
    for (unsigned i = 0; i < ledger.active; ++i) {
        wl_k3_attempt_t *a = &ledger.live[i];
        if (a->control != control) continue;
        wl_k3_slice();
        wl_k3_interval(a);
        trace.access = a;
        ++a->marks;
        return;
    }
}

/* No test receipt hooks in the production build. Reconcile the actual
 * scalar stores against the report before the atomic ID is cleared.
 * Never read report fields on inactive initialization. */
int
wl_k3_reporting(const void *control)
{
    if (trace.depth && !trace.fault)
        for (unsigned i = 0; i < ledger.active; ++i)
            if (ledger.live[i].control == control) return 1;
    return 0;
}

void
wl_k3_payment(const void *control, wl_k3_units_t key, wl_k3_units_t id,
    wl_k3_units_t before, wl_k3_units_t amount)
{
    if (!trace.depth || trace.fault || !amount) return;
    for (unsigned i = 0; i < ledger.active; ++i) {
        wl_k3_attempt_t *a = &ledger.live[i];
        if (a->control != control) continue;
        if (a->key != key || a->id != id || a->amount != before ||
            a->reconciled || amount > ULLONG_MAX - before) abort();
        a->amount += amount;
        ++a->payments;
        return;
    }
    abort();
}

void
wl_k3_report(const void *control, wl_k3_units_t key, wl_k3_units_t id,
    wl_k3_units_t consumed, wl_k3_units_t reported_id,
    wl_k3_units_t reported, wl_k3_units_t limit, int bank)
{
    for (unsigned i = 0; i < ledger.active; ++i) {
        wl_k3_attempt_t *a = &ledger.live[i];
        if (a->control != control) continue;
        if (a->key != key || a->id != id || a->reconciled ||
            reported_id != id || consumed != a->amount ||
            reported != consumed || (limit && reported > limit)) abort();
        unsigned role = control == trace.root ? 0 : bank ? 1 : 2;
        if (reported > ULLONG_MAX - trace.receipt[role].reported ||
            a->payments > ULLONG_MAX - trace.receipt[role].stores) abort();
        ++trace.receipt[role].closed;
        if (!reported) ++trace.receipt[role].empty;
        trace.receipt[role].stores += a->payments;
        trace.receipt[role].paid += a->amount;
        trace.receipt[role].reported += reported;
        a->reconciled = 1;
        return;
    }
    abort();
}

void
wl_k3_publish(const void *control, wl_k3_units_t key, wl_k3_units_t id,
    const char *issuer)
{
    if (!trace.depth) return;
    /* A publication can move or recycle the pending ledger slot. */
    if (trace.pending) abort();
    for (unsigned i = 0; i < ledger.active; ++i) {
        wl_k3_attempt_t *a = &ledger.live[i];
        if (id && key == a->key) abort();
        if (a->control != control) continue;
        if (id || (!trace.fault && !a->reconciled)) abort();
        wl_k3_slice();
        if (trace.fault && a->id >= ULLONG_MAX - 6) {
            unsigned j = ledger.cursor++ % 32;
            ledger.retired[j].key = a->key;
            ledger.retired[j].id = a->id;
            ledger.retired[j].serial = a->serial;
            ledger.retired[j].tail = ledger.clock - a->last;
            ledger.retired[j].ended = ledger.clock;
            ledger.retired[j].payments = a->payments;
            ledger.retired[j].terminal = a->terminal > ledger.retired[j].tail ?
                a->terminal : ledger.retired[j].tail;
        }
        wl_k3_interval(a);
        if (a->terminal_reads) {
            /* Extra reads on a different occurrence cannot replace a
             * missing one on this deterministic success path. */
            unsigned expected = !strcmp(trace.api, "wl_session_step") ? 83 :
                !strcmp(trace.api, "wl_session_try_destroy") ? 39 : 0;
            if (a->terminal_reads != expected || a->amount != 128 ||
                a->payments != 1) abort();
            if (a->peak > trace.longest_terminal)
                trace.longest_terminal = a->peak;
        }
        if (control == trace.root) {
            if (!trace.fault && trace.original.id) abort();
            trace.original = *a;
        } else if (a->peak > trace.longest.peak) trace.longest = *a;
        ledger.live[i] = ledger.live[--ledger.active];
        return;
    }
    if (!id) return; /* Inactive initialization. */
    if (!key ||
        ledger.active >= sizeof(ledger.live) / sizeof(*ledger.live)) abort();
    wl_k3_slice();
    if ((trace.rotation && trace.after) || trace.recovery_pending) {
        if (trace.next_key) abort();
        trace.next_birth = ledger.clock;
        trace.next_key = key;
        trace.next_id = id;
    }
    ++trace.issued;
    ledger.live[ledger.active++] = (wl_k3_attempt_t){
        control, issuer, key, id, ++ledger.serial, ledger.clock, 0, 0, 0, 0, 0,
        0, 0
    };
}

void
wl_k3_count(unsigned amount, const char *name)
{
    if (!trace.depth) return;
    if (trace.gap <= 256 && trace.gap + amount > 256) {
        trace.crossing = name;
    }
    ledger.clock += amount;
    trace.total += amount;
    trace.gap += amount;
}

void
wl_k3_change(void)
{
    trace.identity = 0;
    trace.generation = 0;
}

void
wl_k3_switch(const char *site, unsigned action)
{
    if (!trace.depth) return;
    if (trace.rotation || trace.recovery_pending) abort();
    trace.action = action;
    trace.next_key = trace.next_id = trace.next_birth = 0;
    trace.switch_at = ledger.clock;
    trace.rotation = site;
    trace.before = trace.gap;
}

/* Called at the real slot assignment, after both exclusivity checks.
 * A completed generation may be recycled. Consume its most recent
 * retirement exactly once, never an equal ID on a different allocation. */
void
wl_k3_exchange(wl_k3_units_t old, wl_k3_units_t next, wl_k3_units_t id,
    wl_k3_units_t consumed, wl_k3_units_t limit, wl_k3_units_t frame)
{
    if (!trace.rotation) return;
    if (trace.exchanged++ || !old || !next || old == next) abort();
    unsigned root = 0, held = 0;
    for (unsigned i = 0; i < ledger.active; ++i) {
        wl_k3_attempt_t *a = &ledger.live[i];
        if (a->key == old || a->key == next) abort();
        if (a->control == trace.root) {
            root = 1;
            if (!strcmp(trace.rotation,
                "wl_session_source_join_original_rotate")
                && frame != a->key) abort();
        }
        if (a->key == frame && frame == trace.identity &&
            a->id == trace.generation) held = 1;
    }
    if (!!frame != held) abort();
    for (unsigned k = 1; k <= 32; ++k) {
        unsigned j = (ledger.cursor - k) % 32;
        if (ledger.retired[j].key != old) continue;
        if (ledger.retired[j].id != id || !ledger.retired[j].serial ||
            ledger.retired[j].ended > trace.switch_at) abort();
        fprintf(stderr,
            "OWNER %s %llu %u %llu %llu %llu %llu %llu %llu %llu %llu %u %u %llu %llu %llu\n",
            trace.rotation, ledger.turn, trace.action, old, next, id,
            ledger.retired[j].serial, consumed, limit, ledger.retired[j].tail,
            trace.switch_at - ledger.retired[j].ended, root,
            ledger.active - root, frame, ledger.retired[j].terminal,
            ledger.retired[j].payments);
        ledger.retired[j].serial = 0;
        return;
    }
    abort();
}

void
wl_k3_swapped(int *marker)
{
    (void)marker;
    if (trace.rotation) {
        if (trace.exchanged != 1) abort();
        trace.exchanged = 0;
        trace.after = trace.gap;
    }
}

void
wl_k3_boundary(const char *site, unsigned long long identity,
    unsigned long long generation)
{
    if (!trace.depth) return;
    if (trace.pending) {
        if (trace.pending != trace.access || trace.pending->key != identity ||
            trace.pending->id != generation ||
            strcmp(site, "wl_evaluation_control_held_progress/atomic")) abort();
        ++trace.pending->terminal_reads;
        ++trace.samples;
        trace.pending = NULL;
    }
    if (trace.fault && trace.access && trace.access->id == ULLONG_MAX) {
        /* Starting at the actual positive payment (or the last ACK poll
         * before an unpaid close), retain all gaps until retirement. */
        if (!strcmp(site, "wl_evaluation_control_charge_locked/store")) {
            trace.access->terminal = 0;
            ++trace.access->payments;
        } else if (!trace.access->payments &&
            !strcmp(site, "wl_evaluation_control_private_source_sample/atomic"))
            trace.access->terminal = 0;
    }
    if (trace.recovery_pending && trace.next_key) {
        if (!trace.access || trace.access->key != trace.next_key ||
            trace.access->id != trace.next_id ||
            strcmp(site, "wl_evaluation_control_held_progress/atomic"))
            abort();
        fprintf(stderr, "RECOVERY %llu %llu %llu\n", trace.next_key,
            trace.next_id, ledger.clock - trace.next_birth);
        trace.recovery_pending = 0;
    }
    if (trace.rotation && (!trace.after || trace.split) &&
        (!identity || !generation || trace.identity != identity ||
        trace.generation != generation)) abort();
    if (trace.rotation && !trace.after) {
        /* The recovery exchange has a live frame sample inside it.
         * Preserve both connected pieces, including their outer ends. */
        if (trace.split || trace.gap <= trace.before) abort();
        fprintf(stderr, "HEAD %s %s %llu %llu 0 %s\n", trace.rotation,
            trace.previous, trace.before, trace.gap - trace.before, site);
        trace.before = 0;
        trace.split = 1;
    } else if (trace.rotation) {
        if (trace.after < trace.before) abort();
        if (trace.next_key && (!trace.access ||
            trace.access->key != trace.next_key ||
            trace.access->id != trace.next_id))
            abort();
        fprintf(stderr, "NEXT %llu %llu %llu\n", trace.next_key, trace.next_id,
            trace.next_key ? ledger.clock - trace.next_birth : 0);
        fprintf(stderr, "SWAP %s %s %llu %llu %llu %s\n", trace.rotation,
            trace.previous, trace.before, trace.after - trace.before,
            trace.gap - trace.after, site);
        if (trace.action == 4 &&
            !strcmp(trace.rotation, "wl_session_source_join_original_rotate"))
            trace.recovery_pending = 1;
        trace.rotation = NULL;
        trace.after = 0;
        trace.split = 0;
    }
    trace.access = NULL;
    if (!trace.marks++) trace.prefix = trace.gap;
    if (trace.gap >= trace.peak) {
        trace.peak = trace.gap;
        trace.peak_crossing = trace.crossing;
        trace.from = trace.previous;
        trace.to = site;
    }
    trace.crossing = NULL;
    trace.identity = identity;
    trace.generation = generation;
    trace.previous = site;
    trace.gap = 0;
}

int
wl_k3_leave(int result)
{
    if (!trace.depth) abort();
    if (trace.depth > 1 || (result == EAGAIN && !getenv("WL_K3_FAULT_TRACE"))) {
        --trace.depth;
        return result;
    }
    unsigned long long suffix = trace.gap;
    wl_k3_boundary("return", 0, 0);
    fprintf(stderr, "CALL %s %d %llu %llu %llu %llu %llu %llu %s %s %s\n",
        trace.api, result, trace.turns, trace.marks - 1, trace.total,
        trace.prefix, trace.peak, suffix, trace.from, trace.to,
        trace.peak_crossing ? trace.peak_crossing : "-");
    if (!trace.fault) {
        if (ledger.active) abort();
        wl_k3_slice();
        fprintf(stderr, "PAYER %s %u %llu %llu %llu %s %llu %llu %llu %llu\n",
            trace.api, trace.issued, trace.original.id, trace.original.marks,
            trace.original.peak,
            trace.longest.issuer ? trace.longest.issuer : "-",
            trace.longest.peak, trace.terminals, trace.samples,
            trace.longest_terminal);
        fprintf(stderr, "LIVE %s %llu", trace.api, ledger.serial);
        for (unsigned i = 0; i < 6; ++i)
            fprintf(stderr, " %llu %llu", trace.work[i], trace.high[i]);
        fputc('\n', stderr);
        fprintf(stderr, "BOOK %s %llu", trace.api, ledger.serial);
        for (unsigned i = 0; i < 3; ++i)
            fprintf(stderr, " %llu %llu %llu %llu %llu",
                trace.receipt[i].closed, trace.receipt[i].empty,
                trace.receipt[i].stores, trace.receipt[i].paid,
                trace.receipt[i].reported);
        fputc('\n', stderr);
    }
    if (trace.recovery_pending) abort();
    memset(&trace, 0, sizeof(trace));
    return result;
}
