/* Linked only by scripts/ci/check-k3-success.py. Keep consecutive EAGAIN
 * calls on the same thread connected. Candidate boundaries include even
 * rejected samples so this trace cannot grant any observation credit. */
#include <errno.h>
#include <limits.h>
#include <stdbool.h>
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
    unsigned long long amount, last_debit, upper_start;
    /* O + one private, O + multiple private. Never move the amounts
     * across a new publication, even if key and generation repeat. */
    struct {
        unsigned long long observed, stores, paid;
    } mixed[2];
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
    wl_k3_units_t lifecycle_key;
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
    wl_k3_units_t carry[2], observed[2][3], stores[2][3], paid[2][3];
    wl_k3_units_t excess, intervals, covered, entry_before, entry_after;
    wl_k3_units_t extra, expanded_work, expanded_peak, expanded_excess;
    wl_k3_units_t linked_gap, linked_peak, linked_intervals, retired_marks;
    /* Never cut a connected span on an overlapping BEGIN or FINISH.
     * Keep work without a published controller in the whole-call clock. */
    wl_k3_units_t connected, live_peak, vacant, vacant_gap, exposed;
    wl_k3_units_t joined, joined_peak, overlaps;
    const char *entry_site;
    struct {
        const void *receipt, *host, *output;
        wl_k3_units_t original, launch, before_seal, ack, before_ack;
        unsigned phase, delta, retired;
    } batch;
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

/* Independent source envelope. An occurrence of a full expression is
 * counted once in work. To cover arbitrary operand order around cuts,
 * repeat the envelope after an access. On resumption include the
 * suspended expression except for a proven completed call front.
 * A replay cannot pay for work and never enters the receipt ledger. */
static _Thread_local struct {
    wl_k3_units_t clock, gap, work, replay, peak, excess, spans;
    wl_k3_units_t owner_peak, owner_intervals;
    unsigned depth;
    struct {
        wl_k3_units_t amount, since, spent;
    } frames[1024];
} upper;

/* Endpoints are values. The live array moves entries on retirement and
 * an address and generation may be reused by another BANK publication. */
typedef struct {
    const char *site, *issuer;
    wl_k3_units_t key, generation, serial;
} wl_k3_endpoint_t;

static _Thread_local struct {
    wl_k3_endpoint_t previous, start, end;
    wl_k3_units_t peak, position, same, changed, outer;
    wl_k3_units_t wide_same, wide_changed, wide_outer;
    int enabled;
} witness;

static void
wl_k3_witness(const char *site, const wl_k3_attempt_t *a)
{
    wl_k3_endpoint_t end = { site, "-", 0, 0, 0 };
    if (a) {
        end.issuer = a->issuer;
        end.key = a->key;
        end.generation = a->id;
        end.serial = a->serial;
    }
    int wide = upper.gap > 256;
    if (!a || !witness.previous.serial) {
        ++witness.outer;
        witness.wide_outer += wide;
    } else if (a->serial != witness.previous.serial) {
        ++witness.changed;
        witness.wide_changed += wide;
    } else {
        ++witness.same;
        witness.wide_same += wide;
    }
    if (upper.gap > witness.peak) {
        witness.peak = upper.gap;
        witness.position = upper.spans + 1;
        witness.start = witness.previous;
        witness.end = end;
    }
    witness.previous = end;
    if (a) return;
    if (witness.peak != upper.peak || strcmp(site, "return")) abort();
    fprintf(stderr, "SPAN %s %llu %llu %llu %llu %llu %llu %llu %llu",
        trace.api, witness.peak, witness.position, witness.same,
        witness.changed, witness.outer, witness.wide_same,
        witness.wide_changed, witness.wide_outer);
    const wl_k3_endpoint_t *edges[] = { &witness.start, &witness.end };
    for (unsigned i = 0; i < 2; ++i) {
        const wl_k3_endpoint_t *e = edges[i];
        fprintf(stderr, " %s %s %llu %llu %llu", e->site, e->issuer,
            e->key, e->generation, e->serial);
    }
    fputc('\n', stderr);
    memset(&witness, 0, sizeof(witness));
}

void
wl_k3_upper_push(void)
{
    if (upper.depth == 1024) abort();
    upper.frames[upper.depth].amount = upper.frames[upper.depth].spent = 0;
    upper.frames[upper.depth].since = upper.clock;
    ++upper.depth;
}

static void
wl_k3_upper_add(wl_k3_units_t amount, bool replay)
{
    if (amount > ULLONG_MAX - upper.work - upper.replay) abort();
    if (replay) upper.replay += amount;
    else upper.work += amount;
    upper.gap += amount;
    if (upper.gap > upper.peak) upper.peak = upper.gap;
}

void
wl_k3_upper_price(wl_k3_units_t amount, const char *fn, unsigned site,
    wl_k3_units_t spent)
{
    if (!trace.depth || trace.fault) return;
    if (!upper.depth || !amount || spent > amount) {
        fprintf(stderr, "unpriced expression in %s at byte %u\n", fn, site);
        abort();
    }
    unsigned i = upper.depth - 1;
    upper.frames[i].amount = amount;
    upper.frames[i].spent = spent;
    upper.frames[i].since = upper.clock;
    wl_k3_upper_add(amount, false);
}

int
wl_k3_upper_arm(wl_k3_units_t yes, wl_k3_units_t no, int predicate)
{
    if (trace.depth && !trace.fault) {
        if (!upper.depth) abort();
        wl_k3_units_t amount = predicate ? yes : no;
        wl_k3_upper_add(amount, false);
        upper.frames[upper.depth - 1].amount += amount;
    }
    return predicate;
}

static void
wl_k3_upper_resume(bool returned)
{
    if (!upper.depth || !trace.depth || trace.fault) return;
    unsigned i = upper.depth - 1;
    if (upper.frames[i].since != upper.clock) {
        upper.frames[i].since = upper.clock;
        /* A direct boundary occurs before its operation. Only an actual
         * child return proves that the one call front was consumed. */
        wl_k3_units_t spent = returned ? upper.frames[i].spent : 0;
        wl_k3_upper_add(upper.frames[i].amount - spent, true);
    }
}

void
wl_k3_upper_pop(unsigned *unused)
{
    (void)unused;
    if (!upper.depth) abort();
    --upper.depth;
    wl_k3_upper_resume(true);
}

static void
wl_k3_upper_split(bool done)
{
    if (++upper.clock == 0) abort();
    ++upper.spans;
    if (upper.gap > 256) ++upper.excess;
    upper.gap = 0;
    if (!done) {
        wl_k3_upper_resume(false);
        return;
    }
    if (upper.spans != trace.linked_intervals ||
        upper.owner_intervals != trace.retired_marks + trace.issued) abort();
    fprintf(stderr, "UPPER %s %llu %llu %llu %llu %llu %llu %llu\n",
        trace.api, upper.spans, upper.work, upper.replay, upper.peak,
        upper.excess, upper.owner_intervals, upper.owner_peak);
    upper.spans = upper.work = upper.replay = upper.peak = upper.excess = 0;
    upper.owner_intervals = upper.owner_peak = 0;
}

void
wl_k3_enter(const char *api, const void *root)
{
    if (trace.depth++) return;
    if (trace.api && (strcmp(trace.api, api) || trace.root != root)) abort();
    ++ledger.turn;
    trace.root = root;
    trace.fault = getenv("WL_K3_FAULT_TRACE") != NULL;
    trace.api = api;
    if (!trace.turns++) {
        trace.previous = "entry";
        if (!trace.fault && getenv("WL_K3_ROUTE_WITNESS")) {
            witness.enabled = 1;
            witness.previous.site = "entry";
            witness.previous.issuer = "-";
        }
    }
}

static void
wl_k3_interval(wl_k3_attempt_t *a)
{
    unsigned long long interval = ledger.clock - a->last;
    if (interval > a->terminal) a->terminal = interval;
    if (interval > a->peak) a->peak = interval;
    a->last = ledger.clock;
    if (!trace.fault) {
        wl_k3_units_t now = upper.work + upper.replay;
        if (now < a->upper_start) abort();
        wl_k3_units_t span = now - a->upper_start;
        if (span > upper.owner_peak) upper.owner_peak = span;
        ++upper.owner_intervals;
        a->upper_start = now;
    }
}

/* A change of membership ends a disjoint slice. It never ends a
 * surviving attempt's independent observation interval. */
static void
wl_k3_slice(wl_k3_attempt_t *endpoint)
{
    unsigned root = 0;
    for (unsigned i = 0; i < ledger.active; ++i)
        if (ledger.live[i].control == trace.root) root = 1;
    unsigned other = ledger.active - root;
    unsigned bucket = 3 * root + (other > 2 ? 2 : other);
    wl_k3_units_t span = trace.total - trace.from_tick;
    /* Independently sum the disjoint slices up to each access. A
     * membership change can join two nonempty slices even if a longer
     * single slice elsewhere dominates the final maximum. */
    if (!trace.fault) {
        if (bucket) {
            if (span && trace.joined) ++trace.overlaps;
            trace.joined += span;
            if (trace.joined > trace.joined_peak)
                trace.joined_peak = trace.joined;
        } else if (span) trace.joined = 0;
        if (trace.joined != trace.connected ||
            trace.joined_peak != trace.live_peak) abort();
        if (endpoint) trace.joined = 0;
    }
    if (!trace.fault && bucket >= 4) {
        /* An observation names its own occurrence. A membership edge
         * alone cannot assign the preceding work to a payer. */
        if (endpoint) endpoint->mixed[bucket - 4].observed += span;
        else trace.carry[bucket - 4] += span;
    }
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
        wl_k3_slice(a);
        trace.connected = 0;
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
        if (ledger.active >= 2) {
            for (unsigned j = 0; j < ledger.active; ++j)
                if (ledger.live[j].control == trace.root) {
                    unsigned k = ledger.active > 2;
                    ++a->mixed[k].stores;
                    a->mixed[k].paid += amount;
                    break;
                }
        }
        a->last_debit = amount;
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
        for (unsigned k = 0; k < 2; ++k) {
            trace.observed[k][role] += a->mixed[k].observed;
            trace.stores[k][role] += a->mixed[k].stores;
            trace.paid[k][role] += a->mixed[k].paid;
        }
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
        trace.retired_marks += a->marks;
        wl_k3_slice(NULL);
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
        /* Follow the actual allocation across the two public calls.
         * A duplicate BANK debit or a terminal action is not this payer. */
        if (!trace.fault && !strcmp(trace.api, "wl_session_create_with_options")
            && !strcmp(a->issuer,
            "wl_evaluation_control_lexical_finance_fresh_birth_try")) {
            if (ledger.lifecycle_key || a->id != 1 || a->amount != 10 ||
                a->payments != 1 || !a->marks || a->peak > 256) abort();
            ledger.lifecycle_key = a->key;
        } else if (!trace.fault && ledger.lifecycle_key == a->key) {
            if (strcmp(trace.api, "wl_session_try_destroy") ||
                strcmp(a->issuer,
                "wl_evaluation_control_private_financier_rebegin_mode") ||
                a->id != 2 || a->amount != 10 || a->payments != 1 ||
                !a->marks || a->peak > 256) abort();
            ledger.lifecycle_key = 0;
        }
        if (a->terminal_reads) {
            /* Extra reads on a different occurrence cannot replace a
             * missing one on this deterministic success path. */
            unsigned expected = !strcmp(trace.api, "wl_session_step") ?
                (trace.batch.phase == 7 ? 93 : 83) :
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
    wl_k3_slice(NULL);
    if ((trace.rotation && trace.after) || trace.recovery_pending) {
        if (trace.next_key) abort();
        trace.next_birth = ledger.clock;
        trace.next_key = key;
        trace.next_id = id;
    }
    ++trace.issued;
    ledger.live[ledger.active++] = (wl_k3_attempt_t){
        .control = control, .issuer = issuer, .key = key, .id = id,
        /* Include the entire open interval on publication. A different
         * controller's observation never restarts this occurrence. */
        .upper_start = upper.work + upper.replay - upper.gap,
        .serial = ++ledger.serial, .last = ledger.clock
    };
}

/* These events come from the production caller and the actual receipt
* and host writes. Keep the same Original across every parked turn. */
static wl_k3_attempt_t *
wl_k3_live(const void *control, wl_k3_units_t id)
{
    for (unsigned i = 0; i < ledger.active; ++i)
        if (ledger.live[i].control == control && ledger.live[i].id == id)
            return &ledger.live[i];
    abort();
}

void
wl_k3_launch(const void *receipt, const void *host, const void *owner,
    wl_k3_units_t generation, const void *funding, wl_k3_units_t id)
{
    if (!trace.depth || trace.fault) return;
    wl_k3_attempt_t *launch = wl_k3_live(funding, id);
    if (trace.batch.phase || owner != trace.root || owner == funding ||
        !receipt || !host || !launch->amount) abort();
    trace.batch.receipt = receipt;
    trace.batch.host = host;
    trace.batch.original = wl_k3_live(owner, generation)->serial;
    trace.batch.launch = launch->serial;
    trace.batch.phase = 1;
}

void
wl_k3_host(const void *receipt, const void *host, int valid)
{
    if (!trace.depth || trace.fault) return;
    if (!valid || trace.batch.phase != 5 || receipt != trace.batch.receipt ||
        host != trace.batch.host || trace.batch.retired++) abort();
}

/* Snapshot the ACK payer before the actual charge. A previous debit
 * of the same size must not discharge this receipt. */
void
wl_k3_ack_open(const void *receipt, const void *host, const void *control,
    wl_k3_units_t id)
{
    if (!trace.depth || trace.fault) return;
    if (trace.batch.phase != 6 || receipt != trace.batch.receipt ||
        host != trace.batch.host || control == trace.root) abort();
    wl_k3_attempt_t *payer = wl_k3_live(control, id);
    trace.batch.ack = payer->serial;
    trace.batch.before_ack = payer->amount;
}

/* 1 launch, 2 register, 3 HEAD, 4 SEAL, 5 precommit, 6 published, 7 ACK. */
void
wl_k3_unary(unsigned phase, const void *receipt, const void *host,
    const void *control, wl_k3_units_t id, const void *output, int delta,
    int valid)
{
    if (!trace.depth || trace.fault) return;
    if (!valid || phase != trace.batch.phase + 1 ||
        trace.batch.receipt != receipt) abort();
    wl_k3_attempt_t *a = wl_k3_live(control, id);
    if (phase == 6 && trace.batch.retired != 1) abort();
    if (phase == 7) {
        if (a->serial != trace.batch.ack || a->last_debit != 192 ||
            a->amount != trace.batch.before_ack + 192 || host) abort();
    } else {
        if (host != trace.batch.host) abort();
        if (phase == 2) {
            if (a->serial != trace.batch.launch) abort();
        } else {
            if (a->serial != trace.batch.original || !output) abort();
            if (phase == 3) {
                trace.batch.delta = delta;
                trace.batch.output = output;
            } else if (output != trace.batch.output ||
                (unsigned)delta != trace.batch.delta) abort();
            if (phase == 4) trace.batch.before_seal = a->amount;
            if (phase == 5 &&
                (a->last_debit != 128 ||
                a->amount != trace.batch.before_seal + 128)) abort();
        }
    }
    trace.batch.phase = phase;
}

/* Additional mandatory work shares all boundaries with the historical
 * probe. Neither clock supplies credit against an owner's obligation. */
void
wl_k3_extra(unsigned amount)
{
    if (trace.depth && !trace.fault) {
        if (amount > ULLONG_MAX - trace.extra) abort();
        trace.extra += amount;
    }
}

void
wl_k3_count(unsigned amount, const char *name)
{
    if (!trace.depth) return;
    if (trace.gap <= 256 && trace.gap + amount > 256) {
        trace.crossing = name;
        if (!trace.marks) {
            trace.entry_site = name;
            trace.entry_before = trace.gap;
            trace.entry_after = trace.gap + amount;
        }
    }
    if (!trace.fault && amount) {
        if (ledger.active) {
            trace.connected += amount;
            if (trace.connected > trace.live_peak)
                trace.live_peak = trace.connected;
        } else {
            trace.connected = 0;
            trace.vacant += amount;
            trace.vacant_gap += amount;
        }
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
            trace.access->id != trace.next_id) abort();
        /* Require both the publication read and the original held read
         * on this occurrence, retaining the full birth-to-held prefix. */
        if (trace.recovery_pending == 1) {
            if (strcmp(site, "wl_evaluation_control_begin_record/atomic"))
                abort();
            trace.recovery_pending = 2;
        } else {
            if (strcmp(site, "wl_evaluation_control_held_progress/atomic"))
                abort();
            fprintf(stderr, "RECOVERY %llu %llu %llu\n", trace.next_key,
                trace.next_id, ledger.clock - trace.next_birth);
            trace.recovery_pending = 0;
        }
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
    if (witness.enabled && (trace.access || !strcmp(site, "return")))
        wl_k3_witness(site, trace.access);
    int linked = trace.access != NULL;
    trace.access = NULL;
    if (!trace.marks++) trace.prefix = trace.gap;
    trace.covered += trace.gap;
    ++trace.intervals;
    if (!trace.fault) {
        if (trace.extra > ULLONG_MAX - trace.gap) abort();
        wl_k3_units_t expanded = trace.gap + trace.extra;
        if (expanded > ULLONG_MAX - trace.expanded_work) abort();
        trace.expanded_work += expanded;
        /* Only an access matched to a live occurrence can split this
         * second history. Keep zero-work stores, unmatched candidates
         * and all intervening vacant work until that access or return.
         * The gap is a suffix of the overflow-checked expanded total. */
        trace.linked_gap += expanded;
        if (linked || !strcmp(site, "return")) {
            if (trace.linked_gap > trace.linked_peak)
                trace.linked_peak = trace.linked_gap;
            trace.linked_gap = 0;
            ++trace.linked_intervals;
            wl_k3_upper_split(!strcmp(site, "return"));
        }
        if (expanded > trace.expanded_peak) trace.expanded_peak = expanded;
        if (expanded > 256) ++trace.expanded_excess;
        trace.extra = 0;
    }
    if (trace.gap > 256) {
        ++trace.excess;
        if (trace.vacant_gap) ++trace.exposed;
    }
    trace.vacant_gap = 0;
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
        if (ledger.active || (!!ledger.lifecycle_key ==
            !strcmp(trace.api, "wl_session_try_destroy"))) abort();
        wl_k3_slice(NULL);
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
        if (trace.batch.phase && trace.batch.phase != 7) abort();
        fprintf(stderr,
            "BOUND %s %llu %llu %llu %llu %llu %s %llu %llu %llu %llu %llu %u %u\n",
            trace.api, trace.intervals, trace.covered, trace.excess,
            trace.entry_before, trace.entry_after,
            trace.entry_site ? trace.entry_site : "-",
            trace.live_peak, trace.vacant, trace.exposed,
            trace.joined_peak, trace.overlaps, trace.batch.phase,
            trace.batch.delta);
        for (unsigned k = 0; k < 2; ++k) {
            fprintf(stderr, "MIX %s %llu %u %llu", trace.api,
                ledger.serial, k, trace.carry[k]);
            for (unsigned j = 0; j < 3; ++j)
                fprintf(stderr, " %llu %llu %llu", trace.observed[k][j],
                    trace.stores[k][j], trace.paid[k][j]);
            fputc('\n', stderr);
        }
        fprintf(stderr, "BOOK %s %llu", trace.api, ledger.serial);
        for (unsigned i = 0; i < 3; ++i)
            fprintf(stderr, " %llu %llu %llu %llu %llu",
                trace.receipt[i].closed, trace.receipt[i].empty,
                trace.receipt[i].stores, trace.receipt[i].paid,
                trace.receipt[i].reported);
        fputc('\n', stderr);
        /* Reconcile the return and each matched access independently
         * of where the expanded interval accumulator was reset. */
        if (trace.linked_gap ||
            trace.linked_intervals != trace.retired_marks + 1) abort();
        fprintf(stderr, "EXPANDED %s %llu %llu %llu %llu %llu %llu\n",
            trace.api, trace.intervals, trace.expanded_work,
            trace.expanded_peak, trace.expanded_excess,
            trace.linked_intervals, trace.linked_peak);
    }
    if (trace.recovery_pending) abort();
    memset(&trace, 0, sizeof(trace));
    return result;
}
