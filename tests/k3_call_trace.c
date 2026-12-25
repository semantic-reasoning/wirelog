/* Linked only by scripts/ci/check-k3-success.py. Keep consecutive EAGAIN
 * calls on the same thread connected. Candidate boundaries include even
 * rejected samples so this trace cannot grant any observation credit. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Standalone serial success histories only. A controller address denotes
 * one occurrence from publication to retirement, even if a private slot
 * repeatedly publishes id 1. Only its own accesses delimit its spans. */
typedef struct {
    const void *control;
    const char *issuer;
    unsigned long long id, last, peak, marks;
} wl_k3_attempt_t;

static _Thread_local struct {
    const void *root;
    wl_k3_attempt_t live[64], original, longest;
    unsigned active, issued;
    int fault;
    const char *api, *previous, *from, *to;
    unsigned long long total, gap, peak, prefix, marks, turns;
    unsigned depth;
    const char *rotation;
    unsigned long long before, after, identity, generation;
    int split;
    const char *crossing, *peak_crossing;
} trace;

void
wl_k3_enter(const char *api, const void *root)
{
    if (trace.depth++) return;
    if (trace.api && (strcmp(trace.api, api) || trace.root != root)) abort();
    trace.root = root;
    trace.fault = getenv("WL_K3_FAULT_TRACE") != NULL;
    trace.api = api;
    if (!trace.turns++) trace.previous = "entry";
}

static void
wl_k3_interval(wl_k3_attempt_t *a)
{
    unsigned long long interval = trace.total - a->last;
    if (interval > a->peak) a->peak = interval;
    a->last = trace.total;
}

void
wl_k3_access(const void *control)
{
    if (!trace.depth || trace.fault) return;
    for (unsigned i = 0; i < trace.active; ++i) {
        wl_k3_attempt_t *a = &trace.live[i];
        if (a->control != control) continue;
        wl_k3_interval(a);
        ++a->marks;
        return;
    }
}

void
wl_k3_publish(const void *control, unsigned long long id, const char *issuer)
{
    if (!trace.depth || trace.fault) return;
    for (unsigned i = 0; i < trace.active; ++i) {
        wl_k3_attempt_t *a = &trace.live[i];
        if (a->control != control) continue;
        if (id) abort();
        wl_k3_interval(a);
        if (control == trace.root) {
            if (trace.original.id) abort();
            trace.original = *a;
        } else if (a->peak > trace.longest.peak) trace.longest = *a;
        trace.live[i] = trace.live[--trace.active];
        return;
    }
    if (!id) return; /* Inactive initialization. */
    if (trace.active >= sizeof(trace.live) / sizeof(*trace.live)) abort();
    ++trace.issued;
    trace.live[trace.active++] = (wl_k3_attempt_t){
        control, issuer, id, trace.total, 0, 0
    };
}

void
wl_k3_count(unsigned amount, const char *name)
{
    if (!trace.depth) return;
    if (trace.gap <= 256 && trace.gap + amount > 256) {
        trace.crossing = name;
    }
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
wl_k3_switch(const char *site)
{
    if (!trace.depth) return;
    if (trace.rotation) abort();
    trace.rotation = site;
    trace.before = trace.gap;
}

void
wl_k3_swapped(int *marker)
{
    (void)marker;
    if (trace.rotation) trace.after = trace.gap;
}

void
wl_k3_boundary(const char *site, unsigned long long identity,
    unsigned long long generation)
{
    if (!trace.depth) return;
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
        fprintf(stderr, "SWAP %s %s %llu %llu %llu %s\n", trace.rotation,
            trace.previous, trace.before, trace.after - trace.before,
            trace.gap - trace.after, site);
        trace.rotation = NULL;
        trace.after = 0;
        trace.split = 0;
    }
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
        if (trace.active) abort();
        fprintf(stderr, "PAYER %s %u %llu %llu %llu %s %llu\n",
            trace.api, trace.issued, trace.original.id, trace.original.marks,
            trace.original.peak,
            trace.longest.issuer ? trace.longest.issuer : "-",
            trace.longest.peak);
    }
    memset(&trace, 0, sizeof(trace));
    return result;
}
