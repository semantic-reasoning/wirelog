/* Linked only by scripts/ci/check-k3-success.py. Keep consecutive EAGAIN
 * calls on the same thread connected. Candidate boundaries include even
 * rejected samples so this trace cannot grant any observation credit. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static _Thread_local struct {
    const char *api, *previous, *from, *to;
    unsigned long long total, gap, peak, prefix, marks, turns;
    unsigned depth;
    const char *rotation;
    unsigned long long before, after;
    const char *crossing, *peak_crossing;
} trace;

void
wl_k3_enter(const char *api)
{
    if (trace.depth++) return;
    if (trace.api && strcmp(trace.api, api)) abort();
    trace.api = api;
    if (!trace.turns++) trace.previous = "entry";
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
wl_k3_boundary(const char *site)
{
    if (!trace.depth) return;
    if (trace.rotation) {
        if (trace.after < trace.before) abort();
        fprintf(stderr, "SWAP %s %s %llu %llu %llu %s\n", trace.rotation,
            trace.previous, trace.before, trace.after - trace.before,
            trace.gap - trace.after, site);
        trace.rotation = NULL;
        trace.after = 0;
    }
    if (!trace.marks++) trace.prefix = trace.gap;
    if (trace.gap >= trace.peak) {
        trace.peak = trace.gap;
        trace.peak_crossing = trace.crossing;
        trace.from = trace.previous;
        trace.to = site;
    }
    trace.crossing = NULL;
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
    wl_k3_boundary("return");
    fprintf(stderr, "CALL %s %d %llu %llu %llu %llu %llu %llu %s %s %s\n",
        trace.api, result, trace.turns, trace.marks - 1, trace.total,
        trace.prefix, trace.peak, suffix, trace.from, trace.to,
        trace.peak_crossing ? trace.peak_crossing : "-");
    memset(&trace, 0, sizeof(trace));
    return result;
}
