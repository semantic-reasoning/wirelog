/* Exact long-name delta identity in real raw and materialized consumers. */
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif
#include "wirelog/columnar/internal.h"
#include "wirelog/exec_plan_gen.h"
#include "wirelog/session.h"
#include "wirelog/thread.h"
#include "wirelog/wirelog.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)
extern void (*wl_columnar_kfusion_test_clone)(wl_col_session_t *,
    wl_col_session_t *, bool);
static unsigned clones;
static void clone_seen(wl_col_session_t *parent, wl_col_session_t *child,
    bool before) {
    (void)parent; (void)child; if (before) ++clones;
}
static void name_fill(char *name, size_t length) {
    memset(name, 'a', length); name[length] = '\0';
}
static col_rel_t *relation(const char *name, uint32_t width,
    const int64_t *rows, uint32_t count) {
    col_rel_t *r = col_rel_new_auto(name, width); CHECK(r);
    for (uint32_t i = 0; i < count; ++i)
        CHECK(!col_rel_append_row(r, rows + (size_t)i * width));
    return r;
}

static void hash_lookup(void) {
    char name[301], full[304], sibling[304], decoy[256], retract[304];
    name_fill(name, 300); snprintf(full, sizeof(full), "$d$%s", name);
    memcpy(sibling, full, sizeof(full)); sibling[302] = 'b';
    memcpy(decoy, full, 255); decoy[255] = '\0';
    snprintf(retract, sizeof(retract), "$r$%s", name);
    const int64_t row = 37;
    col_rel_t *registry[] = {NULL, relation("$", 1, &row, 1),
                             relation(decoy, 1, &row, 1),
                             relation(sibling, 1, &row, 1),
                             relation(full, 1, &row, 1),
                             relation(retract, 1, &row, 1),
                             relation("$d$a\xc3\xa9", 1, &row, 1)};
    wl_col_session_t s = {0}; s.rels = registry;
    s.nrels = s.rel_cap = sizeof(registry) / sizeof(registry[0]);
    CHECK(!s.rel_hash_nbuckets);
    CHECK(wl_columnar_session_find_prefixed(&s, "$d$", name) == registry[4]);
    CHECK(s.rel_hash_nbuckets && session_find_rel(&s, full) == registry[4]);
    CHECK(wl_columnar_session_hash_lookup_prefixed(&s, "$r$",
        name) == registry[5]);
    CHECK(wl_columnar_session_hash_lookup_prefixed(&s, "$d$",
        "a\xc3\xa9") == registry[6]);
    CHECK(!wl_columnar_session_find_prefixed(&s, "$d$", "absent"));
    /* A direct registry builder fills a previously NULL slot after the
     * index was built. This is a built-hash miss with a real live registry
     * entry, not a modified bucket or a natural session-registration claim. */
    col_rel_t *saved = registry[4]; registry[4] = NULL;
    CHECK(!session_rel_build_hash(&s)); registry[4] = saved;
    CHECK(!session_rel_hash_lookup(&s, full));
    CHECK(wl_columnar_session_find_prefixed(&s, "$d$", name) == saved);
    CHECK(!session_rel_build_hash(&s));
    CHECK(wl_columnar_session_hash_lookup_prefixed(&s, "$d$",
        name) == registry[4]);
    session_rel_free_hash(&s);
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(64) << 20, .usable_bytes = UINT64_C(64) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *ref =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(ref); s.memory_governor = ref;
    wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(ref);
    wl_columnar_memory_reservation_t peer;
    wl_columnar_memory_reservation_init(&peer);
    CHECK(wl_columnar_memory_reserve_checked(g, resolution.usable_bytes - 1,
        &peer)
        == WL_COLUMNAR_MEMORY_ADMISSION_OK);
    uint64_t denials = wl_columnar_memory_denials(g);
    CHECK(wl_columnar_session_find_prefixed(&s, "$d$", name) == registry[4]
        && !s.rel_hash_nbuckets && wl_columnar_memory_denials(g) == denials + 1
        && !s.memory_budget_denied);
    CHECK(wl_columnar_memory_rollback(&peer) &&
        !wl_columnar_memory_reserved(g));
    s.memory_governor = NULL; wl_columnar_memory_governor_ref_release(ref);
    for (unsigned i = 1; i < sizeof(registry)/sizeof(registry[0]); ++i)
        col_rel_destroy(registry[i]);
    puts(
        "exact prefixed lookup: lazy/built/hash-miss/holes/UTF8/siblings passed");
}

typedef struct { const char *name; unsigned seen[16][16], count; } image_t;
static void capture(const char *name, const int64_t *row, uint32_t width,
    void *data) {
    image_t *image = data; if (strcmp(name, image->name)) return;
    CHECK(width == 2 && row[0] >= 0 && row[0] < 16 && row[1] >= 0 &&
        row[1] < 16);
    CHECK(!image->seen[row[0]][row[1]]++); ++image->count;
}
static bool interrupt_cancel, interrupted;
static void interrupt_join(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress) {
    if (interrupted || (phase != 17 && phase != 48) || !progress) return;
    interrupted = true;
    if (interrupt_cancel) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge_attempt(control,
            wl_evaluation_control_active_attempt_id(control), UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
}
typedef struct {
    const char *name;
    int changes[16][16];
    unsigned count;
} history_t;
static void change(const char *name, const int64_t *row, uint32_t width,
    int32_t diff, void *data) {
    history_t *h = data;
    CHECK(!strcmp(name, h->name) && width == 2 && (diff == 1 || diff == -1));
    CHECK(row[0] >= 0 && row[0] < 16 && row[1] >= 0 && row[1] < 16);
    CHECK(!h->changes[row[0]][row[1]]);
    h->changes[row[0]][row[1]] = diff;
    ++h->count;
}
extern void (*wl_session_test_source_classifier_observed)(const wl_session_t *,
    bool, unsigned);
extern void (*wl_columnar_session_test_plain_body_finance)(
    const wl_col_session_t *,
    const wl_session_source_finance_t *, uint64_t);
extern void (*wl_columnar_session_test_before_body_finance)(
    wl_evaluation_control_t *,
    const wl_columnar_eval_private_bindings_t *);
extern void (*wl_columnar_session_test_body_financier_resumed)(
    wl_col_session_t *,
    const wl_session_source_finance_t *, unsigned, uint64_t);
static uint64_t root_financier_identity, last_resume, parked_generation;
static unsigned resumes[5];
extern void (*wl_columnar_session_test_body_financier_paid)(
    const wl_session_source_finance_t *);
static unsigned resumed_refusals;
static bool late_once, needs_replacement, retained_paid;
static int held_result;
static wl_evaluation_control_t *held_private;
static uint64_t held_id, held_consumed;
static void late_borrow(const wl_session_source_finance_t *source)
{
    CHECK(source && source->control && source->id && source->charged >= 176);
    wl_columnar_session_test_body_financier_paid = NULL;
    held_private = source->control; held_id = source->id;
    held_consumed = source->charged;
    CHECK(!wl_evaluation_control_retain(held_private));
    wl_evaluation_control_request_cancel(held_private);
    held_result = 0; retained_paid = true;
    late_once = needs_replacement = true;
}

extern void (*wl_columnar_session_test_request_cut)(
    const wl_session_source_finance_t *, bool);
static bool request_rebegun;
static void interrupt_host_request(const wl_session_source_finance_t *source,
    bool rebegun)
{
    if (rebegun != request_rebegun) return;
    CHECK(source && source->preserved_body && source->active && source->id &&
        source->charged == (rebegun ? 0u : 345u));
    CHECK(!held_private && !wl_evaluation_control_retain(source->control));
    held_private = source->control;
    held_id = source->id;
    held_consumed = source->charged;
    wl_columnar_session_test_request_cut = NULL;
    wl_evaluation_control_request_cancel(held_private);
}

static bool check_root, root_step, sticky_case, arm_sticky, bound_sticky;
static unsigned roots, complete_classifiers, competing_claims;
static uint64_t root_attempt, root_generation;
static const wl_plan_relation_t *root_plan;
static int root_fault;
static unsigned private_denials;
static bool native_refused, partial_refused;
static wl_evaluation_control_t *partial_subject;
extern uint64_t (*wl_columnar_session_test_framed_grant_limit)(
    const wl_col_session_t *,
    wl_columnar_eval_serial_framed_host_action_t, uint64_t);
static wl_session_t *root_session;
static bool check_recovery, borrowed_mid, keep_return;
static int return_reason = WL_EVALUATION_CONTROL_CANCELLED;
static unsigned late_cuts, late_verified;
static uint64_t mandatory_identity, mandatory_id;
static unsigned mandatory_count;
extern void (*wl_session_test_k3_return_receipt)(const wl_session_t *, uint64_t,
    const wl_evaluation_control_report_t *);
static void
mandatory_receipt(const wl_session_t *session, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    const unsigned amounts[] = {224, 224, 72, 224};
    CHECK(session == root_session &&
        (!mandatory_identity || identity == mandatory_identity) &&
        report->attempt_id > mandatory_id && mandatory_count < 4 &&
        report->consumed == amounts[mandatory_count++] &&
        report->limit == 256 &&
        !report->result && !report->execution_status &&
        !report->cleanup_status);
    mandatory_identity = identity;
    mandatory_id = report->attempt_id;
}
static const wl_session_source_finance_t *late_record;
static wl_evaluation_control_t *late_subject;
static uint64_t late_id, late_extent;
extern void (*wl_columnar_session_test_source_tail)(const wl_col_session_t *,
    const wl_session_source_finance_t *);

static void
stop_return(const wl_col_session_t *session,
    const wl_session_source_finance_t *record)
{
    CHECK(&session->base == root_session && session->cleanup_active && record &&
        record->active &&
        record->charged == late_extent &&
        wl_evaluation_control_active_attempt_id(record->control) == record->id);
    CHECK(!wl_evaluation_control_retain(record->control));
    late_id = record->id;
    late_subject = record->control;
    if (!keep_return) {
        if (return_reason == WL_EVALUATION_CONTROL_WORK_LIMIT)
            CHECK(wl_evaluation_control_charge_attempt(late_subject, late_id,
                UINT64_MAX) == return_reason);
        else wl_evaluation_control_request_cancel(late_subject);
    }
    wl_columnar_session_test_source_tail = NULL;
}

static void
stop_grant_return(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int result)
{
    CHECK(action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE && !result &&
        grant != late_record->control);
    wl_columnar_session_test_framed_grant_finished = NULL;
    stop_return(session, late_record);
}

static void
verify_return(void)
{
    if (!late_subject) return;
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_active_attempt_id(late_subject) &&
        !wl_evaluation_control_report(late_subject,
        &report) && report.attempt_id == late_id &&
        report.limit == 672 &&
        report.consumed ==
        (keep_return ? (late_extent == 157 ? 237u : 248u) : late_extent) &&
        report.result == (keep_return ? 0 : return_reason) &&
        !report.execution_status &&
        !report.cleanup_status && (int)report.stop_reason == report.result);
    wl_evaluation_control_release(late_subject);
    late_subject = NULL;
    ++late_verified;
}

static void cancel_during_native_claim(void)
{
    CHECK(partial_subject && wl_evaluation_control_test_finance_birth_claim ==
        cancel_during_native_claim);
    wl_evaluation_control_test_finance_birth_claim = NULL;
    wl_evaluation_control_request_cancel(partial_subject);
}

static uint64_t stop_partial(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    (void)session;
    (void)action;
    uint64_t consumed = 0;
    CHECK(!wl_evaluation_control_test_active_consumed(partial_subject,
        wl_evaluation_control_active_attempt_id(partial_subject),
        &consumed) && consumed == 105);
    CHECK(!wl_evaluation_control_retain(partial_subject));
    if (!borrowed_mid) {
        if (root_step) {
            CHECK(!wl_evaluation_control_test_finance_birth_claim);
            wl_evaluation_control_test_finance_birth_claim =
                cancel_during_native_claim;
        } else wl_evaluation_control_request_cancel(partial_subject);
    }
    wl_columnar_session_test_framed_grant_limit = NULL;
    return limit;
}
extern int wl_columnar_session_test_fail_framed_funding_before_stop;
static uint64_t refused_id;
static wl_evaluation_control_t *refused_private;

extern void (*wl_session_test_body_return_observed)(const wl_session_t *, bool,
    unsigned);
static uint64_t old_original, successor_original;
static unsigned return_cuts[9], ack_refusals;
static bool stop_ack, stop_on_resume, pending_ack_stop, arm_ack_stop, roll_ack,
    early_ack;
extern void (*wl_session_test_k3_ack_observer)(unsigned, uint64_t);
extern void (*wl_session_test_k3_failure_receipt)(unsigned, uint64_t,
    const wl_evaluation_control_report_t *);
extern int wl_session_test_seed_k3_failure(const wl_session_t *, uint64_t);
static uint64_t ack_reserve_id, ack_first_identity;
static bool max_ack, replaced_ack;
static unsigned zero_ack_turns;
static unsigned ack_samples, ack_opens, ack_payments, ack_closes;
static bool ack_taken, ack_paid, ack_foreign, refuse_ack, late_ack, tls_ack,
    entry_ack;
static unsigned refused_ack_steps;
static void ack_observed(unsigned phase, uint64_t id)
{
    CHECK(id);
    if (id != ack_reserve_id) {
        if (max_ack && !ack_reserve_id) CHECK(id == UINT64_MAX);
        CHECK(!ack_reserve_id || (ack_taken && ack_paid &&
            (id > ack_reserve_id ||
            (max_ack && ack_reserve_id == UINT64_MAX && id == 1))));
        ++ack_opens;
        ack_reserve_id = id;
        ack_taken = false;
        ack_paid = false;
    }
    CHECK(!ack_taken);
    if (phase == 1) ++ack_samples;
    else if (phase == 2) {
        CHECK(ack_samples); ack_taken = true;
    }else {
        CHECK(phase == 3 && !ack_paid); ++ack_closes;
    }
}
static void ack_payment(unsigned action, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    (void)action;
    if (!ack_taken || ack_paid) return;
    CHECK(identity && report && report->attempt_id == ack_reserve_id &&
        report->limit == 256 && report->consumed == 224 && !report->result);
    if (max_ack) {
        if (!ack_payments) ack_first_identity = identity;
        else {
            CHECK(identity != ack_first_identity &&
                report->attempt_id == ack_payments);
            replaced_ack = true;
        }
    }
    ack_paid = true;
    ++ack_payments;
}

static void return_observed(const wl_session_t *session, bool step,
    unsigned cut)
{
    CHECK(session == root_session && cut < 9);
    if (cut) CHECK(step == (cut != 5));
    ++return_cuts[cut];
    if (cut == (entry_ack ? 8u : tls_ack ? 7u : 1u) && late_ack &&
        pending_ack_stop) {
        pending_ack_stop = false;
        wl_evaluation_control_test_source_observation_cancel_at = 4;
    }
    if (cut == (early_ack ? 6u : 4u) && arm_ack_stop) {
        CHECK(!wl_evaluation_control_test_source_observation_cancel_at);
        arm_ack_stop = false;
        if (zero_ack_turns)
            CHECK(!wl_session_test_seed_k3_failure(session,
                UINT64_MAX - zero_ack_turns));
        if (max_ack) CHECK(!wl_session_test_seed_k3_failure(session,
                UINT64_MAX - 1));
        if (refuse_ack) wl_evaluation_control_test_source_ack_refusals = 4;
        if (roll_ack) {
            wl_evaluation_control_t *control = root_session->evaluation_control;
            old_original = wl_evaluation_control_active_attempt_id(control);
            CHECK(old_original && wl_evaluation_control_finish(control,
                session->operation_admission, 0, 0) ==
                WL_EVALUATION_CONTROL_CANCELLED);
            CHECK(!wl_evaluation_control_begin(control,
                session->operation_admission));
            successor_original =
                wl_evaluation_control_active_attempt_id(control);
            CHECK(successor_original && successor_original != old_original);
        }
        if (stop_on_resume) pending_ack_stop = true;
        else wl_evaluation_control_test_source_observation_cancel_at = 4;
        ++ack_refusals;
    }
}

static void unexpected_delivery(const char *name, const int64_t *row,
    uint32_t width, void *data)
{
    (void)name; (void)row; (void)width; (void)data;
    CHECK(false);
}

static bool checked_parked_return;
static void *foreign_body_step(void *unused)
{
    (void)unused;
    uint64_t id = ack_reserve_id;
    unsigned samples = ack_samples;
    for (unsigned i = 0; i < 3; ++i) {
        wl_session_t *slot = root_session;
        CHECK(wl_session_step(slot) == EBUSY);
        CHECK(wl_session_snapshot(slot, unexpected_delivery, NULL) == EBUSY);
        CHECK(wl_session_try_destroy(&slot) == EBUSY && slot == root_session);
        CHECK(ack_reserve_id == id && ack_samples == samples);
    }
    return NULL;
}

static int step_with_parked_check(wl_session_t *session)
{
    unsigned before = return_cuts[3];
    if (pending_ack_stop && !late_ack) {
        pending_ack_stop = false;
        wl_evaluation_control_test_source_observation_cancel_at = 4;
    }
    unsigned pending = wl_evaluation_control_test_source_ack_refusals;
    int rc = wl_session_step(session);
    if (refuse_ack && rc == EBUSY && !ack_reserve_id) {
        CHECK(pending && pending ==
            wl_evaluation_control_test_source_ack_refusals + (pending ==
            4 ? 2u : 1u));
        ++refused_ack_steps;
        wl_thread_t foreign;
        unsigned left = wl_evaluation_control_test_source_ack_refusals;
        CHECK(!wl_thread_create(&foreign, foreign_body_step, NULL));
        CHECK(!wl_thread_join(&foreign));
        CHECK(wl_evaluation_control_test_source_ack_refusals == left);
        return EAGAIN;
    }
    if (ack_reserve_id && !ack_taken && !ack_foreign && rc == EAGAIN) {
        wl_thread_t worker;
        CHECK(!wl_thread_create(&worker, foreign_body_step, NULL));
        CHECK(!wl_thread_join(&worker));
        ack_foreign = true;
    }
    if (return_cuts[3] != before && !checked_parked_return) {
        wl_thread_t worker;
        wl_session_t *slot = session;
        CHECK(rc == EAGAIN && session == root_session &&
            wl_session_try_destroy(&slot) == EBUSY && slot == session);
        CHECK(!wl_thread_create(&worker, foreign_body_step, NULL));
        CHECK(!wl_thread_join(&worker));
        checked_parked_return = true;
    }
    return rc;
}

static void root_classified(const wl_session_t *session, bool step,
    unsigned calls)
{
    CHECK(session == root_session &&
        calls <= WL_SESSION_SOURCE_CLASSIFIER_CALLS);
    if (calls == WL_SESSION_SOURCE_CLASSIFIER_CALLS) {
        CHECK(step == root_step);
        if (arm_sticky && !bound_sticky) {
            CHECK(step &&
                !wl_evaluation_control_test_source_observation_cancel_at);
            arm_sticky = false;
            wl_evaluation_control_test_source_observation_cancel_at = 4;
        }
        ++complete_classifiers;
    }
}

extern void (*wl_columnar_session_test_k3_refused_tail)(
    const wl_session_source_finance_t *);
static wl_evaluation_control_t *claim_source;
static uint64_t claim_source_id;
static unsigned cancel_claim_mode, claim_stops;
static void claim_finished(void)
{
    if (!claim_source) return;
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_active_attempt_id(claim_source) &&
        !wl_evaluation_control_report(claim_source, &report) &&
        report.attempt_id == claim_source_id && report.consumed == 105 &&
        report.result == WL_EVALUATION_CONTROL_CANCELLED &&
        !report.execution_status && !report.cleanup_status);
    wl_evaluation_control_release(claim_source); claim_source = NULL;
    ++claim_stops;
}

static void cancel_claim_tail(const wl_session_source_finance_t *source)
{
    CHECK(source && source->control == claim_source &&
        source->id == claim_source_id);
    wl_columnar_session_test_k3_refused_tail = NULL;
    wl_evaluation_control_request_cancel(claim_source);
}

static void root_claim(void)
{
    wl_evaluation_control_test_finance_birth_claim = NULL;
    wl_evaluation_control_t *peer = NULL;
    CHECK(!wl_evaluation_control_create(1, &peer) && peer);
    wl_evaluation_control_release(peer);
    if (cancel_claim_mode) CHECK(!wl_evaluation_control_retain(claim_source));
    if (cancel_claim_mode ==
        1) wl_evaluation_control_request_cancel(claim_source);
    if (cancel_claim_mode ==
        2) wl_columnar_session_test_k3_refused_tail = cancel_claim_tail;
    ++competing_claims;
}

static void before_root(wl_evaluation_control_t *original,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    CHECK(original == root_session->evaluation_control && bindings);
    if (root_fault) {
        CHECK(bindings->generation && bindings->attempt_id ==
            wl_evaluation_control_active_attempt_id(original));
        if (root_fault == EOVERFLOW)
            wl_evaluation_control_test_finance_birth_attempt_id = UINT64_MAX;
        else wl_evaluation_control_test_finance_birth_fail = 1;
        wl_columnar_session_test_before_body_finance = NULL;
        return;
    }
    if (!competing_claims) {
        root_attempt = bindings->attempt_id;
        root_plan = bindings->plan;
        root_generation = bindings->generation;
    }
    CHECK(root_attempt && root_generation && root_plan &&
        bindings->attempt_id == root_attempt && bindings->plan == root_plan &&
        bindings->generation == root_generation &&
        wl_evaluation_control_active_attempt_id(original) == root_attempt);
    if (competing_claims == 2)
        wl_columnar_session_test_before_body_finance = NULL;
    else wl_evaluation_control_test_finance_birth_claim = root_claim;
}

static unsigned bound_overlap;
static void stop_bound_root(wl_evaluation_control_t *original,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    CHECK(arm_sticky && bound_sticky &&
        original == root_session->evaluation_control &&
        bindings && bindings->generation && bindings->attempt_id ==
        wl_evaluation_control_active_attempt_id(original));
    old_original = bindings->attempt_id;
    if (bound_overlap == 1) wl_evaluation_control_request_cancel(original);
    if (bound_overlap >= 2) {
        CHECK(wl_evaluation_control_finish(original,
            root_session->operation_admission, 7, 0) == 7);
        if (bound_overlap == 3) {
            CHECK(!wl_evaluation_control_begin(original,
                root_session->operation_admission));
            successor_original =
                wl_evaluation_control_active_attempt_id(original);
            CHECK(successor_original != old_original);
        }
    }
    arm_sticky = false;
    wl_evaluation_control_test_source_observation_cancel_at = 4;
    wl_columnar_session_test_before_body_finance = NULL;
}

static void root_financed(const wl_col_session_t *session,
    const wl_session_source_finance_t *source, uint64_t generation)
{
    CHECK(&session->base == root_session && complete_classifiers > roots &&
        source && source->control &&
        source->control != root_session->evaluation_control
        && source->limit == 672 && !source->charged && source->attached &&
        source->active && source->id &&
        wl_evaluation_control_active_attempt_id(source->control) == source->id);
    if (!roots)
        CHECK(competing_claims == 2 && generation == root_generation &&
            wl_evaluation_control_active_attempt_id(
                root_session->evaluation_control)
            == root_attempt);
    if (refused_private) {
        wl_evaluation_control_report_t report;
        int expected = private_denials == 1 ? WL_EVALUATION_CONTROL_CANCELLED :
            private_denials == 2 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0;
        CHECK(!wl_evaluation_control_report(refused_private, &report) &&
            report.attempt_id == refused_id && report.limit == 672 &&
            !report.consumed && report.result == expected &&
            (int)report.stop_reason == expected && !report.execution_status &&
            !report.cleanup_status &&
            !wl_evaluation_control_active_attempt_id(refused_private));
        wl_evaluation_control_release(refused_private);
        refused_private = NULL;
    }
    if (private_denials < 3) {
        CHECK(!wl_evaluation_control_retain(source->control));
        refused_private = source->control;
        refused_id = source->id;
        ++private_denials;
        if (private_denials == 1)
            wl_evaluation_control_request_cancel(refused_private);
        else if (private_denials == 2)
            CHECK(wl_evaluation_control_charge_attempt(refused_private,
                refused_id, UINT64_MAX)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
        return;
    }
    if (!partial_refused) {
        partial_refused = true;
        partial_subject = source->control;
        wl_columnar_session_test_framed_grant_limit = stop_partial;
        return;
    }
    if (partial_subject) {
        CHECK(!wl_evaluation_control_test_finance_birth_claim);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_active_attempt_id(partial_subject) &&
            !wl_evaluation_control_report(partial_subject, &report) &&
            report.result ==
            (borrowed_mid ? 0 : WL_EVALUATION_CONTROL_CANCELLED) &&
            report.consumed == (borrowed_mid ? 345u : 105u) &&
            !report.cleanup_status && !report.execution_status);
        wl_evaluation_control_release(partial_subject);
        partial_subject = NULL;
    }
    if (check_recovery && !borrowed_mid) {
        borrowed_mid = true;
        partial_subject = source->control;
        wl_columnar_session_test_framed_grant_limit = stop_partial;
        return;
    }
    if (!native_refused) {
        native_refused = true;
        wl_columnar_session_test_fail_framed_funding_before_stop = 1;
        return;
    }
    CHECK(!wl_columnar_session_test_fail_framed_funding_before_stop);
    root_financier_identity = wl_evaluation_control_identity(source->control);
    parked_generation = generation; last_resume = source->id;
    verify_return();
    if (check_recovery && late_cuts < 2) {
        late_record = source;
        if (late_cuts++ == 0) {
            late_extent = 157;
            wl_columnar_session_test_framed_grant_finished = stop_grant_return;
        } else {
            late_extent = 72;
            wl_columnar_session_test_source_tail = stop_return;
        }
    }
    ++roots;
}

static void resumed_financier(wl_col_session_t *session,
    const wl_session_source_finance_t *source, unsigned action,
    uint64_t generation)
{
    CHECK(source && source->control);
    if (late_subject) {
        verify_return();
        needs_replacement = true;
    }
    if (needs_replacement) {
        CHECK(root_financier_identity !=
            wl_evaluation_control_identity(source->control));
        root_financier_identity =
            wl_evaluation_control_identity(source->control);
        last_resume = 0; needs_replacement = false;
        if (held_private) {
            wl_evaluation_control_report_t frozen;
            CHECK(!wl_evaluation_control_report(held_private,
                &frozen) && frozen.attempt_id == held_id &&
                frozen.consumed == held_consumed &&
                frozen.result == held_result &&
                (int)frozen.stop_reason == held_result &&
                !wl_evaluation_control_active_attempt_id(held_private));
            if (retained_paid) {
                CHECK(!wl_evaluation_control_attach(held_private,
                    &held_private) &&
                    !wl_evaluation_control_begin(held_private, &held_private));
                CHECK(wl_evaluation_control_charge(held_private,
                    1) == WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(wl_evaluation_control_finish(held_private, &held_private,
                    0, 0) == WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(!wl_evaluation_control_detach(held_private,
                    &held_private));
            }
            wl_evaluation_control_release(held_private); held_private = NULL;
        }
    }
    CHECK(&session->base == root_session && source &&
        source->control != root_session->evaluation_control
        && generation == parked_generation &&
        wl_evaluation_control_identity(source->control) ==
        root_financier_identity
        && source->active && source->attached && source->id > last_resume
        && wl_evaluation_control_active_attempt_id(source->control) ==
        source->id && !source->charged
        && source->limit == 672 && action < sizeof(resumes)/sizeof(*resumes));
    last_resume = source->id; ++resumes[action];
    if (resumed_refusals < 3) {
        needs_replacement = true;
        ++resumed_refusals;
        held_private = source->control; held_id = source->id; held_consumed = 0;
        retained_paid = false;
        CHECK(!wl_evaluation_control_retain(held_private));
        held_result = resumed_refusals == 1 ? WL_EVALUATION_CONTROL_CANCELLED :
            resumed_refusals == 2 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0;
        if (resumed_refusals ==
            1) wl_evaluation_control_request_cancel(held_private);
        if (resumed_refusals == 2) CHECK(wl_evaluation_control_charge_attempt(
                    held_private, held_id, UINT64_MAX) == held_result);
    } else if (!late_once) {
        wl_columnar_session_test_body_financier_paid = late_borrow;
    }
}

static const wl_col_session_t *pin_session;
static wl_evaluation_control_t *pin_peer;
static uint64_t pin_original, pin_generation;
static unsigned pin_retries;
static void compete_original_pin(wl_evaluation_control_t *control)
{
    CHECK(pin_session && control == pin_session->base.evaluation_control &&
        pin_session->cleanup_active && !pin_peer);
    wl_evaluation_control_test_retain_claim = NULL;
    CHECK(!wl_evaluation_control_retain(control));
    pin_peer = control;
}

static void check_pin_retry(const wl_col_session_t *session,
    const wl_session_source_finance_t *source, uint64_t generation)
{
    if (pin_retries) return;
    CHECK(source && source->active && !session->cleanup_active &&
        !session->cleanup_pending && !session->cleanup_reserved_bytes);
    if (!pin_session) {
        pin_session = session; pin_generation = generation;
        pin_original =
            wl_evaluation_control_active_attempt_id(
            session->base.evaluation_control);
        CHECK(pin_original);
        wl_evaluation_control_test_retain_claim = compete_original_pin;
        return;
    }
    CHECK(pin_peer == session->base.evaluation_control &&
        session == pin_session &&
        generation == pin_generation &&
        wl_evaluation_control_active_attempt_id(pin_peer) == pin_original);
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i)
        CHECK(session->cleanup_receipts[i].state ==
            WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE);
    wl_evaluation_control_release(pin_peer);
    pin_peer = NULL; ++pin_retries;
}

static bool exhaust_first;
static unsigned native_alloc_failure;
static unsigned native_cut_bits, armed_native_cut;
static uint64_t native_cut_generation;
static uint64_t race_grant(const wl_col_session_t *sess,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    (void)action;
    CHECK(armed_native_cut && native_cut_generation &&
        wl_evaluation_control_active_attempt_id(sess->base.evaluation_control));
    CHECK(!(native_cut_bits & armed_native_cut));
    native_cut_bits |= armed_native_cut;
    armed_native_cut = 0;
    wl_columnar_session_test_framed_grant_limit = NULL;
    if (native_alloc_failure) wl_evaluation_control_test_finance_birth_fail =
            native_alloc_failure;
    else if (!exhaust_first) wl_evaluation_control_test_finance_birth_claim =
            root_claim;
    else {
        CHECK(!wl_evaluation_control_test_seed_next_identity(UINT64_MAX - 1));
        wl_evaluation_control_t *last = NULL;
        CHECK(!wl_evaluation_control_create(1, &last));
        wl_evaluation_control_release(last);
    }
    return limit;
}

static void arm_native_cut(const wl_session_source_finance_t *source,
    uint64_t generation, unsigned bit)
{
    claim_finished();
    if (!bit || (native_cut_bits & bit)) return;
    CHECK(source && source->active && generation && source->control &&
        !armed_native_cut);
    if (cancel_claim_mode) {
        claim_source = source->control; claim_source_id = source->id;
    }
    armed_native_cut = bit; native_cut_generation = generation;
    wl_columnar_session_test_framed_grant_limit = race_grant;
}

static void race_first_native(const wl_col_session_t *sess,
    const wl_session_source_finance_t *source, uint64_t generation)
{
    CHECK(!sess->cleanup_active);
    arm_native_cut(source, generation, 1);
}

static void race_repeated_native(wl_col_session_t *sess,
    const wl_session_source_finance_t *source, unsigned action,
    uint64_t generation)
{
    if (action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK)
        arm_native_cut(source, generation, 8);
    else if (sess->cleanup_active) {
        if (action ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE) arm_native_cut(source,
                generation, 2);
        if (action ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS) arm_native_cut(source,
                generation, 4);
    }
}
static unsigned live_mode, live_seen, live_action;
static unsigned recovery_stops;
static uint64_t recovery_identity, recovery_id;
static bool live_roll;
static uint64_t successor_id;
static wl_evaluation_control_report_t saved_report;
static bool live_armed;
static uint64_t native_generation[2];
static unsigned native_payments;

static int count_live_bank(void *payload)
{
    unsigned *calls = payload;
    ++*calls;
    return 0;
}

static void check_native_grant(const wl_col_session_t *sess,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    (void)action; (void)protocol;
    for (unsigned i = 0; i < 2; ++i) {
        if (grant != sess->k3_emergency_grants[i]) continue;
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(grant, &report));
        CHECK(grant != sess->base.evaluation_control &&
            report.attempt_id > native_generation[i] &&
            !report.cleanup_status &&
            !wl_evaluation_control_active_attempt_id(grant));
        native_generation[i] = report.attempt_id;
        if (report.consumed) ++native_payments;
    }
}

extern void (*wl_session_test_k3_recovery_seal)(bool);
static wl_evaluation_control_t *final_recovery;
static uint64_t final_recovery_id;
static int final_stop;
static bool final_report;
static void final_recovery_seal(bool completed)
{
    if (!completed) {
        if (final_stop == WL_EVALUATION_CONTROL_CANCELLED)
            wl_evaluation_control_request_cancel(final_recovery);
        uint64_t work = final_stop == WL_EVALUATION_CONTROL_WORK_LIMIT ?
            UINT64_MAX : 0;
        CHECK(wl_evaluation_control_charge_attempt(final_recovery,
            final_recovery_id, work) == final_stop);
        return;
    }
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_active_attempt_id(final_recovery) &&
        !wl_evaluation_control_report(final_recovery, &report) &&
        report.attempt_id == final_recovery_id && report.limit == 672 &&
        report.consumed == 248 && report.result == final_stop &&
        (int)report.stop_reason == final_stop && !report.execution_status &&
        !report.cleanup_status);
    wl_evaluation_control_release(final_recovery);
    final_recovery = NULL;
    final_report = true;
    wl_session_test_k3_recovery_seal = NULL;
}
static void retain_final_recovery(const wl_col_session_t *sess,
    const wl_session_source_finance_t *source)
{
    (void)sess;
    if (!source->recovery_body) return;
    CHECK(source->charged == 72 &&
        !wl_evaluation_control_retain_try(source->control));
    final_recovery = source->control; final_recovery_id = source->id;
    wl_session_test_k3_recovery_seal = final_recovery_seal;
    wl_columnar_session_test_source_tail = NULL;
}

static void exhaust_id_namespace(void)
{
    CHECK(!wl_evaluation_control_test_seed_next_identity(UINT64_MAX-1));
    wl_evaluation_control_t *last = NULL;
    CHECK(!wl_evaluation_control_create(1,
        &last) && wl_evaluation_control_identity(last) == UINT64_MAX-1);
    wl_evaluation_control_release(last);
}

extern void (*wl_columnar_session_test_ordinary_finance_entry)(
    const wl_col_session_t *, unsigned, bool, bool);
static bool serial_ids, stop_native_birth;
static unsigned serial_proofs;
static bool max_proof, proof_replaced;
static uint64_t proof_owner, proof_peer;
static unsigned proof_turn, proof_rotations;

static void serial_paid(unsigned check, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    if (max_proof && !proof_replaced) {
        CHECK(identity && report->limit == 256 && report->consumed == 224 &&
            !report->result && !report->stop_reason);
        if (!proof_owner) {
            CHECK(check >= WL_SESSION_JOIN_FAILURE_NEW &&
                check <= WL_SESSION_JOIN_FAILURE_LAST_RECEIPT &&
                report->attempt_id == UINT64_MAX);
            proof_owner = identity;
        } else {
            ++proof_turn;
            if (proof_turn == 1) proof_peer = identity;
            CHECK(proof_owner != proof_peer &&
                identity == (proof_turn % 2 ? proof_peer : proof_owner));
            if (proof_turn <
                proof_rotations) CHECK(report->attempt_id == UINT64_MAX);
            else {
                CHECK(report->attempt_id == 1);
                proof_replaced = true;
            }
        }
    }
    if (check < WL_SESSION_JOIN_FAILURE_NEW ||
        check > WL_SESSION_JOIN_FAILURE_LAST_RECEIPT) return;
    CHECK(identity && report->attempt_id && report->limit == 256 &&
        report->consumed == 224 && !report->stop_reason && !report->result);
    ++serial_proofs;
}

static void stop_serial_birth(const wl_col_session_t *sess, unsigned action,
    bool captured, bool native)
{
    if (!live_armed || action != live_action ||
        native != stop_native_birth) return;
    CHECK(captured && sess->base.source_ordinary_join_candidate &&
        (sess->cleanup_active ||
        action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK));
    wl_columnar_session_test_source_tail = NULL;
    wl_columnar_session_test_framed_grant_finished = check_native_grant;
    if (max_proof) {
        CHECK(!wl_session_test_seed_k3_failure(&sess->base, UINT64_MAX - 1));
        wl_evaluation_control_test_repeat_emergency = proof_rotations - 1;
    }
    wl_session_test_k3_failure_receipt = serial_paid;
    live_armed = false;
    ++live_seen;
    exhaust_id_namespace();
}

/* Seed before a real BEGIN. The subsequent park must authenticate the
 * actual report, including the last representable generation. */
static bool depleted_recovery, parked_failure, repeated_recovery;
/* Force both private sequences to end on the very same FRAME_OBSERVE.
 * The final receipt must already see the exchanged recovery slot. */
extern void (*wl_session_test_before_k3_rotation)(wl_session_t *);
static wl_session_source_body_parked_t *dual_slot;
static uint64_t dual_payer, dual_successor, dual_samples;
static unsigned dual_reports;

static void dual_receipt(unsigned action, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    CHECK(action == WL_SESSION_K3_FAILURE_FRAME_OBSERVE && identity &&
        report->limit == 256 && report->consumed == 224 &&
        !report->result && !report->stop_reason && !dual_slot->id &&
        !dual_slot->identity && dual_slot->control);
    uint64_t next = wl_evaluation_control_identity(dual_slot->control);
    CHECK(next && next != recovery_identity);
    if (!dual_reports) {
        CHECK(report->attempt_id == UINT64_MAX &&
            wl_evaluation_control_test_held_samples() - dual_samples == 3);
        dual_payer = identity;
        dual_successor = next;
    } else {
        CHECK(identity != dual_payer && report->attempt_id == 1 &&
            next == dual_successor);
        wl_session_test_k3_failure_receipt = NULL;
        dual_slot = NULL;
    }
    ++dual_reports;
}

static void dual_seed(wl_session_t *session)
{
    dual_samples = wl_evaluation_control_test_held_samples();
    wl_session_source_body_parked_t *slot =
        wl_session_source_k3_recovery_body(session);
    CHECK(slot && slot->id == UINT64_MAX && recovery_stops == 1 &&
        slot->identity == recovery_identity &&
        !wl_session_test_seed_k3_failure(session, UINT64_MAX - 1));
    dual_slot = slot;
    wl_session_test_before_k3_rotation = NULL;
    wl_session_test_k3_failure_receipt = dual_receipt;
}

static uint64_t recovery_pair[2];
static unsigned recovery_room;
static uint64_t parked_id;
static uint64_t parked_identity, parked_epoch, parked_attempt;
static unsigned parked_handoffs;
static wl_col_session_t *receipt_session;
static wl_columnar_eval_cleanup_receipt_key_t parked_key;

static void seed_parked(wl_evaluation_control_t *original,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    CHECK(original && bindings->generation && bindings->attempt_id);
    parked_epoch = bindings->generation;
    parked_attempt = bindings->attempt_id;
    if (!receipt_session)
        wl_evaluation_control_test_finance_birth_attempt_id = parked_id - 4;
    wl_columnar_session_test_before_body_finance = NULL;
}

static void parked_paid(const wl_session_source_finance_t *body)
{
    if (receipt_session) {
        /* A borrower prevents parking on the terminal reply. Keep the real
         * report through the next ACK, without changing an active ID. */
        if (receipt_session->cleanup_active ||
            receipt_session->cleanup_pending) return;
        for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES;
            ++i) {
            const wl_columnar_eval_cleanup_receipt_t *r =
                &receipt_session->cleanup_receipts[i];
            if (r->state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED &&
                r->key.operation_attempt_id == parked_attempt) {
                CHECK(!parked_key.receipt_id);
                parked_key = r->key;
            }
        }
        if (!parked_key.receipt_id) return;
        CHECK(!held_private && !wl_evaluation_control_retain(body->control));
        held_private = body->control;
        held_consumed = body->charged;
        parked_id = body->id;
    }
    CHECK(body->id == parked_id && body->charged >= 176);
    parked_identity = wl_evaluation_control_identity(body->control);
    if (parked_failure) {
        CHECK(live_armed);
        live_armed = false;
        ++live_seen;
        wl_columnar_session_test_framed_grant_finished = check_native_grant;
        if (native_alloc_failure)
            wl_evaluation_control_test_finance_birth_fail =
                native_alloc_failure;
        else exhaust_id_namespace();
    }
    wl_columnar_session_test_body_financier_paid = NULL;
}

static void check_parked_resume(wl_col_session_t *session,
    const wl_session_source_finance_t *body, unsigned action, uint64_t epoch)
{
    if (receipt_session) {
        if (!held_private) {
            CHECK(!parked_handoffs ||
                action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK);
            return;
        }
        wl_evaluation_control_report_t report;
        CHECK(action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK &&
            !session->cleanup_active && !session->cleanup_pending &&
            !wl_evaluation_control_active_attempt_id(held_private) &&
            !wl_evaluation_control_report(held_private, &report) &&
            report.attempt_id == parked_id &&
            report.consumed == held_consumed &&
            !report.result);
        wl_evaluation_control_release(held_private);
        held_private = NULL;
    }
    CHECK(parked_identity && epoch == parked_epoch &&
        wl_evaluation_control_active_attempt_id(
            session->base.evaluation_control)
        == parked_attempt && body->limit == 672 && !body->charged &&
        body->active && body->attached &&
        wl_evaluation_control_active_attempt_id(body->control) == body->id);
    if (parked_id == UINT64_MAX / 2) {
        CHECK(wl_evaluation_control_identity(body->control) ==
            parked_identity &&
            body->id == parked_id + 1);
    } else {
        CHECK(wl_evaluation_control_identity(body->control) !=
            parked_identity &&
            body->id == 1 && body->recovery_body == parked_failure);
    }
    ++parked_handoffs;
    if (!receipt_session) wl_columnar_session_test_body_financier_resumed =
            NULL;
}

static void fail_live_host(wl_col_session_t *sess,
    const wl_session_source_finance_t *source, unsigned action,
    uint64_t generation)
{
    if (source && source->recovery_body &&
        wl_evaluation_control_test_k3_reserve_witness) {
        CHECK(source->control != wl_evaluation_control_test_k3_reserve_witness);
        uint64_t identity = wl_evaluation_control_identity(source->control);
        if (repeated_recovery && recovery_stops < 5) {
            unsigned lane = recovery_stops % 2;
            if (recovery_stops < 2) recovery_pair[lane] = identity;
            CHECK(identity && identity == recovery_pair[lane] &&
                recovery_pair[0] != recovery_pair[1]);
            if (recovery_stops >= 2) {
                wl_evaluation_control_report_t prior;
                CHECK(!wl_evaluation_control_report(source->control, &prior) &&
                    prior.attempt_id == UINT64_MAX && !prior.consumed &&
                    prior.result == WL_EVALUATION_CONTROL_CANCELLED);
            }
            CHECK(source->id == (recovery_stops == 4 ? 1 : UINT64_MAX));
            if (recovery_stops < 4)
                wl_evaluation_control_request_cancel(source->control);
            ++recovery_stops;
        } else if (!recovery_stops) {
            recovery_identity = identity; recovery_id = source->id;
            wl_evaluation_control_request_cancel(source->control);
            ++recovery_stops;
        } else if (recovery_stops == 1) {
            wl_evaluation_control_report_t report;
            if (depleted_recovery && recovery_room < 6) {
                CHECK(recovery_id == UINT64_MAX - recovery_room &&
                    identity != recovery_identity &&
                    source->id == 1);
            } else CHECK(identity == recovery_identity &&
                    source->id > recovery_id &&
                    !wl_evaluation_control_report(source->control, &report) &&
                    report.attempt_id == recovery_id && !report.consumed &&
                    report.result == WL_EVALUATION_CONTROL_CANCELLED);
            ++recovery_stops;
            if (final_stop) wl_columnar_session_test_source_tail =
                    retain_final_recovery;
        }
    }
    if (!live_armed || action != live_action ||
        (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK &&
        !sess->cleanup_active)) return;
    CHECK(source && source->control && source->id && generation);
    CHECK(sess->k3_emergency_grants[0] && sess->k3_emergency_grants[1] &&
        sess->k3_emergency_grants[0] != sess->k3_emergency_grants[1] &&
        source->control != sess->k3_emergency_grants[0] &&
        source->control != sess->k3_emergency_grants[1]);
    live_armed = false; ++live_seen;
    wl_columnar_session_test_framed_grant_finished = check_native_grant;
    if (native_alloc_failure) {
        wl_evaluation_control_test_finance_birth_fail = native_alloc_failure;
    } else if (live_mode == 1) {
        exhaust_id_namespace();
    } else {
        wl_evaluation_control_test_source_lexical_cancel_before_action = true;
        unsigned calls = 0;
        wl_evaluation_control_source_phase_result_t stop =
            wl_session_source_operator_close_metadata(
            &sess->base, count_live_bank, &calls);
        CHECK(stop.financial_result == WL_EVALUATION_CONTROL_CANCELLED &&
            !stop.action_called && !calls);
    }
    if (live_roll) {
        wl_evaluation_control_t *original = sess->base.evaluation_control;
        const void *owner = sess->base.operation_admission;
        CHECK(wl_evaluation_control_finish(original, owner, EBADF, 0) == EBADF);
        CHECK(!wl_evaluation_control_report(original, &saved_report));
        CHECK(!wl_evaluation_control_begin(original, owner));
        successor_id = wl_evaluation_control_active_attempt_id(original);
        CHECK(successor_id > saved_report.attempt_id);
    }
}
static bool parallel_fusion, expect_flat;
static unsigned paid_serial_tails;

static void observe_serial_tail(const wl_col_session_t *session,
    const wl_session_source_finance_t *source)
{
    uint64_t consumed = 0;
    CHECK(source && source->ordinary_join && source->active && source->id &&
        source->control != session->base.evaluation_control &&
        !wl_evaluation_control_test_active_consumed(source->control, source->id,
        &consumed) && consumed && consumed == source->charged);
    ++paid_serial_tails;
}
static void natural(size_t length, unsigned k, bool controlled, bool observed) {
    char name[301], text[8192]; name_fill(name, length);
    size_t used = 0;
#define ADD(...) do { int n = snprintf(text + used, sizeof(text) - used, \
                              __VA_ARGS__); \
                      CHECK(n > 0 && (size_t)n < sizeof(text) - used); \
                      used += (size_t)n; } while (0)
    ADD(".decl edge(x:int64,y:int64)\n.decl %s(x:int64,y:int64)\n", name);
    ADD("%s(x,y):-edge(x,y).\n%s(a,z):-", name, name);
    CHECK(k && k <= 12);
    if (k == 1) ADD("%s(a,b),edge(b,z)", name);
    for (unsigned i = 0; k > 1 && i < k; ++i)
        ADD("%s%s(%c,%c)", i ? "," : "", name, 'a'+(int)i,
            i+1 == k ? 'z' : 'b'+(int)i);
    ADD(".\n");
#undef ADD
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    unsigned found = 0, hints = 0, flat = 0;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *rp = &plan->strata[s].relations[r];
            if (strcmp(rp->name, name)) continue;
            const wl_plan_body_t *body = &plan->strata[s].bodies[r];
            if (body->lineage == WL_PLAN_BODY_LINEAGE_DELTA_COPIES &&
                body->equivalent_k == k && body->expanded_ops == rp->ops)
                ++flat;
            for (uint32_t o = 0; o < rp->op_count; ++o)
                if (rp->ops[o].op == WL_PLAN_OP_K_FUSION) {
                    const wl_plan_op_k_fusion_t *meta = rp->ops[o].opaque_data;
                    CHECK(meta && meta->k == k); ++found;
                    for (uint32_t b = 0; b < meta->k; ++b)
                        for (uint32_t i = 0; i < meta->k_op_counts[b]; ++i)
                            hints += meta->k_ops[b][i].materialized ? 1u : 0u;
                }
        }
    CHECK(flat == (expect_flat ? 1u : 0u));
    CHECK(found == (!expect_flat && k >= 2 ? 1u : 0u));
    CHECK((hints > 0) == (!expect_flat && k >= 3));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(256) << 20,
            .usable_bytes = UINT64_C(256) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *ref =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(ref); wl_evaluation_control_t *control = NULL;
    if (controlled) CHECK(!wl_evaluation_control_create(UINT64_C(100000000),
            &control));
    wl_session_options_t options; wl_session_options_init(&options);
    options.memory_governor = ref; options.evaluation_control = control;
    wl_session_t *session = NULL;
    unsigned workers = parallel_fusion || (k == 4 && !controlled) ? 4 : 1;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, workers,
        &options, &session));
    bool selected = controlled && workers == 1 && found;
    wl_session_source_body_parked_t *recovery =
        wl_session_source_k3_recovery_body(session);
    bool funded_serial = (flat || k == 1) && controlled && workers == 1;
    CHECK(session->source_k3_failure_candidate == selected);
    CHECK((recovery && recovery->control) == (selected || funded_serial));
    if (depleted_recovery) {
        CHECK(recovery && recovery->control &&
            !wl_evaluation_control_test_seed_attempt_id(recovery->control,
            (const void *)&recovery->control, UINT64_MAX - 1 - recovery_room));
    }
    if (funded_serial) {
        CHECK(session->source_ordinary_join_candidate);
        wl_columnar_session_test_source_tail = observe_serial_tail;
    }
    if (check_root) {
        roots = complete_classifiers = competing_claims = private_denials = 0;

        resumed_refusals = 0; late_once = needs_replacement = false;
        memset(resumes, 0, sizeof(resumes));
        wl_columnar_session_test_body_financier_resumed = resumed_financier;
        native_refused = partial_refused = borrowed_mid = false;
        late_cuts = late_verified = mandatory_count = 0;
        mandatory_identity = mandatory_id = 0;
        if (check_recovery) wl_session_test_k3_return_receipt =
                mandatory_receipt;
        root_attempt = root_generation = 0;
        root_plan = NULL;
        root_step = observed;
        root_session = session;
        memset(return_cuts, 0, sizeof(return_cuts));
        checked_parked_return = false;
        wl_session_test_body_return_observed = return_observed;
        wl_session_test_source_classifier_observed = root_classified;
        wl_columnar_session_test_plain_body_finance = root_financed;
        wl_columnar_session_test_before_body_finance = before_root;
    }
    unsigned edges = k == 3 ? 6 : 12; int64_t rows[24];
    for (unsigned i = 0; i < edges; ++i) {
        rows[2*i] = i; rows[2*i+1] = i+1;
    }
    history_t history = {.name = name};
    int previous[16][16] = {{0}};
    if (observed) wl_session_set_delta_cb(session, change, &history);
    CHECK(!wl_session_insert(session, "edge", rows, edges, 2));
    clones = 0; wl_columnar_kfusion_test_clone = clone_seen;
    for (unsigned phase = 0; phase < 5; ++phase) {
        if (phase == 1) {
            int64_t row[] = {edges, edges+1};
            CHECK(!wl_session_insert(session, "edge", row, 1, 2));
        }
        if (phase == 3) {
            const int64_t row[] = {2, 3};
            CHECK(!wl_session_remove(session, "edge", row, 1, 2));
        }
        image_t image = {.name = name}; int rc; unsigned calls = 0;
        if (sticky_case && (phase == 1 || phase == 3)) {
            arm_sticky = true;
            bound_sticky = phase == 3;
            if (bound_sticky) wl_columnar_session_test_before_body_finance =
                    stop_bound_root;
            unsigned before = roots;
            do {
                rc = step_with_parked_check(session);
                CHECK(++calls < 100000 && !image.count && !history.count);
            } while (rc == EAGAIN);
            wl_evaluation_control_report_t report, bank;
            CHECK(!arm_sticky &&
                !wl_evaluation_control_test_source_observation_cancel_at &&
                roots == before && COL_SESSION(session)->pending_input_change);
            CHECK(!wl_evaluation_control_report(control, &report));
            CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED &&
                !report.cleanup_status);
            if (bound_sticky && bound_overlap >= 2) {
                CHECK(report.attempt_id == old_original && report.result == 7 &&
                    report.execution_status == 7 && !report.stop_reason);
                CHECK(wl_evaluation_control_active_attempt_id(control) ==
                    successor_original);
                if (successor_original) {
                    uint64_t consumed = 1;
                    CHECK(!wl_evaluation_control_test_active_consumed(control,
                        successor_original, &consumed) && !consumed);
                    CHECK(!wl_evaluation_control_finish(control,
                        session->operation_admission, 0, 0));
                }
            } else CHECK(report.result == rc && (int)report.stop_reason == rc &&
                    !report.execution_status &&
                    !wl_evaluation_control_active_attempt_id(control));
            const col_rel_t *prior = session_find_rel(COL_SESSION(session),
                    name);
            CHECK(prior && prior->ncols == 2);
            image_t committed = {.name = name};
            for (uint32_t r = 0; r < prior->nrows; ++r) {
                int64_t row[] = {col_rel_get(prior, r, 0),
                                 col_rel_get(prior, r, 1)};
                capture(name, row, 2, &committed);
            }
            for (unsigned x = 0; x < 16; ++x)
                for (unsigned y = 0; y < 16; ++y)
                    CHECK(committed.seen[x][y] == (unsigned)previous[x][y]);
            col_rel_t *input = session_find_rel(COL_SESSION(session), "edge");
            wl_columnar_source_access_writer_t writer = {0};
            CHECK(input && !col_rel_source_writer_acquire(input, &writer) &&
                !wl_columnar_source_access_writer_release(&writer));
            CHECK(!wl_session_test_source_unstarted_reset_cancel(session,
                &bank) &&
                bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
            CHECK(!wl_evaluation_control_reset(control));
        }
        if (live_mode && phase == 1) {
            if (parked_failure) {
                if (live_action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK)
                    receipt_session = COL_SESSION(session);
                parked_id = UINT64_MAX;
                wl_columnar_session_test_before_body_finance = seed_parked;
                wl_columnar_session_test_body_financier_paid = parked_paid;
                wl_columnar_session_test_body_financier_resumed =
                    check_parked_resume;
            } else if (serial_ids)
                wl_columnar_session_test_ordinary_finance_entry =
                    stop_serial_birth;
            else if (exhaust_first) wl_columnar_session_test_plain_body_finance
                    =
                    race_first_native;
            else wl_columnar_session_test_body_financier_resumed =
                    fail_live_host;
            live_armed = true;
            do {
                rc =
                    observed ? wl_session_step(session) :
                    wl_session_snapshot(session, capture, &image);
                CHECK(++calls < 8000);
            } while (rc == EAGAIN);
            CHECK(exhaust_first ? native_cut_bits == 1 : live_seen == 1 &&
                !live_armed);
            int expected = WL_EVALUATION_CONTROL_CANCELLED;
            if (live_mode ==
                1) expected = native_alloc_failure ? ENOMEM : EOVERFLOW;
            if (live_roll) expected = EBADF;
            CHECK(rc == expected);
            CHECK(!image.count && !history.count &&
                COL_SESSION(session)->pending_input_change);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report) &&
                report.result == expected && !report.cleanup_status);
            if (serial_ids) {
                CHECK(!max_proof || proof_replaced);
                CHECK(serial_proofs && paid_serial_tails &&
                    report.execution_status == EOVERFLOW &&
                    !wl_evaluation_control_active_attempt_id(control));
                wl_columnar_session_test_ordinary_finance_entry = NULL;
                wl_session_test_k3_failure_receipt = NULL;
            }
            if (live_roll) CHECK(report.attempt_id == saved_report.attempt_id);
            if (expected > 0) CHECK(!report.stop_reason &&
                    report.execution_status == expected);
            else CHECK((int)report.stop_reason == expected &&
                    !report.execution_status);
            CHECK(exhaust_first || live_roll || live_mode != 1 ||
                native_payments);
            if (live_roll) {
                uint64_t consumed = UINT64_MAX;
                CHECK(!wl_evaluation_control_test_active_consumed(control,
                    successor_id, &consumed) && !consumed);
                CHECK(!wl_evaluation_control_finish(control,
                    session->operation_admission, 0, 0));
            }
            wl_columnar_session_test_framed_grant_finished = NULL;
            wl_columnar_session_test_body_financier_resumed = NULL;
            col_rel_t *old = session_find_rel(COL_SESSION(session), name);
            CHECK(old);
            image_t prior = {.name = name}; for (uint32_t row = 0;
                row < old->nrows; ++row){
                int64_t pair[] = {col_rel_get(old, row, 0),
                                  col_rel_get(old, row, 1)};
                capture(name, pair, 2, &prior);
            }
            for (unsigned a = 0; a < 16;
                ++a) for (unsigned b = 0; b < 16;
                    ++b) CHECK(prior.seen[a][b] == (unsigned)previous[a][b]);
            col_rel_t *input = session_find_rel(COL_SESSION(session), "edge");
            wl_columnar_source_access_writer_t writer = {0};
            CHECK(input && !col_rel_source_writer_acquire(input, &writer));
            CHECK(!wl_columnar_source_access_writer_release(&writer));
            if (parked_failure && native_alloc_failure) {
                if (receipt_session) {
                    wl_columnar_eval_cleanup_receipt_t receipt;
                    CHECK(parked_handoffs == 1 && !held_private &&
                        parked_key.receipt_id &&
                        wl_columnar_eval_stack_cleanup_receipt_read(
                            receipt_session, &parked_key,
                            &receipt) == ENOENT);
                    receipt_session = NULL;
                }
                CHECK(!wl_evaluation_control_test_finance_birth_fail &&
                    !wl_evaluation_control_reset(control));
                live_mode = 0;
            } else {
                CHECK(!wl_session_try_destroy(&session));
                wl_evaluation_control_release(control);
                wl_plan_free(plan); wirelog_program_free(program);
                CHECK(!wl_columnar_memory_reserved(
                        wl_columnar_memory_governor_ref_get(ref)));
                wl_columnar_memory_governor_ref_release(ref); return;
            }
        }
        if (check_root && selected && (phase == 1 || phase == 3)) {
            root_fault = phase == 1 ? ENOMEM : EOVERFLOW;
            wl_columnar_session_test_before_body_finance = before_root;
            unsigned before = roots;
            do {
                rc = observed ? step_with_parked_check(session) :
                    wl_session_snapshot(session, capture, &image);
                CHECK(++calls < 1000000 && !image.count && !history.count);
            } while (rc == EAGAIN);
            CHECK(!wl_columnar_session_test_before_body_finance &&
                rc == root_fault &&
                roots == before && COL_SESSION(session)->pending_input_change);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report) &&
                report.result == root_fault && !report.stop_reason &&
                report.execution_status == root_fault &&
                !report.cleanup_status);
            col_rel_t *prior = session_find_rel(COL_SESSION(session), name);
            CHECK(prior && prior->ncols == 2);
            image_t committed = {.name = name};
            for (uint32_t r = 0; r < prior->nrows; ++r) {
                int64_t pair[] = {col_rel_get(prior, r, 0),
                                  col_rel_get(prior, r, 1)};
                capture(name, pair, 2, &committed);
            }
            for (unsigned a = 0; a < 16; ++a)
                for (unsigned b = 0; b < 16; ++b)
                    CHECK(committed.seen[a][b] == (unsigned)previous[a][b]);
            col_rel_t *input = session_find_rel(COL_SESSION(session), "edge");
            wl_columnar_source_access_writer_t writer = {0};
            CHECK(input && !col_rel_source_writer_acquire(input, &writer));
            CHECK(!wl_columnar_source_access_writer_release(&writer));
            CHECK(!wl_evaluation_control_reset(control));
            root_fault = 0;
        }
        if ((selected || funded_serial) && k >= 3 &&
            (phase == 1 || phase == 3)) {
            if (stop_ack && phase == 3) arm_ack_stop = true;
            interrupt_cancel = phase == 3;
            interrupted = false;
            wl_columnar_join_test_attempt_checkpoint = interrupt_join;
            do {
                rc =
                    observed ? step_with_parked_check(session) :
                    wl_session_snapshot(session, capture, &image);
                CHECK(++calls < 1000000 && !image.count && !history.count);
            } while (rc == EAGAIN);
            wl_columnar_join_test_attempt_checkpoint = NULL;
            CHECK(interrupted || (early_ack && phase == 3));
            CHECK(rc == (phase == 1 ? WL_EVALUATION_CONTROL_WORK_LIMIT
                : WL_EVALUATION_CONTROL_CANCELLED));
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report));
            CHECK(report.result == rc && (int)report.stop_reason == rc &&
                report.consumed
                && !report.execution_status && !report.cleanup_status);
            col_rel_t *head = session_find_rel(COL_SESSION(session), name);
            CHECK(head && head->ncols == 2);
            image_t committed = {.name = name};
            for (uint32_t r = 0; r < head->nrows; ++r) {
                int64_t pair[] = {col_rel_get(head, r, 0),
                                  col_rel_get(head, r, 1)};
                capture(name, pair, 2, &committed);
            }
            for (unsigned a = 0; a < 16; ++a)
                for (unsigned b = 0; b < 16; ++b)
                    CHECK(committed.seen[a][b] == (unsigned)previous[a][b]);
            if (stop_ack && phase == 3) {
                wl_evaluation_control_report_t bank;
                if (roll_ack) {
                    uint64_t consumed = UINT64_MAX;
                    CHECK(report.attempt_id == old_original &&
                        wl_evaluation_control_active_attempt_id(control) ==
                        successor_original &&
                        !wl_evaluation_control_test_active_consumed(control,
                        successor_original, &consumed) && !consumed);
                    CHECK(!wl_evaluation_control_finish(control,
                        session->operation_admission, 0, 0));
                }
                /* The monotonic seed helper accepts zero only on an unused
                 * control. It cannot rewind the previously exhausted one. */
                if (zero_ack_turns)
                    CHECK(ack_closes == 1 && ack_opens == zero_ack_turns &&
                        ack_reserve_id == UINT64_MAX &&
                        !wl_session_test_seed_k3_failure(session, 0));
                CHECK(!arm_ack_stop && !pending_ack_stop &&
                    !wl_evaluation_control_test_source_observation_cancel_at &&
                    !wl_session_test_source_unstarted_reset_cancel(session,
                    &bank) &&
                    bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
            }
            CHECK(!wl_evaluation_control_reset(control));
        }
        if (observed) {
            do {
                CHECK(++calls < 1000000); rc = step_with_parked_check(session);
            } while (rc == EAGAIN);
            CHECK(!rc);
        }
        do {
            CHECK(++calls < 1000000); memset(image.seen, 0, sizeof(image.seen));
            image.count = 0; rc = wl_session_snapshot(session, capture, &image);
            if (rc == EAGAIN) CHECK(!image.count);
        } while (rc == EAGAIN);
        if (parallel_fusion && rc == ENOTSUP) {
            CHECK(!phase && !image.count && !history.count &&
                !roots && !complete_classifiers && !competing_claims);
            break;
        }
        CHECK(!rc);
        unsigned end = edges + (phase != 0), expected = 0;
        for (unsigned a = 0; a < 16; ++a)
            for (unsigned b = 0; b < 16; ++b) {
                bool wanted = b <= end && a < b &&
                    (k <= 2 || (b-a-1) % (k-1) == 0)
                    && !(phase >= 3 && a <= 2 && b >= 3);
                CHECK(image.seen[a][b] == (wanted ? 1u : 0u));
                if (observed) {
                    CHECK(history.changes[a][b] ==
                        (int)wanted - previous[a][b]);
                }
                previous[a][b] = wanted;
                expected += wanted;
            }
        CHECK(image.count == expected);
        memset(history.changes, 0, sizeof(history.changes)); history.count = 0;
        if (control) CHECK(!wl_evaluation_control_reset(control));
    }
    wl_columnar_kfusion_test_clone = NULL;
    if (k == 4 && !controlled) CHECK(clones > 0);
    printf(
        "natural name%zu K%u controlled%u observed%u: initial/append/repeat/remove/repeat, clones=%u\n",
        length, k, controlled, observed, clones);
    if (check_root) {
        if (selected) {
            CHECK(roots && complete_classifiers >= roots &&
                competing_claims == 2);
            fprintf(stderr,
                "K%u resumed same private financier: ADVANCE %u STATUS %u ACK %u\n",
                k, resumes[0], resumes[1], resumes[4]);
            CHECK(resumes[0] && resumes[1] && resumes[4] &&
                resumed_refusals == 3 && late_once && !needs_replacement &&
                !held_private);
        } else CHECK(!roots && !complete_classifiers && !competing_claims &&
                !resumes[0] && !resumes[1] && !resumes[4]);
        CHECK((return_cuts[0] > 0) == selected);
        if (selected &&
            observed) CHECK(checked_parked_return && return_cuts[1] &&
                return_cuts[2] && (early_ack || return_cuts[4]) &&
                return_cuts[1] + ((early_ack ||
                late_ack) ? 0u : ack_refusals) ==
                return_cuts[3]);
        if (controlled && k == 3 && !observed) CHECK(return_cuts[5]);
        wl_session_test_body_return_observed = NULL;
        wl_columnar_session_test_body_financier_resumed = NULL;
        wl_session_test_source_classifier_observed = NULL;
        wl_columnar_session_test_plain_body_finance = NULL;
        wl_columnar_session_test_before_body_finance = NULL;
        root_session = NULL;
    }
    if (funded_serial) {
        CHECK(paid_serial_tails);
        wl_columnar_session_test_source_tail = NULL;
    }
    wl_session_destroy(session);
    if (control) wl_evaluation_control_release(control);
    if (check_recovery) {
        verify_return();
        wl_session_test_k3_return_receipt = NULL;
        CHECK(borrowed_mid && late_cuts == 2 && late_verified == 2 &&
            mandatory_count == (keep_return ? 3u : 4u));
    }
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            ref)));
    wl_columnar_memory_governor_ref_release(ref);
}

static void check_rows(const col_rel_t *r, bool delta) {
    CHECK(r && r->ncols == 4 && r->nrows == (delta ? 1u : 2u));
    unsigned seen = 0;
    for (uint32_t i = 0; i < r->nrows; ++i) {
        int64_t key = col_rel_get(r, i, 0);
        CHECK((key == 8 || (!delta && key == 9)) && col_rel_get(r, i,
            1) == key*10
            && col_rel_get(r, i, 2) == key && col_rel_get(r, i,
            3) == (delta ? 800 : key*10));
        unsigned bit = key == 8 ? 1u : 2u; CHECK(!(seen & bit)); seen |= bit;
    }
    CHECK(seen == (delta ? 1u : 3u));
}
static void cache_consumer(bool diff) {
    char name[301], delta_name[304], decoy_name[256]; name_fill(name, 300);
    snprintf(delta_name, sizeof(delta_name), "$d$%s", name);
    memcpy(decoy_name, delta_name, 255); decoy_name[255] = '\0';
    wirelog_error_t error; wirelog_program_t *program = wirelog_parse_string(
        ".decl seed(x:int64)\n.decl out(x:int64)\nout(x):-seed(x).\n", &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(256) << 20,
            .usable_bytes = UINT64_C(256) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *ref =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(ref); wl_session_options_t options; wl_session_options_init(&options);
    options.memory_governor = ref; wl_session_t *base = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &base));
    wl_col_session_t *s = COL_SESSION(base);
    const int64_t left_values[] = {8, 80, 9, 90},
        full_values[] = {7, 70, 8, 80, 9, 90};
    const int64_t delta_values[] = {8, 800}, decoy_values[] = {77, 777};
    col_rel_t *left = relation("left", 2, left_values, 2);
    col_rel_t *full = relation(name, 2, full_values, 3);
    col_rel_t *delta = relation(delta_name, 2, delta_values, 1);
    col_rel_t *decoy = relation(decoy_name, 2, decoy_values, 1);
    CHECK(!session_add_rel(s, full) && !session_add_rel(s,
        delta) && !session_add_rel(s, decoy));
    const char *keys[] = {"col0"};
    wl_plan_op_t op = {.op = WL_PLAN_OP_JOIN, .right_relation = name,
                       .key_count = 1, .left_keys = keys, .right_keys = keys,
                       .materialized = true};
    uint64_t hits = s->mat_cache.hits; s->current_iteration = 1;
    const bool selected_delta[] = {false, false, true, true, false, true,
                                   false};
    for (unsigned pass = 0; pass < 7; ++pass) {
        bool choose = selected_delta[pass];
        bool left_delta = pass == 6;
        op.delta_mode = pass >= 5 ? WL_DELTA_AUTO
            : choose ? WL_DELTA_FORCE_DELTA : WL_DELTA_FORCE_FULL;
        wl_columnar_join_selection_t selection =
            wl_columnar_join_select_right(&op, s, full, left_delta);
        CHECK(selection.right == (choose ? delta : full) &&
            selection.used_right_delta == choose
            && !selection.force_empty);
        eval_stack_t stack; eval_stack_init(&stack);
        CHECK(!eval_stack_push_delta(&stack, left, false, left_delta));
        CHECK(!(diff ? col_op_join_diff(&op, &stack, s) : col_op_join(&op,
            &stack, s)));
        eval_entry_t result = eval_stack_pop(&stack);
        CHECK(result.owned && result.is_delta == (choose || left_delta) &&
            result.rel->memory_governor == ref);
        check_rows(result.rel, choose); col_rel_destroy(result.rel);
        CHECK(!eval_stack_drain(&stack));
        if (pass == 1 || pass >= 3) ++hits;
        CHECK(s->mat_cache.hits == hits && !s->mat_cache.active_pins);
    }
    wl_plan_op_t variable = {.op = WL_PLAN_OP_VARIABLE, .relation_name = name,
                             .delta_mode = WL_DELTA_FORCE_DELTA};
    wl_plan_relation_t body = {.name = "direct", .ops = &variable,
                               .op_count = 1};
    CHECK(!has_empty_forced_delta(&body, s, 1));
    eval_stack_t stack; eval_stack_init(&stack);
    CHECK(!col_op_variable(&variable, &stack, s));
    eval_entry_t selected = eval_stack_pop(&stack);
    CHECK(selected.rel == delta && !selected.owned && selected.is_delta);
    /* Leave only the genuine prefix decoy: a seeded miss must be empty. */
    CHECK(!session_remove_rel(s, delta_name));
    s->delta_seeded = true;
    CHECK(has_empty_forced_delta(&body, s, 1));
    CHECK(!col_op_variable(&variable, &stack, s));
    selected = eval_stack_pop(&stack);
    CHECK(selected.owned && selected.is_delta && !selected.rel->nrows);
    col_rel_destroy(selected.rel); CHECK(!eval_stack_drain(&stack));
    col_rel_t *empty = relation(delta_name, 2, NULL, 0);
    CHECK(!session_add_rel(s, empty) && has_empty_forced_delta(&body, s, 1));
    CHECK(!col_op_variable(&variable, &stack, s));
    selected = eval_stack_pop(&stack);
    CHECK(selected.owned && selected.is_delta && !selected.rel->nrows);
    col_rel_destroy(selected.rel);
    op.delta_mode = WL_DELTA_AUTO;
    wl_columnar_join_selection_t selection = wl_columnar_join_select_right(&op,
            s, full, false);
    CHECK(selection.right == full && !selection.used_right_delta &&
        !selection.force_empty);
    char retract_name[304];
    snprintf(retract_name, sizeof(retract_name), "$r$%s", name);
    const int64_t removed[] = {9, 900};
    col_rel_t *retracted = relation(retract_name, 2, removed, 1);
    CHECK(!session_add_rel(s, retracted));
    CHECK(!session_remove_rel(s, delta_name));
    s->retraction_seeded = true; s->current_iteration = 0;
    CHECK(!has_empty_forced_delta(&body, s, 0));
    CHECK(!col_op_variable(&variable, &stack, s));
    selected = eval_stack_pop(&stack);
    CHECK(selected.rel == retracted && !selected.owned && selected.is_delta);
    op.delta_mode = WL_DELTA_FORCE_DELTA;
    selection = wl_columnar_join_select_right(&op, s, full, false);
    CHECK(selection.right == retracted && selection.used_right_delta &&
        !selection.force_empty);
    s->retraction_right_pass = true; op.delta_mode = WL_DELTA_FORCE_FULL;
    selection = wl_columnar_join_select_right(&op, s, full, false);
    CHECK(selection.right == retracted && selection.used_right_delta);
    variable.delta_mode = WL_DELTA_FORCE_FULL;
    CHECK(!col_op_variable(&variable, &stack, s));
    selected = eval_stack_pop(&stack);
    CHECK(selected.rel == full && !selected.is_delta && !selected.owned);
    CHECK(!eval_stack_drain(&stack));
    col_rel_destroy(left); wl_session_destroy(base); wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            ref)));
    wl_columnar_memory_governor_ref_release(ref);
    printf(
        "direct %s materialized full/delta/decoy cache hits and credit passed\n",
        diff ? "DIFF" : "ordinary");
}
int main(int argc, char **argv) {
    CHECK(argc == 2);
    if (!strcmp(argv[1], "hash")) hash_lookup();
    else if (!strcmp(argv[1], "cache")) {
        cache_consumer(false); cache_consumer(true);
    }else if (!strncmp(argv[1], "root-ack-stop-", 14)) {
        entry_ack = !strcmp(argv[1], "root-ack-stop-refusal-entry");
        tls_ack = entry_ack || !strcmp(argv[1], "root-ack-stop-refusal-tls");
        late_ack = tls_ack || !strcmp(argv[1], "root-ack-stop-refusal-late");
        bool incoming = late_ack || !strcmp(argv[1],
                "root-ack-stop-refusal-in");
        refuse_ack = incoming || !strcmp(argv[1], "root-ack-stop-refusal");
        early_ack = !strcmp(argv[1], "root-ack-stop-early");
        roll_ack = !strcmp(argv[1], "root-ack-stop-roll");
        stop_on_resume = incoming || roll_ack || !strcmp(argv[1],
                "root-ack-stop-in");
        max_ack = !strcmp(argv[1], "root-ack-stop-max");
        CHECK(max_ack || refuse_ack || early_ack || stop_on_resume ||
            !strcmp(argv[1],
            "root-ack-stop-out"));
        stop_ack = check_root = true;
        wl_session_test_k3_ack_observer = ack_observed;
        wl_session_test_k3_failure_receipt = ack_payment;
        natural(300, 3, true, true);
        if (refuse_ack) CHECK(refused_ack_steps == (stop_on_resume ? 3u : 2u) &&
                !wl_evaluation_control_test_source_ack_refusals);
        CHECK(!max_ack || replaced_ack);
        CHECK(ack_refusals == 1 && ack_reserve_id && ack_samples >= 3 &&
            ack_payments && ack_opens == ack_payments + ack_closes &&
            ack_closes <= 1 && (stop_on_resume || ack_foreign));
        if (max_ack) {
            /* Replay on a new session, placing MAX at the zero-only close.
             * Use this build's turn count only to position the fault. */
            CHECK(ack_closes == 1);
            zero_ack_turns = ack_opens;
            max_ack = false;
            ack_reserve_id = ack_first_identity = 0;
            ack_refusals = ack_samples = ack_opens = ack_payments = ack_closes =
                0;
            ack_taken = ack_paid = ack_foreign = false;
            natural(300, 3, true, true);
            CHECK(ack_refusals == 1 && ack_foreign &&
                ack_opens == zero_ack_turns &&
                ack_opens == ack_payments + 1 && ack_closes == 1);
        }
        wl_session_test_k3_ack_observer = NULL;
        wl_session_test_k3_failure_receipt = NULL;
    }else if (!strncmp(argv[1], "root-sticky", 11)) {
        bound_overlap = !strcmp(argv[1], "root-sticky-cancel") ? 1 :
            !strcmp(argv[1], "root-sticky-ended") ? 2 :
            !strcmp(argv[1], "root-sticky-successor") ? 3 : 0;
        CHECK(bound_overlap || !strcmp(argv[1], "root-sticky"));
        check_root = sticky_case = true;
        natural(300, 3, true, true);
    }else if (!strncmp(argv[1], "request-", 8)) {
        request_rebegun = strstr(argv[1], "rebegin") != NULL;
        wl_columnar_session_test_request_cut = interrupt_host_request;
        natural(300, 3, true, strstr(argv[1], "step") != NULL);
        wl_evaluation_control_report_t frozen;
        CHECK(!wl_columnar_session_test_request_cut && held_private &&
            !wl_evaluation_control_active_attempt_id(held_private) &&
            !wl_evaluation_control_report(held_private, &frozen) &&
            frozen.attempt_id == held_id && frozen.consumed == held_consumed &&
            frozen.result == WL_EVALUATION_CONTROL_CANCELLED &&
            frozen.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
            !frozen.execution_status && !frozen.cleanup_status);
        wl_evaluation_control_release(held_private);
    }else if (!strncmp(argv[1], "fusion-root-", 12)) {
        unsigned k = (unsigned)(argv[1][12]-'0');
        CHECK(k >= 1 && k <= 6);
        check_root = true;
        parallel_fusion = strstr(argv[1], "parallel") != NULL;
        expect_flat = strstr(argv[1], "flat") != NULL;
        serial_ids = strstr(argv[1], "ids") != NULL;
        max_proof = strstr(argv[1], "max-proof") != NULL;
        proof_rotations = k == 1 && strstr(argv[1], "snapshot") ? 1 : 4;
        if (serial_ids) {
            live_mode = 1;
            stop_native_birth = strstr(argv[1], "native") != NULL;
            live_action = strstr(argv[1],
                    "ack") ? WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK :
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS;
        }
        natural(300, k, !strstr(argv[1], "raw"),
            strstr(argv[1], "step") != NULL);
    }else if (!strncmp(argv[1], "parked-limit-", 13)) {
        parked_id = strstr(argv[1], "half") ? UINT64_MAX / 2 :
            strstr(argv[1], "high") ? UINT64_MAX / 2 + 1 : UINT64_MAX;
        wl_columnar_session_test_before_body_finance = seed_parked;
        wl_columnar_session_test_body_financier_paid = parked_paid;
        wl_columnar_session_test_body_financier_resumed = check_parked_resume;
        natural(300, 3, true, strstr(argv[1], "step") != NULL);
        CHECK(parked_handoffs == 1);
    }else if (!strncmp(argv[1], "original-pin-", 13)) {
        wl_columnar_session_test_plain_body_finance = check_pin_retry;
        natural(300, 3, true, strstr(argv[1], "step") != NULL);
        CHECK(pin_retries == 1 && !pin_peer &&
            !wl_evaluation_control_test_retain_claim);
    }else if (!strncmp(argv[1], "native-race-", 12)) {
        cancel_claim_mode = strstr(argv[1], "cancel") ? 1 : strstr(argv[1],
                "tail") ? 2 : 0;
        wl_columnar_session_test_plain_body_finance = race_first_native;
        wl_columnar_session_test_body_financier_resumed = race_repeated_native;
        natural(300, 3, true, strstr(argv[1], "step") != NULL);
        claim_finished();
        CHECK(claim_stops == (cancel_claim_mode ? 4u : 0u));
        CHECK(native_cut_bits == 15 && competing_claims == 4 &&
            !armed_native_cut);
    }else if (!strncmp(argv[1], "native-initial-", 15)) {
        live_mode = 1; exhaust_first = true;
        native_alloc_failure = strstr(argv[1], "alloc") ? 1 : strstr(argv[1],
                "mutex") ? 2 : 0;
        natural(300, 3, true, strstr(argv[1], "step") != NULL);
    }else if (strstr(argv[1], "live-") == argv[1]) {
        parked_failure = strstr(argv[1], "parked") != NULL;
        depleted_recovery = strstr(argv[1], "depleted") != NULL;
        repeated_recovery = strstr(argv[1], "depleted-repeat") != NULL;
        if (repeated_recovery) wl_evaluation_control_test_repeat_recovery = 3;
        recovery_room = strstr(argv[1], "exact") ? 6 :
            strstr(argv[1], "short") ? 5 : 0;
        bool dual = depleted_recovery && !repeated_recovery && !recovery_room;
        if (dual) wl_session_test_before_k3_rotation = dual_seed;
        bool reserve_stop = strstr(argv[1], "reserve") != NULL;
        if (strstr(argv[1],
            "tail-cancel")) final_stop = WL_EVALUATION_CONTROL_CANCELLED;
        if (strstr(argv[1],
            "tail-work")) final_stop = WL_EVALUATION_CONTROL_WORK_LIMIT;
        if (reserve_stop) wl_evaluation_control_test_k3_reserve_cancel = true;
        native_alloc_failure = strstr(argv[1], "alloc") ? 1 : strstr(argv[1],
                "mutex") ? 2 : 0;
        live_mode = native_alloc_failure || strstr(argv[1], "ids") ? 1 : 2;
        live_roll = strstr(argv[1], "roll") != NULL;
        live_action = strstr(argv[1],
                "ack") ? WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK :
            strstr(argv[1],
                "advance") ? WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE :
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS;
        natural(300, strstr(argv[1], "fusion4") ? 4 : 3,
            true, strstr(argv[1], "step") != NULL);
        if (dual) CHECK(dual_reports == 2 && !dual_slot &&
                !wl_session_test_before_k3_rotation &&
                !wl_session_test_k3_failure_receipt);
        if (parked_failure) CHECK(parked_handoffs == 1);
        if (reserve_stop) {
            wl_evaluation_control_t *witness =
                wl_evaluation_control_test_k3_reserve_witness;
            wl_evaluation_control_report_t report;
            CHECK(!final_stop || (final_report && !final_recovery &&
                !wl_session_test_k3_recovery_seal));
            CHECK(recovery_stops == (repeated_recovery ? 5u : 2u) &&
                !wl_evaluation_control_test_repeat_recovery &&
                !wl_evaluation_control_test_k3_reserve_cancel && witness &&
                !wl_evaluation_control_active_attempt_id(witness) &&
                !wl_evaluation_control_report(witness, &report) &&
                report.attempt_id ==
                wl_evaluation_control_test_k3_reserve_witness_id &&
                report.consumed == 105 &&
                report.result == WL_EVALUATION_CONTROL_CANCELLED &&
                !report.execution_status && !report.cleanup_status);
            wl_evaluation_control_release(witness);
            wl_evaluation_control_test_k3_reserve_witness = NULL;
        }
    }else if (!strncmp(argv[1], "root-recovery", 13)) {
        keep_return = !strcmp(argv[1], "root-recovery-loan");
        if (!strcmp(argv[1],
            "root-recovery-work")) return_reason =
                WL_EVALUATION_CONTROL_WORK_LIMIT;
        CHECK(!strcmp(argv[1],
            "root-recovery") || keep_return ||
            return_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
        check_root = check_recovery = true;
        natural(300, 3, true, true);
        natural(300, 3, true, false);
    }else if (!strcmp(argv[1], "root")) {
        check_root = true;
        natural(300, 3, true, true);
        natural(300, 3, true, false);
        natural(300, 4, true, true);
        natural(300, 3, false, false);
    }else if (!strcmp(argv[1], "natural")) {
        const size_t lengths[] = {4, 252, 253, 300};
        for (unsigned i = 0; i < 4; ++i) natural(lengths[i], 3, false, false);
        natural(300, 4, false, false); natural(300, 3, true, false);
        natural(300, 4, true, false);
        natural(300, 4, true, true); natural(300, 3, true, true);
    } else CHECK(false);
    return 0;
}
