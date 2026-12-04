/* A computed EDB seed must preserve the recursive carrier's observable rows,
* signed events and serial stamp/iteration decisions across input changes. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/wirelog-extension.h"
#include "../wirelog/wirelog-optimizer.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #x); abort(); } } while (0)

typedef struct {
    char head;
    int sign;
    uint32_t width;
    int64_t cells[2];
} event_t;

typedef struct {
    wl_session_t *session;
    uint32_t count;
    event_t events[32];
    uint32_t calls;
    int64_t arguments[256];
    uint64_t snapshot[7][2][32];
    unsigned snapshots;
} result_t;

typedef struct {
    result_t *running;
    bool fail, identity;
    uint32_t fail_at, destroyed;
} callback_t;

static int
increment(const wirelog_extension_value_t *args, uint32_t count,
    wirelog_extension_value_t *out, void *data)
{
    callback_t *cb = data;
    result_t *r = cb->running;
    wl_col_session_t *s = (wl_col_session_t *)r->session;
    CHECK(count == 1 && args[0].type == WIRELOG_EXTENSION_VALUE_INT64
        && s->callback_session_key == s && s->callback_active_workers == 1
        && !s->callback_parallel_execution && r->calls < 256);
    r->arguments[r->calls++] = args[0].as.int64_value;
    if (cb->fail && (!cb->fail_at || cb->fail_at == r->calls)) return -1;
    out->type = WIRELOG_EXTENSION_VALUE_INT64;
    out->size = sizeof(int64_t);
    out->as.int64_value = args[0].as.int64_value+(cb->identity ? 0 : 1);
    return 0;
}
static int
predicate(const wirelog_extension_value_t *args, uint32_t count,
    wirelog_extension_value_t *out, void *data)
{
    int rc = increment(args, count, out, data);
    callback_t *cb = data;
    cb->running->arguments[cb->running->calls-1] += 100;
    if (!rc) {
        out->type = WIRELOG_EXTENSION_VALUE_BOOL;
        out->size = sizeof(bool);
        out->as.bool_value = true;
    }
    return rc;
}
static void destroyed(void *data) {
    ((callback_t *)data)->destroyed++;
}

static void
observe(const char *name, const int64_t *row, uint32_t width, int sign,
    void *data)
{
    result_t *r = data;
    CHECK((!strcmp(name, "a") || !strcmp(name,
        "b")) && (sign == -1 || sign == 1)
        && r->count < 32 && width > 0 && width <= 2);
    event_t *event = &r->events[r->count++];
    event->head = *name; event->sign = sign; event->width = width;
    memcpy(event->cells, row, width * sizeof(*row));
}

extern void (*wl_columnar_expr_test_checkpoint)(wl_evaluation_control_t *,
    unsigned, uint64_t, bool);
static bool exhaust, stopped;

extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);
static unsigned stop_slice_phase;

static void
stop_slice(wl_evaluation_control_t *control, unsigned stage, uint32_t phase,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    if (stage == 58 && phase == stop_slice_phase && !stopped) {
        stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
stop_before_invoke(wl_evaluation_control_t *control, unsigned phase,
    uint64_t offset, bool failed)
{
    if (phase != 512 || failed || stopped) return;
    stopped = true;
    if (exhaust) CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
snapshot_row(const char *name, const int64_t *row, uint32_t width, void *opaque)
{
    result_t *r = opaque;
    unsigned relation = !strcmp(name, "a") ? 0 : !strcmp(name, "b") ? 1 :
        !strcmp(name, "input") ? 2 : !strcmp(name, "edge") ? 3 : !strcmp(name,
            "c") ? 5 : !strcmp(name, "link") ? 6 : 4;
    CHECK(relation != 4 || !strcmp(name, "extra"));
    CHECK(width > 0 && width <= 2 && row && row[0] >= 0 && row[0] < 32);
    CHECK(width == 1 || (row[1] >= 0 && row[1] < 64));
    uint64_t bit = width == 2 ? (UINT64_C(1)<<row[1]) : 1;
    CHECK(!(r->snapshot[relation][width-1][row[0]]&bit));
    r->snapshot[relation][width-1][row[0]] |= bit;
    r->snapshots++;
}

static int
snapshot_evaluate(result_t *r)
{
    for (unsigned i = 0; i < 1000000; i++) {
        int rc = wl_session_snapshot(r->session, snapshot_row, r);
        if (rc != EAGAIN) return rc;
    }
    return EAGAIN;
}

static int
evaluate(wl_session_t *s)
{
    for (uint32_t i = 0; i < 1000000; i++) {
        int rc = wl_session_step(s);
        if (rc != EAGAIN) return rc;
    }
    return EAGAIN;
}

static void
compare_heads(result_t *raw, result_t *controlled, const char *name,
    bool recursive)
{
    col_rel_t *a = session_find_rel((wl_col_session_t *)raw->session, name);
    col_rel_t *b = session_find_rel((wl_col_session_t *)controlled->session,
            name);
    CHECK(a && b && a->ncols == b->ncols && a->nrows == b->nrows
        && (!recursive || a->sorted_nrows == b->sorted_nrows) &&
        a->declared_ncols == b->declared_ncols
        && a->schema_ok && b->schema_ok && !!a->timestamps == !!b->timestamps
        && !!a->column_types == !!b->column_types);
    for (uint32_t c = 0; c < a->ncols; c++) {
        CHECK(!strcmp(a->schema.children[c]->format,
            b->schema.children[c]->format)
            && (!a->column_types || a->column_types[c] == b->column_types[c]));
        if (a->nrows) CHECK(!memcmp(a->columns[c], b->columns[c],
                a->nrows * sizeof(int64_t)));
    }
    if (a->timestamps)
        CHECK(!memcmp(a->timestamps, b->timestamps,
            a->nrows*sizeof(*a->timestamps)));
}

static wl_plan_op_t *
fusion_test_copy(wl_plan_t *plan, uint32_t stratum, uint32_t copy, uint32_t k,
    uint32_t *count)
{
    const wl_plan_stratum_t *sp = &plan->strata[stratum];
    const wl_plan_body_t *body = &sp->bodies[0];
    const wl_plan_relation_t *rel = &sp->relations[0];
#ifdef WL_TEST_FLAT_SCALAR_PLANNER
    CHECK(rel->ops[0].op != WL_PLAN_OP_K_FUSION &&
        body->lineage == WL_PLAN_BODY_LINEAGE_DELTA_COPIES);
#endif
    CHECK(body->equivalent_k == k && copy < k);
    if (rel->ops[0].op == WL_PLAN_OP_K_FUSION) {
        const wl_plan_op_k_fusion_t *group = rel->ops[0].opaque_data;
        CHECK(group && group->k == k);
        *count = group->k_op_counts[copy];
        return group->k_ops[copy];
    }
    CHECK(body->expanded_ops == rel->ops && body->expanded_count > 1 &&
        (body->expanded_count-1) % k == 0);
    uint32_t stride = (body->expanded_count-1) / k;
    CHECK(stride > 1 && rel->ops[(copy+1)*stride-1].op == WL_PLAN_OP_CONCAT);
    *count = stride-1;
    /* The fixtures temporarily mutate their owned plan and restore it before free. */
    return (wl_plan_op_t *)rel->ops + copy*stride;
}

static void
run(unsigned shape, unsigned computed, bool observed, bool snapshot,
    bool filtered)
{
    unsigned joined = shape >= 301 ? shape-300 : 0;
    if (joined) shape = 2;
    unsigned cross = shape >= 100 ? shape - 99 : 0;
    if (cross) shape = 13;
    bool warm_error = shape == 12;
    bool multiround = shape == 11 || warm_error;
    bool upstream_callback = shape == 9,
        downstream_callback = shape == 10 || multiround;
    if (upstream_callback) shape = 7;
    if (downstream_callback) shape = 8;
    static const char *const schemas[] = {
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\ninput(3).\n",
        ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\ninput(3,1).\n",
        ".decl input(x:int64)\n.decl edge(x:int64,y:int64)\n.decl a(x:int64)\ninput(3).\nedge(3,5).\n",
        ".decl input(x:int64)\n.decl extra(x:int64)\n.decl a(x:int64)\ninput(3).\nextra(9).\n",
        ".decl input(x:int64,y:int64)\n.decl edge(y:int64,z:int64)\n.decl a(x:int64,y:int64)\ninput(3,1).\nedge(1,5).\n",
        ".decl input(x:int64)\n.decl a(x:int64)\ninput(3).\n",
        ".decl input(x:int64)\n.decl edge(x:int64,y:int64)\n.decl a(x:int64)\ninput(3).\nedge(3,5).\n",
        ".decl input(x:int64)\n.decl b(x:int64)\n.decl a(x:int64)\ninput(3).\nb(x):-input(x).\n"
    };
    static const char *const feedback[] = {
        "a(x):-b(x).\nb(x):-a(x).", "a(x,y):-a(x,y).", "a(y):-a(x),edge(x,y).",
        "a(@call(\"test.carrier\",x)):-extra(x).\na(x):-a(x).",
        "a(x,z):-a(x,y),edge(y,z).", "a(x):-a(x),input(x).",
        "a(y+0):-a(x),edge(x,y).", "a(x):-a(x)."
    };
    unsigned nonlinear = shape >= 13 ? shape-12 : 0;
    if (nonlinear)shape = 1;
    bool wide = shape == 1 || shape == 4;
    const char *seed_source = shape == 7 ? "b" : "input";
    char source[360];
    snprintf(source, sizeof(source), "%sa(%s%s):-%s(%s)%s.\n%s",
        schemas[shape == 8 ? 0 : shape],
        computed == 2 ? "@call(\"test.carrier\",x)" : computed ? "x+1" : "x",
        wide ? ",y" : "", seed_source,
        wide ? "x,y" : "x", filtered ? ",x>0,@call(\"test.keep\",x)" : "",
        feedback[shape == 8 ? 0 : shape]);
    if (shape == 8)
        snprintf(source, sizeof(source),
            ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
            "input(3).\nb(%s):-input(x).\nb(x):-b(x).\na(x):-b(x).",
            computed ==
            2 ? "@call(\"test.carrier\",x)" : computed ? "x+1" : "x");
    if (upstream_callback || downstream_callback) {
        const char *later = "a(@call(\"test.carrier\",x)):-b(x).";
        const char *first = upstream_callback
            ? "b(@call(\"test.carrier\",x)):-input(x).\na(x):-a(x)."
            : "b(@call(\"test.carrier\",x)):-input(x).\nb(x):-b(x).";
        if (multiround) first =
                "b(@call(\"test.carrier\",x)):-input(x).\nb(x%4):-b(x).";
        snprintf(source, sizeof(source),
            ".decl input(x:int64)\n.decl a(x:int64)\n"
            ".decl b(x:int64)\ninput(3).\n%s\n%s", first, later);
    }
    if (nonlinear){
        const char *seed = nonlinear == 2 ? "y" : computed ==
            2 ? "@call(\"test.carrier\",y)" : computed ? "y+0" : "y";
        const char *feedback_value = nonlinear == 1 ? "z" : computed ==
            2 ? "@call(\"test.carrier\",z)" : computed ? "z+0" : "z";
        snprintf(source, sizeof(source),
            ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n"
            "input(3,1). input(1,4).\na(x,%s):-input(x,y)%s.\na(x,%s):-a(x,y),a(y,z).",
            seed, filtered ? ",@call(\"test.keep\",x)" : "", feedback_value);
    }
    if (nonlinear >= 4) {
        const char *third = nonlinear == 4 ? ",a(y,q),a(q,z)" : nonlinear ==
            7 ? ",a(y,p),a(p,q),a(q,z)" : ",a(y,z)";
        const char *base = nonlinear ==
            5 ? ".decl extra(x:int64,y:int64)\nextra(2,6).\n" : "";
        const char *extra = nonlinear ==
            5 ? "a(x,y):-extra(x,y)." : nonlinear == 6 ? "a(x,y):-a(x,y)." : "";
        const char *y = computed == 2 ? "@call(\"test.carrier\",y)" : "y+0";
        const char *z = computed == 2 ? "@call(\"test.carrier\",z)" : "z+0";
        snprintf(source, sizeof(source),
            ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n%s"
            "input(3,1). input(1,4). input(2,5). input(5,7).\n"
            "a(x,%s):-input(x,y)%s.\na(x,%s):-a(x,y)%s. %s", base, y,
            filtered ? ",@call(\"test.keep\",x)" : "", z, third, extra);
    }
    if (joined) {
        const char *schema =
            ".decl input(x:int64)\n.decl a(x:int64)\n.decl edge(x:int64,y:int64)\n"
            ".decl link(x:int64,y:int64)\ninput(3). edge(3,5). edge(4,5). link(5,7).\n";
        const char *source_rule = joined == 1 ||
            joined == 4 ? "a(x),edge(x,y),link(y,z)" :
            joined == 2 ? "input(x),edge(x,z)" : "edge(x,z),a(x)";
        const char *terminal = computed ==
            2 ? "@call(\"test.carrier\",z)" : computed ? "z+0" : "z";
        snprintf(source, sizeof(source), "%sa(x):-%s(x). a(%s):-%s.", schema,
            joined == 2?"a":"input", terminal, source_rule);
        if (joined == 6)
            snprintf(source, sizeof(source),
                ".decl input(x:int64)\n.decl a(x:int64)\n.decl edge(x:int64,y:int64)\n"
                "input(3). edge(3,5). edge(4,5). edge(5,7).\n"
                "a(x):-input(x). a(%s):-a(x),edge(x,y),edge(y,z).", terminal);
        if (joined == 5)snprintf(source, sizeof(source),
                ".decl input(x:int64)\n.decl a(x:int64)\n.decl edge(x:int64,s:string)\n"
                ".decl link(s:string,z:int64)\ninput(3). edge(3,\"word\"). edge(4,\"word\"). "
                "link(\"word\",7).\na(x):-input(x). a(strlen(s)+z):-a(x),edge(x,s),link(s,z).");
    }
    if (cross) {
        const char *carrier = computed ==
            2 ? "@call(\"test.carrier\",y)" : computed == 1 ? "y+0" : "y";
        const char *project = computed == 3 ? "@call(\"test.carrier\",z)" : "z";
        const char *seed = cross == 3 || cross == 6 ||
            cross == 7 ? "b" : "input";
        const char *left = cross == 1 || cross == 4 ? "b" : "a";
        const char *peer = cross == 3 || cross == 4 ||
            cross == 6 || cross == 7 ? "input" : "a";
        const char *second = cross == 4 ? "b(x,z):-a(x,y),b(y,z)." :
            cross == 5 ? "b(x,z):-b(x,y),b(y,z)." : "";
        snprintf(source, sizeof(source),
            ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n"
            "%sinput(3,1). input(1,4).\n"
            "a(x,%s):-%s(x,y). b(x,y):-%s(x,y). a(x,%s):-%s(x,y),a(y,z)%s. %s",
            cross == 6 ? "" : ".decl b(x:int64,y:int64)\n", carrier, seed, peer,
            project, left, cross == 7 ? ",b(z,q)" : "", second);
    }
    if (nonlinear >= 8) {
        const char *rhs = nonlinear == 9 ? "extra(z,\"a\")" : nonlinear ==
            10 ? "extra(z,t),extra(z,u)" : "extra(z,t)";
        const char *computed_z = nonlinear == 9 ? "z+0" : nonlinear ==
            10 ? "z+strlen(t)-strlen(u)" : "z+strlen(t)-1";
        const char *y = computed == 2 ? "@call(\"test.carrier\",y)" : "y";
        const char *x = computed == 2 ? "@call(\"test.carrier\",x)" : "x";
        snprintf(source, sizeof(source),
            ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n"
            ".decl extra(x:int64,t:string)\nextra(4,\"a\"). extra(2,\"a\"). extra(7,\"b\").\n"
            "input(3,1). input(1,4). input(2,5). input(5,7).\na(x,%s):-input(x,y).\n"
            "a(%s,%s):-a(x,y),a(y,z),%s.", y, x, computed_z, rhs);
    }
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    callback_t callback = {.identity = nonlinear != 0};
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    uint32_t arg = WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.carrier", .arity = 1, .argument_types = &arg,
        .result_type = arg,
        .invoke = increment, .destroy = destroyed, .user_data = &callback
    };
    CHECK(registry && !wirelog_extension_register(registry, &desc));
    if (filtered){
        desc.name = "test.keep";
        desc.result_type = WIRELOG_EXTENSION_VALUE_BOOL;
        desc.invoke = predicate;
        CHECK(!wirelog_extension_register(registry, &desc));
    }
    wirelog_extension_snapshot_t *extensions =
        wirelog_extension_snapshot_acquire(registry);
    CHECK(program && extensions && !wl_plan_from_program_with_snapshot(program,
        extensions, &plan));
    if (nonlinear >= 8) {
        for (uint32_t k = 0; k < 2; k++) {
            uint32_t count;
            const wl_plan_op_t *ops = fusion_test_copy(plan, 0, k, 2, &count);
            unsigned joins = 0, filters = 0;
            for (uint32_t i = 0; i < count; i++) {
                const wl_plan_op_t *op = &ops[i];
                if (op->op == WL_PLAN_OP_JOIN && !strcmp(op->right_relation,
                    "extra")){
                    joins++; filters += !!op->right_filter_expr.size;
                }
            }
            CHECK(filters == (nonlinear == 9 ? 1u : 0u));
            CHECK(joins == (nonlinear == 10?2u:1u));
        }
    }
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    result_t runs[2] = {0};
    for (unsigned side = 0; side < 2; side++) {
        wl_session_options_t options; wl_session_options_init(&options);
        if (side) {
            options.evaluation_control = control;
            options.memory_governor = governor;
        }
        CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
            plan, 1, extensions, &options, &runs[side].session)
            && !wl_session_load_facts(runs[side].session, program));
        if (observed) wl_session_set_delta_cb(runs[side].session, observe,
                &runs[side]);
    }
    CHECK(!wirelog_extension_unregister(registry, "test.carrier"));
    if (filtered)CHECK(!wirelog_extension_unregister(registry, "test.keep"));
    wirelog_extension_snapshot_release(extensions);
    for (unsigned phase = 0; phase < 6; phase++) {
        for (unsigned side = 0; side < 2; side++) {
            result_t *r = &runs[side]; r->count = r->calls = r->snapshots = 0;
            memset(r->snapshot, 0, sizeof(r->snapshot));
            callback.running = r;
            int64_t first[2] = {3, 1}, next[2] = {4, 2}, edge[2] = {5, 7};
            uint32_t width = wide ? 2 : 1;
            if (phase == 2) CHECK(!wl_session_insert(r->session, "input", next,
                    1, width));
            if (phase == 3 && joined) {
                if (joined == 4) {
                    int64_t link[2] = {5, 11};
                    CHECK(!wl_session_insert(r->session, "link", link, 1, 2));
                } else if (joined == 5) {
                    int64_t link[2] = {wl_intern_get(plan->intern, "word"), 11};
                    CHECK(!wl_session_insert(r->session, "link", link, 1, 2));
                } else {
                    int64_t right[2] = {3, joined == 6 ? 3 : 8};
                    CHECK(!wl_session_insert(r->session, "edge", right, 1, 2));
                }
            } else if (phase == 3 &&
                (shape == 2 || shape == 4 ||
                shape == 6)) CHECK(!wl_session_insert(r->session, "edge", edge,
                    1, 2));
            if (phase == 3 && nonlinear >= 8) {
                int64_t extra[2] = {5, wl_intern_get(plan->intern, "a")};
                CHECK(!wl_session_insert(r->session, "extra", extra, 1, 2));
            }
            if (phase == 4) CHECK(!wl_session_remove(r->session, "input", first,
                    1, width));
            if (phase == 5) CHECK(!wl_session_remove(r->session, "input", next,
                    1, width));
            if (!phase && computed == 2) {
                callback.fail = true;
                callback.fail_at = nonlinear == 1 ? 3 : 1;
                CHECK((snapshot ? snapshot_evaluate(r) :
                    evaluate(r->session)) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE
                    && !r->count && !r->snapshots &&
                    r->calls == callback.fail_at);
                callback.fail = false;
            }
            if (side && joined == 6 && snapshot && observed && phase == 3) {
                wl_col_session_t *col = COL_SESSION(r->session);
                col_rel_t *old = session_find_rel(col, "a");
                col_relation_snapshot_t old_image =
                    wl_columnar_relation_snapshot(old);
                uint64_t held = wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor));
                /* The reservation exists in phase 2; phase 3 also owns the
                 * physical descriptor tape with its committed credit. */
                for (stop_slice_phase = 2; stop_slice_phase <= 3;
                    stop_slice_phase++) {
                    stopped = false;
                    wl_columnar_session_test_observed_transaction_checkpoint =
                        stop_slice;
                    int rc = snapshot_evaluate(r);
                    wl_columnar_session_test_observed_transaction_checkpoint =
                        NULL;
                    CHECK(stopped && rc == WL_EVALUATION_CONTROL_CANCELLED &&
                        !r->count && !r->calls && !r->snapshots &&
                        old == session_find_rel(col, "a") &&
                        wl_columnar_relation_snapshot_equal(old_image,
                        wl_columnar_relation_snapshot(old)) &&
                        held >= wl_columnar_memory_reserved(
                            wl_columnar_memory_governor_ref_get(governor)));
                    CHECK(!wl_evaluation_control_reset(control));
                }
            }
            if (side && phase == 2 && computed == 2 &&
                (!joined || runs[0].calls)){
                wl_col_session_t *col = (wl_col_session_t *)r->session;
                col_rel_t *previous = session_find_rel(col, "a");
                col_relation_snapshot_t saved =
                    wl_columnar_relation_snapshot(previous);
                CHECK(!wl_evaluation_control_configure(control,
                    UINT64_C(1000000000)));
                stopped = false; exhaust = observed;
                wl_columnar_expr_test_checkpoint = stop_before_invoke;
                int refusal =
                    snapshot ? snapshot_evaluate(r) : evaluate(r->session);
                wl_columnar_expr_test_checkpoint = NULL;
                CHECK(stopped &&
                    refusal == (exhaust ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                    WL_EVALUATION_CONTROL_CANCELLED) && !r->calls &&
                    !r->count &&
                    session_find_rel(col, "a") == previous &&
                    wl_columnar_relation_snapshot_equal(saved,
                    wl_columnar_relation_snapshot(previous)));
                CHECK(!wl_evaluation_control_reset(control) &&
                    !wl_evaluation_control_configure(control, 0));
            }
            if ((warm_error && phase == 2) || (nonlinear == 10 &&
                computed == 2 && observed && snapshot && phase == 3)) {
                wl_col_session_t *session = (wl_col_session_t *)r->session;
                col_rel_t *old = session_find_rel(session, "a");
                col_relation_snapshot_t saved =
                    wl_columnar_relation_snapshot(old);
                callback.fail = true; callback.fail_at = 2;
                CHECK(snapshot_evaluate(r) ==
                    WL_COLUMNAR_EXPR_CALLBACK_FAILURE);
                CHECK(r->calls == 2 && !r->count && !r->snapshots &&
                    session->pending_full_input_eval);
                if (side) CHECK(session_find_rel(session, "a") == old &&
                        wl_columnar_relation_snapshot_equal(saved,
                        wl_columnar_relation_snapshot(old)));
                callback.fail = false; callback.fail_at = 0;
            }
            int rc = snapshot ? snapshot_evaluate(r) : evaluate(r->session);
            CHECK(!rc);
        }
        if (snapshot) {
            CHECK(!runs[0].count && !runs[1].count);
            if (!phase) CHECK(runs[0].snapshots);
        }
        CHECK(runs[0].snapshots == runs[1].snapshots &&
            !memcmp(runs[0].snapshot, runs[1].snapshot,
            sizeof(runs[0].snapshot)));
        CHECK(runs[0].count == runs[1].count && runs[0].calls == runs[1].calls);
        if (phase == 3 && nonlinear >= 8 && computed == 2 && snapshot &&
            observed)
            CHECK(runs[0].calls > 0);
        CHECK(!memcmp(runs[0].arguments, runs[1].arguments,
            runs[0].calls*sizeof(int64_t)));
        for (uint32_t i = 0; i < runs[0].count; i++) {
            const event_t *a = &runs[0].events[i], *b = &runs[1].events[i];
            CHECK(a->head == b->head && a->sign == b->sign &&
                a->width == b->width &&
                !memcmp(a->cells, b->cells, a->width*sizeof(int64_t)));
        }
        compare_heads(runs, runs+1, "a", shape != 8);
        if (cross) compare_heads(runs, runs+1, "b",
                cross == 1 || cross == 4 || cross == 5);
        if (!shape || shape == 7 || shape == 8) compare_heads(runs, runs+1, "b",
                shape != 7);
        CHECK(col_session_get_iteration_count(runs[0].session) ==
            col_session_get_iteration_count(runs[1].session));
    }
    for (unsigned side = 0; side < 2;
        side++) CHECK(!wl_session_try_destroy(&runs[side].session));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            governor)) && wl_columnar_memory_governor_ref_is_sole(governor));
    wl_columnar_memory_governor_ref_release(governor);
    CHECK(callback.destroyed == (filtered ? 2u : 1u) &&
        !wirelog_extension_registry_destroy(registry));
}

static void
mismatched_join(bool original, bool key)
{
    const char *source =
        ".decl input(x:int64)\n.decl edge(x:int64,y:int64)\n.decl a(x:int64)\n"
        "input(3).\nedge(3,5).\na(x):-input(x).\na(y+0):-a(x),edge(x,y).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    const wl_plan_op_t *ops =
        original ? plan->strata[0].relations[0].ops :
        plan->strata[0].bodies[0].ops;
    wl_plan_op_t *join = (wl_plan_op_t *)&ops[3];
    CHECK(join->op == WL_PLAN_OP_JOIN && join->key_count == 1 &&
        ops[4].op == WL_PLAN_OP_MAP);
    const char *const *saved = join->left_keys; const char *other[] = {"col27"};
    wl_plan_expr_buffer_t *expr = ops[4].map_exprs;
    CHECK(expr->size && expr->data[expr->size-1] == WL_PLAN_EXPR_ARITH_ADD);
    if (key) join->left_keys = other;
    else expr->data[expr->size-1] = WL_PLAN_EXPR_ARITH_SUB;
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = control;
    result_t r = {0};
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &r.session)
        && !wl_session_load_facts(r.session, program));
    wl_session_set_delta_cb(r.session, observe, &r);
    CHECK(evaluate(r.session) == ENOTSUP && !r.count &&
        !session_find_rel((wl_col_session_t *)r.session, "a"));
    CHECK(!wl_session_try_destroy(&r.session));
    join->left_keys = saved; expr->data[expr->size-1] = WL_PLAN_EXPR_ARITH_ADD;
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
}

/* A filtered right side excludes the raw batched producer. Distinct probe
 * and build orders distinguish that fallback from the eligible keyed JOIN. */
static void
fusion_join_order(bool filtered, bool recursive, bool observed, bool diff)
{
    const char *operand = filtered ? "edge(x,y,\"keep\")" : "edge(x,y,t)";
    char source[400];
    snprintf(source, sizeof(source),
        ".decl input(x:int64)\n.decl a(x:int64)\n"
        ".decl edge(x:int64,y:int64,t:string)\ninput(1). input(2). "
        "edge(2,11,\"keep\"). edge(1,21,\"keep\"). "
        "edge(2,12,\"keep\"). edge(1,22,\"keep\"). "
        "a(@call(\"test.carrier\",y)):-input(x),%s. %s", operand,
        recursive ? "a(x):-a(x),a(x)." : "");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    callback_t callback = {.identity = true};
    uint32_t arg = WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.carrier", .arity = 1, .argument_types = &arg,
        .result_type = arg, .invoke = increment, .destroy = destroyed,
        .user_data = &callback
    };
    CHECK(program && registry && !wirelog_extension_register(registry, &desc));
    wirelog_extension_snapshot_t *extensions =
        wirelog_extension_snapshot_acquire(registry);
    wl_plan_t *plan = NULL;
    CHECK(extensions && !wl_plan_from_program_with_snapshot(program, extensions,
        &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    result_t runs[2] = {0};
    for (unsigned side = 0; side < 2; side++) {
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = side ? control : NULL;
        result_t *run = &runs[side]; callback.running = run;
        CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
            plan, 1,
            extensions, &options,
            &run->session) && !wl_session_load_facts(run->session, program));
        if (observed) wl_session_set_delta_cb(run->session, observe, run);
        wl_col_session_t *col = COL_SESSION(run->session);
        col->diff_enabled = diff;
        if (col->join_batch_bytes && col->join_batch_strict) {
            CHECK(evaluate(run->session) == ENOTSUP && !run->calls &&
                !run->count);
            CHECK(evaluate(run->session) == ENOTSUP && !run->calls &&
                !run->count);
        } else {
            const int64_t probe[] = {11, 21, 12, 22},
                hashed[] = {22, 21, 12, 11};
            const int64_t *first = filtered ||
                !col->join_batch_bytes ? probe : hashed;
            callback.fail = true; callback.fail_at = 3;
            CHECK(evaluate(run->session) == WL_COLUMNAR_EXPR_CALLBACK_FAILURE &&
                run->calls == 3 && !run->count &&
                !memcmp(run->arguments, first, 3 * sizeof(*first)));
            callback.fail = false; run->calls = 0;
            CHECK(!evaluate(run->session) &&
                run->calls == (recursive ? 16u : 4u) &&
                run->count == (observed ? 4u : 0u));
            for (unsigned i = 0; i < run->calls; i++) {
                bool regular = i < 8 && (filtered || !col->join_batch_bytes);
                CHECK(run->arguments[i] == (regular ? probe : hashed)[i % 4]);
            }
            if (!recursive) {
                int64_t extra = 3, one = 1;
                CHECK(!wl_session_insert(run->session, "input", &extra, 1, 1));
                run->calls = run->count = 0;
                const int64_t *insertion = observed && diff ? hashed : first;
                callback.fail = true; callback.fail_at = 2;
                CHECK(evaluate(run->session) ==
                    WL_COLUMNAR_EXPR_CALLBACK_FAILURE &&
                    run->calls == 2 && !run->count &&
                    !memcmp(run->arguments, insertion, 2 * sizeof(*insertion)));
                callback.fail = false; run->calls = 0;
                CHECK(!evaluate(run->session) && run->calls == 4 &&
                    !run->count &&
                    !memcmp(run->arguments, insertion, sizeof(probe)));
                CHECK(!wl_session_remove(run->session, "input", &one, 1, 1));
                run->calls = run->count = 0;
                bool regular = filtered || !col->join_batch_bytes;
                CHECK(!evaluate(run->session) && run->calls == 2 &&
                    run->count == (observed ? 2u : 0u) &&
                    run->arguments[0] == (regular ? 11 : 12) &&
                    run->arguments[1] == (regular ? 12 : 11));
            }
        }
    }
    CHECK(!wirelog_extension_unregister(registry, "test.carrier"));
    if (runs[0].calls) compare_heads(runs, runs+1, "a", recursive);
    for (unsigned side = 0; side < 2; side++)
        CHECK(!wl_session_try_destroy(&runs[side].session));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    wirelog_extension_snapshot_release(extensions);
    CHECK(!wirelog_extension_registry_destroy(registry) &&
        callback.destroyed == 1);
}

/* Distinct compiled plans give each side a fresh intern table. Sharing one
 * table would let the first caller assign all the IDs before the other JOIN. */
static void
nonrecursive_join_string_handles(bool filtered, bool observed)
{
    const char *operand = filtered ? "edge(x,s,\"keep\")" : "edge(x,s,t)";
    char source[400];
    snprintf(source, sizeof(source),
        ".decl input(x:int64)\n.decl a(s:string)\n"
        ".decl edge(x:int64,s:string,t:string)\ninput(1). input(2). "
        "edge(2,\"box\",\"keep\"). edge(1,\"ape\",\"keep\"). "
        "edge(2,\"cat\",\"keep\"). edge(1,\"dog\",\"keep\"). "
        "edge(4,\"elm\",\"keep\"). edge(3,\"fir\",\"keep\"). "
        "edge(4,\"gum\",\"keep\"). edge(3,\"oak\",\"keep\"). "
        "a(to_upper(s)):-input(x),%s.", operand);
    const char *names[] = {"BOX", "APE", "CAT", "DOG", "ELM", "FIR", "GUM",
                           "OAK"};
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    int64_t expected[2][8];
    int results[2] = {0};
    for (unsigned side = 0; side < 2; ++side) {
        wirelog_error_t err;
        wirelog_program_t *program = wirelog_parse_string(source, &err);
        wl_plan_t *plan = NULL;
        CHECK(program && !wl_plan_from_program(program, &plan));
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = side ? control : NULL;
        result_t run = {0};
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &run.session) && !wl_session_load_facts(run.session,
            program));
        if (observed) wl_session_set_delta_cb(run.session, observe, &run);
        for (unsigned phase = 0; phase < 2; ++phase) {
            if (phase) {
                const int64_t new_keys[] = {3, 4};
                CHECK(!wl_session_insert(run.session, "input", new_keys, 2, 1));
            }
            int rc = evaluate(run.session);
            if (!side) results[phase] = rc;
            CHECK(rc == results[phase]);
            if (rc) {
                CHECK(rc == ENOTSUP &&
                    COL_SESSION(run.session)->join_batch_strict);
                break;
            }
            for (unsigned i = 0; i < 8; ++i) {
                int64_t handle = wl_intern_get(plan->intern, names[i]);
                CHECK((handle >= 0) == (phase || i < 4));
                if (!side) expected[phase][i] = handle;
                else CHECK(handle == expected[phase][i]);
            }
        }
        CHECK(!wl_session_try_destroy(&run.session));
        wl_plan_free(plan); wirelog_program_free(program);
    }
    wl_evaluation_control_release(control);
}

static void
nonrecursive_insert_slices(unsigned family, bool observed)
{
    bool prefilter = family == 6;
    bool negated = family == 7;
    bool independent = family == 4 || family == 5;
    unsigned shape = family >= 4 ? 1 : family;
    const char *programs[] = {
        "a(@call(\"test.carrier\",x)):-input(x),x>0.",
        "a(@call(\"test.carrier\",y)):-input(x),edge(x,y).",
        "a(@call(\"test.carrier\",y)):-edge(x,y),edge(x,y).",
        "b(@call(\"test.carrier\",y)):-input(x),edge(x,y). a(@call(\"test.carrier\",z)):-b(z)."
    };
    char text[512];
    snprintf(text, sizeof(text),
        ".decl input(x:int64)\n.decl edge(x:int64,y:int64)\n"
        ".decl extra(x:int64)\n.decl a(x:int64)\n%s"
        "input(1). input(2). edge(1,8). edge(2,9). edge(4,12). extra(10). %s %s",
        prefilter ? ".decl link(y:int64,z:int64)\n" :
        (shape == 3 || independent) ? ".decl b(x:int64)\n" : "",
        prefilter ?
        "link(8,8). link(9,9). link(12,12). a(@call(\"test.carrier\",z)):-input(x),edge(x,y),link(y,z)."
        :
        negated ? "a(@call(\"test.carrier\",x)):-input(x),!extra(x)." :
        programs[shape],
        family == 4?"b(count(x)):-extra(x).":family ==
        5?"b(x):-extra(x). b(x):-b(x).":"");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    if (prefilter) {
        wirelog_opt_config_t config = {0};
        config.enable_semijoin = true; config.max_join_search_space = 1024;
        CHECK(program && wirelog_optimize_with_config(program, &config,
            &error));
    }
    callback_t callback = {.identity = true};
    uint32_t arg = WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    wirelog_extension_descriptor_t descriptor = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION,
        .size = sizeof(descriptor),
        .name = "test.carrier", .arity = 1, .argument_types = &arg,
        .result_type = arg,
        .invoke = increment, .destroy = destroyed, .user_data = &callback
    };
    CHECK(program && registry && !wirelog_extension_register(registry,
        &descriptor));
    wirelog_extension_snapshot_t *extensions =
        wirelog_extension_snapshot_acquire(registry);
    wl_plan_t *plan = NULL;
    CHECK(extensions && !wl_plan_from_program_with_snapshot(program, extensions,
        &plan));
    if (prefilter || negated) {
        const wl_plan_body_t *b = &plan->strata[0].bodies[0];
        unsigned matches = 0;
        for (uint32_t n = 0; n < b->op_count; n++) {
            if (b->ops[n].op ==
                (prefilter ? WL_PLAN_OP_SEMIJOIN :
                WL_PLAN_OP_ANTIJOIN)) matches++;
        }
        CHECK(matches == 1);
    }
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    result_t runs[2] = {0};
    for (unsigned side = 0; side < 2; side++) {
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = side?control:NULL;
        CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
            plan, 1, extensions, &options, &runs[side].session)
            && !wl_session_load_facts(runs[side].session, program));
        if (observed)wl_session_set_delta_cb(runs[side].session, observe,
                &runs[side]);
    }
    bool previous[2][32] = {0};
    for (unsigned phase = 0; phase < 7; phase++) {
        for (unsigned side = 0; side < 2; side++) {
            result_t *r = &runs[side]; callback.running = r;
            r->snapshots = r->calls = r->count = 0;
            memset(r->snapshot, 0, sizeof(r->snapshot));
            int64_t input = 3, edge[] = {3, 14}, unrelated = 11, matching = 4;
            if (phase == 1)CHECK(!wl_session_insert(r->session, "input", &input,
                    1, 1));
            if (phase == 2)CHECK(!wl_session_insert(r->session, "edge", edge, 1,
                    2));
            if (phase == 3 && prefilter) {
                int64_t link[] = {14, 14};
                CHECK(!wl_session_insert(r->session, "link", link, 1, 2));
            }
            if (phase == 3 && !prefilter)CHECK(!wl_session_insert(r->session,
                    "extra",
                    &unrelated, 1, 1));
            if (phase == 4)CHECK(!wl_session_insert(r->session, "input",
                    &matching, 1, 1));
            if (phase == 5)CHECK(!wl_session_remove(r->session, "input", &input,
                    1, 1));
            if (phase == 4 && shape != 2) {
                col_rel_t *old = session_find_rel(COL_SESSION(r->session), "a");
                col_relation_snapshot_t saved =
                    wl_columnar_relation_snapshot(old);
                callback.fail = true; callback.fail_at = 1;
                int rc = snapshot_evaluate(r);
                CHECK(rc == WL_COLUMNAR_EXPR_CALLBACK_FAILURE &&
                    r->calls == 1 && !r->count && !r->snapshots);
                if (side)CHECK(old == session_find_rel(COL_SESSION(r->session),
                        "a") &&
                        wl_columnar_relation_snapshot_equal(saved,
                        wl_columnar_relation_snapshot(old)));
                callback.fail = false;
            }
            int rc = snapshot_evaluate(r);
            CHECK(!rc);
            if (!side || !observed) CHECK(!r->count);
        }
        /* Raw SNAPSHOT only delivers its final image. Controlled SNAPSHOT
         * also notifies the observer of the committed changes to each head. */
        if (observed) {
            int changes[2][32] = {0};
            for (unsigned i = 0; i < runs[1].count; i++) {
                const event_t *event = &runs[1].events[i];
                CHECK(event->width == 1 && event->cells[0] >= 0 &&
                    event->cells[0] < 32);
                unsigned head = event->head == 'a' ? 0 : 1;
                CHECK(!changes[head][event->cells[0]]);
                changes[head][event->cells[0]] = event->sign;
            }
            for (unsigned head = 0; head < 2; head++) {
                for (unsigned value = 0; value < 32; value++) {
                    bool present = runs[0].snapshot[head][0][value] != 0;
                    CHECK(changes[head][value] ==
                        (int)present-previous[head][value]);
                    previous[head][value] = present;
                }
            }
        }
        CHECK(runs[0].calls == runs[1].calls && !memcmp(runs[0].arguments,
            runs[1].arguments, runs[0].calls*sizeof(int64_t)));
        CHECK(runs[0].snapshots == runs[1].snapshots &&
            !memcmp(runs[0].snapshot, runs[1].snapshot,
            sizeof(runs[0].snapshot)));
        if (observed && shape == 1 && phase == 1) {
            if (negated) CHECK(runs[0].calls == 3);
            else CHECK(!runs[0].calls);
        }
        if (observed && prefilter && phase == 3) CHECK(runs[0].calls == 1);
        if (observed && shape == 2 && phase == 2)CHECK(runs[0].calls == 2);
        compare_heads(runs, runs+1, "a", false);
        if (shape == 3 || independent)compare_heads(runs, runs+1, "b",
                family == 5);
        CHECK(col_session_get_iteration_count(runs[0].session) ==
            col_session_get_iteration_count(runs[1].session));
    }
    CHECK(!wirelog_extension_unregister(registry, "test.carrier"));
    for (unsigned side = 0; side < 2;
        side++) CHECK(!wl_session_try_destroy(&runs[side].session));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    wirelog_extension_snapshot_release(extensions);
    CHECK(!wirelog_extension_registry_destroy(registry) &&
        callback.destroyed == 1);
}

static void
inferred_fusion_type(bool right)
{
    const char *source = right ?
        ".decl input(x:int64,t:string)\n.decl edge(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n"
        "input(4,\"q\"). edge(3,1). edge(1,4). b(x,t):-input(x,t)."
        " a(x,y):-edge(x,y). a(x,z+strlen(t)-1):-a(x,y),a(y,z),b(z,t)." :
        ".decl input(x:int64,t:string)\n.decl a(x:int64,y:int64)\n"
        "input(3,\"a\"). input(1,\"abcd\").\nb(x,t):-input(x,t)."
        " a(x,strlen(t)):-b(x,t). a(x,z):-a(x,y),a(y,z).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    uint32_t count;
    wl_plan_op_t *ops = fusion_test_copy(plan, 1, 1, 2, &count);
    uint8_t *load = NULL;
    for (uint32_t i = 0; i < count; i++) {
        if (ops[i].op != WL_PLAN_OP_MAP || ops[i].map_expr_count < 2)
            continue;
        wl_plan_expr_buffer_t *expr = &ops[i].map_exprs[1];
        if (!expr->size || expr->data[expr->size-1] !=
            (right ? WL_PLAN_EXPR_ARITH_SUB :
            WL_PLAN_EXPR_STR_FN_STRLEN)) continue;
        /* The actual string operand is the input of strlen in both tapes. */
        for (uint32_t pos = 0; pos < expr->size; ) {
            uint8_t tag = expr->data[pos];
            if (tag != WL_PLAN_EXPR_VAR &&
                tag != WL_PLAN_EXPR_VAR_STRING) break;
            uint16_t bytes;
            CHECK(expr->size-pos >= 3);
            memcpy(&bytes, expr->data+pos+1, sizeof(bytes));
            CHECK(expr->size-pos-3 >= bytes);
            uint32_t next = pos + 3 + bytes;
            if (next < expr->size &&
                expr->data[next] == WL_PLAN_EXPR_STR_FN_STRLEN) {
                load = &expr->data[pos]; break;
            }
            pos = next;
        }
    }
    CHECK(load);
    const uint8_t original = *load;
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    result_t runs[2] = {0};
    for (unsigned side = 0; side < 2; side++) {
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = side ? control : NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &runs[side].session) &&
            !wl_session_load_facts(runs[side].session, program));
        wl_session_set_delta_cb(runs[side].session, observe, &runs[side]);
        if (side) {
            *load = WL_PLAN_EXPR_VAR_FLOAT;
            CHECK(evaluate(runs[side].session) == ENOTSUP &&
                !runs[side].count &&
                !session_find_rel(COL_SESSION(runs[side].session), "a") &&
                !session_find_rel(COL_SESSION(runs[side].session), "b"));
            *load = original;
        }
        CHECK(!evaluate(runs[side].session));
    }
    CHECK(runs[0].count && runs[1].count);
    compare_heads(runs, runs+1, "a", true);
    if (right) {
        const wl_plan_body_t *body = &plan->strata[1].bodies[0];
        wl_plan_expr_buffer_t *expr = NULL;
        for (uint32_t i = 1; i < body->op_count; i++)
            if (body->ops[i].op == WL_PLAN_OP_MAP &&
                body->ops[i-1].op == WL_PLAN_OP_JOIN)
                expr = &body->ops[i].map_exprs[1];
        CHECK(expr && expr->size && expr->data[0] == WL_PLAN_EXPR_VAR);
        uint8_t *saved = expr->data, *altered = malloc(expr->size);
        CHECK(altered); memcpy(altered, saved, expr->size);
        altered[0] = WL_PLAN_EXPR_VAR_STRING;
        for (unsigned side = 0; side < 2; side++) {
            result_t *r = &runs[side];
            r->count = 0;
            int64_t insert[2] = {1, wl_intern_get(plan->intern, "q")};
            CHECK(!wl_session_insert(r->session, "input", insert, 1, 2));
            if (side) {
                col_rel_t *old = session_find_rel(COL_SESSION(r->session), "a");
                col_relation_snapshot_t image =
                    wl_columnar_relation_snapshot(old);
                expr->data = altered;
                CHECK(snapshot_evaluate(r) == ENOTSUP && !r->snapshots &&
                    !r->count &&
                    old == session_find_rel(COL_SESSION(r->session), "a") &&
                    wl_columnar_relation_snapshot_equal(image,
                    wl_columnar_relation_snapshot(old)));
                expr->data = saved;
            }
            CHECK(!snapshot_evaluate(r) && !r->count);
        }
        CHECK(runs[0].snapshots == runs[1].snapshots &&
            !memcmp(runs[0].snapshot, runs[1].snapshot,
            sizeof(runs[0].snapshot)));
        compare_heads(runs, runs+1, "a", true);
        free(altered);
    }
    for (unsigned side = 0; side < 2; side++)
        CHECK(!wl_session_try_destroy(&runs[side].session));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
invalid_fusion_rotation(void)
{
    const char *source =
        ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n"
        "input(3,1). input(1,4).\na(x,y+0):-input(x,y)."
        " a(x,z+0):-a(x,y),a(y,q),a(q,z).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    uint32_t count;
    wl_plan_op_t *ops = fusion_test_copy(plan, 0, 2, 3, &count);
    CHECK(count > 4);
    CHECK(ops[2].delta_mode == WL_DELTA_FORCE_FULL &&
        ops[4].delta_mode == WL_DELTA_FORCE_DELTA);
    ops[2].delta_mode = WL_DELTA_FORCE_DELTA;
    ops[4].delta_mode = WL_DELTA_FORCE_FULL;
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = control;
    result_t run = {0};
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &run.session) &&
        !wl_session_load_facts(run.session, program));
    wl_session_set_delta_cb(run.session, observe, &run);
    CHECK(evaluate(run.session) == ENOTSUP && !run.count &&
        !session_find_rel(COL_SESSION(run.session), "a"));
    CHECK(!wl_session_try_destroy(&run.session));
    ops[2].delta_mode = WL_DELTA_FORCE_FULL;
    ops[4].delta_mode = WL_DELTA_FORCE_DELTA;
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
}

/* Raw serial AUTO can consume a registered first-round peer delta after a
 * previous head has populated the full relation in the same sub-pass. */
static void
named_head(unsigned heads, unsigned width, unsigned target, unsigned kind,
    unsigned mode, unsigned history, bool failure, bool nonlinear)
{
    const char *vars = width == 2 ? "x,y" : "x",
        *cols = width == 2 ? "x:int64,y:int64" : "x:int64";
    const char *peer = heads == 1 ? "a" : heads == 2 ? "b" : "c";
    char declarations[160] = "", source[560];
    for (unsigned i = 0; i < heads; ++i) {
        size_t used = strlen(declarations);
        snprintf(declarations+used, sizeof(declarations)-used, ".decl %c(%s)\n",
            'a'+i, cols);
    }
    int used = snprintf(source, sizeof(source),
            ".decl input(%s)\n%sinput(%s). input(%s).\n"
            "a(%s):-input(%s).\na(%s):-%s(%s)%s.\n", cols, declarations,
            width == 2 ? "1,8" : "1", width == 2 ? "2,9" : "2",
            width == 2 ? "x+0,y" : "x+0", vars, vars, peer, vars,
            heads == 1 ? ",@call(\"test.named\",x)" : "");
    if (heads > 1)
        used += snprintf(source+used, sizeof(source)-used,
                "b(%s):-a(%s),@call(\"test.named\",x).\n", vars, vars);
    if (heads == 3)
        snprintf(source+used, sizeof(source)-used, "c(%s):-b(%s).", vars, vars);
    bool strata = heads == 4;
    if (strata) {
        heads = 2;
        snprintf(source, sizeof(source),
            ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
            "input(1). input(2).\na(x+0):-input(x). a(x):-a(x),@call(\"test.named\",x).\n"
            "b(x+0):-a(x). b(x):-b(x),@call(\"test.named\",x).");
    }
    if (nonlinear) {
        snprintf(source, sizeof(source),
            ".decl input(x:int64,y:int64)\n.decl a(x:int64,y:int64)\n"
            "input(1,8). input(2,9). input(8,2).\n"
            "a(x+0,y):-input(x,y),@call(\"test.named\",x). "
            "a(x,z):-a(x,y),a(y,z).");
    }
    callback_t callback = {0}; wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wirelog_extension_registry_t *registry =
        wirelog_extension_registry_create();
    uint32_t arg = WIRELOG_EXTENSION_VALUE_INT64;
    wirelog_extension_descriptor_t desc = {
        .abi_version = WIRELOG_EXTENSION_ABI_VERSION, .size = sizeof(desc),
        .name = "test.named", .arity = 1, .argument_types = &arg,
        .result_type = WIRELOG_EXTENSION_VALUE_BOOL, .invoke = predicate,
        .destroy = destroyed, .user_data = &callback
    };
    CHECK(program && registry && !wirelog_extension_register(registry, &desc));
    wirelog_extension_snapshot_t *extensions =
        wirelog_extension_snapshot_acquire(registry);
    wl_plan_t *plan = NULL; wl_evaluation_control_t *control = NULL;
    CHECK(extensions && !wl_plan_from_program_with_snapshot(program, extensions,
        &plan)
        && !wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    result_t runs[2] = {0}; bool retained[2] = {false};
    for (unsigned side = 0; side < 2; side++) {
        result_t *r = runs+side; callback.running = r;
        wl_session_options_t options; wl_session_options_init(&options);
        if (side) {
            options.evaluation_control = control;
            options.memory_governor = governor;
        }
        CHECK(!wl_session_create_with_snapshot_options(wl_backend_columnar(),
            plan, 1,
            extensions, &options,
            &r->session) && !wl_session_load_facts(r->session, program));
        if (mode == 2) wl_session_set_delta_cb(r->session, observe, r);
        if (history) {
            CHECK(!(mode ? snapshot_evaluate(r) : evaluate(r->session)));
            r->calls = r->count = r->snapshots = 0;
            memset(r->snapshot, 0, sizeof(r->snapshot));
            const int64_t next[2] = {4, 10}, first[2] = {1, 8};
            CHECK(!(history == 1 ? wl_session_insert(r->session, "input", next,
                1, width)
                : wl_session_remove(r->session, "input", first, 1, width)));
        }
        wl_col_session_t *col = (wl_col_session_t *)r->session;
        char delta_name[] = "$d$a"; delta_name[3] += target;
        col_rel_t *delta = col_rel_new_like(delta_name,
                session_find_rel(col, "input"));
        int64_t value[2] = {kind == 1 ? 2 : 3,
                            kind == 1 ? 9 : nonlinear ? 1 : 11};
        bool denied = false;
        CHECK(delta && (!kind || !col_rel_append_rows_atomic(delta, value, 1,
            width, &denied))
            && !session_add_rel(col, delta));
        if (strata) {
            col_rel_t *later = col_rel_new_like("$d$b",
                    session_find_rel(col, "input"));
            CHECK(later && !session_add_rel(col, later));
        }
        if (kind == 3) {
            CHECK(width == 2);
            wirelog_column_type_t wrong[2] = { WIRELOG_TYPE_INT64,
                                               WIRELOG_TYPE_STRING };
            wirelog_column_type_t *saved = delta->column_types;
            delta->column_types = wrong;
            if (side) CHECK((mode ? snapshot_evaluate(r) :
                    evaluate(r->session)) == ENOTSUP &&
                    !r->calls && !r->count && !r->snapshots &&
                    session_find_rel(col, delta_name) == delta);
            delta->column_types = saved;
        }
        if (failure) {
            callback.fail = true;
            CHECK((mode ? snapshot_evaluate(r) : evaluate(r->session)) ==
                WL_COLUMNAR_EXPR_CALLBACK_FAILURE && !r->count &&
                !r->snapshots);
            CHECK(!!session_find_rel(col,
                delta_name) == (mode == 2 && history == 1));
            if (strata) CHECK(!!session_find_rel(col, "$d$b") == !mode);
            callback.fail = false;
        }
        CHECK(!(mode ? snapshot_evaluate(r) : evaluate(r->session)));
        if (strata) CHECK(!session_find_rel(col, "$d$b"));
        if (nonlinear && !history) {
            col_rel_t *a = session_find_rel(col, "a");
            bool transitive = false;
            CHECK(a && a->ncols == 2 && r->calls > 0);
            for (uint32_t i = 0; i < a->nrows; i++)
                if (a->columns[0][i] == 1 && a->columns[1][i] == 9)
                    transitive = true;
            CHECK(transitive);
        }
        retained[side] = session_find_rel(col, delta_name) == delta;
        CHECK(retained[side] == (mode == 2 && history == 1 && !failure));
    }
    CHECK(runs[0].calls == runs[1].calls && !memcmp(runs[0].arguments,
        runs[1].arguments,
        runs[0].calls*sizeof(int64_t)));
    CHECK(!runs[0].count && !runs[1].count &&
        runs[0].snapshots == runs[1].snapshots
        && !memcmp(runs[0].snapshot, runs[1].snapshot,
        sizeof(runs[0].snapshot)));
    for (unsigned i = 0; i < heads; i++) {
        char name[] = "a"; name[0] += i;
        compare_heads(runs, runs+1, name, true);
    }
    CHECK(col_session_get_iteration_count(runs[0].session) ==
        col_session_get_iteration_count(runs[1].session));
    for (unsigned side = 0; side < 2;
        side++) CHECK(!wl_session_try_destroy(&runs[side].session));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wirelog_extension_unregister(registry, "test.named"));
    wirelog_extension_snapshot_release(extensions);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            governor)) &&
        wl_columnar_memory_governor_ref_is_sole(governor));
    wl_columnar_memory_governor_ref_release(governor);
    CHECK(!wirelog_extension_registry_destroy(registry) &&
        callback.destroyed == 1);
}
static void
fusion_implicit_lanes(bool invalid)
{
    const char *source =
        ".decl input(x:int64,y:int64)\n.decl extra(x:int64,t:string)\n.decl a(x:int64,y:int64)\n"
        "input(3,1). input(1,4). extra(4,\"q\").\n"
        "a(x,y):-input(x,y). a(x,z+strlen(t)-1):-a(x,y),a(y,z),extra(z,t).";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_plan_expr_buffer_t *saved[2]; uint8_t *bad = NULL, digit = 0;
    for (uint32_t k = 0; k < 2; k++) {
        uint32_t count;
        wl_plan_op_t *ops = fusion_test_copy(plan, 0, k, 2, &count);
        CHECK(count > 1);
        CHECK(ops[1].op == WL_PLAN_OP_MAP && ops[1].map_expr_count == 2);
        saved[k] = ops[1].map_exprs;
        ops[1].map_exprs = NULL; ops[1].map_expr_count = 0;
        if (k == 1 && invalid) {
            for (uint32_t i = 2; i < count; i++) {
                if (ops[i].op != WL_PLAN_OP_MAP)continue;
                wl_plan_expr_buffer_t *expr = &ops[i].map_exprs[0];
                CHECK(expr->size >= 7 && expr->data[0] == WL_PLAN_EXPR_VAR);
                bad = expr->data;
            }
            CHECK(bad);
            digit = *bad;
            *bad = WL_PLAN_EXPR_VAR_STRING;
        }
    }
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    result_t runs[2] = {0};
    for (unsigned side = invalid?1:0; side < 2; side++) {
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = side?control:NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &runs[side].session) &&
            !wl_session_load_facts(runs[side].session, program));
        wl_session_set_delta_cb(runs[side].session, observe, &runs[side]);
        CHECK(evaluate(runs[side].session) == (invalid?ENOTSUP:0));
    }
    if (invalid) {
        CHECK(!runs[1].count && !session_find_rel(COL_SESSION(runs[1].session),
            "a"));
        *bad = digit;
    }else{
        CHECK(runs[0].count == 3 && runs[1].count == 3);
        compare_heads(runs, runs+1, "a", true);
    }
    for (unsigned side = invalid?1:0; side < 2;
        side++) CHECK(!wl_session_try_destroy(&runs[side].session));
    for (uint32_t k = 0; k < 2; k++) {
        uint32_t count;
        wl_plan_op_t *ops = fusion_test_copy(plan, 0, k, 2, &count);
        ops[1].map_exprs = saved[k];
        ops[1].map_expr_count = 2;
    }
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
}

extern void (*wl_columnar_session_test_body_financier_resumed)(
    wl_col_session_t *,
    const wl_session_source_finance_t *, unsigned, uint64_t);
static unsigned scalar_body_resumes;
static void check_scalar_body_limit(wl_col_session_t *session,
    const wl_session_source_finance_t *source, unsigned action,
    uint64_t generation)
{
    (void)action;
    CHECK(session && generation && source->active && source->control);
    if (source->id == 1) return;
    wl_evaluation_control_report_t previous;
    CHECK(!wl_evaluation_control_report(source->control, &previous));
    CHECK(previous.attempt_id && previous.limit == source->limit);
    if (previous.limit == 2048) ++scalar_body_resumes;
}

int main(int argc, char **argv)
{
    if (argc == 2 && (!strcmp(argv[1],
        "nonrecursive-slices") || !strcmp(argv[1],
        "nonrecursive-slices-batch"))) {
        bool batch = !strcmp(argv[1], "nonrecursive-slices-batch");
        for (unsigned shape = 0; shape < 8; shape++) {
            if (batch && shape == 5) continue;
            nonrecursive_insert_slices(shape, false);
            nonrecursive_insert_slices(shape, true);
        }
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "join-order")) {
        for (unsigned f = 0; f < 2; f++) {
            fusion_join_order(f, true, true, true);
            nonrecursive_join_string_handles(f, false);
            nonrecursive_join_string_handles(f, true);
            for (unsigned observer = 0; observer < 2; observer++)
                for (unsigned diff = 0; diff < 2; diff++)
                    fusion_join_order(f, false, observer, diff);
        }
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "named-fusion")) {
        wl_columnar_session_test_body_financier_resumed =
            check_scalar_body_limit;
        for (unsigned mode = 0; mode < 3; mode++)
            for (unsigned history = 0; history < 3; history++)
                for (unsigned failure = 0; failure < 2; failure++)
                    named_head(1, 2, 0, 2, mode, history, failure != 0, true);
        CHECK(scalar_body_resumes);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "named-heads")) {
        for (unsigned m = 0; m < 3; ++m)for (unsigned f = 0; f < 2; ++f)
                for (unsigned k = 0; k < 3;
                    ++k) named_head(2, 1, 0, k, m, 0, f, false);
        for (unsigned m = 0; m < 3; ++m)for (unsigned h = 1; h <= 3; ++h)
                for (unsigned i = 0; i < h;
                    ++i) named_head(h, 2, i, 2, m, 0, false, false);
        for (unsigned m = 0; m < 3; ++m)for (unsigned hist = 1; hist < 3;
                ++hist)
                for (unsigned f = 0; f < 2;
                    ++f) named_head(2, 1, 0, 2, m, hist, f, false);
        for (unsigned m = 0; m < 3; ++m) {
            named_head(2, 2, 0, 3, m, 0, false, false);
            named_head(4, 1, 0, 2, m, 0, true, false);
        }
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "joined-arms")) {
        for (unsigned s = 301; s < 307; s++)
            for (unsigned c = 1; c < (s == 305?2:3); c++)
                for (unsigned mode = 0; mode < 4;
                    mode++) run(s, c, mode%2, mode >= 2, false);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "snapshot")) {
        for (unsigned s = 0; s < 9; s++)for (unsigned c =
                (s == 3 || s == 5) ? 2:1;
                c < 3; c++) {
                run(s, c, false, true, false); run(s, c, true, true, false);
            }
        for (unsigned s = 9; s <= 12; ++s) run(s, 2, true, true, false);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "filters")) {
        const unsigned shapes[] = {0, 1, 2, 3, 7};
        for (unsigned i = 0; i < sizeof(shapes)/sizeof(shapes[0]); i++)
            for (unsigned c = shapes[i] == 3?2:0; c < 3; c++) {
                run(shapes[i], c, true, false, true);
                run(shapes[i], c, false, true, true);
                run(shapes[i], c, true, true, true);
            }
        return 0;
    }
    if ((argc == 2 || argc == 3) && !strcmp(argv[1], "k-cross")) {
        const char *families[] = {"peer", "reader", "prior", "peers", "strata",
                                  "inferred", "prior_right"};
        bool found = false;
        for (unsigned family = 0;
            family < sizeof(families) / sizeof(families[0]); family++) {
            if (argc == 3 && strcmp(argv[2], families[family])) continue;
            found = true;
            if (family == 5) {
                inferred_fusion_type(false); inferred_fusion_type(true);
            }
            for (unsigned expression = 0; expression < 4; expression++)
                for (unsigned observed = 0; observed < 2; observed++)
                    for (unsigned snapshot = 0; snapshot < 2; snapshot++)
                        run(100 + family, expression, observed != 0,
                            snapshot != 0, false);
        }
        CHECK(found);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "nonlinear")){
        for (unsigned shape = 13; shape <= 15; shape++){
            for (unsigned expr = 0; expr <= 2; expr++){
                run(shape, expr, true, false, false);
                run(shape, expr, false, true, false);
                run(shape, expr, true, true, false);
                if (expr)run(shape, expr, true, false, true);
            }
        }
        return 0;
    }
    if (argc >= 2 && !strcmp(argv[1], "fusion_group")) {
        unsigned first = 16, last = 19;
        unsigned first_expr = 1, last_expr = 2;
        if (argc != 2) {
            if (!strcmp(argv[2], "16-17")) last = 17;
            else if (!strcmp(argv[2], "18")) first = last = 18;
            else if (!strcmp(argv[2], "19")) first = last = 19;
            else return 2;
            if (argc > 3) {
                if (argc != 4 || first != 19) return 2;
                if (!strcmp(argv[3], "1")) last_expr = 1;
                else if (!strcmp(argv[3], "2")) first_expr = 2;
                else return 2;
            }
        }
        if (first == 16) invalid_fusion_rotation();
        for (unsigned shape = first; shape <= last; ++shape)
            for (unsigned expr = first_expr; expr <= last_expr; expr++) {
                run(shape, expr, true, false, false);
                run(shape, expr, false, true, false);
                run(shape, expr, true, true, false);
                if (expr == 2) run(shape, expr, true, false, true);
            }
        return 0;
    }
    if (argc >= 2 && !strcmp(argv[1], "fusion_mixed")) {
        unsigned first = 20, last = 22;
        if (argc != 2) {
            if (argc != 3) return 2;
            if (!strcmp(argv[2], "20-21")) last = 21;
            else if (!strcmp(argv[2], "22")) first = 22;
            else return 2;
        }
        if (first == 20) {
            fusion_implicit_lanes(false);
            fusion_implicit_lanes(true);
        }
        for (unsigned shape = first; shape <= last; shape++)
            for (unsigned expr = 1; expr <= 2; expr++) {
                run(shape, expr, true, false, false);
                run(shape, expr, false, true, false);
                run(shape, expr, true, true, false);
            }
        return 0;
    }
    CHECK(argc == 1);
    for (unsigned original = 0; original < 2; original++)
        for (unsigned key = 0; key < 2; key++)mismatched_join(original, key);
    for (unsigned s = 0; s < 9; s++)
        for (unsigned c = s == 3 || s == 5 ? 2 : s == 4 ? 1 : 0; c < 3; c++)
            for (unsigned o = 0; o < 2; o++)run(s, c, o, false, false);
    return 0;
}
