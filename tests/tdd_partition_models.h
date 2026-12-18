/* Independent finite-set models for test_tdd_partition_metadata (#2239).
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 */
#ifndef TESTS_TDD_PARTITION_MODELS_H
#define TESTS_TDD_PARTITION_MODELS_H

/* Each matrix row is a set of second-column values. A unary input uses
 * column zero. The ternary input's last lane is existential in its rule. */
#define DOMAIN 40
#define BIT(i) (UINT64_C(1) << (i))

typedef struct {
    uint64_t row[DOMAIN];
} pairs_t;

static pairs_t
compose(pairs_t left, pairs_t right)
{
    pairs_t out = { 0 };
    for (unsigned x = 0; x < DOMAIN; x++)
        for (unsigned y = 0; y < DOMAIN; y++)
            if (left.row[x] & BIT(y))
                out.row[x] |= right.row[y];
    return out;
}

static pairs_t
transpose(pairs_t in)
{
    pairs_t out = { 0 };
    for (unsigned x = 0; x < DOMAIN; x++)
        for (unsigned y = 0; y < DOMAIN; y++)
            if (in.row[x] & BIT(y))
                out.row[y] |= BIT(x);
    return out;
}

static void
extend(pairs_t *out, pairs_t in)
{
    for (unsigned x = 0; x < DOMAIN; x++)
        out->row[x] |= in.row[x];
}

static void
emit_pairs(struct model *m, const char *name, pairs_t in)
{
    for (unsigned x = 0; x < DOMAIN; x++)
        for (unsigned y = 0; y < DOMAIN; y++)
            if (in.row[x] & BIT(y))
                add_tuple(m, name, 2, x, y, 0);
}

/* a(x,y,z) and b(x,y) are mutually recursive. In the first a rule
 * z=y, and in the second z=x. Keep the third lane for the b join. */
static void
wider_model(struct model *m, pairs_t e, unsigned n)
{
    uint64_t a[DOMAIN][DOMAIN] = { { 0 } };
    pairs_t b = { 0 };
    for (unsigned x = 0; x < n; x++)
        for (unsigned y = 0; y < n; y++)
            if (e.row[x] & BIT(y))
                for (unsigned z = 0; z < n; z++)
                    if ((e.row[y] & BIT(z)) && !(e.row[z] & BIT(y)))
                        a[z][x] |= BIT(x);
    bool changed;
    do {
        changed = false;
        for (unsigned x = 0; x < n; x++)
            for (unsigned y = 0; y < n; y++)
                if (a[x][y] & BIT(2))
                    for (unsigned w = 0; w < n; w++)
                        for (unsigned z = 0; z < n; z++)
                            if ((a[w][z] & BIT(y)) && !(e.row[w] & BIT(z)))
                                b.row[z] |= BIT(x);
        for (unsigned x = 0; x < n; x++)
            for (unsigned z = 0; z < n; z++)
                if ((b.row[x] & e.row[z]) && !(a[z][x] & BIT(z))) {
                    a[z][x] |= BIT(z);
                    changed = true;
                }
    } while (changed);
    for (unsigned x = 0; x < n; x++)
        for (unsigned y = 0; y < n; y++)
            for (unsigned z = 0; z < n; z++)
                if (a[x][y] & BIT(z))
                    add_tuple(m, "a", 3, x, y, z);
    emit_pairs(m, "b", b);
}

static void
unary_model(struct model *m, pairs_t e0, pairs_t e1, pairs_t e2, unsigned n)
{
    pairs_t a = { 0 };
    uint64_t b = 0;
    for (unsigned x = 0; x < n; x++)
        for (unsigned y = 0; y < n; y++) {
            if (!e1.row[x])
                continue;
            if (e2.row[x] & BIT(y))
                a.row[y] |= BIT(y);
            if (e2.row[y] && !(e0.row[x] & BIT(y)))
                b |= BIT(y);
            if (e2.row[y] >> (y + 1))
                a.row[x] |= BIT(y);
        }
    uint64_t previous;
    do {
        previous = b;
        for (unsigned x = 0; x < n; x++) {
            if ((a.row[x] & b) >> (x + 1))
                b |= BIT(x);
            if (!(e2.row[x] & BIT(x)))
                for (unsigned y = 0; y < n; y++)
                    if (e0.row[x] & b & BIT(y))
                        for (unsigned z = 0; z < n; z++)
                            if (e1.row[z])
                                a.row[y] |= BIT(z);
        }
    } while (previous != b);
    emit_pairs(m, "a", a);
    for (unsigned x = 0; x < n; x++)
        if (b & BIT(x))
            add_tuple(m, "b", 1, x, 0, 0);
}

static void
reference_model(struct model *m, const struct test_case *tc, const pairs_t *in)
{
    pairs_t a = { 0 }, b = { 0 };
    pairs_t e = in[0], f = in[1], g = in[2];
    switch (tc->kind) {
    case ISSUE_E_A_A:
        add_tuple(m, "a", 2, 2, 3, 0);
        add_tuple(m, "a", 2, 3, 4, 0);
        add_tuple(m, "a", 2, 1, 4, 0);
        return;
    case SHARED_PREFIX:
        for (unsigned x = 1; x <= 2; x++)
            for (unsigned y = 3; y <= 4; y++)
                add_tuple(m, "a", 2, x, y, 0);
        return;
    case ANTIJOIN:
        /* Only odd pairs admit both directions and hence self loops. */
        for (unsigned x = 0; x < 20; x++) {
            add_tuple(m, "a", 2, x + 100, x, 0);
            if (x % 2) {
                add_tuple(m, "a", 2, x, x + 100, 0);
                add_tuple(m, "a", 2, x, x, 0);
                add_tuple(m, "a", 2, x + 100, x + 100, 0);
            }
        }
        return;
    case WIDER:
        wider_model(m, e, tc->nodes);
        return;
    case UNARY:
        unary_model(m, e, f, g, tc->nodes);
        return;
    case FILTERED:
        a.row[0] = f.row[0];
        a.row[1] = f.row[1];
        break;
    case JOINED: {
        uint64_t diagonal = compose(g, f).row[0];
        for (unsigned x = 0; x < DOMAIN; x++)
            if (diagonal & BIT(x))
                a.row[x] |= BIT(x);
        break;
    }
    case ANDERSEN:
        a = e;
        break;
    default:
        a = f;
        break;
    }

    /* Add consequences of whole relations until neither IDB grows. */
    pairs_t old_a, old_b;
    do {
        old_a = a;
        old_b = b;
        switch (tc->kind) {
        case E_A_A:
            extend(&a, compose(compose(e, a), a));
            break;
        case E_F_A:
            extend(&a, compose(compose(e, f), a));
            break;
        case A_E_A:
            extend(&a, compose(compose(a, e), a));
            break;
        case MUTUAL:
            extend(&a, compose(e, a));
            extend(&b, transpose(a));
            /* b(x,z) :- e(z,x), b(z,y). */
            for (unsigned z = 0; z < DOMAIN; z++)
                if (b.row[z])
                    for (unsigned x = 0; x < DOMAIN; x++)
                        if (e.row[z] & BIT(x))
                            b.row[x] |= BIT(z);
            extend(&a, b);
            break;
        case CROSS: {
            extend(&b, a);
            pairs_t reversed = transpose(b);
            for (unsigned x = 0; x < DOMAIN; x++) {
                b.row[x] |= g.row[x] & reversed.row[x];
                a.row[x] |= e.row[x] & b.row[x];
            }
            break;
        }
        case FILTERED:
        case JOINED:
            extend(&a, compose(compose(a, g), transpose(a)));
            break;
        case EARLIER:
            extend(&a, compose(a, b));
            extend(&b, a);
            extend(&b, compose(compose(transpose(b), e), transpose(g)));
            break;
        case ANDERSEN: {
            extend(&a, compose(f, a));
            extend(&a, compose(compose(g, a), a));
            pairs_t stored = compose(in[3], a);
            /* store(v1,v2) requires some pointsTo(v1,p). */
            for (unsigned x = 0; x < DOMAIN; x++)
                if (a.row[x])
                    a.row[x] |= stored.row[x];
            break;
        }
        default:
            abort();
        }
    } while (memcmp(old_a.row, a.row, sizeof(a.row)) ||
        memcmp(old_b.row, b.row, sizeof(b.row)));
    emit_pairs(m, tc->kind == ANDERSEN ? "pointsTo" : "a", a);
    emit_pairs(m, "b", b);
}
#endif
