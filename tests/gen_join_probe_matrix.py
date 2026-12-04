#!/usr/bin/env python3
"""Generate the SEMIJOIN/ANTIJOIN differential matrix for #2372.

Each case is a Datalog program, an insert/remove script and the expected
contents of its head relation after every evaluation.  The expected rows come
from the small reference evaluator below, not from wirelog, so the C fixture
compares both the uncontrolled and the controlled session against an
independent oracle.

Values are small logical integers.  The fixture maps them to the declared
column type: STRING value v is the interned string "s<v>", FLOAT value v is
the double v, and the integer types keep v.

Usage: gen_join_probe_matrix.py OUTPUT_HEADER
"""

import itertools
import sys

TYPES = ('int64', 'int32', 'float', 'string')

# (label, RHS width, atom over the body variables x and y, membership test)
ATOMS = (
    ('k1y', 1, 'r(y)', lambda x, y, R: (y,) in R),
    ('k1x', 1, 'r(x)', lambda x, y, R: (x,) in R),
    ('k2', 2, 'r(x,y)', lambda x, y, R: (x, y) in R),
    ('k2rev', 2, 'r(y,x)', lambda x, y, R: (y, x) in R),
    ('wild', 2, 'r(y,_)', lambda x, y, R: any(t[0] == y for t in R)),
    ('const', 2, 'r(y,{5})', lambda x, y, R: (y, 5) in R),
    ('const3', 3, 'r(x,y,{9})', lambda x, y, R: (x, y, 9) in R),
)

RHS_ROWS = {1: [(3,), (5,)], 2: [(3, 4), (5, 5)], 3: [(3, 4, 9), (5, 5, 9)]}
LEFT = [(1, 2), (2, 3), (3, 4), (4, 5), (5, 5)]


def decl(name, cols):
    return '.decl %s(%s)' % (name, ','.join('%s:%s' % c for c in cols))


def literal(t, value):
    if t == 'string':
        return '"s%d"' % value
    if t == 'float':
        return '%d.0' % value
    return str(value)


def rows(op, rel, tuples):
    width = len(tuples[0])
    flat = ','.join(str(v) for t in tuples for v in t)
    return '%s%s:%d:%s' % (op, rel, width, flat)


def script(width, rhs_mode, prefix=()):
    """Return (ops, states): states is the EDB snapshot at every '!'.

    Inputs are multisets: a row inserted twice survives one removal.
    """
    ops, states = [], []
    left, right = set(LEFT), {}
    r_rows = RHS_ROWS[width]

    def put(row, delta):
        right[row] = right.get(row, 0) + delta
        if right[row] <= 0:
            del right[row]

    def ev():
        ops.append('!')
        states.append((frozenset(left), frozenset(right)))

    ops.append(rows('+', 'l', LEFT))
    ops.extend(prefix)
    if rhs_mode in ('present', 'dup'):
        ops.append(rows('+', 'r', r_rows))
        for row in r_rows:
            put(row, 1)
    if rhs_mode == 'dup':
        ops.append(rows('+', 'r', r_rows[:1]))
        put(r_rows[0], 1)
    ev()
    if rhs_mode != 'absent':
        ops.append(rows('-', 'r', r_rows[:1]))
        put(r_rows[0], -1)
        ev()
    ops.append(rows('+', 'r', r_rows[:1]))
    put(r_rows[0], 1)
    ops.append(rows('+', 'l', [(6, 3)]))
    left.add((6, 3))
    ev()
    ops.append(rows('-', 'l', [(2, 3)]))
    left.discard((2, 3))
    ev()
    if rhs_mode == 'present':
        ops.append(rows('-', 'r', r_rows))
        for row in r_rows:
            put(row, -1)
        ev()
    return ops, states


def closure(base, step):
    out = set(base)
    while True:
        new = step(out) - out
        if not new:
            return out
        out |= new


CASES = []


def add(case_id, t, source, head, width, ops, expected, batch=True,
        ir_semi=False):
    CASES.append((case_id, t, source, head, width, ops, expected, batch,
                  ir_semi))


# Every session costs a scrubbed 64MB arena under meson's MALLOC_PERTURB_.
# The key/constant core crosses every type with every RHS mode and, for a
# present RHS, the projected head. The other key shapes use a present RHS.
CORE = ('k1y', 'k2', 'const')


def nonrec_axes():
    for t, (label, rw, atom, test), neg in itertools.product(
            TYPES, ATOMS, (True, False)):
        if label not in CORE:
            yield t, (label, rw, atom, test), neg, 'present', False
            continue
        for rhs_mode in ('present', 'absent', 'dup'):
            yield t, (label, rw, atom, test), neg, rhs_mode, False
        yield t, (label, rw, atom, test), neg, 'present', True


for t, (label, rw, atom, test), neg, rhs_mode, proj in nonrec_axes():
    lit = ('!' if neg else '') + atom.replace(
        '{5}', literal(t, 5)).replace('{9}', literal(t, 9))
    rcols = [('a', t), ('b', t), ('c', t)][:rw]
    hcols = [('x', t)] if proj else [('x', t), ('y', t)]
    head = 'o(x)' if proj else 'o(x,y)'
    source = '\n'.join([decl('l', [('x', t), ('y', t)]), decl('r', rcols),
                        decl('o', hcols), '%s:-l(x,y),%s.' % (head, lit)])
    ops, states = script(rw, rhs_mode)
    expected = []
    for L, R in states:
        keep = {(x, y) for x, y in L if test(x, y, R) != neg}
        expected.append({(x,) if proj else (x, y) for x, y in keep})
    add('nonrec/%s/%s/%s/%s/%s' % (t, label, 'anti' if neg else 'semi',
                                   rhs_mode, 'proj' if proj else 'full'),
        t, source, 'o', 1 if proj else 2, ops, expected)
    if neg and not proj and rhs_mode != 'dup':
        # The fixture turns this ANTIJOIN into an explicit-IR SEMIJOIN.
        semi = [{(x,) if proj else (x, y) for x, y in L if test(x, y, R)}
                for L, R in states]
        add('xsemi/%s/%s/%s/%s' % (t, label, rhs_mode,
                                   'proj' if proj else 'full'),
            t, source, 'o', 1 if proj else 2, ops, semi, ir_semi=True)

# Optimizer-generated SIP SEMIJOINs ahead of a JOIN in three-atom bodies.
MIDDLE = [(2, 3), (3, 5), (4, 3), (5, 9)]
NATURAL = (
    ('tail', 'o(x,y):-l(x,y),m(y,z),r(z).', 2,
     lambda L, R: {(x, y) for x, y in L for a, z in MIDDLE
                   if a == y and (z,) in R}),
    ('shared', 'o(x,y):-l(x,y),m(y,z),r(y).', 2,
     lambda L, R: {(x, y) for x, y in L for a, z in MIDDLE
                   if a == y and (y,) in R}),
    ('reach', 'o(x,z):-l(x,y),m(y,z),r(z).', 2,
     lambda L, R: {(x, z) for x, y in L for a, z in MIDDLE
                   if a == y and (z,) in R}),
    ('chain', 'o(x,y):-l(x,y),m(y,z),m(z,w),r(w).', 2,
     lambda L, R: {(x, y) for x, y in L for a, z in MIDDLE
                   for b, w in MIDDLE if a == y and b == z and (w,) in R}),
)
for t, (label, rule, width, ref), rhs_mode in itertools.product(
        TYPES, NATURAL, ('present', 'absent', 'dup')):
    if rhs_mode != 'present' and t != 'int64':
        continue
    source = '\n'.join([decl('l', [('x', t), ('y', t)]),
                        decl('m', [('x', t), ('y', t)]),
                        decl('r', [('a', t)]),
                        decl('o', [('x', t), ('y', t)]), rule])
    ops, states = script(1, rhs_mode, [rows('+', 'm', MIDDLE)])
    add('natsemi/%s/%s/%s' % (t, label, rhs_mode), t, source, 'o', width,
        ops, [ref(L, R) for L, R in states])

# A body comparison next to the probe.
for t, neg in itertools.product(('int64', 'int32', 'float'), (True, False)):
    lit = ('!' if neg else '') + 'r(y), x < ' + literal(t, 4)
    source = '\n'.join([decl('l', [('x', t), ('y', t)]), decl('r', [('a', t)]),
                        decl('o', [('x', t), ('y', t)]),
                        'o(x,y):-l(x,y),%s.' % lit])
    ops, states = script(1, 'present')
    expected = [{(x, y) for x, y in L if x < 4 and (((y,) in R) != neg)}
                for L, R in states]
    add('cmp/%s/%s' % (t, 'anti' if neg else 'semi'), t, source, 'o', 2, ops,
        expected)

# The right input is a head of an earlier stratum.
for t, neg in itertools.product(TYPES, (True, False)):
    source = '\n'.join([decl('l', [('x', t), ('y', t)]), decl('r', [('a', t)]),
                        decl('q', [('a', t)]), decl('o', [('x', t), ('y', t)]),
                        'q(a):-r(a).',
                        'o(x,y):-l(x,y),%sq(y).' % ('!' if neg else '')])
    ops, states = script(1, 'present')
    expected = [{(x, y) for x, y in L if ((y,) in R) != neg}
                for L, R in states]
    add('idbrhs/%s/%s' % (t, 'anti' if neg else 'semi'), t, source, 'o', 2,
        ops, expected)

# Recursive bodies.  Typed recursion and batched linear recursion are refused
# by the controlled recursive host even without a probe, so the recursive
# rows are INT64 and the linear ones skip the configured batch route.
RECURSIVE = {
    'lin': ('p(x,y):-l(x,y). p(x,z):-p(x,y),l(y,z),{lit}.', False),
    'linbase': ('p(x,y):-l(x,y),{lit2}. p(x,z):-p(x,y),l(y,z).', False),
    'nonlin': ('p(x,y):-l(x,y). p(x,z):-p(x,y),p(y,z),{lit}.', True),
    'nonlincomp': ('p(x,y):-l(x,y). p(x,z+0):-p(x,y),p(y,z),{lit}.', True),
}
for (label, (rule, batch)), neg in itertools.product(RECURSIVE.items(),
                                                     (True, False)):
    t = 'int64'
    mark = '!' if neg else ''
    source = '\n'.join([decl('l', [('x', t), ('y', t)]), decl('r', [('a', t)]),
                        decl('p', [('x', t), ('y', t)]),
                        rule.format(lit=mark + 'r(z)', lit2=mark + 'r(y)')])
    ops, states = script(1, 'present')
    expected = []
    for L, R in states:
        def ok(v):
            return ((v,) in R) != neg
        if label == 'lin':
            P = closure(L, lambda P: {(x, z) for x, y in P for y2, z in L
                                      if y == y2 and ok(z)})
        elif label == 'linbase':
            P = closure({(x, y) for x, y in L if ok(y)},
                        lambda P: {(x, z) for x, y in P for y2, z in L
                                   if y == y2})
        else:
            P = closure(L, lambda P: {(x, z) for x, y in P for y2, z in P
                                      if y == y2 and ok(z)})
        expected.append(P)
    add('rec/%s/%s/%s' % (t, label, 'anti' if neg else 'semi'), t, source,
        'p', 2, ops, expected, batch)


def c_string(text):
    return '"' + text.replace('\\', '\\\\').replace('"', '\\"').replace(
        '\n', '\\n') + '"'


def main():
    out = ['/* Generated by tests/gen_join_probe_matrix.py; do not edit. */',
           '#ifndef JOIN_PROBE_MATRIX_CASES_H',
           '#define JOIN_PROBE_MATRIX_CASES_H',
           '#include <stdbool.h>',
           'typedef struct {',
           '    const char *id, *type, *source, *head, *ops, *expected;',
           '    unsigned width;',
           '    bool batch, ir_semi;',
           '} join_probe_matrix_case_t;',
           'static const join_probe_matrix_case_t join_probe_matrix_cases[] '
           '= {']
    for case_id, t, source, head, width, ops, expected, batch, ir_semi in \
            CASES:
        # The configured batch route is crossed with INT64 and STRING.
        batch = batch and t in ('int64', 'string')
        # Every step, including an empty one, ends with '|'.
        steps = ''.join(';'.join(','.join(str(v) for v in row)
                                 for row in sorted(state)) + '|'
                        for state in expected)
        out.append('    {%s, %s, %s, %s, %s, %s, %d, %s, %s},' % (
            c_string(case_id), c_string(t), c_string(source), c_string(head),
            c_string(' '.join(ops)), c_string(steps), width,
            'true' if batch else 'false', 'true' if ir_semi else 'false'))
    out += ['};', '#endif', '']
    with open(sys.argv[1], 'w', encoding='utf-8') as handle:
        handle.write('\n'.join(out))


if __name__ == '__main__':
    main()
