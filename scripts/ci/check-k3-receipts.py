"""Check chronological positive stores from the four prepared session fixtures.

See SOURCE_ISSUERS.md for the disjoint performed-work floors. Values are
(work, lower), with the payer and generation supplied by the enclosing block.
No credit for a failed predicate, unused grant, rotation or FINISH.
"""

from functools import lru_cache
import re

MAX = 2**64 - 1
# Only the combined carry can consume a performed-work floor. Different
# partitions with equal totals therefore have the same transfer function.
INPUTS = frozenset(s + n for s in range(257) for n in range(257 - s))


def expected(scenario, turn, step):
    """Yield account, relative lifetime, debit and preceding lower bound."""
    def source(generation, *prices):
        for price in prices:
            yield "S", generation, price, 135

    if scenario == "max1" and turn == 2 and step:
        yield "B", "retry", 10, 10
    for work, lower in ((248, 248), (88, 95), (104, 104)):
        yield "B", "boot", work, lower
    yield "S", 0, 105, 120
    yield from source(0, 100, 140)
    if scenario == "max1" and turn == 1:
        yield "R", 0, 224, 172
        return
    yield from source(1, 120, 56, 56, 176, 40)
    status = scenario == "retry" and turn % 2 == 0
    stopped = scenario == "retry" and turn < 25
    yield from source(1, 96 if status else 112)
    # HOST384 remains a BODY tariff in the Native report. Do not create
    # a second Source obligation or assume any performed-work credit for it.
    yield "N", 0, 384, None
    if not status:
        yield from source(1, 112)
    if not stopped or status or turn in (19, 23):
        yield "N", 0, 384, None
    if not stopped:
        yield "N", 0, 128, 256
    if scenario == "short":
        # Fixture setup only. The early replacement must fit without credit.
        for work in (256, 256, 4):
            yield "S", 2, work, None
    if scenario not in ("max2", "reserve", "short"):
        lower = 135 if status else (160 if stopped else 270)
        yield "S", 2, 157, lower
        if scenario != "late":
            yield from source(2, 80)
    if scenario in ("max1", "max4", "retry"):
        yield from source(3, 72, 176)
        if step:
            yield "B", "out", 10, 0
        return
    tail = {"max3": (72,), "late": (80, 72)}.get(scenario, (157, 80, 72))
    yield "R", 0, 224, 172
    for i, work in enumerate(tail, 1):
        yield "R", i, work, 224
    if step:
        yield "B", "out", 10, 0
    yield "R", len(tail) + 1, 176, 172


@lru_cache(maxsize=None)
def advance(incoming, work, lower):
    outgoing = frozenset(max(0, carry - lower) + work for carry in incoming)
    if not outgoing <= INPUTS:
        raise SystemExit(f"K3 carry exceeded 256 after {work} with floor {lower}")
    return outgoing


def envelope(stores):
    """Bound every prefix for arbitrary correlated carry x in [0, 256].

    Compose max(base, x + shift). An unpaid edge is the identity, even
    across a refused call, FINISH, or a new issuance on a reused pair.
    """
    base = shift = 0
    for work, lower in stores:
        base = max(0, base - lower) + work
        shift += work - lower
        if max(base, 256 + shift) > 256:
            raise SystemExit(f"K3 prefix overflow at {work} with floor {lower}")
    return base, shift


def check_paths(route, stdout):
    windows = []
    rows = iter(line.split() for line in stdout.splitlines() if line.startswith("K3PATH"))
    for case, count in (("max1", 2), ("max2", 1), ("max3", 1), ("max4", 1),
                        ("reserve", 1), ("retry", 25), ("short", 1), ("late", 1)):
        remaining = INPUTS
        identities, lifetimes, owners, slots = {}, {}, {}, {}
        for turn in range(1, count + 1):
            context = f"{route} {case} turn {turn}"
            row = next(rows, [])
            stores = []
            incoming = remaining
            plan = list(expected(case, turn, route != "snapshot"))
            if row[:3] != ["K3PATH", case, str(turn)] or len(row) != len(plan) + 3:
                raise SystemExit(f"{context}: missing, reordered or truncated payment window")
            for entry, (role, generation, work, floor) in zip(row[3:], plan):
                match = re.fullmatch(r"([BSNR])([1-9]\d*)\.([1-9]\d*)\.([1-9]\d*)\.([1-9]\d*)", entry)
                if not match:
                    raise SystemExit(f"{context}: malformed payment {entry}")
                amount, identity, attempt, ordinal = map(int, match.groups()[1:])
                # BANK can reuse attempt one but needs a distinct issue
                # ordinal on rearm. Each request owns a fresh private pair.
                owner = role, 0 if role == "B" else turn
                slot = turn, role, generation
                first = MAX - int(case[-1]) + 1 if case.startswith("max") and turn == 1 else 1
                wanted = 1 if role == "B" else generation + (first if role == "S" else 1)
                if case == "reserve":
                    if role == "S":
                        wanted = MAX - 1 + generation
                    elif role == "R":
                        # Two payments on the exhausted controller, then
                        # three on its independently attached replacement.
                        owner = role, int(generation >= 2)
                        wanted = (MAX - 1, MAX, 1, 2, 3)[generation]
                if (match[1] != role or amount != work or attempt != wanted or
                        max(identity, attempt, ordinal) > MAX or
                        identities.setdefault(owner, identity) != identity or
                        owners.setdefault(identity, owner) != owner or
                        lifetimes.setdefault(slot, ordinal) != ordinal or
                        slots.setdefault(ordinal, slot) != slot):
                    raise SystemExit(f"{context}: unexpected payer, lifetime or price {entry}")
                if floor is not None:
                    stores.append((amount, floor))
                    remaining = advance(remaining, amount, floor)
            # Every accepted window maps the entire input simplex into
            # itself. Check the tighter inherited result independently.
            base, shift = envelope(stores)
            windows.append(dict(route=route, case=case, turn=turn, incoming=max(incoming),
                                base=base, shift=shift, outgoing=max(remaining),
                                payments=row[3:], priced=len(stores)))
            if remaining != frozenset(max(base, x + shift) for x in incoming):
                raise SystemExit(f"{context}: carry composition mismatch")
        if max(remaining) != (186 if route != "snapshot" and case in ("retry", "max1", "max4") else 176):
            raise SystemExit(f"{context}: unexpected terminal carry")
    if next(rows, None) is not None:
        raise SystemExit(f"{route}: unexpected payment window")
    return windows
