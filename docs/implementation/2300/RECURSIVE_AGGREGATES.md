# Aggregate qualification for O06.1 and O06.2

The serial executor reduces each rule on each recursive round. It applies a
second MIN or MAX per group only after the fixed point, before a downstream
stratum sees the head. Lowering suppresses that second operation when rules
disagree on the function, key layout or ordering domain. Applying an arbitrary
last rule's ordering there discards legitimate rows.

## Result and recovery oracles

| Destination | Partition and independent assertion | Meson test |
| --- | --- | --- |
| Physical REDUCE | Literal numeric COUNT, SUM, MIN, MAX and FLOAT AVG, empty input, aggregate position, signed source metadata, collision chains and final owned relation. The primitive also checks repeated and reordered keys with native lane types. | `evaluation_numeric_operators` (`reduce_literal_matrix`, `reduce_collisions`, `reduce_group_native_types`) |
| Generated REDUCE through both public entry points | 465 generated plans cover 31 function/operand pairs, each globally and with seven physical group types in both output positions. Fresh sessions check literal tuples and physical types through raw SNAPSHOT, controlled STEP and controlled SNAPSHOT. Source declarations supply INT32, INT64, FLOAT and symbol. For UINT32, UINT64 and BOOL the fixture verifies text rejection and supplies the compiler input schema before plan generation. A distinct FLOAT tag preserves duplicate operand values and materializes the declared source types. | `generated_reduce_domains*` |
| Parser to session | STRING reductions, intern rank and unresolved IDs, ignored COUNT operands and evaluated expression errors. Type and expression errors are checked separately from cancellation and quota exhaustion. | `evaluation_numeric_operators` (`reduce_string_compiler_cases`, `reduce_string_rank_matrix`, `reduce_public_operand_error`), `evaluation_expression_reduce` |
| Recursive STEP and evaluating SNAPSHOT | Two grouping columns, three value positions, MIN and MAX over integer, finite negative FLOAT and symbol. Two paths compete for the same group. Symbol IDs are assigned in reverse lexical order. Check each expected tuple once and every published column type. | `recursive_extrema_types`, `recursive_agg_conformance` |
| Per-rule reductions without a shared final operation | Ordinary and fused mixed MIN/MAX retain ten literal tuples. Competing operand domains retain three tuples. Mixed symbol rules retain both first-group values and correctly propagate the lexical minimum. | `recursive_extrema_types`, `recursive_agg_contract` |
| Private terminal winner selection | Cancel or exhaust work at each observed action of adjacent-key comparison, hash grouping/compaction, and scalar retirement. Verify no public tuple, reset, successful retry and checked destruction. Exercise a foreign STEP while the writer holds an acquisition or release. | `recursive_extrema_retry`, `recursive_extrema_retry_work`, `recursive_extrema_group_cancel`, `recursive_extrema_group_work`, `recursive_extrema_retire_cancel`, `recursive_extrema_retire_work` |
| Recursive head followed by projection | Remove a winning seed. A terminal stop preserves the preceding three public rows and emits zero changes. Retry reveals the other winner. Reinsertion restores the original and a subsequent empty generation emits no changes. Check both signs and multiplicity exactly. | `recursive_extrema_signed_retry` |
| Inferred cold head | Empty recursive inputs keep an undeclared head absent. Stop during disposal of its private descriptor, retry, then insert a seed. Integer input materializes the head. Incompatible nonempty FLOAT input returns the raw append error. | `recursive_extrema_undeclared_empty` |
| Finite storage | A real peer reservation exhausts the governor at terminal map allocation. Check ENOSPC, zero deliveries, successful retry after releasing the peer, and zero reserved bytes after all session/program owners close. | `recursive_extrema_memory_retry` |
| Singleton under pressure | Cancel a generated aggregate-first MIN and retry with every available governor byte reserved by a peer. The lone winner needs no hash table. Check its signed insertion, signed deletion, empty snapshot and final reservation balance. | `recursive_extrema_singleton_retry` |
| Contended evaluation-control reference | A lost retain race in REDUCE or its containing plan consumes one unit of work. Two failed claims fit the exact remaining two units and the third stops. Check the outstanding peer owners and public stack, reset, raise the limit and complete the operation. | `evaluation_numeric_operators`, `evaluation_numeric_plan` |
| Failed private constructors | Cancel after allocation of multiple real lanes and again after all nine output lanes exist. Exercise the recursive bottom, per-rule capture and a generated nine-column nonrecursive SUM. Cancel also after private operator commit, before the next consumer. Retry checks literal rows and the final governor balance. The retained constructor releases partial Arrow children and reserved storage incrementally. | `recursive_extrema_created_owner`, `cache_scalar_copy_failures` |
| Non-strict batch | The audited recursive plan requests the configured child transport for numeric and lexical winners. The same literal row and type checks run at an 8192-byte batch setting. | `recursive_extrema_batch` |
| JOIN policy inside a recursive aggregate | A one-row JOIN output cap returns EOVERFLOW. Strict 8192-byte batching returns ENOTSUP. Raw and controlled STEP and evaluating SNAPSHOT agree. After each controlled refusal, retry under the relaxed policy through the original entry point, check all four projected winners and their positive events, then check an empty generation. | `recursive_extrema_cap_retry`, `recursive_extrema_strict_retry` |

A failed strong reference claim performs a real read and compare-exchange before its one-unit Original debit. The successful first attempt has no retry debit. With limits of 194 for physical REDUCE and 1794 for the containing plan, each admits two lost claims and refuses the third. In STEP and evaluating SNAPSHOT, two forced losses followed by success gave maximum observed intervals of 186 for the physical operator and 218 for the containing plan across the four provider models.

Each grouping and retirement retry test assigns checkpoint ordinals to
disjoint shards. Ordinal 1 belongs to shard 0, and the stride equals the
number of shards. Every ordinal through the healthy run's final count gets
its own fresh session, interruption and retry for each stop mode. The first
shard also runs the foreign-writer check on the admission phase.

## Terminal work

The terminal writer observes the public attempt and the evaluating SNAPSHOT financier before and after initiating release of its private write gate. The following two advances release the gates in reverse acquisition order. Each observation uses the retained identity of the active attempt and has zero work price. The source-level measurements below include the production return to the next observation. Each entry is the maximum across finite and unlimited runs on the four mutex/atomic cost profiles.

| Finishing path | STEP Original | Evaluating SNAPSHOT Original | Evaluating SNAPSHOT financier |
| --- | ---: | ---: | ---: |
| Single candidate | 183 | 231 | 194 |
| Multiple candidates with hash grouping | 211 | 231 | 222 |
| Multiple candidates with trailing numeric value | 226 | 239 | 237 |

On the finite Original, seven finish histories reached adjacent 256-unit payments. Between the two stores the conservative performed-work lower bound is 259: 97 units of candidate and writer checks, 38 in release dispatch, 37 validating its shape, 50 in the containing scheduler, 15 selecting the next action, and 22 in the next positive charge's guards. This excludes the new zero-price observations. An incoming residual of 256 is exhausted before the next 256-unit payment. No financier debit occurs in this writer transition, and both private grants are inactive.

For a candidate with `n` rows and width `w`, the trailing numeric value is
already ordered within its group. One action compares an adjacent key lane or
copies a single winning lane. With fewer than two candidates the unique row or empty result is already final. For larger inputs, the other layouts use a governed two-column hash
table with capacity at least `2n`. The table stores a winning ordinal plus
one and a keep bit by original ordinal. Hashing and collision resolution advance
one column or slot at a time. For `g` groups a row can visit at most `g+1`
slots. A separate pass compacts the winning rows in original order and copies
their timestamps. Cancellation always leaves a private owner for cleanup.

Original polls bound work inside lexical comparisons. For valid lengths
`a,b` and `k` prefix byte pairs examined, the length and comparison helpers
visit at most `a+b+2k` data bytes and two terminators. These counts describe
the algorithm. The containing certificate must also cover the host dispatcher,
both gate acquisitions/releases, partial construction, scratch retirement,
and the public successor/return on each supported atomic and mutex profile.

## Financial cancellation and private storage

A neutral read or neutral sample of a cancellation flag discards the value it
reads, so it decides no stop. In observation-meter builds (#2370) it is the
relaxed fetch-add cancellation RMW the meter marks; in other builds it is a
relaxed load (`WL_EVALUATION_CONTROL_NEUTRAL_READ`). Below, a cancellation RMW
whose value is discarded means that neutral read, and the unit counts price it
as the RMW, which is no cheaper than the load. Without the meter, these
observation-only extrema helpers in `evaluation_control.c` skip their neutral
reads: `outer_native_sample`, `public_sample`, `bound_companion`,
`financial_companion`, `registered_sample`, `sealed_payment_cut`,
`writer_progress`, `gateway_record`, `sample_host_peers`, `host_sample` and
`open_payment` do no work, and `bridge_cut`, `recursive_progress` and
`host_record` compute only the verdict they return, exactly as before, apart
from the reads in `recursive_payer`, which `recursive_progress` still calls.
`original_progress` skips its bridge verdicts, its host sample and the neutral
read of the host's Native, and keeps all three of its cancellation samples and
the stop they record; `parent_cut` keeps only the `original_progress` of a
parent with no financier. `bridge_source`, `bridge_record_source` and
`host_tail` exist only in meter builds.

The same holds in `session.c`. Without the meter, `reduce_cleanup_original`
keeps only the `original_progress` it makes when no SNAPSHOT observation is
bound, and `reduce_frame_progress` keeps the retirement bank progress, the
`recursive_host_progress` and `grant_cut` verdicts that end it early, and its
`original_progress` calls. The discarded bridge verdicts and host records in
`reduce_cleanup_loan`, `reduce_parent`, `finance_poll_host`, `finance_charge`,
`finance_finish` and `finance_rebegin` are skipped. The skipped loads read
slot pointers, attempt ids and the relaxed cancellation flags of the controls
they name, and discard what they read; every cancellation sample that can
record a stop is still the RMW, which reads the latest value of the flag. The
intervals between neutral reads and their unit counts in this document
therefore describe the meter build. The skipped reads decide nothing. Other
neutral reads, such as those in `retirement_resume` and `replacement_cut`,
remain in every build.

An evaluating SNAPSHOT owns a finite 240-unit account as well as the public
operation's Original. The session provisions a replacement for a lowered
aggregate stratum, including when its rules have no JOIN. A stop on the saved
financial generation closes that report and propagates its result to the
matching Original. The replacement funds the synchronous return. The signed
callback, the captured rows and the published relation remain distinct
observables. `recursive_extrema_observation` checks cancellation after a
winning seed is removed and during a 4,096-byte common prefix, including a
self-recursive program without a JOIN. It also exercises nonrecursive SUM
during group-table initialization, a computed CRC32 SUM after the first byte,
and a computed symbol minimum after intern-table admission. A second symbol
case cancels while rehashing the 24th of 48 entries for the same insertion.
The table keeps its prior count on abort. Retry preserves every seeded ID
and adds one symbol. Both cases preserve a peer reservation through abort,
retry and session destruction.
A zero-valued eight-byte integer has Ethernet CRC32 1696784233 on either
byte order. The computed symbol is absent after abort and resolves to
`alpha!` after retry.

The computed integer CRC has eight explicit byte updates. The positive price
of 17 is charged to the Original for one update. The following zero charge
observes both the same Original and the evaluating SNAPSHOT financier before
another byte can be read. Between the two charge calls, a successful return
check, one native-byte read, shifts, mask, table lookup, XOR and result store
are the only production work. Test hooks run outside this accounting. A
financial stop at this boundary settles before the successor byte.

Intern growth moves its two exclusively owned governor tokens only after the
new footprint commits. A callback-free observation separates validation from
the stores in each transfer and separates the two transfers. Refund of a
private token subtracts its owned bytes with one atomic operation. The MSVC
64-bit branch uses an exchange-add intrinsic. A concurrent change to another
reservation cannot force a retry of the subtraction.

A failed constructor retains three individually identified reservation tokens.
For each admitted token, cleanup charges 128 on the authenticated MAIN grant
and 121 for the refund. It claims the real token, checks the funding generation,
and attempts one atomic subtraction by compare-and-exchange on the shared
governor balance. A financial stop before credit restores the original token
state. A peer balance change leaves the token and its cleanup index intact for
a separately funded retry. The created-owner test forces both conditions
on the same token and checks three claims, two attempts at the balance CAS
and exactly one credit. It repeats both interleavings on the nonrecursive
physical output under its frame grant. After the descriptor is complete,
the unary, CONCAT or framed stack owner transfers the owning slot to a
scalar retirement receipt. The nine-column fixture counts every column
and every Arrow child before testing successful retry. The registered
native cleanup cell retains its original price. Its additional scalar action
is priced from the live initializer or retirement phase. The independent
grant report oracle checks their exact sum in `evaluation_expression_reduce`.

The following upper bounds use scalar source operations and the lock and
atomic rules in [the frame accounting convention](K3_FRAME_ACCOUNTING.md).
The endpoints are actual cancellation read-modify-writes on the same live
MAIN generation. The first row starts at the publication of that generation.

| Constructor refund edge | Portable mutex, C atomics | Windows mutex, C atomics | Windows mutex, MSVC atomics | Portable mutex, MSVC atomics |
| --- | ---: | ---: | ---: | ---: |
| Plain REBEGIN active publication to first MAIN sample | 237 | 227 | 228 | 238 |
| Accepted 128-unit charge to admitted token's 121-unit charge | 213 | 203 | 204 | 214 |
| 121-unit charge through token claim and validation to its funding check | 235 | 225 | 245 | 255 |
| Funding check through credit or contended restoration to MAIN's return check | 213 | 203 | 227 | 237 |
| MAIN execution's return check through result publication to caller's check | 164 | 154 | 155 | 165 |

For the 121-unit charge to the funding check, the portable C bound includes
64 for the successful charge's tail, 61 for the next observation's entry,
18 for the indexed token and call, 14 for the optional controller and stop
output, 28 for identity, state and eligibility, 20 for the claim CAS, and
25 for the byte/transition validation and control guard, plus five units of
margin. The Windows mutex saves ten. MSVC's claim and cancellation fronts
add twenty. On the credit side the bound includes the real comparison and
publication or restoration, both constructor ownership flags and the cursor.

With an incoming joint carry of 256, the mandatory successful MAIN tuple
proof, recipient proof and finite charge execute at least 64, 33 and 77
disjoint eligible units before the first positive store. Its maximum carry
is therefore 256 − 174 + 128 = 210. At least 81 more eligible units precede
the second positive store, giving 210 − 81 + 121 = 250. A failed claim or
credit cannot spend another 121 in the same invocation. These calculations
apply to the named Native owner; the SNAPSHOT financier and public Original
have their own observation and settlement paths.

### Retirement of recursive scratch and empty heads

Phase 151 retires the preceding round's scratch relation. Phase 152 retires the
candidate of an undeclared head that produced no rows. Both use the same
registered role-2 MAIN retirement. A called MAIN action can return a successful
READY receipt after clearing its physical registration. Consuming that receipt
does not repeat the retirement. The SNAPSHOT driver can also resume a pending
REPORT before returning to either phase.

The retirement cases in `recursive_extrema_observation` cancel the actual
240-unit SNAPSHOT generation before the first registration and at the final
successful READY receipt in each phase. Each case checks the cancelled
generation's frozen report, the replacement's initial zero consumption, the
Original report, and the retried rows and signed events. The READY cases hold a
real reader on the storage gate during an earlier attempt. The second writer
CAS fails, the descriptor is released, and the next Native grant observes the
same reader before releasing it. After the empty-head retry, an insertion
creates the previously absent winner and propagates its row. Two additional
cases cancel the saved STEP Original at final READY, between public calls,
and verify its frozen report and the subsequent retry's results.

A public stop can arrive while the physical round receipt remains registered.
On the abort path, the same transaction can first owe observer registration,
resource settlement, or release of its saved input reader. The retirement
lease covers those actions through their actual Native FINISH. Observer
actions must name the transaction’s selected observer. A reader must match
the current cleanup index, reader record, and relation slot. The public
Original keeps its saved generation throughout disposal, including after its
stop becomes sticky. Releasing the final round owner ends the retirement
lease even when the transaction retains the old phase number for terminal
bookkeeping.

For the matched descriptor-first pair there are two distinct gates, one
request per priority group and no sorting. The physical grant, the Original,
and, during an evaluating SNAPSHOT,
the outer financier keep their own real cancellation fields. The interior
observation matches the caller’s Native pointer and id to the grant. The
exclusive loan validated both private generations at entry and ends before
either can finish or transfer. The paired cut samples Native, the saved
financier if present, then the public Original with its published id.
It samples Native again, checks and samples the same Original again, and
takes the final financial RMW before returning. All these observations
have zero price. During this pair there is no generic framed host and no
active fixed OPERATION. The complete census of grant entries on the scratch
and cold-head fixtures found just Original and Native on STEP, and both
plus the saved financier on SNAPSHOT. This includes public Original
cancellation, separate financial cancellation and the two-stop case.
The fixed OPERATION can become active on the enclosing MAIN reporter.

| Matched writer-pair interval | Portable mutex, C atomics | Windows mutex, C atomics | Windows mutex, MSVC atomics | Portable mutex, MSVC atomics |
| --- | ---: | ---: | ---: | ---: |
| Entry through fixed round initialization | 232 | 232 | 242 | 242 |
| Loop advance, next request and two-field copy | 222 | 222 | 232 | 232 |
| Successful or refused writer CAS and recording its outcome | 212 | 212 | 242 | 242 |
| Contended second CAS through releasing the previously held descriptor (starting at the post-refusal check) | 200 | 200 | 230 | 230 |
| Clearing the receipt header or one pair of request fields | 219 | 219 | 229 | 229 |

The endpoints allow 180 units on C atomics and 190 on MSVC atomics.
On C, the longest incoming front, through the first Original RMW, fits
in 125. The grant call and pointer/id checks take at most 27, initializing
the three-peer record and selecting the Original take 28, the first Native
and financial samples with their selects and branches take 32, and the
public sampler call, live-id lookup and Original RMW take 38. The outgoing
tail from the last Original RMW fits in 55, including the two optional
private checks, the final financial RMW, the three-peer result and grant
return. The Native front is shorter by the financial and Original
observations; its longer tail adds only the final Original observation.
The financial front is shorter than the Original front and its final RMW
is later. MSVC allows ten additional units across the two endpoint fronts
for the active-id and cancellation intrinsics. The healthy pair does not
take the Original mutex. Its caller work is added separately.

The body allowances are 52 for four inert checks, round and actor setup, 42
for advancing a loop and copying the two request fields, 32 for one strong CAS
and its branch or ownership increment, 20 for the conditional release of one
exclusive descriptor, and 39 for the initial sparse reset or one loop of two
scalar stores. MSVC adds up to twenty for the strong-CAS or release shim
on those respective rows. Each successful CAS observes again before the next
loop copy. The refusal path observes after clearing each request. A failed
second CAS never needs to unwind two writers.

The enclosing role-2 observer checks the public Original's published id
before its first neutral cancellation read. It samples the loaned Native and
financier, then the issued OPERATION. A BANK issuer can supply the already
held OPERATION. Otherwise the observer takes the leased operation, checking
its published generation (1) unless the issuer already holds it. The return
pass samples the financier and Native, checks the Original id again, and
samples the Original. A set cancellation flag takes the Original mutex,
checks the saved live generation, preserves an existing error or stop, and
observes the Original again before unlocking. The final private samples
are OPERATION, financier and Native. A zero charge that requests the
Original's status reads that status under its mutex.

The SNAPSHOT writer installs a direct loan of the financier and saved id.
Replacement withdraws both the direct loan and the ordinary writer binding
before donor FINISH. Only a successfully begun successor can replace them.
Unbinding clears the loan before the final financier FINISH. The private
Native similarly has one authenticated loan from REBEGIN to FINISH.
Neither private loan requires another public generation lookup inside the
enclosing observer.

Each cell gives three disjoint bounds for one call to
`wl_evaluation_control_extrema_retirement_sample`, in source scalar units.
They cover the call through the first real cancellation RMW, the largest
interval between successive RMWs of the same subject, and the last RMW
through return. Absent or inactive subjects receive no credit. The calculation
enumerates active, inactive and mismatched Originals, both private loans,
absent, inactive, published and issuer-held OPERATION, and sticky, healthy
and newly cancelled status.

| Subject | Portable/C | Windows/C | Windows/MSVC | Portable/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Public Original | 45 / 116 / 52 | 45 / 116 / 47 | 49 / 132 / 53 | 49 / 132 / 58 |
| Physical Native | 58 / 136 / 4 | 58 / 126 / 4 | 64 / 138 / 4 | 64 / 148 / 4 |
| SNAPSHOT financier | 71 / 136 / 13 | 71 / 126 / 13 | 79 / 138 / 15 | 79 / 148 / 15 |
| Issued OPERATION | 114 / 136 / 22 | 114 / 126 / 22 | 126 / 138 / 26 | 126 / 148 / 26 |

For example, the portable/MSVC Original front uses 4 for the call, 5 each
for selecting the control and saved id, 6 for invoking and comparing the
published-id read, up to 12 inside the read, 4 for the short circuit,
and 9 for the cancellation RMW. The table includes four further front
and tail units for call-site variations. The Original's return includes
the cancellation publication when required, checked unlock and private
samples. The larger private interior bounds include the complete sticky
branch between those samples. Each containing interval separately adds its
caller's work to the previous tail and the next front for the same active
subject. Portable/MSVC OPERATION, for example, permits at least 104 units
of caller work between these observer calls (256 − 26 − 126).

A seven-translation-unit source meter checked the enclosing public histories
of both fixtures, including the first and final MAIN READY, parking, public
reentry and the true end of registration. Each interval begins and ends in
one API call and belongs to one actual active generation. It prices the
platform mutex wrapper and cancellation RMW, published-id lookup, actual
byte count of explicit copy/zero operations, and the physical Arrow schema
actions. Inactive attachments and test callbacks have no observations
credited to them. These are the largest observed intervals in the healthy
integer scratch and undeclared empty-head cases. The public cold-input check
visits an empty list on this recursive route: cold-binding admission rejects a
plan with a recursive stratum before storing any cold input.

| Public operation and live subject | Portable/C | Windows/C | Windows/MSVC | Portable/MSVC |
| --- | ---: | ---: | ---: | ---: |
| STEP Original | 231 | 230 | 236 | 237 |
| STEP Native | 226 | 226 | 236 | 236 |
| STEP OPERATION | 247 | 247 | 255 | 255 |
| SNAPSHOT Original | 246 | 246 | 254 | 254 |
| SNAPSHOT financier | 225 | 225 | 235 | 235 |
| SNAPSHOT Native | 233 | 233 | 245 | 245 |
| SNAPSHOT OPERATION | 235 | 232 | 246 | 246 |

Early and final retirement have separate cancellation histories in
`recursive_extrema_observation`. They exercise a stopped public Original
across STEP reacquisition, cancellation of the evaluating SNAPSHOT alone,
and public cancellation followed by cancellation and replacement of the
saved financier. In the public STEP entry, admission checks the saved actor
before observing the retained Original, Native and issued OPERATION. In
the recursive cold-head discard, the physical driver samples all live
participants in its retained BANK lease on return from the sealed body. The observer STEP reply also samples
it immediately after the by-value result returns. The containing accounting
charges every recursively contained scalar field copied in each aggregate
assignment, initializer or return. The separately measured successor
starts at its first active-generation publication while the donor remains
independently accountable through its own FINISH.

A selected MAIN can also remain parked while public STEP checks which
dispatcher may run next. Its leased OPERATION is observed when crossing
the recursive bootstrap predicate, between the observer and cleanup busy
checks, and on returning from the retirement owner guard. The evaluating
SNAPSHOT financier dispatcher observes that lease before and after testing
for financial work. These neutral reads neither admit another actor nor
settle the parked receipt.

Across those eleven public histories, each profile measures eleven Original,
Native and OPERATION executions and nine evaluating-SNAPSHOT financier
executions. The five replacement histories also track the recipient directly
from publication. The table gives the largest interval across the measured
histories for each subject.

| Subject | Portable/C | Windows/C | Windows/MSVC | Portable/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Original | 239 | 239 | 243 | 244 |
| Native | 225 | 220 | 232 | 234 |
| OPERATION | 247 | 247 | 255 | 255 |
| SNAPSHOT financier, donor or recipient | 234 | 234 | 240 | 240 |

For the **first positive Native charge** of a registered physical action,
the post-REBEGIN proof runs after any preceding BANK payment. On a successful
non-CLOSE MAIN REPORT path the following disjoint eligible scalar lower bounds
hold even with observation functions omitted: MAIN tuple base 52, tuple
finance 55, active transaction context 22, output tuple and funding identity
27, registered scalar resource and role-2 parent/slot 45, physical drive
identity and owner checks 25, and the successful Native charge front 39.
The last lower bound uses the active, accounting-error and sticky-stop guards,
the cancellation RMW, and both bounded-work and unsigned-overflow checks
inside the positive charge. It remains valid for the scoped Native payment.
Their sum is 265. With incoming joint carry at most 256, the residual before
that first store is zero. Its new carry equals its own price (at most 256).
This calculation does not assign the Native debit to the SNAPSHOT account.

On successful issued MAIN metadata, BANK accepts BOOT 10, CURRENT 13
and CLOSE 6. Each of those three stores runs a separate real
`wl_evaluation_control_charge_locked`. Before any positive store, that
kernel has performed at least 17 scalar units on all four profiles:
initialization of the result (2), the active guard (5), the accounting-error
guard (4) and the stop guard (6). These mandatory guards run after the
preceding positive store on any account, with no nested payment. With incoming
joint carry at most 256, the residual at this store is therefore at most 239.
The respective outgoing carries are at most 249, 252 and 245. The argument
also applies to an interrupted issued action whose remaining positive store
succeeds. A denied store adds zero. No lower from this BANK front is reused
in the separate proof of the first Native store.

The scratch and empty-head histories also check positive payments against
the work performed since the preceding positive store on **any** account.
The count resets at public entry and on entering the phase. It credits one
unit per evaluated, pre-existing Columnar field expression with no function
call, conditional operator, short circuit, or accounting/observation field.
The 17 mandatory successful-charge guards above are then added once.
This yields the same lower on all four providers. No new observation, lock
or opaque library call supplies credit.

| Actual Native price | STEP minimum performed | Evaluating SNAPSHOT minimum performed |
| --- | ---: | ---: |
| Scalar or reader action, 1 | 465 | 623 |
| Managed action, 64 | 479 | 637 |
| Initializer, completion or observer action, 128 | 266 | 266 |
| Token or binding action, 192 | 474 | 632 |
| Initializer ZERO, 256 | 468 | 626 |

On the nested cold-head abort, the measured lower before each 128-unit
observer payment was at least 499 for registration, 806 for the resource,
835 for FINISH, and 764 for release. The saved input reader's 1-unit
payment followed at least 597 units of performed work. Each listed Native
store consequently discharges an incoming balance of 256 before adding its
own price. The positive BANK stores were BOOT, CURRENT and CLOSE only.
The outer SNAPSHOT financier had no positive store during these retirement
phases; its zero observations and replacement preserve its own ledger.

The matched Native is captured after the locked private REBEGIN verifies its
owner, allocation, predecessor report and reference pair. Its receipt owns
that exact id until the same generation's FINISH, where the live control is
sampled before its inactive publication. STEP restores the id only on its
admitted actor. SNAPSHOT retains its current financier across the synchronous
call. An issued OP BANK belongs to the admitted session and samples its own
live operation generation. Foreign Native owners and ids, a stale Original
id, attempts to borrow before REBEGIN and attempts to borrow after FINISH are
rejected in `recursive_extrema_observation`. A successful loan charges its
actual Native alone.

The table measures the writer pair only. It does not establish a bound for
the entire MAIN lifecycle, the BANK bootstrap or report handoffs, the
receipt's other scalar and ledger subphases, or the public return. Those have
different endpoints and require their own accounting.

## Physical REDUCE admission and grouped rows

On a healthy evaluating SNAPSHOT, each paired cut checks the saved public
Original and the enclosing financial generation separately. A cut during
frame inspection authenticates the lexical Original before touching either
control and leaves the stop state unchanged. Once a context is admitted,
each successful pin claim is rechecked before the context publishes
ownership. STEP has no enclosing financial control. Its admitted session or
numeric owner proves the public control separately, allowing the same
inert-slot checks to observe its exact generation without publishing a stop.
A peer can change the reference count arbitrarily often, with
one strong claim between successive saved-generation checks.
`evaluation_numeric_operators` forces 257 real conflicts, cancellation and
generation turnover, including the interval after a successful claim.
Refusals with a foreign owner, wrong control and stale id leave the status,
stack and consumption untouched before a genuine retry.

The counts below use the scalar convention in
[the frame accounting rules](K3_FRAME_ACCOUNTING.md). The maximum mutex and
atomic fronts across all four profiles are included. From the last healthy
Original RMW of a neutral packet to its caller the bound is 39 operations.
This includes 6 for the result, 21 for checked mutex release, 8 for the
final Source sample and 4 for returns. From the caller into the next neutral
packet's first Original RMW, the bound is 139. Direct calls and the ownership arguments use 11,
lexical scope authentication 19, loading the Source 6, matching its owner
and saved generation 40, its first RMW 8, checked lock acquisition 21,
Original generation checking 11 and its admitted-or-inspection RMW front
23. A successful charge's final Original RMW through the normal success
branch and return to the caller uses at most 46.

| Actual Original-to-Original interval | Useful scalar work between packet fronts | Maximum |
| --- | ---: | ---: |
| Occupied FLOAT group after both physical key reads through the phase-43 inspection | 24 for type and bounds, 38 for two canonicalizations, 4 for equality, 6 for tail entry | 250 |
| Finite MIN/MAX operand through its comparison | 24 for signed-zero tests, 9 for locals, 18 for the two order transforms, 12 for ordering and return, 9 for caller selection and store | 250 |
| Accepted first pair of workspace-size multiplications | 8 for initializers, 58 for both fully checked products, 3 for conjunction and result | 254 |
| Preparing one private append-batch slice | 32 for 16 source and destination bytes, 9 for the copy call, 10 for lengths, 8 for loop arithmetic and testing | 237 |
| Initializing one scratch lane | 7 for selecting and binding the lane, 28 for seven fields, 12 for loop progression | 225 |
| Group-key cell fetch and representative lookup | 14 for column selection, 12 for bounds, 10 and 19 for the physical reads, 6 for control flow | 246 |
| Checking one of four inert stack slots during admitted numeric-owner proof | At most 68 for selecting the slot, the seven-field predicate, call, result, increment and loop test | 246 |

During unary BEGIN, the authority check separates frame and pending metadata
from the actual numeric owner and creator-thread proof. The two inert output
slots are inspected individually, followed by their relation and stack-top
checks. Copying the real seven-field input snapshot costs at most 58
operations with the source selector and call, giving 236 between neutral
Original RMWs. The input and output acquisitions verify the same unary
generation separately and retain their previous payments. The output slot
becomes available after initializing all of its owned fields.

Phase 39 validates each FLOAT operand and phase 45 validates the first
stored extremum. The finite comparison still recognizes both signed zeroes.
The batch initializer copies a static inert template in slices of at most
16 bytes before publishing ownership. Each private monetary balance is
unchanged throughout these arithmetic and observation slices. The 128 and
192 forward work debits belong to the public Original.

## Replacing the stopped SNAPSHOT account

A physical REDUCE can request replacement before its first inner packet is
bound. The replacement driver therefore takes the donor from the public
operation's actual lexical SNAPSHOT binding. It checks the saved id against
the donor's active generation. The reserve becomes a recipient only after its
own BEGIN publishes a new generation. FINISH writes the donor's seven-field
report before taking its last live sample and retiring that generation. The
driver reads back this report, detaches the donor, releases both owned
references, verifies the recipient and updates the same lexical binding.
These actions require no JOIN. The public Original is sampled and marked
under its mutex only while it still has the recorded generation.

The following bounds cover a completed financial stop from the first
authenticated handoff cut through final publication. They take the larger
C or MSVC atomic front and the larger POSIX, C11 or Windows mutex front at
each decision. A cut locks the Original, matches its saved generation, and reads
it before, between and after two ordered passes over the private accounts.
Both passes visit donor, recipient, framed Native and a distinct retirement
Native in the same order. Across successive calls any one private account
crosses at most one complete pass, regardless of its position. A single
active enclosing Native uses one slot. An actual MAIN loan must match the
registered thread-local retirement lease, Original and saved live Native id.

The last-to-first Original fronts allow 82 operations: 21 for checked
unlock, 6 for return and call, 4 to load the Original, 21 for checked
lock, 13 to match its generation, 10 for the conditional RMW, and 7 for
argument and branch overhead. A private-to-private interval adds at most
10 for the other flanking Original check and 16 for binding four private
controls. Each active position costs at most 10 including its conditional
RMW, and each empty position costs at most 2. With two distinct enclosing
Natives and one active financial generation the private fronts are at most
140; with donor and recipient both active they are at most 148. The table
allows both enclosing Natives even on history branches which use only one.

| Contiguous stage | Largest useful interval | Original upper | Each live private account upper |
| --- | ---: | ---: | ---: |
| Validate scope, confirm the old sticky stop and transfer the dormant reserve | 116 | 198 | 256 |
| Check BEGIN, initialize the new generation, publish it and execute its initial zero | 100 | 182 | 248 |
| Attribute the existing stop to the exact public owner and generation | 104 | 186 | 252 |
| Verify the donor, write its report and publish inactive | 100 | 182 | 248 |
| Read the sealed seven-field report and verify it against the actual account | 100 | 182 | 240 |
| Detach the donor, release its creation reference and install the fresh record | 116 | 198 | 256 |
| Verify the fresh limits and references, run its zero and publish the binding | 116 | 198 | 256 |

The BEGIN cap separates the mutex-protected permission check, the six
state-field writes and active-id publication, and the zero/unlock/return.
The newborn's first RMW is within 60 operations of its active-id publication.
The attribution helper samples both private accounts between matching public
RMWs under the Original's mutex. The donor no longer supplies a sample after
its report is sealed and inactive is published. From its last RMW to that
publication is at most 40 operations. The stopped-report reader separates the locked
owner and completed-generation checks from copying seven fields (at most 42)
and releasing the mutex (at most 21). Detach separates the owner and
completed-generation check from removing the attachment. Final destruction
separates both reference RMWs from destroying the mutex and freeing the
allocation. A retained external reference stops at the first decrement.

A framed gateway can still own its Native when a nested REDUCE stops the
outer financier. MAIN can also retain its own Native while draining a
public cancellation. Replacement validates each actual enclosing grant and
samples distinct allocations independently throughout the synchronous
handoff. A no-JOIN and ordinary-JOIN matrix checks the stopped donor report,
a fresh zero-consumption recipient, no publication and a healthy retry.
A separate test stops the configured public Original at both 151/152
boundaries without retaining any private financier. A public-first 152
case additionally stops the first eligible SNAPSHOT financier during the
registered MAIN grant and verifies that the same Native generation survives
the handoff. The existing private-Source-first case does this for the
framed gateway. The public is given no cancellation handle for the
replacement financier.

The SNAPSHOT binding publishes its private financier after the owner,
allocation identity, live generation, 240-unit limit and zero initial
consumption have been checked. During replacement the handoff owns both
generations. It withdraws the donor from the binding before FINISH and
publishes the recipient after checking its new generation. Normal unbind
also clears the binding before FINISH. A synchronous framed call can
therefore borrow the currently published financier for a cancellation
read. The public Original can turn over independently. Its neutral reads
check the saved generation, and stop attribution validates the active
generation under the control mutex. The interruption tests compare the
actual saved Native identity and generation across both sides of the
handoff.

A framed call can have two distinct private accounts in addition to the
public Original and SNAPSHOT financier. The gateway owns its Native from
admission until return. Its lexical Source record can finish and rebegin
inside the call. A shorter child grant may temporarily occupy the grant
slot while the outer Native remains live. The active gateway records the
lexical Source slot and its saved id. A neutral read of that private
allocation counts only for the generation whose published id matches the
saved id within the same synchronous interval. After FINISH the inactive
Source earns no observation credit, even before its record is cleared.

The payment helper resolves the live accounts on entry. Between the paid
control's observe or charge and the trailing checks it can reuse those
pointers because the operation takes no callback, transfers no reference,
and cannot start or finish a private generation. The next operation must
resolve the slots again. A zero checkpoint leaves each control's work
balance unchanged. A positive work price is still charged once to its
original payer, including on paths with both a host and a child Native.

The replacement has no positive Source or Native debit. The recipient opens
at 240 capacity and zero consumption. A conservative lower on eligible work
within the completed replacement is 282. This uses disjoint operations:
transferring the dormant slot 40, publishing its new generation 57, writing
the donor report and closing that generation 60, reading its sealed report
45, clearing its attachment and dropping the two owned references 45, and
checking and installing the fresh binding 35. This lower excludes exploratory
polls, the optional public stop write and final deallocation. With incoming
joint carry at most 256, no prior carry survives to the next positive store.
The new store contributes its own actual price. A refused transfer does not
issue a replacement generation or take this completed-path credit.


### Tagged frame validation and range checks

Tagged host requests, replies, and inspection views validate the output
address and its full extent before accessing its payload. Protected ranges
are the initializer target, initializer owner, full frame allocation, and
any external prepared unary or numeric plan owner. A prepared receipt or
child embedded in the allocation is already covered by its range. An actual
frame progress observation separates each comparison. Each external check
uses at most 48 non-observer scalar operations: up to 17 for the pointer,
embedded-owner test and arguments, 19 for the disjoint helper including
its ordered address subtraction and return, and 12 for condition and
return to the next observation. The null/overflow guard plus the first
initializer-target comparison admits 56. The observed-source variant
retains its distinct fallible observation immediately after checking the
complete frame. Publishing the inspection view separates the borrowed
pointers, action metadata, optional prepared state, receipt and public status.

Prepared output and old-reader drain use the cleanup payer and saved generation
inside the source gate as well as in the enclosing frame. A turn tries one
strong compare-exchange on the selected gate. A peer acquisition that wins
the race leaves the token, release stage, and frame phase in place for the
next funded attempt. Releasing a secondary gate takes its own turn.

The composed child authenticates its dynamic bindings in four groups:
transaction liveness, storage identity, plan and generation, and live
Original generation. Static entries retain their existing per-entry and
per-pair checks. During initialization the tagged path tries one strong
reference increment per observed retry. Publication groups hold at most
eight scalar assignments; zeroing the LFTJ metadata advances by at most
16 bytes per observation. These progress operations leave each composed
work debit attached to its original control and generation.


The nine-lane retained-output case reaches CONCAT, binary status, filter
source-end and validated composed dispatch. The framed gateway retains
its Native across a shorter child grant. A live lexical Source is a fourth
independent account in evaluating SNAPSHOT, alongside that Native, the
public Original and the SNAPSHOT financier. STEP has no SNAPSHOT financier.
A child return therefore observes the enclosing grant even after the child
has released its own control. The lexical Source can FINISH while that
grant remains live; a subsequent REBEGIN on the same control starts a
distinct interval.

The synchronous gateway registers the actual record's control and generation
slots. Its geometry and inspection paths check the owning record before
borrowing its Source. No code in the resulting observation packet can
release a reference or replace the Source. A nonzero saved id permits a
neutral cancellation read; an unchanged published id identifies the live
generation. The gateway Native retains its enrollment for the entire call.
The outer financier comes from the current SNAPSHOT binding and the public
Original is checked against its saved attempt id. These observations
introduce no positive debit. When there is no lexical record, geometry
takes its enclosing observation from the authenticated frame session.

On admission to a compiler-confirmed recursive head, the public Original and
the incoming lexical Source may already be active. The entry check reads the
Original's saved generation before sampling cancellation. It samples the
Source only when its allocation owner and published generation match the
incoming record. SNAPSHOT also samples the financier published by the current
scope while installing the gateway. Once the gateway is installed, its first
observation covers all live accounts. Before FINISH of the matching lexical
record, the gateway samples the live accounts again.

The governed nine-column owner fixture includes forced interruption and retry.
The table gives the largest eligible-work interval over the four provider
profiles for each account. Entry starts at the confirmed head or the actual
later generation birth. Interior ends at a subsequent cancellation observation.
Exit covers the remaining work through return or release of that generation.

| Account | STEP entry | STEP interior | STEP exit | SNAPSHOT entry | SNAPSHOT interior | SNAPSHOT exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Public Original | 90 | 239 | 47 | 90 | 252 | 57 |
| SNAPSHOT financier | — | — | — | 246 | 256 | 31 |
| Gateway Native | 39 | 236 | 16 | 39 | 240 | 16 |
| Lexical Source | 131 | 234 | 33 | 131 | 252 | 43 |

On the recursive SYMBOL MIN plan, JOIN produces an eleven-column private
relation. CONCAT and CONSOLIDATE each produce a nine-column private
relation. The constructors mark these heap relations for scalar retirement.
A consuming frame checks ownership before transferring its slot into the
retirement receipt. It releases one Arrow child per turn before releasing
the parent schema. The `recursive_extrema_created_owner` retry checks
that all three actual relations reach parent release with zero children
under an active cleanup grant, then checks public rows and the governor
balance after session destruction. The same test runs a two-column JOIN in an
independent stratum of that program. It checks the JOIN result (4, 6) and
both recursive winners, and checks the widths of every JOIN, CONCAT and
CONSOLIDATE observed during scalar retirement. The framed gateway matches
the current head's plan and recursive aggregate stratum. On construction,
the numeric owner must also hold the active child's private bindings. On the
first STEP and on a separate session's first evaluating SNAPSHOT, the fixture
reads the enrolled Original and its saved generation at private publication.
It checks enrollment for the eleven-column JOIN and absence for the detached
JOIN before inspecting the public results.

A governed frame owns its fixed allocation reservation. A published numeric
program owns one reservation for its descriptor and instruction array, and
a published scalar program owns one for its descriptor and copied bytecode.
On a recursive host, teardown moves that committed reservation to a local
token before freeing the backing allocations. It verifies the original
owner identity and constructed byte count, claims the token, subtracts its
bytes from the shared governor and publishes RELEASED. A concurrent peer
can alter the governor total throughout this sequence. The subtraction
spends only the allocation's existing escrow. The created-owner test adds a
one-byte peer reservation immediately before the physical frame refund and
again before the program refund, and checks the exact post-refund balance
in each case. Neither refund introduces a positive evaluation-work debit.

The recursive FILTER, CONCAT and framed materialization cleanup stages return
JOIN, CONCAT or output-row scratch, numeric or scalar program tables, and
evaluator storage through the admitted token. The
physical stage clears the allocation pointer before freeing the memory.
The following credit stage makes at most one claim on the token and one
CAS on the governor's aggregate. A stopped financial generation after the
claim restores the preceding token state. Failed aggregate CAS also
restores it and yields with the same credit stage, admission bit and
governor reference. A subsequent framed ADVANCE earns its existing Native
BODY allowance before it retries the unary child. The credit helper adds
no positive payment. Only a successful credit advances to reference
release. The governed recursive test exercises both JOIN scratch and framed
output-row scratch. In each case it cancels the payer after claim, changes
the same governor from a peer just before the next CAS, and verifies the
third claim refunds the original bytes once. The three attempts keep the
same token and hold distinct Native control identities. Immediately before
the refund helper runs, each Native has consumed 1,152 units in the
32-byte JOIN case or 768 in the 72-byte framed output-row case. These
balances include the containing operations' pre-existing fees.
The public operation recovers, produces its expected rows, and closes on zero governed
bytes after the peer releases its own reservation.

Row growth also retains the displaced columns until their successor is
published. While the exclusive mutation lease still owns the relation,
release walks the old columns, then claims the committed reservation. It
checks the governor, owner and previous byte count before subtracting the
difference and publishing the retained size. The created-owner fixture
inserts a separate one-byte reservation after that claim and checks that the
credited balance equals the prior total minus the old payload plus the new
payload and the peer byte. This exercises competing credits on the same
governor as the actual recursive row.

The scalar-disposal marker on JOIN, CONCAT and CONSOLIDATE output follows
the current aggregate head. The constructor verifies the numeric owner's
private binding and exact plan under the active child. In the mixed-plan
created-owner regression, the recursive MIN retires its eleven-column JOIN
and nine-column CONCAT and CONSOLIDATE. A detached two-column JOIN in the
same session uses ordinary disposal and returns its own row.

A recursive framed operator can earn Source work before its Native grant is
installed and after that grant has returned. The admitted host lends the
address of its own lexical finance record until the host returns. Each
bridge observation matches the public Original and operation id, reads the
record's current control and id, and checks its exact owner. A neutral
cancellation RMW on the retained allocation counts only when its published
generation matches the saved id. Successful rebegin publishes the new id
to that record while the controller still holds its mutex. A refused
rebegin preserves the existing id. Nested scopes
restore their predecessor. The separate Native observation uses its own
matched owner and id and remains valid when the Source is inactive.
`recursive_extrema_observation` checks foreign owners, wrong handles and
ids, nested restoration, FINISH and rebegin with a stale saved id.

The nine-column recursive MIN history includes the active Source before
the Native grant, the gateway exchange, FINISH, rebegin and the return to
the caller. The largest witnessed intervals between matching cancellation
observations on that Source are shown below. The ledger expands mutexes,
atomic operations and memory clears under each provider tariff. Observations
have zero price and leave the incoming outstanding-work carry unchanged.

| Lexical Source history | Portable mutex, C atomics | Windows mutex, C atomics | Windows mutex, MSVC atomics | Portable mutex, MSVC atomics |
| --- | ---: | ---: | ---: | ---: |
| Public STEP | 239 | 239 | 245 | 245 |
| Evaluating SNAPSHOT | 242 | 242 | 252 | 252 |

An independent run expanded by-value record transfers and observed the
public integer, floating-point and symbol histories as well as the wide
created-owner history. Each stayed within these envelopes. The largest
Source interval across the four fixtures was 234 for STEP and 252 for
evaluating SNAPSHOT.

### Framed physical REDUCE output

The nine-column CONCAT cleanup uses the existing framed BODY grant for
binary FINISH. Its 384 admission precedes selection of the owned entry.
The nested retirement borrows that same Native and saved generation. Its
first 128 starts the scalar initializer, and each following 256 admits one
ZERO action of up to 64 bytes. Both payments appear in the Native report.
The 384 action follows the established BODY tariff. The lexical Source
account used by the framed gateway finishes before BODY, and binary FINISH
does not assign its 384 price to the nested retirement. This is the same
separation used for the framed gateway's Native384 and lexical Source
prices in [K3 frame accounting](K3_FRAME_ACCOUNTING.md#outstanding-accepted-work).

The following lower bounds were witnessed between actual positive stores
in the nine-column public STEP and evaluating SNAPSHOT histories. Both
the incoming public boundary and a newly entered sequence of physical
grants start with zero performed-work credit. The audit includes stores
on all accounts, including the lexical Source before BODY. It resets the
floor at each possible new issuer. It excludes the established BODY
384 on the matching Native from the set of new promises, and resets even
at legacy debits whose allocation does not match. The lower includes
previously existing field operations in the physical Columnar path and
17 units of successful positive charge guards. It credits no new observation
call, test hook, opaque memory operation, or platform-specific lock cost.

| New physical Native price | STEP performed lower | SNAPSHOT performed lower |
| --- | ---: | ---: |
| Scalar prepare or retirement, 1 | 440 | 440 |
| Managed token action, 64 | 550 | 550 |
| Scalar begin, reset or completion chunk, 128 | 128 | 128 |
| Scalar token or binding, 192 | 511 | 511 |
| Initializer ZERO, 256 | 504 | 504 |
| Constructor token credit, 121 | 5532 | 923 |

With an incoming residual of 256, the first 128 can leave 256
outstanding. Each other listed store follows enough performed work to
retire the full incoming balance. For a denied charge the new amount is
zero. After a successful physical turn, the measured first outgoing
Source payment was 157. It follows the fresh lexical REBEGIN. At least
44 units are performed in the successful generation change, including
record preconditions, ownership and inactive tests, and stores of the new
id, limit, consumed amount, stop status and accounting status. The ordinary
positive Source prefix supplies a further 113 before S157. These operations
are disjoint from the work before the physical payment. From at most 256
after S157, the following 80, 72 and 176 can leave at most 201, 138 and
179 using the ordinary 135-unit inter-store lower. The table covers the
named generated nine-column fixture on the registered physical route.

The composed plan's Original also makes eight 192-unit payments and one
256-unit payment at birth. These pay for eventual pin retirement and
record reset/ACK before the plan acquires ownership. JOIN setup and the
automatic frame's 192-unit validation have their own existing Native
issuers. Their debits remain in the respective reports. A charge on the
same controller therefore requires identifying which action received it.
The scalar END histories below were checked against positive stores on
the Original, lexical Source, current financier and Native together.

A scalar source END step on the recursive nine-column STEP and SNAPSHOT routes uses
128 on the actual Native. The following bounds start immediately after
the last lexical Source payment of 112, with an assumed joint residual
of 256. Each succession lists the intervening performed work and the
next Native price. The lower counts only existing productive operations
and excludes new polls. The established Native BODY 384 retains its K3
assignment. Each history earns one END on this host invocation.

| END recipient | Performed work → next Native price | Residual after END | Performed work before outgoing Source 157 | Residual after Source 157 |
| --- | --- | ---: | ---: | ---: |
| CONCAT | 619 → 128 | 128 | 107 | 157 |
| Numeric plan | 370 → 1, 64 → 128 | 128 | 62 | 171 |
| FILTER | 681 → 1, 322 → 128, 53 → 128 | 203 | 94 | 214 |
| Framed gateway | 176 → 128 | 208 | 58 | 255 |

The outgoing lower includes the table's productive work plus the separate
52-unit finite positive Source charge prefix from K3. The worst residual
then follows the ordinary Source 80, 72 and 176 through disjoint performed
floors of 135 apiece, reaching at most 200, 137 and 178. These figures
describe the actual successful stores on both entry points. A refused
END contributes no new 128 and retains its progress for retry.

The same incoming and outgoing bounds were verified on public STEP and
evaluating SNAPSHOT for the integer MAX tail lane, floating-point MIN
middle lane, symbol MAX first lane and the interrupted nine-column owner.
Each of those eight histories exercised all five cursor positions at the
four END recipients. The traces matched the next positive 157 to the
actual lexical record, owner and generation. No intervening positive
Native transfer followed any of these successful END actions. The two
112 payments leading into the table are the live ADVANCE payments in
[K3 frame accounting](K3_FRAME_ACCOUNTING.md#outstanding-accepted-work).

The largest same-generation physical intervals below were measured with the
nine-column failure, retry and governor-contention histories. The columns
use the four source profiles from K3. They are projections of the executed
C paths. They include actual mutex entry/exit, cancellation RMWs, checked-id
fronts, scalar aggregate initialization and assignment, byte writes and both sides of
explicit copies, the inline source-gate and relation bodies
and the admitted Arrow child or empty-root release. A peer reservation made
by the contention hook belongs to the competing actor. The failed credit CAS
and each retry remain in the constructor measurement. STEP has no SNAPSHOT
financier. A stopped public Original is measured until its saved generation
ends.

| Physical turn and observed generation | Portable/C | Windows/C | Windows/MSVC | Portable/MSVC |
| --- | ---: | ---: | ---: | ---: |
| STEP scalar, Original | 228 | 218 | 226 | 236 |
| STEP scalar, Native | 218 | 208 | 216 | 226 |
| STEP constructor, Original | 228 | 218 | 226 | 236 |
| STEP constructor, Native | 197 | 197 | 203 | 207 |
| SNAPSHOT scalar, Original | 244 | 234 | 246 | 256 |
| SNAPSHOT scalar, financier | 214 | 214 | 230 | 230 |
| SNAPSHOT scalar, Native | 213 | 213 | 221 | 221 |
| SNAPSHOT constructor, Original | 244 | 234 | 246 | 256 |
| SNAPSHOT constructor, financier | 214 | 214 | 230 | 230 |
| SNAPSHOT constructor, Native | 181 | 181 | 206 | 206 |

A charged scalar ZERO or completion action clears at most 64 bytes.
The managed reservation receipt is cleared on begin and acknowledgement.
Each clear uses at most 16 byte writes between real observations on the
registered grant. Both writer slots are checked before freeing the relation.
Their final consumption checks the saved receipt fields and clears each
recorded slot without dereferencing the freed gate. The checks take
place inside the same physical action and preserve its existing funding.

## Recursive framed admission, execution and return

A recursive rule can visit two distinct JOINs in one session. The host
registers the selected relation plan by address against the active head of
the retained transaction. It checks the head's recursive flag and the
stratum's aggregate flag. The wide lexical fixture has an eleven-column
JOIN and nine-column CONCAT and CONSOLIDATE. A separate two-column JOIN in
the same program exercises the ordinary entry. The test checks both
destinations at execution.

STEP retains the public Original and the lexical Source. Evaluating SNAPSHOT
also has a separately funded control. The framed operation gets its Native
generation when its owner publishes the active attempt ID. Each participant
has its own observation interval. A cancellation read on the Original
cannot finish an interval on a private financier. FINISH and replacement
therefore have separate endpoints for the outgoing and incoming generations.
The Source and financier slots can change across a child action. The host
reloads them, and restores the previous thread-local registration on return.

The containing measurement starts at admission, follows the selected child
and ends at its return. A helper's return, picking a different payer, or
entering a nested constructor does not reset an outstanding interval.
The source count includes work in inlined readers and writers, generated
constructor macros, scalar fields copied by value, explicit memory transfers
and the platform mutex and atomic operations. Tests distinguish an attempted
credit CAS from a completed refund. A competing governor user owns its own
work. The losing frame retains the claim and cursor, retries against the
same governor, and credits the physical reservation exactly once. The
created-owner test checks the public winners after retry and the governor
balance after the remaining owners close.

The three typed programs separately select INT64 MAX on the last lane,
FLOAT MIN on the middle lane and SYMBOL MAX on the first lane. A fourth
fixture selects the nine-column owner and injects a stop on real retained
resources. The table gives the largest interval between successive matching
cancellation observations anywhere inside these admitted calls, including
nested grants, on the same four provider profiles as the physical REDUCE
table. Each API and account has its own run and verifies the public rows.

| API and account | Portable mutex, C atomics | Windows mutex, C atomics | Windows mutex, MSVC atomics | Portable mutex, MSVC atomics |
| --- | ---: | ---: | ---: | ---: |
| STEP Original | 233 | 233 | 239 | 239 |
| STEP Native | 230 | 230 | 236 | 236 |
| STEP lexical Source | 228 | 228 | 234 | 234 |
| SNAPSHOT Original | 241 | 241 | 252 | 252 |
| SNAPSHOT financier | 248 | 248 | 256 | 256 |
| SNAPSHOT Native | 222 | 222 | 240 | 240 |
| SNAPSHOT lexical Source | 240 | 240 | 252 | 252 |

All four fixtures stayed within the entry and exit bounds in the
governed-owner table above. When the lexical Source finished inside
the host, the last observation to FINISH cost at most 12. A Native
published during the call reached its first observation within 39 and
finished within 16 of its last observation. The observed stopped
Original and Native intervals reached 236 and 204 on STEP, and 252
and 214 on SNAPSHOT. A separate STEP Native run compared symbols with
a 300-byte common prefix, checked the resulting winners and reached
236 between observations.
