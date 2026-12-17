# Captured K3 frame host accounting

The default, compiled, nonrecursive K3 driver reaches cold ADVANCE, live
ADVANCE, live STATUS and receipt ACK with no live frame. All four use a
captured private Source. The operation, the Native grant and the private
Source have independent cancellation fields. A sample in this worksheet
means a cancellation RMW on the saved private control with the saved active
generation. The concrete Native payment and its lock fronts count as work
between two private samples.

## Work between private cancellation samples

Use the source-level convention in [String Source carry](../2299/STRING_SOURCE_CARRY.md).
Count evaluated operands, field accesses, arithmetic, branches and short
circuits, call and return fronts, and the platform lock and atomic fronts.
Each copied scalar field is counted even when C spells the copy as a single
aggregate assignment. The opaque synchronization operation itself contributes
no variable implementation work. The accepted quantum is 256. The profile
columns pair portable or Windows mutexes with C or MSVC atomics.

Write S*n* for an ordinary accepted private charge of *n* and Z for the
private cancellation RMW in a saved-id zero-work observation. Source work
charged, Native work charged and scalar work actually executed have different
units of account. For ordinary private samples the following portable
endpoint caps include the caller's branch and result binding.

| Endpoint component | Scalar upper | Main terms |
| --- | ---: | --- |
| Previous positive RMW through return | 74 | Compare 3, finite limit 16, overflow 8, consumed 6, kernel return/bind 3, unlock 21, outer return/bind/branch 7, journal 6, return and caller 4 |
| Enter next positive through RMW | 107 | Call 4, record checks 25, nested call 9, control/id 7, lock 21, generation 11, kernel call 4, active/accounting/stop 17, RMW 7, dispatch 2 |
| Previous Z through returned status | 32 | Branch 1, result 4, unlock 21, return 2, wrapper/binding/branch 4 |
| Enter next Z through RMW | 76 | Call 3, preserved check 7, control/id call 8, guards 7, lock 21, initialization 2, active and id 11, accounting 4, stop 4, short circuit 2, RMW 7 |

The 25 record-check units include the #2370 lexical address check. Count
three for the null record, six for loading the active owner and comparing
it with the record, five each for the control and id guards, and six for
the unsigned work range and branch. The five groups include the four
short circuits. For unsigned 64-bit work, subtracting one maps zero to
UINT64_MAX and maps the valid interval 1 through 256 to 0 through 255.
This substitutes for the two work predicates. The comparison needs no
controller call or extra atomic load. A copied record still names the
original issuer. The check assumes the private record is live and has
not been independently forged. FINISH still checks the real attachment,
generation, limit and consumed amount.

The active owner replaces one scalar flag at birth, rebegin, replacement
and finish. Each ordinary or JOIN birth callback now also clears the
previous charge on success (record, field, zero and store, four units).
Checked birth and rebegin already clear it. This is constructor work
before the first debit. It is never a payment or a refund. The refusal
path leaves the preceding charge alone when no new control was acquired.
These local counts do not certify the containing issuer or correlated
carry across host calls.

Thus the portable endpoint portions of positive→positive, positive→Z, Z→Z
and Z→positive are at most 181, 150, 108 and 139. A normal edge contains
one departing unlock and one entering lock. The two Windows wrappers save
ten. Allow one extra MSVC cast at the entering cancellation RMW, and three
extra units where an active-id accessor also intervenes. The Native384 and
FINISH rows below account separately for their additional platform fronts.

| Adjacent samples and intervening route | Portable C | Windows C | Windows MSVC | Portable MSVC |
| --- | ---: | ---: | ---: | ---: |
| Cold S64 or live S120 to geometry entry Z | 180 | 170 | 171 | 181 |
| Geometry entry Z through frame identity/session/top, to Z | 155 | 145 | 146 | 156 |
| Geometry Z through request or reply allocation range, to Z | 248 | 238 | 239 | 249 |
| Range Z through prepared and numeric owner extents, to Z | 205 | 195 | 196 | 206 |
| Last geometry Z through request/reply separation to S56, including the cold no-frame route | 222 | 212 | 213 | 223 |
| ACK S32 to S48 in the no-frame sibling | 220 | 210 | 211 | 221 |
| ACK S48 through no-frame geometry to S72 | 248 | 238 | 239 | 249 |
| S56 or S72 through resetting the external reply to Z | 236 | 226 | 227 | 237 |
| Reset Z to next S56 or S208, or ACK reset Z through action authentication to Z | 200 | 190 | 191 | 201 |
| Cold/live second S56 or S208 through action authentication to Z | 229 | 219 | 220 | 230 |
| ACK authentication Z through five receipt identity fields to S80 | 182 | 172 | 173 | 183 |
| Live authentication Z through frame dispatch to S176 | 180 | 170 | 171 | 181 |
| S176 through authenticated unary frame/owning session to inspector Z | 220 | 210 | 211 | 221 |
| Inspector output range through complete allocation and optional external extents | 248 | 238 | 239 | 249 |
| Inspector Z through framed owner/thread proof to Z | 198 | 188 | 189 | 199 |
| Inspector Z through ten metadata assignments to Z | 181 | 171 | 172 | 182 |
| Inspector Z through initializer status and copied five-field key to Z | 204 | 194 | 195 | 205 |
| Inspector Z through six status fields to Z | 158 | 148 | 149 | 159 |
| Inspector return Z through the caller's nine frame/request comparisons to Z | 210 | 200 | 201 | 211 |
| Caller Z to S40, then S40 through action selection to S96 or S112 | 236 | 226 | 227 | 237 |
| Live ADVANCE S112 to actual getter Z | 253 | 243 | 244 | 254 |
| Getter Z through frame owner to funding entry Z | 198 | 188 | 189 | 199 |
| Live STATUS S96 to funding entry Z | 172 | 162 | 163 | 173 |
| Cold authentication Z to funding entry Z | 197 | 187 | 188 | 198 |
| Funding entry Z through Native id/Original checks to Z | 146 | 136 | 140 | 150 |
| Funding Z through Native384 to returned private Z | 240 | 220 | 222 | 242 |
| Returned funding Z through STATUS key/kind and Source record proof to FINISH entry Z | 230 | 220 | 221 | 231 |
| Cold returned funding Z through pending/previous/Original id to Z | 200 | 190 | 194 | 204 |
| Cold Z through eleven host option checks to Z | 170 | 160 | 161 | 171 |
| Cold Z through compiled plan name, ops, count and final CONSOLIDATE to Z | 190 | 180 | 181 | 191 |
| Cold plan Z to FINISH entry Z | 200 | 190 | 191 | 201 |
| ACK S224 to first receipt lookup Z | 180 | 170 | 171 | 181 |
| Lookup Z through session-generation and unregistered index probe to Z | 180 | 170 | 171 | 181 |
| Lookup Z to next actual slot or final Z, including matching five-field key | 210 | 200 | 201 | 211 |
| Last lookup Z through Native funding proof to S32 | 200 | 190 | 194 | 204 |
| ACK S32 or S80 through record proof to FINISH entry Z | 206 | 196 | 197 | 207 |
| FINISH entry Z to final private cancellation RMW under the settlement lock | 234 | 224 | 242 | 252 |
| Final private cancellation RMW through active-id exchange ending the generation | 110 | 110 | 126 | 126 |

## Building the public caller's request

After S140 the caller constructs a request from the Native grant, Original,
private capture slot, physical receipt and prior Native reply. The K3 Source
remains active throughout these copies. Each group ends in a checked Z on
that Source. In the preserved default route batch bytes are zero, ordinary
capture is true and neither dynamic nor unary cleanup owns this receipt.
The caller therefore takes the transaction receipt branch. The table uses
the successful endpoint caps above and includes call and branch overhead.

| Scalar interval | Portable C | Windows C | Windows MSVC | Portable MSVC |
| --- | ---: | ---: | ---: | ---: |
| S140 to first request Z (150 endpoint units plus at most 12 for the local result and branch) | 162 | 152 | 153 | 163 |
| Z through five identities and the short-circuited batch option to Z (108 plus 60) | 168 | 158 | 159 | 169 |
| Z through bindings, captured head address, mode and action to Z (108 plus 62) | 170 | 160 | 161 | 171 |
| Z through cleanup-kind tests and five-field receipt copy to Z (108 plus 70) | 178 | 168 | 169 | 179 |
| Z through the five previous-reply fields and reply address to Z (108 plus 52) | 160 | 150 | 151 | 161 |
| Last request Z through unconfigured dispatch and actual record proof to FINISH-entry Z (108 plus 70) | 178 | 168 | 169 | 179 |
| Fresh-generation Z after BEGIN through reply reset, controlled gateway and first S64/S120/S32 (139 plus 100) | 239 | 229 | 230 | 240 |

The head address uses the actual transaction, heads array and current index.
The key copy budget charges each of its five loads and five stores. The last
row includes the reply-kind store, clearing its five-field key, the optional
gateway-entry mark, both gateway call fronts, the receipt/active predicates
and the source-cut wrapper. A new active-generation publication in
`wl_evaluation_control_begin` reaches the first fresh Z through the checked
unlock (21), return/bind and branch (10), the active-id accessor (up to 24),
record and return stores (24), caller result handling (12) and Z entry (76),
at most 167 even with MSVC. Production performs no positive payment in this
prefix. The closing FINISH and new BEGIN belong to distinct saved generations.

The four `evaluation_materialized_selectors_request-*` tests stop the real
private owner while copying the receipt or immediately after rebegin on
STEP and SNAPSHOT. They retain the stopped report independently, check
consumption of 345 or zero respectively, and compare the committed insertion,
removal and unchanged public images after retry.

The allocation-range row allows 140 units between the two zero endpoint
portions. These cover output presence/overflow, two optional initializer
extents, the entire frame extent and the helper's arguments, results and
short circuits. Each disjoint predicate binds two uintptr values and uses
one ordering test, one subtraction and one size comparison. The optional
prepared and numeric extents use two more predicates after a separate Z.
Reply reset includes the four leading scalar stores, zeroing the five-field
key, three status scalar stores and the three trailing boolean stores. Its
86-unit allowance includes the enclosing checks. A rejected range returns
before any write to the protected output.

The bounded receipt scan checks each slot and observes the same private
control before inspecting the next. Each iteration has at most 102 units
beyond the two Z endpoints, including one slot address, state, key argument
pair, five nonzero fields, five comparisons, cursor and match exit. The
actual captured ACK selector requires both join cleanup and registered unary
cleanup absent before consulting the parent's receipt. Its indexed probe
therefore exits at ENOENT. The route cannot inherit a matched registered
Native cleanup owner. The receipt host accepts the real slot/key, then
checks Native versus Original, its saved id and its live generation. These
checks precede the **positive** S32. A last private Z inside the scan alone
would leave the following segment unaccounted.

On cold entry the compiled everyday body has zero configured batch bytes,
ordinary capture, dynamic bindings and a plan ending in CONSOLIDATE. The
cold selector therefore does not descend into numeric-path classification
or configured-batch authorization. The next FINISH precedes the first Native
bootstrap call. On STATUS the checked FINISH precedes the Native frame
status copy. In the funding bridge the longest row is 32 through the private
Z return, 132 for the real accepted complete Native finite-charge call,
and 76 to the next private Z. It crosses four lock wrappers. A Native
work-limit or cancellation after its RMW takes a shorter path to the same
private observation.

FINISH first validates the owning Source record. Its preserved-body sample
is followed by the locked owner, byte extent, reference count, configured
and attempted limits, consumed journal, active generation and stop proof.
Portable terms are 28 for the previous sample's return, 16 for the call,
16 for aggregate/protocol initialization, 19 for entry guards, 6 for
pointer binds, 24 for extent/disjoint, 21 for lock, 8 for reference RMW,
65 for identity/generation/stop, 4 for reference equality, 4 for the kernel
call and 23 to the final cancellation RMW. MSVC allowance includes the
references atomic-width shim. Following a successful final RMW the kernel
takes the finite zero charge, binds its result, fills seven report fields,
clears active and exchanges the active generation to zero under the same
lock. Allow 35 through kernel result, 51 for result/report stores and up to
24 for active and exchange fronts, plus 16 for the MSVC width shim. A
previously sticky stop skips cancellation sampling in the kernel and
freezes that original reason; it supplies no extra successful sample.

## Outstanding accepted work

For two consecutive accepted ordinary private financial stores, at least
135 scalar units are actually executed between stores on all four profiles.
The previous suffix contributes at least 22 for return, unlocking and
journal completion. The next prefix contributes call 4, record predicates
25, arguments 9, control/id guards 6, lock 5, active/id 10, kernel call 4
and finite positive kernel through store at least 52. For residual R the
next residual is bounded by max(0, R − 135) + paid. Each suffix and prefix
is used only once. FINISH and BEGIN cannot erase an earlier residual.

The public return certificate permits up to 252 after a resumed S105. Use
the full quantum of 256 as the incoming upper bound for both initial and
resumed entry. Applying the recurrence at each subsequent positive store
gives the following upper bounds, in execution order.

| Route | Accepted private prices after S105 | Residual after each store |
| --- | --- | --- |
| Cold ADVANCE | 100, 140, 64, 56, 208, 157, 80, 72, 176 | 221, 226, 155, 76, 208, 230, 175, 112, 176 |
| Live ADVANCE | 100, 140, 120, 56, 56, 176, 40, 112, 112, 157, 80, 72, 176 | 221, 226, 211, 132, 56, 176, 81, 112, 112, 157, 102, 72, 176 |
| Live STATUS | 100, 140, 120, 56, 56, 176, 40, 96, 157, 80, 72, 176 | 221, 226, 211, 132, 56, 176, 81, 96, 157, 102, 72, 176 |
| Receipt ACK | 100, 140, 32, 48, 72, 80, 224, 32, 48, 80, 72, 176 | 221, 226, 123, 48, 72, 80, 224, 121, 48, 80, 72, 176 |

On the physical receipt branch a real Native192 journal debit falls
between S100 and S140. Two successful observations of the saved Source
during Native acquisition execute at least 48 scalar units each, disjoint
from the 135 ordinary-store floor. From an incoming 256, S100 leaves at
most 125. At least 100 further units run before Native192 is accepted
(22 after the S100 store, 48 in the Native charge front and 30 through
the finite kernel store). The resulting residual is at most 217. Two
actual private observations around receipt lookup contribute at least 48
each. One observation of the saved Native slot contributes at least 50.
The next private store's prefix contributes at least 113. These 259
disjoint units retire that residual before S140.

Native384 in the funding row is a real charge on the established Native
grant. The table above tracks the private Source prices. The scalar
distance across that Native call is bounded separately by the
funding-Z-to-returned-Z row. BODY dispatch uses the established Native
grant and its own phase checks as described in
[operator source accounting](OPERATOR_SOURCE_ACCOUNTING.md)
and [compiled pipeline dispatch](JOIN_PIPELINE_NATIVE_DISPATCH.md).

The natural STEP/SNAPSHOT materialized-selector live-id,
live-stop and Original-rollover cases exercise the actual gates. For
outbound and incoming observation transfers see [Source return](K3_SOURCE_RETURN.md).
The retained-Original pre-gateway disposition and fresh Native creation,
reserve and release require their own endpoint accounting.
