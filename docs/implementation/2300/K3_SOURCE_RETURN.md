# Default K3 return and reentry

This worksheet covers the successful return from a retained Native child to
the next public STEP. It starts with the actual generic OPERATION observer,
its stable admission and a continuation with the same child, Original,
thread and generation. No actor runs application code within the ledger.
The moment at which the application calls STEP again may be arbitrarily late.

The public caller moves the same live generic observation into the admission
slot under the admission mutex. The BANK records the slot at construction and
publishes its saved generation only on a successful generic move. The fast
checkpoint compares the slot, actor and real active generation, then performs
a neutral cancellation RMW on the actual private OPERATION control. Neither
the controller nor a Native authorization escapes Core. Settlement or another
transfer revokes the saved generation. A stop returns through the full locked
generic checkpoint, which preserves the actual financial report.

## Scalar upper between observations

Use the scalar C convention in the [Source carry worksheet](../2299/STRING_SOURCE_CARRY.md).
Include the mutex wrappers through the actual system-call fronts. Exclude
the opaque native-call and RMW interiors. These sums apply to a successful
finite operation, using the four established combinations of mutex and
atomic implementations. The quantum is 256.

| Previous real OPERATION RMW to next real OPERATION RMW | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Successful outbound move into the admission slot to its last fast checkpoint | 216 | 211 | 220 | 225 |
| Last fast checkpoint in outgoing STEP to first fast checkpoint in next STEP | 234 | 224 | 230 | 240 |
| First fast checkpoint to inbound move into the new automatic scope | 218 | 213 | 219 | 224 |
| Inbound move to the canonical sample before releasing admission | 234 | 224 | 234 | 244 |
| Canonical sample before release to the ordinary STEP runner entry sample | 244 | 229 | 238 | 253 |
| Runner entry to predispatch sample | 213 | 203 | 212 | 222 |

The central row has these component caps, in table order.

| Component | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Prior private-RMW success, result binding and successful outer branch | 9 | 9 | 9 | 9 |
| Real checked admission unlock | 26 | 21 | 21 | 26 |
| Runner return and public TLS scope consistency check | 12 | 12 | 12 | 12 |
| Fresh public controlled STEP and backend-shape selection, including begin call | 34 | 34 | 34 | 34 |
| Admission lookup, presence test, real mutex lock and success | 34 | 29 | 29 | 34 |
| Closing, active, exclusive and real parked-continuation guards, two arguments and call | 41 | 41 | 41 | 41 |
| Matched immutable BANK slot, actual actor, saved active ID and private RMW front | 78 | 78 | 84 | 84 |

The outbound move success suffix, including genuine destination stores and
BANK unlock, fits 92/87/90/95. The caller uses at most 46 through the next
fast sample front, including the closed local-scope check and TLS removal.
At inbound move the preceding fast suffix, scope initialization and next
move front fit 82. The locked move prefix uses at most 136/131/137/142.
It checks both endpoints, the thread, held generic lane and the actual zero.
The inbound success suffix is shorter because the source is the registered
parked slot. It fits 76/71/75/80. The successful resume-state writes and
next call add at most 44. The canonical generic tick prefix uses at most
114/109/115/120 including the actual BANK lock and zero helper. The next
sample in the runner uses that prefix after a 42/37/40/45 success suffix
and 88/83/83/88 across the checked unlock, public selector and TLS binding.
The runner-to-predispatch row allows 57 for the actual capability, role and
dispatch checks. Backend entry also performs an authentic checkpoint before
entering the resumed Native body.

## Separate monetary lower

A positive admission that physically parked its paid private controller
transfers ownership back from the same stable admission slot. This is not
a new 248 BANK bootstrap. The first private payment in this successful
resumed host is 105. Starting from an already bounded joint promise of 256,
the following real work is sufficient to accommodate 105, even on the shorter
Windows mutex path.

| Work credited once, outside all Original and Native payment kernels | Lower |
| --- | ---: |
| Checked outgoing admission unlock plus caller return and consistency check | 28 |
| Fresh public controlled backend selection and begin call | 27 |
| Admission lookup, real lock, and real closing/active/exclusive guards | 34 |
| Authentic retained-continuation and source-ticket checks | 12 |
| Actual transfer from the parked control slot, first checks of its allocation and generation | 8 |
| Total disjoint lower before accepted 105 | 109 |

These lower assignments use existing ownership and admission work. They
exclude the new fast samples, additional zero checkpoints, compiler traversal,
Original, Native charges and allocator interiors. From incoming 256 this puts
the next 105 at most at 252. If the private controller was released, the public STEP handoff may
still physically transfer the same generic observation out and back in.
Count only 101 of the ordinary admission work above, excluding the private
resumption. Each actual generic move additionally performs at least 80
scalar actions in the common successful path. Of these, 20 are the two
endpoint, distinctness, context, thread and lane checks, 18 the BANK lock,
state and holder lookup, 18 the checked generic class and active ownership,
and 24 the actual destination initialization, lane publication, revocation
of the source context and BANK unlock. On both transfers the destination
was initially empty. These are real ownership changes and exclude any zero
checkpoint credited by the private constructor. The two moves and 101
admission actions supply at least 261 before a fresh accepted 248 when no
intervening charge was accepted. A refused charge did not consume or fund
its successor.

## Exercised boundaries

The direct BANK fixture rejects an unpublished address, a copy, a wrong BANK,
a foreign thread, a slot reopened by an ordinary observer and a revoked
transfer. It verifies the real private report and rejection of checked
destruction while the live context is parked. The public long-name K3
fixtures run through STEP and SNAPSHOT, observe the actual moves and verify
their Original, rows, retraction history and Native custody.

## Synchronous SNAPSHOT

Evaluating SNAPSHOT retains a private outer controller whose limit is 240.
The lexical binding verifies the actual record, owner, allocation identity,
active generation, attachment and zero balance before exposing it to Core.
A successful K3 return saves that generation. The driver samples the same
generation before and after the nested controlled step. The ordinary
controlled dispatcher and the Native host's status checkpoints sample it
also. The payment is zero. An unbound record, another role, or a rebegin
does not select this handoff. The synchronous driver retains its own
callback payload throughout this interval.

For the ordinary loop with no separately registered cleanup producer, use
the following scalar caps. The inner column shows work outside the two
observation calls. The four totals use the same profile order as above.

| SNAPSHOT interval | Intervening driver work | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loop-head private zero to predispatch saved-generation zero | 53 | 247 | 237 | 246 | 256 |
| Predispatch saved-generation zero to first controlled-step saved-generation zero | 54 | 224 | 214 | 223 | 233 |
| Saved-generation zero after the controlled step to the next loop-head private zero | 53 | 183 | 173 | 182 | 192 |

The zero charged by the loop head performs the actual generation check and
the two unsigned checks even with work zero. Allow 76/71/74/79 for its
post-sample return. The direct saved-generation observation's successful
core/caller suffix is bounded by 52/47/50/55. Its entry, lexical binding
checks, private mutex and actual RMW front fit 118/113/119/124. The
loop-head charge's entry is bounded by 78/73/79/84. The 53-unit driver
allowance includes the real session-step lookup, false constructor-stop
branch, unselected financier dispatch, and source-enabled branch. The
54-unit allowance is for the unregistered-cleanup selection, controlled
call, reset check, and entry into its first saved-generation observation.
When cleanup has its own registered financier or a constructor owns an
error, that producer's own checks and charges apply.

## Final receipt and negative reentry

The physical ACK compares the immutable receipt identity and the actual
Native reply. SNAPSHOT may consume that physical ACK without a STEP
journal. Both routes revoke the child's private financier exactly once.
On a pending public STEP the generic observation can cross once even
though the child financier is gone. The mark selecting this transfer is
local to the STEP which consumed that receipt. A terminal public return
settles its observation locally. An application may inspect a WORK_LIMIT
result without calling STEP a second time.

The issued transaction remembers a physical K3 ACK until another child
starts. A cancelled generic observation can therefore classify an existing
unpublished, uncommitted discard after the child and receipt have already
been cleared. The public dispatcher authenticates the saved transaction
and Original origin before giving this specific discard to the separately
provisioned mandatory Source. The Native ACK is never dispatched again.
The original WORK_LIMIT or CANCEL, an ended generation, and an unrelated
live successor retain their recorded results. The post-ACK fixtures cut
the outgoing generic observation, its first resumed observation, and the
same resumed observation after Original turnover. They check the frozen
BANK report, exact Original report, unpublished rows, repeated snapshot
and subsequent removal, and zero consumption on the live successor.
The transacted child's saved boolean fits its existing packed flag block.

A sticky financial refusal consumes zero additional work on that stopped
Source. Its slow BANK settlement is separate from the positive interval
table. If the containing operation proceeds under mandatory funding, the
positive 224 is issued by the admission-owned reserve and belongs exclusively
to that generation. These loop bounds describe the selected ordinary
SNAPSHOT and public STEP. The interval between a sticky public BANK's last
observation and the first observation on the separate mandatory reserve
requires its own transfer bound.
