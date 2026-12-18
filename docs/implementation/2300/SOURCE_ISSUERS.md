# Source issuance and handoff inventory (#2370)

Baseline `a6593393`, including #2501 and #2500. The units below are call
sites and branches, not unique controllers. An operation can use more
than one. These inventories overlap. Adding their sizes does not yield
a path length. They do not certify optimized caller cost or carry.

## Lexical finance in the columnar backend

There are ten direct `wl_session_source_finance_start*` call sites in
`wirelog/columnar/session.c`. The checked and checked-early wrappers
exist but have no direct production call in that file. The ordinary
wrapper's call to start_observed in `wirelog/session.c` is forwarding.
Check the first column against the function containing each call.

| Caller | Birth or continuation | Obligation |
| --- | --- | --- |
| col_controlled_step_host_action | String pair uses early. Otherwise observed selects the ordinary parent when the refusal output is supplied, or the lexical constructor when absent. | Keep the observer separate from the Native grant. A parked body and the K3 recovery reserve transfer an existing attachment and rebegin instead. |
| col_controlled_step_finish | 240 | Both rebegin sites in finish_inner operate on that lexical record. |
| unary_forward_consume and join_forward_consume | 2304 each | Distinguish forwarding from terminal retirement and release. Neither limit is a per-action price. |
| seed_maintenance_recover and seed_host_close | 240 each | The explicit generation finish clears the active owner before rebegin or detach. |
| join_cleanup_dispatch and unary_cleanup_dispatch | Per-dispatch limit | Three rebegin sites each. Constructor refusal returns through the parent footer. |
| col_session_snapshot_controlled | 240 | Four rebegin sites. The snapshot observer does not acquire the Original's right to publish. |

The remaining columnar rebegin calls are in join_birth_register,
body_source_return_phase, host_action_financed_body, body_financier_resume
and k3_recovery_body_begin (one each), plus two in
`eval_serial.c` framed_relation_internal and one in `eval_stack.c`
cleanup_receipt_host_internal. This gives 22 calls including the rows
above. Rebegin advances an attached control. Fresh birth can return
attempt one again. Retain the control identity, owner and generation
together. A successful charge advances the lexical total once. A
refusal, FINISH and unused capacity never reduce work already consumed.

## Session BANK

Count the sixteen direct `wl_evaluation_control_source_bank_run_*`
expressions in `wirelog/session.c` separately from metadata entry.
These are alternatives, including early constructors and terminal paths.

| Sites (session function suffixes) | Calls | BANK route |
| --- | ---: | --- |
| metadata_immediate_recipe, step_metadata_execute_recipe | 2 | metadata_recipe |
| metadata_immediate, step_metadata_execute | 2 | metadata |
| run, footer, admission_retire_sources, gate_read_locked | 4 | lexical |
| run_birth, join_birth | 2 | lexical_constructor_loan, financed_constructor |
| run_birth_early | 2 | status_constructor or lexical_constructor_early |
| run_pair, finance_close_then_final_metadata | 2 | lexical_pair, lexical_pair_final |
| final_metadata, finance_close_early_owned | 2 | lexical_final, lexical_close_early |

The four direct metadata_enter_issued sites are the inline role in
metadata_role_owned_mode and ROLE, BIND and TAKE in operation_begin_step.
The first also admits CLOSE or an observed Original. ROLE and BIND can
instead use an observed Original or attach a retained ticket. TAKE can
adopt an issued observation. In `evaluation_control.c`, operation_observe_owned
also enters issued metadata. The test rejection driver is excluded.
A parked READY attaches to the existing issuance. An ordinary C1 entry
uses observation_open. The own-control footer and the CLOSE lane must
not be counted as two observations of the same control.

An OPEN result provides live context. The claim, bind or continuation
must settle that context or transfer it before the activation returns.
ROLE, BIND, TAKE and the parked-subject branch have distinct refusal
returns. On the READY path, staging the report, parking it and consuming
it through finish_issued_ready are separate edges. A rejected claim does
not grant authority to release another actor's slot. The fixed OPERATION
lane can publish attempt 1 repeatedly. The linked context, lane and
issuance occurrence distinguish those reports.

## Stopped generic observation to a private ACK

The session attaches the reserve to its own permanent slot before use.
The real final receipt arms a generic observation. The BANK consumes the
arm once. On a stop it attempts one private BEGIN before publishing the
BANK report. Store the stop even if that BEGIN refuses. Success records
the private ID. The stopped BANK cannot fund any subsequent action.

| State at rest | Next owner and effect |
| --- | --- |
| No saved stop | No ACK reserve handoff. A parked live observation still belongs to its linked context. |
| Saved stop, no ID | The actor retains a request only. A fresh public STEP by that actor can retry BEGIN once under admission exclusion. Foreign entry returns EBUSY. Terminal release clears the request without FINISH. |
| Saved stop and ID | Sample the private generation. The matching action takes its ID for one payment of 224 or terminal cleanup settles the zero-only generation. |
| In flight after take | Admission excludes another STEP. The consuming action finishes the generation, acknowledges completion or requests a new generation for remaining mandatory work. |

At the original BANK settlement the stop store is the same field write
as for success. The refused branch skips ID publication and both private
samples. A parked tick or failed move may already retry the reserve once
on the call that first sees a stop. If that also fails, the request survives return.
At reentry with no ID, check the parked actor, closing and exclusive
attempt, validate the parked request and stopped code and make at most
one BEGIN. Failure returns its protocol after the checked unlock, with
no backend dispatch. There is no loop on persistent exhaustion. A retry
that succeeds polls that exact ID before continuing. The normal success
intervals appear in [K3 return](K3_SOURCE_RETURN.md). The failed branch
has no successful Source cut. Its outstanding whole-call accounting must
include the public refusal and any inherited carry.

- `evaluation_source_bank` holds a real private generation with 17 units
  consumed or exhausts the generation counter. Both freeze the cancelled
  BANK report at 10 without adopting another generation or inventing one.
- `evaluation_materialized_selectors_root-ack-stop-refusal` refuses four
  BEGINs on an observed K3 STEP. Its `-in`, `-late`, `-tls` and `-entry` variants
  stop on reentry, after transfer under the gate, just before dispatch
  with the thread-local scope installed and at the first backend check
  before semantic work. A refused transfer restores
  admission and any installed scope before returning. At least two
  public retries each consume one injected refusal. A foreign actor consumes none. The test checks the
  224 payment, the previous public image, cancellation and healthy retry.
  Existing early, outgoing, resumed and turnover cases exercise the normal
  handoff and the separate Original.
- `evaluation_source_finance` checks copied payment refusal, the unsigned
  work domain, fresh slot reuse, over-limit refusal and frozen reports.

Open certification includes optimized containing callers and actor layouts,
nonempty C1 forwarding and cleanup, retained launch carry, unary BEGIN and
its commit and delta publication contracts. The inventory gives no credit
for a default-off path, an unused reservation or a failed observation.

### Automatic initializer receipt validation

Use the evaluated scalar C convention in
[STRING_SOURCE_CARRY](../2299/STRING_SOURCE_CARRY.md#expanded-upper-counts).
On a successful live action outside REDUCE, the former interval between
the launch report and the end of key validation exceeded 256 even without
counting the registered owner lookup. The slot, frame index and framed
receipt each call `wl_columnar_eval_cleanup_receipt_key_equal_observed`.
Each costs at least 77 on equality. Five nonzero field loads cost 15,
five comparisons of two fields cost 35, seven negations cost 7 and
six OR plus four AND operations with their short-circuit decisions cost
20. The framed session, receipt, epoch, attempt and operation comparisons
add another 35. This gives **3 × 77 + 35 = 266** before wrapper costs.

The live grant now samples after the slot, index and framed checks. The
existing sample after registered lookup remains. The serial fixture
injects cancellation at each of the ten samples on a fresh grant, checks
zero support and Original debit, and retries the same retained launch.
Inspection, replay and completed ACK have no live grant to sample.

A separate lower bound concerns positive work before a successful
256-unit support debit. Count only these disjoint comparisons once.

| Successful validation in the same action | Units |
| --- | ---: |
| Four groups of five field pairs above | 140 |
| Request and context operation, id, identity, bindings, capture flag, output and fallback | 49 |
| Previous funding, id and protocol against locals | 15 |
| Numeric cursor, end and binding checks against the automatic owner | 21 |
| Owner and initializer session, control, attempt, plan, cursor and phase | 42 |
| Total | 267 |

For incoming residual R at most 256 before these comparisons, with no
intervening charge or other assignment of this work, the residual at that
debit is max(0, R − 267) + 256 = 256. No sample, refusal, platform call,
unused reservation or ACK contributes credit. This local recurrence gives
no entry bound or Original credit. The split removes the known overlong
sequence. Upper bounds including sample endpoints, registered lookup,
REDUCE, return and subsequent calls still require separate proof.
