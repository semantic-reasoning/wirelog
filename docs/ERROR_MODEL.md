# Error Model

This document is the current user-facing policy for wirelog error reporting,
diagnostics/logging safety, signal and fork constraints, and restart handoff.
The table below covers every public `wirelog_error_t` value.

## Error Boundaries

wirelog reports problems through three different channels:

- **Normal API errors**: public APIs report ordinary failures through
  `wirelog_error_t`, NULL returns, boolean returns, or facade-specific return
  values. Examples include parse failures, invalid program state, session
  creation errors, memory allocation failure, and easy/advanced session
  operation errors.
- **Diagnostics/logging**: `WL_LOG` and `WL_LOG_FILE` are diagnostic controls.
  They are for operator or developer visibility, not application control flow.
- **Process-fatal conditions**: crashes, aborts, process kills, and signal
  termination are outside normal API error reporting. After process restart,
  the host must rebuild wirelog state from host-owned inputs or snapshots.

Use API return values for control flow. Use logs to explain what happened after
the fact, not to decide whether an operation succeeded.

## Normal API Errors

The public API uses `wirelog_error_t` where the caller needs a structured
status. Pointer-returning APIs may return NULL and optionally write a
`wirelog_error_t` to an out-parameter. Easy and advanced session APIs return
`wirelog_error_t` directly where applicable.

### Error codes and retries

`WIRELOG_OK` is the only success value. Treat every nonzero code as a
failure, including codes the host does not recognize. Released values and
enumerator names never change and are never reused. A minor release may
add codes.

| Name | Value | Meaning | First release | When to retry |
| --- | ---: | --- | --- | --- |
| `WIRELOG_OK` | 0 | The call succeeded. | 0.10.0 | No retry needed. |
| `WIRELOG_ERR_PARSE` | 1 | The parser rejected the program. | 0.10.0 | Correct the source first. |
| `WIRELOG_ERR_INVALID_IR` | 2 | The program or its intermediate representation is invalid for this operation. | 0.10.0 | Correct the program or rebuild a valid program handle first. |
| `WIRELOG_ERR_EXEC` | 3 | Execution failed, including invalid arguments or session state. | 0.10.0 | Diagnose and correct the arguments, state or execution failure first. |
| `WIRELOG_ERR_MEMORY` | 4 | A memory allocation failed. | 0.10.0 | Free memory or reduce the allocation demand first. |
| `WIRELOG_ERR_IO` | 5 | An input or output operation failed. | 0.10.0 | Restore access and account for any partial output before retrying. |
| `WIRELOG_ERR_COMPOUND_SATURATED` | 6 | The compound arena reached its epoch limit. | 0.30.0 | Start a fresh session and rebuild its compound handles. |
| `WIRELOG_ERR_COMPOUND_BUSY` | 7 | The compound arena is temporarily frozen. | 0.30.0 | Wait for the arena to thaw before allocating again. |
| `WIRELOG_ERR_MEMORY_BUDGET` | 8 | The configured managed-memory budget denied admission. | 0.72.0 | Release managed memory, reduce demand or configure a larger budget. |
| `WIRELOG_ERR_ITERATION_LIMIT` | 9 | Evaluation reached the fixed iteration limit before convergence. A capped snapshot delivers no rows and a capped step reports no delta. | 0.73.0 | Change the input or program. The same input reaches the same limit. |
| `WIRELOG_ERR_UNKNOWN` | 255 | The library reported an unspecified failure. | 0.10.0 | Diagnose the cause before retrying. |

Check the operation's rollback and handle lifetime rules before retrying.
A failure code alone does not guarantee that repeating a call is safe.

`wirelog_error_name(code)` returns the exact name above as a static string.
For example, 255 returns `"WIRELOG_ERR_UNKNOWN"`. An undefined value returns
NULL. Hosts loading older libraries should resolve the lookup as an optional
symbol and retain the numeric status if the symbol or name is unavailable.
Use `wirelog_error_string()` for display only. Its wording may change.
Logs may be disabled or incomplete.

Host source inspection (#2321) returns its own
`wirelog_source_query_status_t` rather than `wirelog_error_t`, so that a
refusal can be told apart from a valid zero. `WIRELOG_SOURCE_QUERY_OK` is
the only success; `BUSY`, `UNSUPPORTED`, `WORK_LIMIT` and the other values
leave the outputs reset and are never an answer of absence. The one exception
is the visited count of the source visit calls (#2487), which reports the
callbacks that already ran, so a visit that ends in `WORK_LIMIT` reports how
many rows it passed on. The values are pinned in `wirelog/wirelog-types.h`
and advertised by `WIRELOG_SOURCE_QUERY_VERSION`.

## Diagnostics and WL_LOG

`WL_LOG` is a runtime, section-filtered diagnostic facility documented in the
README logging section. `WL_LOG_FILE` can redirect output to a file. If opening
`WL_LOG_FILE` fails, wirelog falls back to `stderr` with a one-time notice.

Safety policy:

- `WL_LOG` is not async-signal-safe.
- Do not call `wirelog_*` APIs from signal handlers.
- The emit path uses non-async-signal-safe operations such as formatting and
  file I/O, including `vsnprintf` and `fwrite`.
- Thresholds are written at `wl_log_init()`. Runtime threshold reads are
  lock-free byte loads, but logging output still goes through stdio.
- `WL_LOG` must remain diagnostic-only. Applications should not parse log
  output as an API.

Signal handlers should do only host-owned async-signal-safe work, such as
setting an atomic flag of the correct type for the host or writing a byte to a
host-owned file descriptor. Let normal host control flow call wirelog APIs after
the signal handler returns.

## Fork Constraints

wirelog does not install a `pthread_atfork` handler.

Prefer fork-then-exec. After `fork()`, a child that immediately calls
`execve()` or an equivalent exec-family function does not continue using
wirelog state across the fork boundary.

Fork-without-exec use is constrained by `docs/THREADING.md`. In particular,
child processes must not assume inherited sessions, registries, callbacks,
locks, adapters, or log sinks are safe to keep using. If a fork-without-exec
child changes the log sink, call `wl_log_init()` again before logging.

Adapter registry and plugin-loader fork concerns are covered by
`docs/io-adapters.md` and `docs/THREADING.md`.

## Process-Fatal Conditions and Restart Handoff

Process crashes and forced termination are not normal API errors. wirelog does
not provide a built-in WAL, checkpoint store, durable transaction log, or
automatic restart orchestration.

If restart recovery is needed, the host owns the durable source of truth:

- source program or generated program bundle,
- input facts and runtime events,
- snapshots or checkpoints maintained by the host,
- adapter and plugin configuration,
- output/export durability and partial-write policy.

On restart, rebuild wirelog state from those host-owned inputs: parse or reload
the program, recreate sessions or executors, reopen adapters, re-register
callbacks, and replay durable facts/events in a deterministic order.

The embedded-library threat model and optional crypto/export posture are
documented in `docs/SECURITY_MODEL.md`.

## Host Checklist

- Use `wirelog_error_t`, NULL returns, and facade return values for control
  flow.
- Use `WL_LOG` and `WL_LOG_FILE` only for diagnostics.
- Do not call `wirelog_*` APIs or `WL_LOG` from signal handlers.
- Prefer fork-then-exec. For fork-without-exec, follow `docs/THREADING.md`.
- If a forked child changes the log sink, call `wl_log_init()` again before
  logging.
- Keep restart durability in host-owned storage, not in wirelog process memory.
