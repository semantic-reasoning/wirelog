# Contributing to wirelog

First off, thank you for considering contributing to wirelog! It's people like you that make wirelog such a great tool for the community.

## Code of Conduct

This project and everyone participating in it is governed by the [wirelog Code of Conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code. Please report unacceptable behavior to inquiry@cleverplant.com.

## Dual Licensing and CLA

wirelog uses a dual-licensing model:
1. **Open Source**: GNU Lesser General Public License v3.0 (LGPL-3.0)
2. **Commercial**: Proprietary license by CleverPlant

Because of this dual licensing, **all contributors must agree to the [Contributor License Agreement (CLA)](CLA.md)**. By submitting a pull request or patch to this project, you indicate your agreement to the terms in the CLA.

## How Can I Contribute?

### Reporting Bugs

Before creating bug reports, please check the existing issues as you might find out that you don't need to create one. When you are creating a bug report, please include as many details as possible:
* Use a clear and descriptive title.
* Describe the exact steps which reproduce the problem in as many details as possible.
* Provide specific examples to demonstrate the steps.
* Describe the behavior you observed after following the steps and point out what exactly is the problem with that behavior.
* Explain which behavior you expected to see instead and why.

### Suggesting Enhancements

Enhancement suggestions are tracked as GitHub issues. When creating an enhancement suggestion, please provide the following information:
* Use a clear and descriptive title.
* Provide a step-by-step description of the suggested enhancement.
* Provide specific examples to demonstrate the steps.
* Describe the current behavior and explain which behavior you expected to see instead.
* Explain why this enhancement would be useful to most users.

### Pull Requests

1. Fork the repo and create your branch from `main`.
2. Ensure you have the `meson` build system installed, along with a C11 compiler and Rust (for Differential Dataflow).
3. Build the project:
   ```bash
   meson setup builddir
   cd builddir
   meson compile
   ```
4. If you've added code that should be tested, add tests.
5. Ensure the test suite passes:
   ```bash
   meson test
   ```
6. Issue that pull request!

## Code Style

wirelog uses automated formatting and linting. The `uncrustify.cfg` file is the source of truth for code style.

### Key Conventions

* **Language:** C11 strict (`-std=c11`)
* **Indentation:** 4 spaces, no tabs
* **Braces:** K&R for control flow, next-line for functions
* **Return type:** Separate line (GNU style)
* **Naming:** `wl_` prefix (internal), `wirelog_` prefix (public API), `_t` suffix (types), `UPPER_SNAKE_CASE` (macros)
* **Comments:** C-style `/* */` only (see NOLINT exception below)
* **Pointer style:** `char *ptr` (Right-aligned)

### Running Checks Locally

**Format check (dry-run):**
```sh
find wirelog/ tests/ \( -name '*.c' -o -name '*.h' \) -print0 | xargs -0 uncrustify -c uncrustify.cfg --check
```

CI checks formatting with one pinned uncrustify release, built from its
source tarball by `.github/actions/setup-uncrustify` (the version and the
tarball's sha256 are that action's input defaults). Other releases format a
few constructs differently, so use the same release locally: build it from
`https://github.com/uncrustify/uncrustify/releases/download/uncrustify-<version>/uncrustify-<version>.tar.gz`
with CMake and put that binary first on `PATH`. The pre-commit hook runs
whichever `uncrustify` is first on `PATH`, so with a different release it can
rewrite a staged file into a form the CI check rejects.

**clang-tidy:**
```sh
meson setup builddir-tidy --reconfigure -Dtests=true 2>/dev/null || meson setup builddir-tidy -Dtests=true
run-clang-tidy-18 -p builddir-tidy wirelog/ tests/
```

### Suppression Policy

* Use `// NOLINTNEXTLINE(check-name)` with a brief reason explaining why
* `// NOLINT` and `// NOLINTNEXTLINE` are the **only permitted** `//`-style comments (tool-required pragmas, not code comments)
* No blanket suppressions without specifying the check name

### Pre-commit Hook (Optional)

The generated pre-commit hook formats staged C and header files as one batch.
It rejects partially staged source files, so stage the complete file before
committing. Meson setup installs or updates the generated hook when Uncrustify
is available and no custom pre-commit hook is installed. Existing custom hooks
are preserved. Do not replace the generated hook with an ad hoc formatter
hook; formatting must complete successfully for the entire staged batch before
any file or index entry changes.

See the [clang-tidy Ratchet](CLAUDE.md#clang-tidy-ratchet-issue-1100) section
and the ratchet registers under `scripts/ci/` for linting policy and checks.

### Required heap correctness check

The K-way merge compaction (`col_rel_compact_runs`,
`col_rel_compact_runs_prepared`, `COMPACT_SIFT_DOWN`) and the K-way
consolidation live in `wirelog/columnar/merge.c` and are shared with every
recursive workload (DOOP, CSPA, Galen, Polonius), so a defect there
silently breaks all of them.

The required check `Perf Suite (col_rel_compact_runs / heap surfaces)`
(`.github/workflows/perf-suite-required.yml`) runs nine deterministic
correctness tests on a hosted runner, from CRDT and CSPA full
correctness to compaction, K-way merge, radix sort and LFTJ, and
`scripts/ci/check-required-correctness.py` validates their Meson JSON
evidence. Timing is not evaluated there; `perf-nightly.yml` owns it. The
workflow is path-filtered: it runs on PRs that touch `merge.c` or
`ops.c`, any header under `wirelog/` or template of a generated one, the
nine tests' own test files, with the headers they include and their
data, any `meson.build`, `meson_options.txt`, the subproject wraps and
packagefiles, the workflow, its setup action, or the evidence checker
(#2084). `scripts/ci/test-branch-protection-contract.py` checks that the
filter covers every in-repo file that `merge.c` and those test sources
include.

Local reproduction:

```sh
meson setup build-perf --buildtype=release -Dwirelog_log_max_level=trace -Dtests=true
meson compile -C build-perf
WIRELOG_CRDT_FULL_CORRECTNESS=1 meson test -C build-perf --no-rebuild \
  --print-errorlogs --num-processes 1 crdt_correctness_full cspa_correctness \
  consolidate_kway_merge compaction k_fusion_merge tdd_sorted_merge_atomic \
  radix_sort lftj lftj_integration
python3 scripts/ci/check-required-correctness.py build-perf/meson-logs/testlog.json
```

### Shell-gate walltime budget

Every shell-seeded test (a test whose command runs a `.sh` script) carries an
explicit `timeout:` enforced by the *timeout* gate
(`scripts/ci/check-shell-gate-timeouts.py`, #1464). A timeout is a hang
detector, not a drift detector: a gate that quietly goes from 3s to 110s still
passes everything. The *walltime budget* gate closes that gap.

Since #1488 the timeout gate's closure is wider than this section's: it also
covers PowerShell-seeded registrations (argv[0] a `.ps1`, or
`pwsh`/`powershell` with `-File`) and Python registrations whose script makes
a real process call. The walltime budget below still measures only
`.sh`-seeded tests, so `abi_symbols_windows` carries a hang detector but no
drift detector (#1797).

Because the walltime gate's measurement input
(`build/meson-logs/testlog.json`) exists only after `meson test`, it runs as
a **post-suite CI step** in `ci-pr.yml` (`build-matrix` on macOS and Windows,
and each Linux Clang shard over the tests that shard ran) and
`release-tag.yml` (the `default` job), not as a suite member -- a
suite-registered gate would always see an empty log and skip (the #1301
always-skip shape).

* The step fails any shell-seeded test whose measured duration exceeds
  **50%** of its own `timeout`, by name, printing both numbers.
* `WIRELOG_WALLTIME_REQUIRED=1` (set on every step) turns a would-be skip --
  no shell gates measured -- into a failure, so a green run cannot hide a gate
  that asserted nothing. `scripts/ci/test-required-gates.sh` pins the wiring.
* `scripts/ci/check-shell-gate-walltime.py` is the gate;
  `scripts/ci/test-check-shell-gate-walltime.py` is its self-test (registered
  as `meson test --suite abi:shell_gate_walltime_selftest`, pure Python so it
  asserts on every matrix OS).

The 50% budget is calibrated against a measured Linux baseline (ubuntu-latest,
`meson test`, `build/meson-logs/testlog.json`), 43 shell-seeded tests
registered, 37 executed in the default suite. Worst observed shares of their
own timeout:

| test | timeout | duration (s) | % of timeout |
|---|---|---|---|
| doop_validation | 90s | 26.96 | 30.0% |
| bash_construct_ratchet_selftest | 120s | 16.20 | 13.5% |
| memory_pressure_contract | 120s | 14.34 | 12.0% |
| log_abi_compile_erasure | 180s | 19.40 | 10.8% |
| threading_doc | 120s | 3.72 | 3.1% |

The next 32 gates all sit at 3.1% or below, the remainder under 1%. So the
50% budget is ~1.7x the single worst case and an order of magnitude above the
next cluster: it flags a genuine drift without tripping on the slow-but-stable
gates above.

The `log_abi_compile_erasure` row above was measured before #1808, which gave
that gate a second configure/compile/link phase. Its share roughly doubles, to
around 22%, which leaves it second worst and does not move the 50% budget's
justification -- `doop_validation` at 30.0% is still the worst case. Regenerate
before relying on the row. Regenerate the table from any Linux build with:

```sh
python3 scripts/ci/check-shell-gate-walltime.py build --fraction 0.5
```

### Internal commit-series labels in source comments

Internal commit-series labels (such as `Phase 2A`, `Phase 3C-001`,
`Phase 4B`) are an artifact of how individual contributors decompose
work into commit batches. They are **not** meaningful to readers of
the codebase and must not appear in source comments without a public
issue cross-reference. The rule:

* If a source comment in `wirelog/**/*.{c,h}` references a phase label
  matching `Phase \d+[A-Z]`, the same line must include a public issue
  reference (`#NNN`, `Issue NNN`, or `US-N-NNN`).
* If the label refers to historical work whose context is no longer
  necessary, **remove** the bare phase token rather than retroactively
  inventing an issue link.
* Allowlisted historical entries are listed in
  `scripts/ci/phase-label-allowlist.txt`. The CI gate
  (`meson test --suite abi:phase_labels` /
  `scripts/ci/check-phase-labels.sh`) fails if a new unanchored label
  appears outside that allowlist. The allowlist may shrink as cleanup
  PRs land; it should not grow.

This is the source-comment counterpart to the rule (recorded in
project-wide assistant config) that forbids internal phase labels in
commit messages and PR descriptions.

### `Status: Future` entries in docs/SEMANTICS.md

`docs/SEMANTICS.md` is the canonical reference for semantic-model
decisions and labels each entry `Status: Current` or `Status: Future`.
A 1.0 stable contract that says "this is Future" with no schedule is
an unbounded liability; external embedders cannot estimate when a
Future entry becomes Current.

The rule:

* Every `Status: Future` heading in `docs/SEMANTICS.md` MUST cite a
  milestone or issue reference within the 8-line window starting at
  the heading. Acceptable anchors are `#NNN`, `Milestone vX.Y`, or
  `Target: milestone vX.Y`.
* The gate `meson test --suite abi:semantics_future` /
  `scripts/ci/check-semantics-future.sh` enforces this. It exits 0
  cleanly when there are no Future entries (i.e. when the doc is
  fully Current).

## General Styleguides

* Write clear, self-documenting code.
* Add comments for complex logic or design decisions.
* When adding documentation or updating existing texts, adhere to Markdown formatting.

## Changelog Conventions

`CHANGELOG.md` follows a Keep-a-Changelog-style format with a project-
specific format gate enforced by
`scripts/ci/check-changelog-format.py` (registered as
`meson test --suite abi:changelog_format`).  Every PR that introduces
user-visible behaviour MUST add a bullet to the `[Unreleased]` section
under the appropriate category, with a reference to the PR or
originating issue.

### Allowed categories

Each `[Unreleased]` bullet sits under exactly one of:

* `### Added` — new public-facing functionality
* `### Changed` — changes to existing behaviour (incl. ABI breaks)
* `### Deprecated` — soon-to-be-removed features (warning fired)
* `### Removed` — features removed in this release
* `### Fixed` — bug fixes
* `### Performance` — measurable performance changes (gated by
  `meson test --suite perf`)
* `### Security` — vulnerability fixes (CVE refs encouraged)
* `### Documentation` — doc-only changes that nonetheless affect a
  user-visible contract

### Required content per bullet

Every bullet MUST include at least one PR or issue reference (`#N`).
The format gate trips when an `[Unreleased]` bullet lacks any `#N`
match.

Example (good):

```md
### Added

- **Foo widget** (#123): introduces the `wirelog_foo_*` API for
  bar-style integration.  See `docs/FOO.md` for usage.
```

Example (will fail the gate):

```md
### Added

- Foo widget: introduces the wirelog_foo_* API
```

### Cutover procedure

When cutting a release tag (`vX.Y.Z`):

1. Move the entire `[Unreleased]` block under a new heading
   `## [X.Y.Z] - YYYY-MM-DD`.  The format gate enforces the date
   format on versioned sections.
2. Reset `[Unreleased]` to the placeholder shape:
   ```md
   ## [Unreleased]

   ### Added

   ### Changed

   ...
   ```
   Empty category bullets are fine; the gate only fails on bullets
   that lack a #N reference, not on empty categories.
3. Open the release PR; CI will refuse to merge if the gate fails.

### Freeze rule (post-1.0 cut)

After `1.0` is cut for v1.0 RC1 (#685), the `[Unreleased]`
section on `1.0` is **frozen** — every hotfix landing on
`1.0` between rc1 cut and GA tag updates the versioned
section, not `[Unreleased]`.  This is mechanically enforced by
the per-branch CI rule landed under #747 (B18).


## Contributor License Agreement

wirelog uses the public [sr-cla registry](https://github.com/semantic-reasoning/sr-cla)
for explicit CLA consent. The [agreement](CLA.md) is unchanged; its versioned
copy and exact SHA-256 are maintained centrally.

Read the agreement, open a [signing issue](https://github.com/semantic-reasoning/sr-cla/issues/new?template=sign-cla.yml),
and personally post the exact consent statement shown there as a new comment.
Once the recording workflow completes, comment `/cla recheck` on your wirelog
PR. The CLA Required workflow also supports manual dispatch with a PR number
and an hourly refresh of open PRs.

The central record is public and stores your GitHub account ID, login, consent
time, agreement hash, and comment evidence. No private email is collected.
Prior hosted-service signatures are not inferred or copied without evidence;
existing contributors need to record consent in sr-cla once. Neither a
maintainer nor an agent should sign on your behalf.

The `CLA signoff gate` check verifies the opener and all GitHub-resolved commit
authors/coauthors, including `Co-Authored-by`. Link commit emails to the correct
GitHub account if an identity cannot be resolved. OWNER/MEMBER status does not
exempt contributors. Bot accounts are not automatically exempt. PRs above 250
commits, or multiple open PRs sharing a head commit, fail closed: split large
PRs or use distinct heads, then recheck.

The checker runs pinned trusted code and never executes PR source. API errors
fail validation; rerun after recovery. The old hosted `license/cla` status is
independent of the central check and is retired only after the rollout checks
in [the release process](docs/RELEASE_PROCESS.md) are complete.
