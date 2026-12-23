# wirelog Release Process

This document is the **canonical procedure for cutting a wirelog
release tag and publishing the release notes that accompany it**.
It is the operational counterpart of:

- [`CONTRIBUTING.md`](../CONTRIBUTING.md) — Changelog Conventions (the per-PR rules).
- `CHANGELOG.md` — the source-of-truth changelog.
- `docs/MIGRATION.md` — version-to-version migration recipes.
- `docs/SECURITY_MODEL.md` — vulnerability-disclosure policy.
- `stable-release-plan.md` — long-form roadmap to v1.0 GA.

> **Note on `stable-release-plan.md`.**  Unlike the other documents
> listed above, the long-form release plan is intentionally **not**
> tracked in the source tree — it is a working planning artifact that
> maintainers keep locally during release preparation.  The public-
> header SoT gate `scripts/ci/check-public-header-surface.py` knows
> this: its `parse_plan_section()` helper returns `None` when the
> file is absent, which is the case in every CI checkout and clean
> clone today.  The §3.1 cross-check therefore activates only for
> contributors who keep a working copy of the plan locally; drift
> errors against that copy (e.g. a public-header rename that the
> local plan has not yet picked up) are local-developer noise and do
> not gate CI.  If the team later decides to track the plan in-tree,
> the existing gate immediately becomes a hard mirror for §3.1 with
> no script change required.

It is the deliverable for issue **#772** (release-note template +
publication procedure) and is referenced by **#687** (v1.0.0 GA
epic) which lists "CHANGELOG `[1.0.0]` section merged" as an exit
condition without specifying the publication side.

- Platform artifact policies for **Android** and **iOS** are tracked in
  [`docs/PLATFORM_SUPPORT.md`](PLATFORM_SUPPORT.md).

---

## 1. Release-note template

Every release tag carries a release note authored from this
template.  The note is published in **two places** that must agree:

1. The versioned section of `CHANGELOG.md` (under
   `## [X.Y.Z] - YYYY-MM-DD`).
2. The GitHub Releases body for the corresponding tag.

The CI gate `scripts/ci/check-release-template.sh` (registered as
`meson test --suite abi:release_template`) diffs the two sources
when a published release exists for the tag at HEAD; it SKIPs
cleanly on PR builds and on tags whose release does not yet
exist.

### ABI manifest update

The libabigail-backed `abi/libwirelog-1.0.abi.json` baseline pins struct
layouts, function signatures, and visibility attributes that the
`abi/libwirelog-1.0.symbols` allowlist cannot see (Issue #786 /
`meson test --suite abi:abi_manifest`).  On a release PR that
deliberately reshapes the ABI, regenerate the baseline with
`scripts/release/regenerate-abi-manifest.sh build` and commit the diff
alongside the API change.  The gate SKIPs cleanly when libabigail is
not installed or when the baseline is absent — first-time seeding only
requires running the regeneration script once on a Linux/x86_64 host.

The v1.0 libabigail baseline is intentionally Linux/x86_64-only.  On
Linux arm64, v1.0 ABI coverage is the arch-agnostic
`abi/libwirelog-1.0.symbols` gate (`meson test --suite
abi:abi_symbols`); `abi_manifest` skips because libabigail treats the
ELF architecture difference between the x86_64 baseline and an arm64
build as an ABI break.  Per issue #824, arm64 per-architecture
libabigail baselines are out of scope for #681 / v1.0 unless a later
policy issue adds an arm64 baseline file and matching regeneration
workflow.

macOS and Windows export-surface checks are warning-only for v1.0
(Issue #788).  They run in the `abi_advisory` suite as
`abi_symbols_macos` and `abi_symbols_windows`, compare normalized
public `wirelog_*` exports against `abi/libwirelog-1.0.macos.symbols`
and `abi/libwirelog-1.0.windows.symbols`, and emit GitHub `::warning::`
annotations instead of failing the build.  The
platform baselines intentionally normalize Mach-O's leading `_`
symbol spelling and inspect DLL exports rather than Windows import
library `__imp_*` thunks; richer Mach-O / PE manifests remain a v1.x
follow-up.

Run the advisory suite with `meson test -C builddir --suite
abi_advisory`, or run an individual check with `meson test -C builddir
abi_symbols_macos` / `abi_symbols_windows`.

After a deliberate public ABI addition, regenerate the advisory
allowlists on the matching hosts:

```bash
nm -gU builddir/libwirelog.1.dylib \
  | awk '{name = $NF; sub(/^_/, "", name); if (name ~ /^wirelog_/) print name}' \
  | LC_ALL=C sort -u > abi/libwirelog-1.0.macos.symbols
```

```powershell
$symbols = dumpbin /EXPORTS builddir\wirelog-1.dll |
  Select-String '^\s*\d+\s+[0-9A-Fa-f]+\s+[0-9A-Fa-f]+\s+([A-Za-z_][A-Za-z0-9_]*)\b' |
  ForEach-Object { $_.Matches[0].Groups[1].Value } |
  Where-Object { $_ -like 'wirelog_*' }
$set = [System.Collections.Generic.SortedSet[string]]::new(
  [System.StringComparer]::Ordinal)
$symbols | ForEach-Object { [void]$set.Add($_) }
$set | Set-Content abi\libwirelog-1.0.windows.symbols
```

### Template (Markdown)

```md
# wirelog X.Y.Z (YYYY-MM-DD)

## Headline

<1-3 sentences summarising what this release brings to users.>

## Highlights

- <Bullet 1>
- <Bullet 2>
- <Bullet 3>

## Changes

### Added
- <items from CHANGELOG[X.Y.Z]/Added>

### Changed
- <items from CHANGELOG[X.Y.Z]/Changed>

### Deprecated
- <items from CHANGELOG[X.Y.Z]/Deprecated, if any>

### Removed
- <items from CHANGELOG[X.Y.Z]/Removed, if any>

### Fixed
- <items from CHANGELOG[X.Y.Z]/Fixed>

### Performance
- <items from CHANGELOG[X.Y.Z]/Performance, if any>

### Security
- <items from CHANGELOG[X.Y.Z]/Security, if any>

### Documentation
- <items from CHANGELOG[X.Y.Z]/Documentation, if any>

## Migration

See [`docs/MIGRATION.md`](../docs/MIGRATION.md) section
`X.Y → X.Y'.0` for upgrade recipes.

## Performance

See [`docs/PERFORMANCE.md`](../docs/PERFORMANCE.md) for the
release-pinned benchmark snapshot.

## Security

<Inline CVE refs (if any), or "No advisories.">

## Verification artefacts

- **Signed tag**: `vX.Y.Z` (GPG fingerprint <maintainer>;
  `git verify-tag` clean).
- **Tarball**: `wirelog-X.Y.Z.tar.gz` (SHA256 / BLAKE3
  checksums committed alongside).
- **SBOM**: `wirelog-X.Y.Z.spdx.json` (SPDX 2.3) +
  `wirelog-X.Y.Z.cdx.json` (CycloneDX 1.5).
- **ABI manifest**: `abi/libwirelog-1.0.symbols` on Linux x86_64 and
  arm64; `abi/libwirelog-1.0.abi.json` (libabigail) on Linux x86_64.

## Acknowledgments

<Optional: contributors of note for this release.>
```

---

## 2. Publication procedure

When cutting a release tag:

1. **Open a release PR** that:
   - Moves the entire `[Unreleased]` block in `CHANGELOG.md`
     under a new heading `## [X.Y.Z] - YYYY-MM-DD`.
   - Resets `[Unreleased]` to the placeholder shape (empty
     category headings).
   - Bumps `project_version` in `meson.build`.
   - Updates `docs/MIGRATION.md` with any release-specific
     entries (per-issue MIGRATION entries land alongside their
     PRs; the release PR consolidates).
2. **Wait for every required CI check** to pass on the release PR,
   including the platform build matrix, ABI, mbedTLS, ASan/UBSan, and TSan
   checks. For every supported release tag, the tag workflow also requires
   the hosted release performance job's correctness, RSS, and evidence
   contract. Its wall-clock timing observations are advisory because
   GitHub-hosted runners
   do not provide a stable cpufreq governor; strict timing remains a separate
   stable-runner contract. The former 0.30.0 upgrade matrix is unsupported and
   is not part of release verification.
3. **Merge** the release PR via rebase (no squash, no merge
   commit; matches project convention).
4. **Confirm tag protection** before tagging. The active repository ruleset
   **protect release tags** covers `refs/tags/*` and restricts tag creation,
   update and deletion to maintainers or administrators. This repository
   setting is outside the checkout and cannot be asserted by CI; a maintainer
   must verify it in Settings > Rules > Rulesets before the first signed
   release.
5. **Tag** on `main`:
   ```bash
   git checkout main && git pull --ff-only
   git tag -s vX.Y.Z -m "wirelog X.Y.Z"
   git push origin vX.Y.Z
   ```
   The release-tag workflow is triggered for explicit `v0.*` and `v1.*` tag
   pushes. To verify an existing immutable tag whose push event has already
   occurred, use the workflow's **Run workflow** action and provide both the
   exact tag name and the commit SHA expected at that tag. Do not delete or
   force-move a published tag to replay verification; the workflow checks out
   the supplied tag and verifies that it resolves to the supplied SHA.
   The [release-tag verification workflow](../.github/workflows/release-tag.yml)
   runs the default and ABI suites, SBOM and mbedTLS validation, a
   60-second-per-target fuzz seed campaign, Tier-1 sanitizers, the
   installed-candidate consumer smoke gate, a hosted five-workload
   downstream matrix, and an explicit perf/RSS runner availability status on
   the tagged commit. The consumer gate compiles and runs the supported easy
   and advanced-session consumers against the exact installed candidate and
   checks loader provenance. The downstream
   matrix omits DOOP, which remains in `perf-nightly`. The hosted
   `Tag / hosted performance and RSS evidence` job requires correctness and
   `rss_bounded_release`, records the immutable tag SHA plus CPU, memory, and
   affinity evidence, and treats unstable wall-clock timing as advisory:
   hosted timing does not satisfy the B8 burn-in, and authoritative closure
   still requires 30 consecutive stable-runner nights. The
   `Tag / Perf-RSS availability status` job records an explicit perf/RSS
   availability status for the tag, and the aggregate gate refuses to pass
   without one. That status reads `authoritative-runner-unavailable` on every
   run today, because `GITHUB_TOKEN` cannot read the runner inventory API and
   the job fails closed rather than guess; it becomes a live check only once a
   repo-scoped PAT is wired in as a secret. The reusable Tier-1 sanitizer
   workflow verifies the ASan/UBSan Linux GCC, Linux Clang, Linux ARM64 GCC,
   and macOS Apple Clang legs plus the Linux GCC/Clang, Linux ARM64 GCC, and
   macOS Apple Clang TSan legs and MSan parser/CSV/intern/compound-arena
   smoke. Each TSan leg runs the whole suite, and each ASan/UBSan leg all of it
   but the `sbom_snapshot` scan that the SBOM job runs, in 2 to 14 shard jobs
   of `meson test --slice K/N`, 55 in all. The `Shard coverage` job proves per
   leg that the shards ran every scheduled test. Expect the workflow to take
   most of a day: the rehearsal took 18.5 hours, with at most three macOS jobs
   running at once, and each shard job may take up to 350 minutes. Hosted macOS
   capacity can also leave a shard unstarted: in the rehearsal GitHub cancelled
   two macOS shards it never acquired, after about 12 and 16 hours in the
   queue. If a shard fails or is cancelled that way, use **Re-run failed
   jobs**: `Shard coverage` takes each shard's latest attempt and lists every
   shard whose earlier attempt failed as "passed on re-run" in its job summary
   and log, so the release manager can review them. A re-run shard may land on
   another runner with another compiler version; that is allowed, and the
   summary lists each shard's runner and compiler version. When a shard's test
   step takes more than half its budget (more than 85% for macOS TSan),
   re-shard that leg as `docs/CI_TELEMETRY.md`, "Tier 1 release sanitizers",
   describes.
   The aggregate gate fails on any missing or unsuccessful required job.
   After it passes, the workflow builds the deterministic source archive,
   attests its provenance, downloads the attestation bundle, signs the archive
   with Sigstore keyless signing, verifies that signature, and publishes the
   archive, checksums, signature, certificate, bundle, and provenance to the
   GitHub Release. It then uploads the artifact set to the Actions run for 35
   days. The SBOM and ABI manifest
   baselines are generated by
   `scripts/release/generate-sbom.sh` and
   `scripts/release/regenerate-abi-manifest.sh`, and drift against the
   committed baselines is CI-gated — `meson test --suite sbom` for the SBOM
   snapshot, `--suite abi`'s `abi_manifest` for the ABI manifest. Both gates
   run on the tag with their `WIRELOG_*_REQUIRED` variable set, so a missing
   prerequisite fails the release rather than skipping (#1303, #1337). That
   distinction matters: before the dedicated `Tag / SBOM` job, the SBOM tests
   did run on every tag as part of the unfiltered default suite, but syft was
   not installed there, so the gate skipped and the job stayed green. Attaching
   either to the GitHub Release is not automated, and no implementation issue
   owns it — it remains an open exit condition on the GA epic #687.
5. **Review and publish the GitHub Release.** The tag workflow creates it as
   a **draft** with the CHANGELOG section as its body and attaches the signed
   artefacts, so the publish decision stays with the maintainer:
   ```bash
   gh release edit vX.Y.Z --draft=false
   ```
   Pre-creating the release by hand also works; the workflow leaves an existing
   release's body untouched and never overwrites an already-published asset.
   To do that, write the notes to a file and check it is not empty first —
   `extract-changelog-section.sh` emits nothing and exits 0 when the heading
   lacks its ` - YYYY-MM-DD` suffix, which would publish a release with no
   body:
   ```bash
   ./scripts/release/extract-changelog-section.sh X.Y.Z > /tmp/notes.md
   test -s /tmp/notes.md
   gh release create vX.Y.Z --draft \
       --title "wirelog X.Y.Z" \
       --notes-file /tmp/notes.md
   ```

   If an upload is interrupted, the next run **refuses** rather than completing
   the set: the `.sig`, `.pem` and `.cosign.bundle` come from one ephemeral key
   and one Rekor entry, so mixing them across runs yields a certificate and a
   signature that verify individually but not against each other. Delete those
   three assets from the release and re-run the job; the deterministic tarball,
   checksums and attestation can be left in place.

   The release body MUST be the verbatim CHANGELOG section for
   `[X.Y.Z]`.  `scripts/ci/check-release-template.sh` is intended to enforce
   equality but does not: no job that runs it supplies a `GH_TOKEN`, so it
   cannot fetch the release body, and it takes its skip branch — which exits 0,
   so meson reports the test as OK rather than SKIP. On a tag push it also runs
   long before the release exists. Tracked in #1288.
6. **Release artefacts** are attached by the tag workflow: the source
   tarball, its checksums, the Sigstore signature (`.sig`), certificate
   (`.pem`) and bundle (`.cosign.bundle`), and the provenance attestation.
   Attaching the SBOM and ABI manifest is still manual; see step 4 for why.

   The repository-side deterministic archive and checksum recipe is
   `scripts/release/make-tarball.sh <output-dir>`. It uses the tagged
   `git archive` tree and `gzip -n`, then emits SHA256 and BLAKE3 files.
   Downstream consumers can run
   `scripts/release/verify-release.sh <tarball>` for checksum verification.
   Pass `--signature <file> --certificate <file>` for the Sigstore check and
   `--attestation <file>` for the GitHub provenance check; both are published
   from `vX.Y.Z` onward. `--tag` additionally runs `git verify-tag` and needs
   the maintainer GPG key, which is not yet established (#1154).

   Verifying a keyless signature is never offline: the Fulcio certificate is
   valid for about ten minutes, and cosign establishes that the signature was
   made while it was valid from the Rekor entry. The detached `.sig`/`.pem`
   pair therefore needs a live Rekor lookup for as long as it exists. The
   published `.cosign.bundle` carries that entry inline, so
   `cosign verify-blob --bundle <file> ...` is the recipe that still works
   months later — cosign's legacy bundle format, read by cosign only. Full
   recipes, the rotation policy, and what has and has not been exercised are in
   `docs/SIGNING.md`.

7. **Retain the downstream evidence.** The tag workflow's
   `Tag / five-workload downstream matrix (DOOP in perf-nightly)` job is a
   release-blocking check. It builds and verifies the exact candidate tarball,
   then runs the pinned five-workload matrix on a GitHub-hosted Ubuntu runner;
   DOOP is explicitly skipped here and remains covered by `perf-nightly`.
   Link the successful workflow run and its 90-day evidence artifact from the
   release record. A repository-side green build or nightly portfolio result
   is not a substitute for the tagged-tarball evidence.

### Perf-suite graph gate (hosted release evidence; strict timing is separate)

The `sub_ms_graph_perf_gate` entry in `--suite perf` covers the Reach,
SSSP, SG, and Bipartite W=1 sub-ms graph workloads. It is opt-in via
`WIRELOG_PERF_GATE=1` and is intended for stable perf runners, not normal
shared local/default runs. The release tag job runs the corresponding
correctness sentinel and records timing attempts; it does not promote a
hosted timing observation to a blocking absolute-time result.

The dedicated Linux `perf-nightly` job uses the local
`semantic-reasoning:ubuntu26` image and requires the `performance` governor
and eligible host telemetry. Its ERROR-ceiling CRDT and CSPA timing gates
require nine trials, correct results, stable coefficient of variation, and
calibrated targets. The path-filtered required check on `ubuntu-26.04` runs
heap and LFTJ correctness tests and reports `performance_status=not_evaluated`.

The strict authoritative issue #948 timing job, when enabled, uses two
release/perf build directories on a provisioned Linux runner. Configure the trace build with
`-Dwirelog_log_max_level=trace` and run `log_perf_gate` there; configure the
second with `-Dwirelog_log_max_level=error` and run `crdt_perf_gate`,
`cspa_w1_gate`, and `sub_ms_graph_perf_gate` there. The runner preflight must
verify CPU 0 is online and its cpufreq governor reads `performance` before
either build starts. `WIRELOG_PERF_REQUIRE=1` turns any remaining host or
build misconfiguration from SKIP into FAIL.

GitHub-hosted runners are the required release evidence path: their missing or
non-`performance` governor intentionally causes the timing gates to SKIP, and
the release checker records that as advisory timing rather than silently
claiming a stable measurement. Missing, failed, or skipped correctness/RSS
evidence fails the release job. A future strict timing job must satisfy the
documented stable-runner contract and use `WIRELOG_PERF_REQUIRE=1` with
`scripts/ci/check-perf-gate-execution.sh`.

The hosted performance job, the downstream matrix and the signing job request
`ubuntu-26.04` and fail at their first step unless `runner.environment` is
`github-hosted`; none of their later steps, including the ones that upload
evidence after a failure, runs after that refusal. Self-hosted runners
registered for this organization also answer `ubuntu-26.04` and
`ubuntu-latest`; without that step, evidence recorded as hosted could come from
one of them. Rerun a job refused this way. An organization-side change, such as
removing those labels from the self-hosted runners or keeping this repository
out of their runner group, avoids the refusal. Only such a change keeps the
signing job's credentials off those runners, since they reach the runner when
the job starts.

DOOP is a separate mandatory execution contract for issue #1351:
`perf-nightly` runs the pinned dataset at W=2/repeat=5 on the
`[self-hosted, Linux, X64, perf]` runner, rejects missing or skipped
correctness evidence, and retains the raw log and host/oracle evidence. Its
timing is enforced against the strict-tagged calibrated target when one is
configured and is advisory otherwise; the cpufreq governor is recorded as
provenance but is not required; see `docs/DOOP_PERF_BASELINE.md`.

Current enforcement is correctness sentinels plus median/mean/stdev/CoV
reporting with a CoV <= 5% noise ceiling.  There is no absolute
wall-clock regression budget for these graph workloads yet; per-workload
median targets should be added only after stable-run provenance exists.

---

## 3. Branch-protection and freeze rules

### After 1.0 cut (post-#685 v1.0 RC1)

- The `[Unreleased]` section in `CHANGELOG.md` is **frozen** on
  `1.0` between rc1 and GA.  Hotfixes update the `[1.0.0]`
  versioned section, not `[Unreleased]`.  Mechanically enforced
  by `scripts/ci/check-changelog-rc.sh` (always-emitting check context
  name: `RC changelog freeze gate`) under #747 B18.  The check enforces
  only when a PR base branch is `1.0`; non-`1.0` PRs SKIP/pass.

### Branch-protection (1.0, #746 B17)

#### Phase A — preparatory (repo-side readiness only)

- Keep `.github/workflows/ci-pr.yml` subscribed to PR targets
  `[main, 1.0]` so the same CI contexts are emitted as soon as
  `1.0` exists.
- Do **not** configure GitHub branch protection yet; the branch does
  not exist before the last-moment RC1 cutover.
- This phase is intentionally incomplete by itself: final #746
  acceptance remains gated on Phase B.

#### Phase B — final RC1 cutover (last moment)

Execute only after `1.0` is created during the RC1 cutover and
the cutover commit sets `project_version` to `1.0.0-rc1`.

- At least one CODEOWNER review.
- CLA signoff required via branch protection on the stable
  `CLA signoff gate` check.  This repository-owned gate verifies the
  central `semantic-reasoning/sr-cla` consent records using a pinned action.
  It publishes a Checks API result on the exact PR head; do not make the
  evaluator job or the old hosted `license/cla` status the required check.
- Linear history (no force-push, no merge commits).
- Signed commits (GPG verified).
- Tag protection on `v1.x.*`.
- Required status checks:
  - Stable policy plan: `default`, `abi`, `asan`, `tsan`, `perf`,
    plus `mbedtls-enabled / ubuntu-26.04 / gcc`.
  - `perf` must be represented by a dedicated always-emitting release
    perf context that runs with `WIRELOG_PERF_REQUIRE=1`; do not rely on
    path-filtered contexts for branch protection.
  - Currently known concrete PR contexts to require at cutover (unless
    replaced by a later policy-consolidation change): `lint / EditorConfig check`,
    `lint / uncrustify check`,
    `Build / ubuntu-26.04 / gcc`, `Build / ubuntu-26.04-arm / gcc`,
    `RC changelog freeze gate`, `CLA signoff gate`,
    `mbedtls-enabled / ubuntu-26.04 / gcc`,
    `Build / ubuntu-26.04 / clang`, `Build / macos-latest / clang`,
    `Build / windows-latest / msvc`,
    `Sanitizers / ubuntu-26.04 / gcc`,
    `Sanitizers / ubuntu-26.04 / clang`,
    `Sanitizers / macos-latest / clang`,
    `TSan / ubuntu-26.04 / gcc`, `TSan / ubuntu-26.04 / clang`,
    `TSan / ubuntu-26.04 / exemption proof`.
  - `TSan / ubuntu-26.04 / clang` is the Clang lane's collecting job and
    gates like the GCC one. `TSan / ubuntu-26.04 / exemption proof` is what
    lets both lanes skip suite `tsan-pr-exempt` (#2473): it fails unless
    `Build / ubuntu-26.04 / gcc` proved the suite thread-free and each lane
    excluded exactly those tests. Requiring the lanes without it would let a
    skipped test go unproven.
  - `Build / ubuntu-26.04 / clang` is the collecting job of the sharded
    Linux Clang lane (#2397).  Require it, not the
    `Build / ubuntu-26.04 / clang / shard K of N` contexts: their names
    change whenever the shard count does, and the collecting job, whenever
    it runs, fails unless every shard succeeded and ran its whole slice.
    It is skipped only when the run is cancelled or
    `Detect build-triggering changes` does not succeed; that job reports
    `build-required=true` on every PR, documentation-only ones included.

#### Synthetic PR verification plan (Phase B)

After branch creation and protection rules are configured, open a
synthetic PR targeting `1.0` and verify:

1. The required check contexts above are present and enforced.
2. Merge is blocked until at least one CODEOWNER review is granted.
3. Merge is blocked until the PR-head `CLA signoff gate` check passes using
   authenticated central consent records for the opener and all authors/coauthors.
4. Merge is blocked while any required check is failing or pending.
5. Linear-history and signed-commit constraints are enforced.

The CLA request workflow runs on pull_request with empty token permissions
and a single echo step. After it succeeds, the default branch's workflow_run
evaluator matches the source repository ID, branch and commit to live open PRs.
This handles fork runs with no associated PR number and skips superseded heads.
If merge conflicts prevent the request from running, use a recheck below.

The pinned sr-cla checker publishes `CLA signoff gate` on the current PR head,
separately from its `CLA registry evaluator` workflow job. It reads public
records, requires the pinned agreement hash, and fails closed on missing consent,
unknown identities, malformed data, incomplete author coverage, or API errors.
The action never checks out PR code and uses only the consumer's `GITHUB_TOKEN`.
PR base edits trigger rechecks as well as head updates. Shared-head PRs are
rejected to prevent one PR's check from authorizing another opener or base.

Signing happens through the [central issue template](https://github.com/semantic-reasoning/sr-cla/issues/new?template=sign-cla.yml).
After consent is recorded, `/cla recheck` on the PR refreshes its result; manual
dispatch and hourly refresh are also available. GitHub events and check writes
are asynchronous, so review the current-head result before merging. If the
Checks API itself is unavailable, the evaluator fails and must be rerun.

Rollout: publish the central registry and merge the consumer pin, verify a real
unsigned PR fails, then have the contributor personally sign and verify a
successful recheck. Only after those checks disable the hosted CLA Assistant
webhook and remove obsolete required hosted contexts if present. Do not
fabricate or silently migrate signatures. No ruleset changes are made by this
migration; the Phase B cutover below remains a separate operation.

Rollback: revert the consumer workflow/pin and restore the hosted webhook if it
was disabled. Retain all central agreement versions and consent records as audit
history. See [sr-cla operations](https://github.com/semantic-reasoning/sr-cla#versions-migration-and-rollout).

Phase B prerequisites for final #746 acceptance are not fully present in
this repository state yet: `CODEOWNERS` and the always-emitting
`CLA signoff gate` workflow are present, but final synthetic PR
validation remains a Phase B cutover task after `1.0` branch protection
is configured.

Close the synthetic PR after capturing verification evidence for #746.
Final #746 acceptance is deferred until this Phase B verification passes
on the real `1.0` branch at the `1.0.0-rc1` cutover.

### Perf nightly monitoring posture

For v1.0, `.github/workflows/perf-nightly.yml` remains
`continue-on-error: true`.  GitHub-hosted perf runners are noisy enough
that nightly performance checks should not directly block merges,
release PRs, or release tags.

The nightly `meson test --suite perf` run and the `bench_flowlog`
portfolio artifacts/current-run summaries are monitoring evidence, not
branch-protection gates.  The portfolio artifacts and current-run
summary are required observability outputs for the nightly job so
maintainers can inspect workload coverage and current results.

The workflow also produces best-effort 30-day/current-available
SKIP-rate monitoring as a workflow summary and a
`perf-portfolio-skip-rate` artifact.  This detects silently degraded
coverage without adding thresholds, gates, or paging.  Promoting perf
checks to blocking status requires a dedicated stable perf runner and a
separate policy change.

### mbedTLS-enabled validation policy

The stable check name for optional crypto validation is
`mbedtls-enabled / ubuntu-26.04 / gcc`.  The check is validation
coverage only: it proves that `-DmbedTLS=enabled` still configures,
builds, and runs the crypto tests against a system PSA Crypto provider.
It does **not** change the default release artifact posture, which
remains `mbedTLS=disabled` unless a separate release-artifact issue
changes that policy.

- PRs to `main`: #843 must add this as a blocking PR check using
  `-DmbedTLS=enabled`, not `auto`, so dependency absence cannot silently
  downgrade coverage.
- Pushes to `main`: `ci-main.yml` may mirror the same coverage as
  monitoring only, consistent with its existing `continue-on-error`
  posture.
- `1.0`: #746 branch-protection work should require the same
  stable check name once the branch is cut.
- Release tags: #749 tag-time verification should include this enabled
  crypto validation at minimum by running `cryptographic_hashes` under
  `-DmbedTLS=enabled`; a full enabled suite may replace that minimum if
  runtime stays acceptable.

---

## 4. Per-release security review

- License/export-control reclassification per
  `docs/SECURITY_MODEL.md` — see #715 (subprojects pin
  verification) and the per-release checklist tracked under
  v1.0.0 GA.
- Confirm the PSIRT contact and disclosure procedure in
  [`SECURITY.md`](../SECURITY.md), including the advisory/CVE ID when one is
  assigned.
- Confirm the supported-version and EOL state in
  [`docs/SUPPORT_POLICY.md`](SUPPORT_POLICY.md); record any 1.x backport
  decision in the release notes.
- Subprojects pin SHA256 verification at release time.

---

## 5. Internal references

- #687 — v1.0.0 GA epic (this document is the publication side
  of its "CHANGELOG [1.0.0] section merged" exit condition).
- #471 — CHANGELOG infrastructure (format gate; landed via
  #777).
- #772 — this document.
- #745 — `docs/MIGRATION.md` 0.30 → 1.0 entry.
- #749 (B19) — at-tag CI re-verification workflow.
- #750 — GPG and cosign keyless signing pipeline, and the key-management
  runbook; the GPG half is executed under #1154.
- #1154 — maintainer signing identity; GPG tag signing and end-to-end
  validation of both signing flows.
- #1287 — anchoring the Sigstore certificate-identity pattern.
- #751 — tarball + SHA256 + BLAKE3 + provenance attestation.
- #752 — GA release-facing deferrals/readiness follow-up in release process docs.
- #1157 — resolved executor policy: v0.30.0 executor compatibility is unsupported;
  the release maintainer owns the decision and no compatibility shim is shipped.
- #753 — GA PSIRT/CVE-intake policy and 1.x support-window declaration.
- #1144 — operational verification of the PSIRT mailbox, CVE assignment path,
  and published GPG key.
- #744 — SBOM automation (SPDX + CycloneDX).
- `stable-release-plan.md` §12.8 — GA exit conditions.
