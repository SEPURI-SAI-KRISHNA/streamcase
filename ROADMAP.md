# Roadmap

The roadmap is intentionally split into small, reviewable changes. Every phase
requires its own GitHub issue and pull request. Later phases may be adjusted based
on evidence from earlier ones.

## Phase 0: project foundation

- Packaging, licensing, governance, contribution policy, and CI.
- No public streaming API.

## Phase 1: scenario model

- Immutable input-batch and lifecycle action types.
- Validation and serialization rules.
- Unit tests only; no Spark execution.

## Phase 2: result model and assertions

- Immutable captured batch/result types.
- Row equality, batch-count, and duplicate-key assertions.
- Readable failure diagnostics.

## Phase 3: file-backed Spark runner

- One JSON input file per logical batch.
- `processAllAvailable()` synchronization.
- `foreachBatch` output capture.
- One supported Spark line initially.

## Phase 4: checkpoint restart scenarios

- Explicit stop/start lifecycle action.
- Same-checkpoint restart guarantees.
- Failure cleanup and isolation tests.

## First alpha release: 0.1.0a1

The first alpha was published on 2026-10-09 after Phase 4 and before Phases 5
and 6. It is a prerelease, not a promise of a stable API. Release work is
tracked in the `0.1.0a1 - First alpha` milestone; issue #99 records the
publication and verification evidence.

The first alpha includes:

- Backend-independent `Batch`, `Restart`, `Scenario`, `CapturedBatch`, and
  `ScenarioResult` models; their public constructors and helpers; and row
  equality, batch-count, and duplicate-key assertions.
- A file-backed JSON Spark runner that executes batches, captures output with
  `foreachBatch`, and restarts a query using the same checkpoint. The caller
  owns the Spark session; the runner owns its query and temporary resources.
- Core-package support on Python 3.10 through 3.13, as tested by the Python
  compatibility CI matrix. The Spark runner's initially tested combination is
  Python 3.11, Java 17, and PySpark 4.2.x in local mode. Other combinations
  are not part of the first-alpha support claim; see
  [Spark compatibility](docs/spark-compatibility.md).

The first alpha does **not** include progress, watermark, or state-store
assertions; Spark 3.5 or other Spark-version compatibility; pytest fixtures or
plugin registration; Kafka, Delta Lake, PyFlink, production monitoring, or
checkpoint mutation. Phases 5 and 6 were independent follow-up work, not
prerequisites for `0.1.0a1`; they were later published in `0.2.0a1`. No stable
API guarantee is implied.

The release gate followed a sequence of small, reviewed changes: audit the
PyPI name, metadata, and distributions (#93); decide tag provenance (#94);
reconcile GitHub release assets with PyPI artifacts (#95); configure Trusted
Publishing and the protected environment (#96); test clean wheel and sdist
installs (#97); review the version, changelog, and release notes (#98); then
publish and verify the alpha (#99). CI, the release checklist, and the
documented artifact path agreed before publication. Issue #126 tracked the
post-release documentation correction that shipped in `0.1.0a2`.

## Documentation-correction alpha: 0.1.0a2

`0.1.0a2` was published on 2026-10-09. It corrected PyPI-facing installation
guidance without changing runtime APIs or dependencies. Issue #130 records
publication and verification. Like `0.1.0a1`, it does not contain Phase 5 or 6
features or Spark 3.5 support; see the
[release notes](docs/releases/0.1.0a2.md).

## Phase 5: progress and state assertions

- Cross-version progress normalization.
- Watermark and state-store row assertions.
- Assess Spark 3.5 compatibility and add a CI lane only if the assessment passes.

## Phase 6: pytest integration

- Opt-in fixtures and plugin registration.
- Session ownership and cleanup semantics.
- Documentation examples.

## Progress and pytest alpha: 0.2.0a1

`0.2.0a1` was published as a prerelease on 2026-10-24. The
[GitHub release](https://github.com/SEPURI-SAI-KRISHNA/streamcase/releases/tag/v0.2.0a1)
records the `v0.2.0a1` tag; the wheel and sdist are on
[PyPI](https://pypi.org/project/streamcase/0.2.0a1/). The
`0.2.0a1 - Progress and pytest integration` milestone tracks this new
minor-line alpha. Issue #152 defined its scope, #153-#156 handled the audit,
test, and candidate gates, and
[#157](https://github.com/SEPURI-SAI-KRISHNA/streamcase/issues/157#issuecomment-6385634846)
records publication and verification. Issue #158 tracks this documentation
follow-up; the milestone closes only after its issues are complete.

The release adds the completed Phase 5 immutable progress/state
snapshots and input-row, watermark, and state-metric assertions; tested Spark
3.5 support alongside Spark 4.2; and Phase 6's explicitly loaded pytest
fixture with a separate `pytest` extra. The core package remains free of
required PySpark and pytest dependencies. The tested combinations are core
Python 3.10-3.13 without Spark, plus local Spark runs on Python 3.11 and Java
17 with either PySpark 3.5.9 or later 3.5 patches, or PySpark 4.2.x. Other
Python/Java/Spark combinations are not part of this release claim; see the
[compatibility policy](docs/spark-compatibility.md).

The [release checklist](docs/releasing.md) required reviewed metadata, install
guidance, clean wheel and sdist checks with the pytest extra on both Spark
lines, CI and security/dependency checks, and a merged candidate PR. The
protected PyPI Trusted Publishing job then succeeded. Published wheel and
sdist hashes matched the release workflow manifest, and separate clean PyPI
installs of each distribution passed the core smoke test. Spark support is
backed by the release-commit CI matrix, not a separate post-publication PyPI
Spark install.

This remains an experimental alpha, not a stable API commitment. Kafka, Delta
Lake, PyFlink, production monitoring, checkpoint mutation, and wider Spark
compatibility remain out of scope. Each excluded backend or integration
requires its own design proposal before entering a later release plan.

## Phase 7: bounded scenario execution

Streamcase 0.3.0a1 implements the [bounded-capture policy](docs/design/0005-bounded-capture-policy.md):
an inclusive 10,000-row output capture default, 8 MiB per-batch and 64 MiB
per-run serialized-input defaults, and typed limit failures. Spark 3.5 and 4.2
CI cover cleanup, caller-session isolation, and retained-artifact behavior.
These guardrails were published in 0.3.0a1; they are not in the 0.2.0a1
distribution.

Issue #170's [deadline assessment](docs/design/0006-spark-deadline-feasibility.md)
found no defensible in-process per-action deadline guarantee. Issue #171 records
the no-go in user-facing documentation: 0.3.0a1 will not add a `timeout` or
`deadline` runner/fixture parameter. A future proposal must isolate the
execution boundary and demonstrate bounded termination with non-cooperative
workloads on both supported Spark lines without taking ownership of the
caller's session. No release tag or publication is implied by Phase 7 work.

## Phase 8: expected failure scenarios

Streamcase 0.3.0a1 implements the
[expected streaming-failure contract](docs/design/0007-expected-streaming-failure.md).
A terminal `ExpectFailure` batch declares which action should make the owned
Spark query fail, with a `message_contains` or `condition` selector. When the
query fails at that action and the selector matches, the runner returns the
fully completed partial captures and an immutable `FailureObservation`. The
observation text is bounded to 1,024 characters and is not redacted. A missing
failure, a failure at another action, a runner-generated error, a limit error,
or a cleanup error still fails the run. `assert_failure` checks the observed
action, the query-termination kind, and an optional top-level condition or
message marker.

Spark 3.5 and 4.2 CI run the contract tests and the
[expected-failure pytest guide](docs/expected-failures.md) from an installed
wheel. Issues #172-#178 tracked this phase. These APIs were published in
0.3.0a1 and are not in the 0.2.0a1 distribution.

## Bounded and failure-aware alpha: 0.3.0a1

`0.3.0a1` was published as a prerelease on 2026-11-29. The
[GitHub release](https://github.com/SEPURI-SAI-KRISHNA/streamcase/releases/tag/v0.3.0a1)
records the `v0.3.0a1` tag; the wheel and sdist are on
[PyPI](https://pypi.org/project/streamcase/0.3.0a1/). The
`0.3.0a1 - Bounded and failure-aware testing` milestone tracks this alpha.
Issue #179 froze its scope, #180 extended the distribution and Spark smoke
gates, #181 prepared the version and [release notes](docs/releases/0.3.0a1.md),
and [#182](https://github.com/SEPURI-SAI-KRISHNA/streamcase/issues/182#issuecomment-7256612452)
records publication and verification. Issue #183 tracks this documentation
follow-up; the milestone closes only after its issues are complete.

Scope:

- Phase 7 bounded capture: an inclusive 10,000-row output default, 8 MiB per
  batch and 64 MiB per run of encoded input, typed `ScenarioLimitError`
  failures, and `None` to turn off a single limit.
- Phase 8 expected-failure scenarios: `ExpectFailure`, `expect_failure`,
  `FailureObservation`, `ExpectedFailureNotObservedError`, and
  `assert_failure`, with a runnable pytest guide.
- Python 3.11 or newer for the core package, tested on Python 3.11 through
  3.15 (#198).

Breaking changes from 0.2.0a1:

- The default capture limits can make a run that passed on 0.2.0a1 fail with
  `ScenarioLimitError`. Pass `None` for a limit to restore unbounded behavior.
- Python 3.10 is no longer supported. It reached end of life on 2026-10-01.

Tested Spark combinations do not change: local mode on Python 3.11 and Java
17, with PySpark 3.5.9 or a later 3.5 patch, or PySpark 4.2.x.

Out of scope for this release:

- A runner or pytest `timeout` or `deadline` argument
  ([ADR 0006](docs/design/0006-spark-deadline-feasibility.md)).
- PySpark 4.3, tracked in #199, and any other Spark minor line.
- Other Python or Java combinations for the Spark runner, and remote clusters.
- Kafka, Delta Lake, PyFlink, production monitoring, and checkpoint mutation.

The protected PyPI Trusted Publishing job succeeded. Published wheel and
sdist hashes matched the release workflow manifest, and separate clean PyPI
installs of each distribution passed the core smoke test. Spark support is
backed by the release-commit CI matrix, not a separate post-publication PyPI
Spark install.

This is still an experimental alpha, not a stable API commitment.
