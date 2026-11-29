# Changelog

All notable changes will be documented in this file. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and releases follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.3.0a1] - Pending publication

This alpha candidate adds bounded scenario capture and expected-failure
scenarios, and drops Python 3.10. It has not been tagged or published. See the
[candidate release notes](docs/releases/0.3.0a1.md) for the tested matrix,
breaking changes, limitations, and installation guidance. Issue #182 records
the publication and verification gate.

### Changed

- **Breaking:** Streamcase now requires Python 3.11 or newer. Python 3.10
  reached end of life on 2026-10-01. The core suite runs on Python 3.11
  through 3.15.
- **Breaking:** the Spark runner and pytest fixture now apply default capture
  limits: 10,000 captured output rows per run, 8 MiB of encoded input per
  batch, and 64 MiB per run. A run that passed on 0.2.0a1 can now fail with
  `ScenarioLimitError`. Pass `None` for `max_output_rows`,
  `max_input_bytes_per_batch`, or `max_input_bytes_per_run` to turn that
  limit off. See [ADR 0005](docs/design/0005-bounded-capture-policy.md).

### Added

- Capture limits for the Spark runner and pytest fixture: output rows per run,
  encoded input bytes per batch, and encoded input bytes per run. A limit
  failure raises `ScenarioLimitError` with the action index, the resource, the
  limit, and a lower bound on the observed amount.
- Expected-failure scenarios: a terminal `ExpectFailure` batch, built with
  `expect_failure(...)`, declares which action should make the owned Spark
  query fail. When it fails there and its `message_contains` or `condition`
  selector matches, the runner returns the completed partial captures and a
  `FailureObservation` with text bounded to 1,024 characters. A failure that
  does not happen raises `ExpectedFailureNotObservedError`. Mismatched,
  capture, limit, and cleanup failures remain errors.
- `assert_failure` checks the observed action, the query-termination kind, and
  an optional top-level condition or message marker. Spark exception prose is
  not treated as a stable contract.

### Tests

- Spark 3.5 and 4.2 CI prove the limit and expected-failure contracts,
  including cleanup, retained artifacts, and caller-session isolation.
- Clean wheel and sdist smoke checks cover the new APIs on both Spark lines
  and through the pytest fixture. Python 3.11 through 3.15 jobs smoke-test the
  same built files and run the core suite against the installed wheel. The
  release workflow smoke-tests both files before upload.

### Documentation

- Add a copyable, CI-executed expected-failure pytest example for both
  supported Spark lines, with bounded partial-result and cleanup limitations.
- Record the Spark 3.5/4.2 deadline feasibility no-go. No runner or pytest
  `timeout`/`deadline` argument is offered: a timed wait cannot guarantee
  query cancellation or cleanup. See [ADR 0006](docs/design/0006-spark-deadline-feasibility.md).

## [0.2.0a1] - 2026-10-24

This alpha was published on PyPI on 2026-10-24. It adds progress and state
assertions, Spark 3.5 support, and opt-in pytest integration. See the
[release notes](docs/releases/0.2.0a1.md) for the tested matrix, limitations,
and installation guidance. Issue #157 records publication and verification.

### Added

- An explicitly loaded `streamcase.pytest_plugin` fixture and separate `pytest`
  extra for running scenarios beneath each test's temporary directory without
  taking ownership of the caller's Spark session.
- A separate `spark35` extra for PySpark 3.5.9 or later 3.5 patches, with a
  dedicated Python 3.11 / Java 17 Spark integration CI matrix job.
- Immutable core progress and state-operator snapshot models with an optional
  `ScenarioResult.progress` collection.
- Spark runner capture of callback-backed trigger identities after each batch
  barrier, including across restarts, with optional input-row, watermark, and
  state-operator metrics.
- `assert_input_row_count` for an explicitly selected action and trigger, with
  distinct failures for unavailable counts and mismatches.
- `assert_watermark` for an explicitly selected progress report, comparing
  timezone-aware instants or the absence of a reported watermark.
- `assert_state_metric` for a selected state-operator index and documented
  metric, with explicit failures for missing operators or metric values.

### Changed

- Progress assertion failures now share concise context, expected, and actual
  lines while bounding free-form run and operator identifiers.

### Tests

- Execute the pytest guide's copyable files in the Spark 3.5/4.2 integration
  matrix and check their syntax in the core-only suite.
- Clean wheel and sdist smoke checks and the complete Spark integration suite
  now run on both supported Spark dependency lines.
- Spark integration coverage for input-row assertions, fixed-event-time
  watermark and state observations, absent stateless metrics, and restart
  boundaries without timing sleeps.
- Execute the progress guide's core example in the unit suite and its Spark
  example in the Spark lane; run that lane when the guide changes.

### Documentation

- Add a runnable opt-in pytest integration guide covering installation,
  explicit activation, caller-owned sessions, and cleanup.
- Record the passing Spark 3.5 assessment, its narrow support decision, and
  separate install instructions for the `spark35` extra.
- Add a runnable guide for progress snapshots and input-row, watermark, and
  state assertions; clarify source-versus-published availability and update
  related result, runner, and restart guides.

## [0.1.0a2] - 2026-10-09

This follow-up alpha was published on PyPI on 2026-10-09. It corrects
PyPI-facing documentation from `0.1.0a1` without changing runtime APIs or
dependencies. See the [release notes](docs/releases/0.1.0a2.md) for the tested
support matrix and limitations. Issue #130 records publication and verification.

### Documentation

- Replace pre-publication README installation instructions with PyPI guidance
  included in the published distribution's long description.
- Record the first alpha's published status and clarify the tested Spark
  installation path.

## [0.1.0a1] - 2026-10-09

The first alpha prerelease was published on PyPI on 2026-10-09. See the
[first-alpha release notes](docs/releases/0.1.0a1.md) for the tested support
matrix, known limitations, and its historical package-description discrepancy.

### Added

- Clean wheel and sdist installation smoke checks for the core package and the
  supported Spark combination.
- Trusted Publishing release flow with checked tag provenance and SHA-256
  verification across the Actions-artifact transfer to PyPI.
- Public `Restart` execution that rebuilds the Spark stream and resumes later
  batches with the same checkpoint, query settings, and output capture.
- A private Spark query lifecycle controller with idempotent stop and
  restart-safe writer configuration.
- A two-batch public Spark runner quick start and matching integration test.
- Public `streamcase.spark.run_scenario` API with caller-owned session,
  transformation validation, and optional PySpark installation guidance.
- Validated Spark query output modes and non-conflicting writer options for the
  private scenario runner.
- Managed cleanup for runner-owned Spark queries and run directories, preserving
  execution failures when cleanup also fails.
- Immutable `ScenarioResult` assembly after successful Spark batch execution,
  ready for the existing result assertions.
- Ordered `Batch` execution with one published input file and a Spark
  `processAllAvailable()` barrier per action.
- Immutable driver-side capture of Spark `foreachBatch` output, including empty
  output batches and recursively converted nested values.
- A deterministic Spark JSON file-stream source with explicit schemas and
  runner-owned discovery options.
- Atomic publication of deterministic JSON Lines files for scenario batches.
- Isolated runner-owned input, checkpoint, and temporary directory layouts.
- Dedicated Java 17 and PySpark 4.2 integration-test CI lane.
- Optional `spark` extra for the supported PySpark 4.2 line and its compatibility
  policy.
- Immutable `Batch` scenario action and `batch()` convenience constructor.
- Immutable `Restart` lifecycle action and `restart()` convenience constructor.
- Immutable ordered `Scenario` model and `scenario()` convenience constructor.
- Initial package scaffold.
- Packaging, licensing, governance, and contribution documentation.
- Issue forms, pull-request template, and automated quality gates.
- Roadmap for incremental implementation.

### Changed

- Restart failures identify the failed transition and retry cleanup of a
  replacement query registered before Spark raises, preserving cleanup errors
  alongside the original failure.
- Package and distribution metadata now read the version from one source.
- Release automation now rejects tags that do not match the package version.
