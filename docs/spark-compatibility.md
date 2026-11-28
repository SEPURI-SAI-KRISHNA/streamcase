# Spark compatibility

Streamcase keeps its backend-independent scenario, result, and assertion APIs
usable without Apache Spark. Spark runner users opt into one of two deliberately
narrow, tested dependency lines.

## Tested matrix for 0.2.0a1

| Scope | Tested combination | Policy |
| --- | --- | --- |
| Backend-independent package | Python 3.10, 3.11, 3.12, and 3.13; no Spark or Java required | Every listed Python version runs the core test suite |
| Spark 4.2 runner | Python 3.11, Java 17, and PySpark 4.2.x (`>=4.2,<4.3`) together | The `spark` extra and Spark 4.2 CI matrix job test this combination in local mode |
| Spark 3.5 runner | Python 3.11, Java 17, and PySpark 3.5.9 or later 3.5 patch (`>=3.5.9,<3.6`) together | The `spark35` extra and Spark 3.5 CI matrix job test this combination in local mode |

Python 3.10, 3.12, or 3.13 passing the core suite does not establish Spark
runner compatibility on those versions. An extra may install on them, but the
runner support claim covers only the complete combinations tested in CI.

The current source checkout requires Python 3.11 or newer and runs the core
suite on Python 3.11, 3.12, 3.13, 3.14, and 3.15. Python 3.10 reached end of
life on 2026-10-01, so a future prerelease will not install on it. The
published 0.2.0a1 package still declares Python 3.10 or newer. The Spark
runner combinations are unchanged: both lines are tested on Python 3.11 only.

The current source checkout adds bounded output-row and input-byte capture
for a future prerelease. It does **not** add a per-action deadline on either
supported Spark line. The [cross-line deadline assessment](design/0006-spark-deadline-feasibility.md)
records passing guarded probes on PySpark 3.5.9 and 4.2.1, but a cooperative
local stop is not a bounded-cancellation guarantee. The 0.3.0a1 release plan
therefore excludes a public runner or pytest `timeout` parameter. The
published 0.2.0a1 package has neither the new capture limits nor a deadline.

The path-filtered Spark workflow runs on runner, packaging, compatibility-policy,
smoke-check, and Spark-test changes. For each supported line, it builds both
distributions, installs `pytest` with exactly one matching Spark extra in clean
environments, and runs both a local two-batch example and an explicitly loaded
pytest-fixture smoke test. It also runs the complete Spark integration suite,
including the version check, from the installed wheel.
The ordinary quality job builds both distributions once and smoke-tests them
without PySpark. Each Python 3.11 to 3.15 job downloads those same two files,
smoke-tests each one in a clean environment, and runs the core suite against
the installed wheel. Unit and Python compatibility jobs exclude tests marked
`spark`. A failed smoke check names the artifact, the mode, the Python version,
the Spark line when there is one, and the failed scenario.

### Source-checkout expected-failure evidence

The Spark 3.5 and 4.2 jobs run the same expected-failure contract tests from an
installed wheel. They cover a failing first action, ordered partial captures
and progress across a checkpoint-preserving restart, wrong-action and setup
errors, input limits, cleanup-failure precedence, retained artifacts, and
unrelated-query/session ownership. The tests match a caller-controlled marker
in the declaration, not in the bounded result preview: Spark's wrapper can put
the marker beyond that preview on both lines. They do not assert a full Spark
exception or stack trace. The portable public
observation is the zero-based action index and `query_terminated` kind.
Top-level conditions are recorded only when Spark supplies them, and Spark's
message wording is not normalized or treated as a cross-version promise.
These source-checkout features are absent from published 0.2.0a1.

Apache Spark 4.2 supports Python 3.10 or newer and Java 17, 21, and 25; Spark
3.5 supports Python 3.8 or newer and Java 8, 11, and 17. Streamcase uses the
smaller matrix above so each advertised runner combination is verified in CI.
Other Python and Java combinations, Spark 3.5.0-3.5.8, Spark 4.0-4.1, and other
Spark minors are not in this support claim.

The [Spark 3.5 assessment](spark35-assessment.md) records the passing evidence
and the decision to add the second line. The existing `spark` extra remains
restricted to Spark 4.2; neither extra silently admits Spark 4.0-4.1.

The upstream requirements are documented in the
[Spark 4.2 overview](https://spark.apache.org/docs/4.2.0/index.html) and
[PySpark installation guide](https://spark.apache.org/docs/4.2.0/api/python/getting_started/install.html),
and the [Spark 3.5 overview](https://spark.apache.org/docs/3.5.9/index.html).

## Installation

The core package is available on PyPI without a PySpark dependency. Use
`--pre` to allow alpha releases:

```shell
python -m pip install --pre streamcase
```

The published `0.2.0a1` prerelease provides both Spark extras. Choose exactly
one for the supported Spark line:

```shell
python -m pip install "streamcase[spark]==0.2.0a1"
```

For Spark 3.5.9 or later 3.5 patches, use Python 3.11 and Java 17 with:

```shell
python -m pip install "streamcase[spark35]==0.2.0a1"
```

For an editable contributor installation that includes both development and
Spark dependencies, use:

```shell
python -m pip install -e ".[dev,spark]"
```

PySpark is a large source distribution, and neither extra installs Java.
Install a Java 17 JDK separately and make it available through `JAVA_HOME` or
`PATH` before running Spark integration tests.

## Dependency boundaries

- `streamcase` has no required runtime dependencies.
- Only the `spark` and `spark35` extras install PySpark; do not combine them.
- Importing `streamcase` and its backend-independent APIs does not import
  PySpark or initialize a JVM.
- Importing the `streamcase.spark` namespace requires one Spark extra and
  produces an actionable installation error when PySpark is absent.
- The installed PySpark minor version should match a remote Spark cluster's
  minor version. Streamcase's initial runner and CI use local mode.

These boundaries keep assertion-only environments small and allow future Spark
compatibility expansions to be reviewed independently.

## Updating the policy

Support for a new Spark minor, Spark-runner Python version, or Java runtime
requires a scoped issue and pull request that update the relevant parts of:

1. the Spark extras or Python metadata in `pyproject.toml`, if needed;
2. this support matrix;
3. the Spark integration CI lane; and
4. any version-specific runner compatibility code or tests.

Patch releases within the declared 3.5.9+ and 4.2 lines are accepted
automatically and retested by the CI matrix.
Pre-releases are not part of the supported matrix.
