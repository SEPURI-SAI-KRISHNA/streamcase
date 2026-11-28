"""Smoke-test an installed Streamcase distribution outside the source tree."""

from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import os
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import streamcase
from streamcase import (
    CapturedBatch,
    ExpectedFailureNotObservedError,
    ExpectFailure,
    FailureObservation,
    ScenarioLimitError,
    ScenarioResult,
    assert_batch_count,
    assert_failure,
    assert_rows_equal,
    assert_unique_keys,
    batch,
    expect_failure,
    scenario,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

ARTIFACTS = ("wheel", "sdist")
SPARK_MINORS = ("3.5", "4.2")
ARTIFACT_ENVIRONMENT_VARIABLE = "STREAMCASE_SMOKE_ARTIFACT"
FAILURE_MARKER = "STREAMCASE_SMOKE_EXPECTED_FAILURE"
NEW_PUBLIC_NAMES = (
    "ExpectFailure",
    "ExpectedFailureNotObservedError",
    "FailureObservation",
    "ScenarioLimitError",
    "assert_failure",
    "expect_failure",
)


class SmokeScenarioError(AssertionError):
    """One named smoke scenario failed for one installed artifact."""


def describe_context(artifact: str, mode: str) -> str:
    """Name the artifact, mode, and runtime in every smoke message."""
    parts = [
        f"artifact={artifact}",
        f"mode={mode}",
        f"python={sys.version_info.major}.{sys.version_info.minor}",
    ]
    if mode == "spark":
        parts.append(f"spark={os.environ.get('STREAMCASE_TEST_SPARK_MINOR', 'unset')}")
    return " ".join(parts)


@contextmanager
def smoke_scenario(context: str, name: str) -> Iterator[None]:
    """Report the artifact and scenario on failure, and a short line on success."""
    try:
        yield
    except Exception as error:
        raise SmokeScenarioError(
            f"[{context}] smoke scenario {name!r} failed: {type(error).__name__}: {error}"
        ) from error
    print(f"[{context}] ok: {name}", flush=True)


def check_installation() -> None:
    """Require the package to come from this isolated environment."""
    package_path = Path(streamcase.__file__).resolve()
    environment_path = Path(sys.prefix).resolve()
    if not package_path.is_relative_to(environment_path):
        raise AssertionError(
            f"Imported Streamcase from {package_path}, outside environment {environment_path}"
        )

    installed_version = importlib.metadata.version("streamcase")
    if streamcase.__version__ != installed_version:
        raise AssertionError(
            f"Package version {streamcase.__version__!r} does not match "
            f"distribution version {installed_version!r}"
        )


def check_core_environment() -> None:
    """Require a core install without optional pytest or PySpark dependencies."""
    if importlib.util.find_spec("pytest") is not None:
        raise AssertionError("Core smoke environment unexpectedly contains pytest")
    if importlib.util.find_spec("pyspark") is not None:
        raise AssertionError("Core smoke environment unexpectedly contains PySpark")


def check_public_names() -> None:
    """Require the 0.3.0a1 names to be exported from the installed package."""
    missing = [name for name in NEW_PUBLIC_NAMES if name not in streamcase.__all__]
    if missing:
        raise AssertionError(f"Installed package does not export {missing}")


def check_core_results() -> None:
    """Exercise scenario, result, and row assertions."""
    example = scenario(batch({"id": 1}))
    if len(example.actions) != 1:
        raise AssertionError("Scenario did not contain its batch action")

    result = ScenarioResult([CapturedBatch(0, [{"id": 1}])])
    assert_batch_count(result, 1)
    assert_rows_equal(result, [{"id": 1}])
    assert_unique_keys(result, "id")


def check_core_expected_failure() -> None:
    """Exercise the expected-failure declaration, observation, and assertion."""
    declared = scenario(
        batch({"id": 1}),
        expect_failure(batch({"id": 2}), message_contains=FAILURE_MARKER),
    )
    final_action = declared.actions[-1]
    if not isinstance(final_action, ExpectFailure):
        raise AssertionError("expect_failure did not return an ExpectFailure action")
    if final_action.message_contains != FAILURE_MARKER:
        raise AssertionError("ExpectFailure did not keep its message marker")

    try:
        expect_failure(batch({"id": 3}))
    except ValueError:
        pass
    else:
        raise AssertionError("expect_failure accepted a declaration without a selector")

    observation = FailureObservation(1, message="x" * 2_000)
    if len(observation.message) != 1_024 or not observation.truncated:
        raise AssertionError("FailureObservation did not bound its message to 1,024 chars")

    result = ScenarioResult(
        [CapturedBatch(0, [{"id": 1}])],
        failure=FailureObservation(1, message=f"query stopped: {FAILURE_MARKER}"),
    )
    assert_failure(result, action_index=1, message_contains=FAILURE_MARKER)
    try:
        assert_failure(result, action_index=0)
    except AssertionError:
        pass
    else:
        raise AssertionError("assert_failure accepted the wrong action index")

    missing = ExpectedFailureNotObservedError(1)
    if not isinstance(missing, AssertionError) or missing.action_index != 1:
        raise AssertionError("ExpectedFailureNotObservedError has the wrong shape")


def check_core_limit_error() -> None:
    """Exercise the typed limit error without Spark."""
    error = ScenarioLimitError(
        action_index=1, resource="output_rows", limit=1, observed_at_least=2, batch_id=1
    )
    if not isinstance(error, RuntimeError):
        raise AssertionError("ScenarioLimitError is not a RuntimeError")
    if (error.resource, error.limit, error.observed_at_least) != ("output_rows", 1, 2):
        raise AssertionError("ScenarioLimitError did not keep its fields")
    if "output_rows limit 1" not in str(error):
        raise AssertionError(f"ScenarioLimitError message is unexpected: {error}")


def check_no_pyspark_loaded() -> None:
    """Require core APIs to stay free of PySpark imports."""
    if "pyspark" in sys.modules:
        raise AssertionError("Importing core APIs loaded PySpark")


def run_core(artifact: str) -> None:
    """Run every core smoke scenario."""
    context = describe_context(artifact, "core")
    for name, check in (
        ("installation", check_installation),
        ("core environment", check_core_environment),
        ("public names", check_public_names),
        ("results and assertions", check_core_results),
        ("expected failure API", check_core_expected_failure),
        ("limit error API", check_core_limit_error),
        ("no PySpark import", check_no_pyspark_loaded),
    ):
        with smoke_scenario(context, name):
            check()


def check_spark_version() -> str:
    """Require the PySpark line that this job claims to test."""
    import pyspark

    expected_minor = os.environ.get("STREAMCASE_TEST_SPARK_MINOR", "")
    if expected_minor not in SPARK_MINORS:
        raise AssertionError(f"Unexpected Spark test minor: {expected_minor!r}")
    version = str(pyspark.__version__)
    if not version.startswith(f"{expected_minor}."):
        raise AssertionError(f"Expected PySpark {expected_minor}.x, found {version}")
    return version


def start_spark(app_name: str) -> SparkSession:
    """Start a small local session owned by the smoke test."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def reject_bad(source: DataFrame) -> DataFrame:
    """Fail the owned query on a row marked bad."""
    return source.selectExpr(
        f"CASE WHEN value = 'bad' THEN raise_error('{FAILURE_MARKER}') ELSE value END AS value"
    )


def check_runner_left_nothing(spark: SparkSession, base_dir: Path) -> None:
    """Require the runner to remove its files and stop its queries."""
    leftovers = sorted(path.name for path in base_dir.iterdir())
    if leftovers:
        raise AssertionError(f"Runner left files behind: {leftovers}")
    if spark.streams.active:
        raise AssertionError("Runner left a streaming query active")


def expect_limit_error(run: Callable[[], object], resource: str, action_index: int) -> None:
    """Require one typed limit failure for the given resource and action."""
    try:
        run()
    except ScenarioLimitError as error:
        if (error.resource, error.action_index) != (resource, action_index):
            raise AssertionError(
                f"Expected {resource} at action {action_index}; "
                f"got {error.resource} at action {error.action_index}"
            ) from error
    else:
        raise AssertionError(f"Expected ScenarioLimitError for {resource}; run passed")


def run_spark(artifact: str) -> None:
    """Run every Spark smoke scenario against one caller-owned session."""
    from streamcase.spark import run_scenario

    context = describe_context(artifact, "spark")
    with smoke_scenario(context, "installation"):
        check_installation()
    with smoke_scenario(context, "PySpark version"):
        check_spark_version()

    spark = start_spark("streamcase-distribution-smoke")
    try:
        with tempfile.TemporaryDirectory(prefix="streamcase-smoke-") as temporary:
            base_dir = Path(temporary)

            with smoke_scenario(context, "two batches with default limits"):
                result = run_scenario(
                    spark,
                    scenario(
                        batch({"id": 1, "category": "keep"}),
                        batch({"id": 2, "category": "drop"}),
                    ),
                    schema="id LONG, category STRING",
                    transform=lambda source: source.filter("category = 'keep'").selectExpr("id"),
                    base_dir=base_dir,
                )
                assert_batch_count(result, 2)
                assert_rows_equal(result, [{"id": 1}])
                check_runner_left_nothing(spark, base_dir)

            with smoke_scenario(context, "output row limit"):
                expect_limit_error(
                    lambda: run_scenario(
                        spark,
                        scenario(batch({"id": 1}), batch({"id": 2})),
                        schema="id LONG",
                        transform=lambda source: source,
                        max_output_rows=1,
                        base_dir=base_dir,
                    ),
                    "output_rows",
                    1,
                )
                check_runner_left_nothing(spark, base_dir)

            with smoke_scenario(context, "input byte limit per batch"):
                expect_limit_error(
                    lambda: run_scenario(
                        spark,
                        scenario(batch({"id": 1})),
                        schema="id LONG",
                        transform=lambda source: source,
                        max_input_bytes_per_batch=1,
                        base_dir=base_dir,
                    ),
                    "input_bytes_per_batch",
                    0,
                )
                check_runner_left_nothing(spark, base_dir)

            with smoke_scenario(context, "input byte limit per run"):
                expect_limit_error(
                    lambda: run_scenario(
                        spark,
                        scenario(batch({"id": 1}), batch({"id": 2})),
                        schema="id LONG",
                        transform=lambda source: source,
                        max_input_bytes_per_run=15,
                        base_dir=base_dir,
                    ),
                    "input_bytes_per_run",
                    1,
                )
                check_runner_left_nothing(spark, base_dir)

            with smoke_scenario(context, "expected failure with partial result"):
                result = run_scenario(
                    spark,
                    scenario(
                        batch({"value": "good"}),
                        expect_failure(batch({"value": "bad"}), message_contains=FAILURE_MARKER),
                    ),
                    schema="value STRING",
                    transform=reject_bad,
                    base_dir=base_dir,
                )
                assert_rows_equal(result, [{"value": "good"}])
                assert_failure(result, action_index=1)
                check_runner_left_nothing(spark, base_dir)

            with smoke_scenario(context, "expected failure not observed"):
                try:
                    run_scenario(
                        spark,
                        scenario(
                            expect_failure(
                                batch({"value": "good"}), message_contains=FAILURE_MARKER
                            )
                        ),
                        schema="value STRING",
                        transform=reject_bad,
                        base_dir=base_dir,
                    )
                except ExpectedFailureNotObservedError as error:
                    if error.action_index != 0:
                        raise AssertionError(
                            f"Missing failure reported at action {error.action_index}"
                        ) from error
                else:
                    raise AssertionError("A missing expected failure did not fail the run")
                check_runner_left_nothing(spark, base_dir)

        with smoke_scenario(context, "caller session still usable"):
            if spark.range(1).count() != 1:
                raise AssertionError("Caller-owned session stopped working")
    finally:
        spark.stop()


def check_pytest_extra() -> None:
    """Require the installed metadata to declare the pytest extra."""
    package_metadata = importlib.metadata.metadata("streamcase")
    extras = package_metadata.get_all("Provides-Extra") or []
    requirements = package_metadata.get_all("Requires-Dist") or []
    if "pytest" not in extras or not any(
        requirement.lower().startswith("pytest")
        and "extra == 'pytest'" in requirement.replace('"', "'")
        for requirement in requirements
    ):
        raise AssertionError("Installed distribution does not declare the pytest extra")


def pytest_artifact() -> str:
    """Read the artifact label that the workflow sets for the pytest run."""
    artifact = os.environ.get(ARTIFACT_ENVIRONMENT_VARIABLE, "")
    if artifact not in ARTIFACTS:
        raise AssertionError(
            f"Set {ARTIFACT_ENVIRONMENT_VARIABLE} to one of {ARTIFACTS}; got {artifact!r}"
        )
    return artifact


def test_installed_pytest_fixture(
    streamcase_runner: Callable[..., ScenarioResult], tmp_path: Path
) -> None:
    """Run the explicitly loaded pytest fixture from a clean distribution install."""
    context = describe_context(pytest_artifact(), "spark")
    with smoke_scenario(context, "pytest installation"):
        check_installation()
        check_pytest_extra()
        check_spark_version()

    spark = start_spark("streamcase-installed-pytest-smoke")
    try:
        with smoke_scenario(context, "pytest fixture run"):
            result = streamcase_runner(
                spark,
                scenario(batch({"id": 1})),
                schema="id LONG",
                transform=lambda source: source.selectExpr("id"),
            )
            assert_rows_equal(result, [{"id": 1}])

        with smoke_scenario(context, "pytest fixture expected failure"):
            result = streamcase_runner(
                spark,
                scenario(expect_failure(batch({"value": "bad"}), message_contains=FAILURE_MARKER)),
                schema="value STRING",
                transform=reject_bad,
            )
            assert_failure(result, action_index=0)

        with smoke_scenario(context, "pytest fixture output row limit"):
            expect_limit_error(
                lambda: streamcase_runner(
                    spark,
                    scenario(batch({"id": 1}, {"id": 2})),
                    schema="id LONG",
                    transform=lambda source: source,
                    max_output_rows=1,
                ),
                "output_rows",
                0,
            )

        with smoke_scenario(context, "pytest fixture cleanup"):
            if any(tmp_path.iterdir()):
                raise AssertionError("Pytest fixture left runner-owned files behind")
            if spark.streams.active:
                raise AssertionError("Pytest fixture left a streaming query active")
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    """Run core or Spark checks from an isolated installation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("core", "spark"))
    parser.add_argument("--artifact", choices=ARTIFACTS, required=True)
    arguments = parser.parse_args(argv)

    if arguments.mode == "core":
        run_core(arguments.artifact)
    else:
        run_spark(arguments.artifact)

    print(
        f"[{describe_context(arguments.artifact, arguments.mode)}] "
        f"Installed Streamcase {streamcase.__version__} {arguments.mode} smoke passed",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
