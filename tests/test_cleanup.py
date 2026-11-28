from __future__ import annotations

from collections.abc import Callable

import pytest

from streamcase._cleanup import _cleanup_on_exit


def test_cleanup_failure_after_success_is_surfaced() -> None:
    calls: list[str] = []

    def cleanup() -> None:
        calls.append("cleanup")
        raise OSError("cleanup failed")

    with pytest.raises(OSError, match="cleanup failed"), _cleanup_on_exit("run directory", cleanup):
        calls.append("work")

    assert calls == ["work", "cleanup"]


def test_primary_failure_survives_successful_cleanup() -> None:
    calls: list[str] = []

    with (
        pytest.raises(AssertionError, match="work failed"),
        _cleanup_on_exit("run directory", lambda: calls.append("cleanup")),
    ):
        raise AssertionError("work failed")

    assert calls == ["cleanup"]


def test_two_cleanup_failures_remain_attached_to_the_primary_exception() -> None:
    query_error = OSError("query stop failed")
    directory_error = OSError("directory cleanup failed")

    def fail_with(error: BaseException) -> Callable[[], None]:
        def cleanup() -> None:
            raise error

        return cleanup

    def fail_work() -> None:
        with (
            _cleanup_on_exit("run directory", fail_with(directory_error)),
            _cleanup_on_exit("streaming query", fail_with(query_error)),
        ):
            raise AssertionError("work failed")

    with pytest.raises(AssertionError, match="work failed") as error_info:
        fail_work()

    primary = error_info.value
    assert primary.__dict__["_streamcase_cleanup_failures"] == (
        ("streaming query", query_error),
        ("run directory", directory_error),
    )
    assert str(primary) == "work failed"
    assert primary.__notes__ == [
        "Streamcase cleanup failed for streaming query: OSError: query stop failed",
        "Streamcase cleanup failed for run directory: OSError: directory cleanup failed",
    ]
