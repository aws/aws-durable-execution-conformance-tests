# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Cross-run validation for requirements that declare several executions."""

from __future__ import annotations

import json
from copy import deepcopy
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pytest
import yaml

from aws_durable_execution_conformance_tests.clients import AwsClients
from aws_durable_execution_conformance_tests.sam import InvocationResult, Invoker
from aws_durable_execution_conformance_tests.validate import DescriptionResult, validate_description

if TYPE_CHECKING:
    from pathlib import Path


class _HistoryClient:
    def __init__(self, histories: dict[str, dict[str, Any]]) -> None:
        self._histories = histories

    def get_durable_execution_history(self, *, DurableExecutionArn: str, **_kwargs: Any) -> dict[str, Any]:
        return deepcopy(self._histories[DurableExecutionArn])

    def get_durable_execution(self, *, DurableExecutionArn: str, **_kwargs: Any) -> dict[str, Any]:
        return {"Status": "SUCCEEDED"}


def _invocation(arn: str) -> InvocationResult:
    return InvocationResult(
        success=True,
        command="invoke",
        output=json.dumps({"DurableExecutionArn": arn}),
        stderr="",
        function_name="TestFunction",
    )


def _expected_history() -> list[dict[str, Any]]:
    return [{"EventId": 2, "EventType": "ContextStarted", "Id": "${TASK}"}]


def _write_requirement(tmp_path: Path, data: dict[str, Any]) -> Path:
    path = tmp_path / "test-1.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def _validate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    requirement: Path,
    histories: dict[str, dict[str, Any]],
) -> tuple[DescriptionResult, Invoker]:
    invoker = Invoker(stack_name="test-stack")
    invoke = Mock(side_effect=[_invocation("arn:one"), _invocation("arn:two")])
    monkeypatch.setattr(invoker, "invoke", invoke)
    result = validate_description(
        function_name="TestFunction",
        description_id="test-1",
        test_file=str(requirement),
        invoker=invoker,
        tmp_dir=str(tmp_path),
        region="us-west-2",
        aws_clients=AwsClients({"lambda": _HistoryClient(histories)}),
        output_dir=str(tmp_path / "history"),
    )
    return result, invoker


def test_two_executions_with_equal_placeholders_pass(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
        "arn:two": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
    }
    requirement = _write_requirement(
        tmp_path,
        {
            "Executions": [
                {"Input": {"order": "first"}, "ExpectedExecutionHistory": _expected_history()},
                {"Input": {"order": "second"}, "ExpectedExecutionHistory": _expected_history()},
            ],
        },
    )

    result, invoker = _validate(monkeypatch, tmp_path, requirement, histories)

    assert result.passed, result.errors
    assert result.errors == []
    assert result.placeholders == {"TASK": "task-1"}
    assert invoker.invoke.call_count == 2
    assert json.loads((tmp_path / "test-1-execution-1_event.json").read_text()) == {"Input": {"order": "first"}}
    assert json.loads((tmp_path / "test-1-execution-2_event.json").read_text()) == {"Input": {"order": "second"}}
    assert json.loads((tmp_path / "history" / "test-1-execution-1.json").read_text()) == histories["arn:one"]
    assert json.loads((tmp_path / "history" / "test-1-execution-2.json").read_text()) == histories["arn:two"]


def test_two_executions_with_different_placeholders_fail(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
        "arn:two": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-2"}]},
    }
    requirement = _write_requirement(
        tmp_path,
        {
            "Executions": [
                {"ExpectedExecutionHistory": _expected_history()},
                {"ExpectedExecutionHistory": _expected_history()},
            ],
        },
    )

    result, _ = _validate(monkeypatch, tmp_path, requirement, histories)

    assert not result.passed
    assert result.errors == [
        "Execution 2: Event[EventId=2].Id: placeholder ${TASK} was previously bound to 'task-1', but got 'task-2'"
    ]


def test_single_execution_requirement_keeps_existing_files(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {"arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]}}
    requirement = _write_requirement(
        tmp_path,
        {
            "Input": {"value": "test"},
            "ExpectedExecutionHistory": _expected_history(),
        },
    )

    result, invoker = _validate(monkeypatch, tmp_path, requirement, histories)

    assert result.passed, result.errors
    assert invoker.invoke.call_count == 1
    assert json.loads((tmp_path / "test-1_event.json").read_text()) == {"Input": {"value": "test"}}
    assert json.loads((tmp_path / "history" / "test-1.json").read_text()) == histories["arn:one"]
    assert not (tmp_path / "history" / "test-1-execution-1.json").exists()


def test_execution_entries_inherit_and_override_top_level_fields(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
        "arn:two": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
    }
    requirement = _write_requirement(
        tmp_path,
        {
            "Input": {"inherited": True},
            "ExpectedExecutionHistory": _expected_history(),
            "Executions": [
                {"Input": {"inherited": False}},
                {},
            ],
        },
    )

    result, _ = _validate(monkeypatch, tmp_path, requirement, histories)

    assert result.passed, result.errors
    assert json.loads((tmp_path / "test-1-execution-1_event.json").read_text()) == {"Input": {"inherited": False}}
    assert json.loads((tmp_path / "test-1-execution-2_event.json").read_text()) == {"Input": {"inherited": True}}


@pytest.mark.parametrize("executions", [None, [], "invalid", [1]])
def test_invalid_executions_fail_without_invoking(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    executions: Any,
) -> None:
    requirement = _write_requirement(tmp_path, {"Executions": executions})
    invoker = Invoker(stack_name="test-stack")
    invoke = Mock()
    monkeypatch.setattr(invoker, "invoke", invoke)

    result = validate_description(
        function_name="TestFunction",
        description_id="test-1",
        test_file=str(requirement),
        invoker=invoker,
        tmp_dir=str(tmp_path),
        region="us-west-2",
        aws_clients=AwsClients({"lambda": _HistoryClient({})}),
        output_dir=str(tmp_path / "history"),
    )

    assert not result.passed
    assert "Executions" in result.errors[0]
    invoke.assert_not_called()


def test_optional_multi_execution_failure_stays_optional(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
        "arn:two": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-2"}]},
    }
    requirement = _write_requirement(
        tmp_path,
        {
            "optional": True,
            "Executions": [
                {"ExpectedExecutionHistory": _expected_history()},
                {"ExpectedExecutionHistory": _expected_history()},
            ],
        },
    )

    result, _ = _validate(monkeypatch, tmp_path, requirement, histories)

    assert not result.passed
    assert result.optional is True


def test_async_executions_share_placeholder_scope(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {
        "arn:one": {
            "ExecutionStatus": "SUCCEEDED",
            "Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}],
        },
        "arn:two": {
            "ExecutionStatus": "SUCCEEDED",
            "Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}],
        },
    }
    requirement = _write_requirement(
        tmp_path,
        {
            "AsyncInvoke": True,
            "AsyncConfig": {"PollIntervalSeconds": 0},
            "Executions": [
                {"Input": {"order": "first"}, "ExpectedExecutionHistory": _expected_history()},
                {"Input": {"order": "second"}, "ExpectedExecutionHistory": _expected_history()},
            ],
        },
    )
    invoker = Invoker(stack_name="test-stack")
    invoke_async = Mock(side_effect=[_invocation("arn:one"), _invocation("arn:two")])
    monkeypatch.setattr(invoker, "invoke_async", invoke_async)

    result = validate_description(
        function_name="TestFunction",
        description_id="test-1",
        test_file=str(requirement),
        invoker=invoker,
        tmp_dir=str(tmp_path),
        region="us-west-2",
        aws_clients=AwsClients({"lambda": _HistoryClient(histories)}),
        output_dir=str(tmp_path / "history"),
    )

    assert result.passed, result.errors
    assert result.placeholders == {"TASK": "task-1"}
    assert invoke_async.call_count == 2
