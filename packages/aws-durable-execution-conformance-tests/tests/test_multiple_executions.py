# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Cross-run validation for requirements that declare several executions."""

from __future__ import annotations

import json
from copy import deepcopy
from typing import TYPE_CHECKING, Any, ClassVar
from unittest.mock import Mock

import pytest
import yaml

from aws_durable_execution_conformance_tests.clients import AwsClients
from aws_durable_execution_conformance_tests.sam import InvocationResult, Invoker
from aws_durable_execution_conformance_tests.validate import (
    AsyncValidationResult,
    DescriptionResult,
    _execution_artifact_stem,
    validate_description,
)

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


_ALLOWED_EXECUTION_KEYS = (
    "AsyncInvoke, AsyncConfig, CallbackActions, ExpectedExecutionHistory, ExpectedLogs, ExpectedResult, Input"
)


def _write_requirement(tmp_path: Path, data: dict[str, Any], name: str = "test-1.yaml") -> Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def _validate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    requirement: Path,
    histories: dict[str, dict[str, Any]],
    description_id: str | None = None,
) -> tuple[DescriptionResult, Invoker]:
    invoker = Invoker(stack_name="test-stack")
    invoke = Mock(side_effect=[_invocation("arn:one"), _invocation("arn:two")])
    monkeypatch.setattr(invoker, "invoke", invoke)
    result = validate_description(
        function_name="TestFunction",
        description_id=description_id or requirement.stem,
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
    assert json.loads((tmp_path / "test-1" / "execution-1_event.json").read_text()) == {"Input": {"order": "first"}}
    assert json.loads((tmp_path / "test-1" / "execution-2_event.json").read_text()) == {"Input": {"order": "second"}}
    assert json.loads((tmp_path / "history" / "test-1" / "execution-1.json").read_text()) == histories["arn:one"]
    assert json.loads((tmp_path / "history" / "test-1" / "execution-2.json").read_text()) == histories["arn:two"]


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
    assert not (tmp_path / "history" / "test-1").exists()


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
    assert json.loads((tmp_path / "test-1" / "execution-1_event.json").read_text()) == {"Input": {"inherited": False}}
    assert json.loads((tmp_path / "test-1" / "execution-2_event.json").read_text()) == {"Input": {"inherited": True}}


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


@pytest.mark.parametrize(
    ("entry", "bad_key", "requirement_level"),
    [
        ({"Variables": {"RUN_ID": "value"}}, "Variables", True),
        ({"optional": True}, "optional", True),
        ({"ExpectedHistory": []}, "ExpectedHistory", False),
    ],
)
def test_execution_entry_with_unsupported_key_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    entry: dict[str, Any],
    bad_key: str,
    requirement_level: bool,
) -> None:
    requirement = _write_requirement(tmp_path, {"Executions": [entry]})

    result, invoker = _validate(monkeypatch, tmp_path, requirement, {})

    expected = f"Executions[0] has unsupported key {bad_key!r}. Allowed keys: {_ALLOWED_EXECUTION_KEYS}."
    if requirement_level:
        expected += " Variables and optional belong at the requirement level."
    assert not result.passed
    assert result.errors == [expected]
    invoker.invoke.assert_not_called()


def test_execution_entry_with_supported_keys_passes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    histories = {"arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]}}
    requirement = _write_requirement(
        tmp_path,
        {
            "Executions": [
                {
                    "Input": {"order": "first"},
                    "ExpectedExecutionHistory": _expected_history(),
                }
            ],
        },
    )

    result, invoker = _validate(monkeypatch, tmp_path, requirement, histories)

    assert result.passed, result.errors
    assert invoker.invoke.call_count == 1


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


def test_multi_execution_artifacts_cannot_collide_with_single_execution_ids(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    multi_histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "multi-1"}]},
        "arn:two": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "multi-2"}]},
    }
    single_histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "single"}]},
    }
    multi = _write_requirement(
        tmp_path,
        {
            "Executions": [
                {
                    "ExpectedExecutionHistory": [
                        {"EventId": 2, "EventType": "ContextStarted", "Id": "multi-1"},
                    ],
                },
                {
                    "ExpectedExecutionHistory": [
                        {"EventId": 2, "EventType": "ContextStarted", "Id": "multi-2"},
                    ],
                },
            ],
        },
        name="a.yaml",
    )
    single = _write_requirement(
        tmp_path,
        {
            "ExpectedExecutionHistory": [
                {"EventId": 2, "EventType": "ContextStarted", "Id": "single"},
            ],
        },
        name="a-execution-1.yaml",
    )

    multi_result, _ = _validate(monkeypatch, tmp_path, multi, multi_histories)
    single_result, _ = _validate(monkeypatch, tmp_path, single, single_histories)

    assert multi_result.passed, multi_result.errors
    assert single_result.passed, single_result.errors
    assert _execution_artifact_stem("a", 1, 2) == "a/execution-1"
    assert _execution_artifact_stem("a-execution-1", 1, 1) == "a-execution-1"
    assert (tmp_path / "a" / "execution-1_event.json").is_file()
    assert (tmp_path / "a" / "execution-2_event.json").is_file()
    assert (tmp_path / "a-execution-1_event.json").is_file()
    assert json.loads((tmp_path / "history" / "a" / "execution-1.json").read_text()) == multi_histories["arn:one"]
    assert json.loads((tmp_path / "history" / "a" / "execution-2.json").read_text()) == multi_histories["arn:two"]
    assert json.loads((tmp_path / "history" / "a-execution-1.json").read_text()) == single_histories["arn:one"]


def test_variables_resolve_once_for_all_executions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    generated: list[int] = []

    def _fake_random_string(length: int) -> str:
        generated.append(length)
        return "run-id"

    monkeypatch.setattr(
        "aws_durable_execution_conformance_tests.variables._generate_random_string",
        _fake_random_string,
    )
    histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "run-id"}]},
        "arn:two": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "run-id"}]},
    }
    expected = [{"EventId": 2, "EventType": "ContextStarted", "Id": "run-id"}]
    requirement = _write_requirement(
        tmp_path,
        {
            "Variables": {"RUN_ID": "${GEN_STR:8}"},
            "Executions": [
                {"Input": {"runId": "${RUN_ID}"}, "ExpectedExecutionHistory": expected},
                {"Input": {"runId": "${RUN_ID}"}, "ExpectedExecutionHistory": expected},
            ],
        },
    )

    result, _ = _validate(monkeypatch, tmp_path, requirement, histories)

    assert result.passed, result.errors
    assert generated == [8]
    assert result.placeholders["RUN_ID"] == "run-id"
    assert json.loads((tmp_path / "test-1" / "execution-1_event.json").read_text()) == {"Input": {"runId": "run-id"}}
    assert json.loads((tmp_path / "test-1" / "execution-2_event.json").read_text()) == {"Input": {"runId": "run-id"}}


def test_failed_execution_does_not_stop_later_executions(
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
                {
                    "ExpectedExecutionHistory": [
                        {"EventId": 2, "EventType": "ContextStarted", "Id": "expected-one"},
                    ],
                },
                {
                    "ExpectedExecutionHistory": [
                        {"EventId": 2, "EventType": "ContextStarted", "Id": "expected-two"},
                    ],
                },
            ],
        },
    )

    result, invoker = _validate(monkeypatch, tmp_path, requirement, histories)

    assert not result.passed
    assert invoker.invoke.call_count == 2
    assert len(result.errors) == 2
    assert result.errors[0].startswith("Execution 1:")
    assert "expected-one" in result.errors[0]
    assert result.errors[1].startswith("Execution 2:")
    assert "expected-two" in result.errors[1]


class _RecordingPollingValidator:
    calls: ClassVar[list[dict[str, Any]]] = []

    def __init__(self, *, lambda_client: Any, config: Any = None, context: Any = None) -> None:
        del lambda_client, config, context

    def validate(
        self,
        *,
        execution_arn: str,
        expected_events: list[dict[str, Any]],
        expected_result: dict[str, Any] | None,
        callback_actions: list[Any] | None = None,
    ) -> AsyncValidationResult:
        del expected_events, expected_result
        type(self).calls.append(
            {
                "execution_arn": execution_arn,
                "callback_actions": list(callback_actions or []),
            }
        )
        return AsyncValidationResult(
            passed=True,
            execution_history={"ExecutionStatus": "SUCCEEDED", "Events": []},
        )


def test_each_execution_uses_its_own_callback_actions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _RecordingPollingValidator.calls = []
    monkeypatch.setattr(
        "aws_durable_execution_conformance_tests.validate.PollingValidator",
        _RecordingPollingValidator,
    )
    requirement = _write_requirement(
        tmp_path,
        {
            "Executions": [
                {
                    "AsyncInvoke": True,
                    "AsyncConfig": {"PollIntervalSeconds": 0},
                    "CallbackActions": [
                        {"CallbackName": "first-callback", "Operation": "success"},
                    ],
                },
                {
                    "AsyncInvoke": True,
                    "AsyncConfig": {"PollIntervalSeconds": 0},
                    "CallbackActions": [
                        {"CallbackName": "second-callback", "Operation": "failure"},
                    ],
                },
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
        aws_clients=AwsClients({"lambda": _HistoryClient({})}),
        output_dir=str(tmp_path / "history"),
    )

    assert result.passed, result.errors
    assert invoke_async.call_count == 2
    calls = _RecordingPollingValidator.calls
    assert [call["execution_arn"] for call in calls] == ["arn:one", "arn:two"]
    assert [(action.callback_name, action.operation) for action in calls[0]["callback_actions"]] == [
        ("first-callback", "success"),
    ]
    assert [(action.callback_name, action.operation) for action in calls[1]["callback_actions"]] == [
        ("second-callback", "failure"),
    ]


def test_mixed_sync_and_async_executions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _RecordingPollingValidator.calls = []
    monkeypatch.setattr(
        "aws_durable_execution_conformance_tests.validate.PollingValidator",
        _RecordingPollingValidator,
    )
    histories = {
        "arn:one": {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]},
    }
    requirement = _write_requirement(
        tmp_path,
        {
            "Executions": [
                {
                    "Input": {"mode": "sync"},
                    "ExpectedExecutionHistory": [
                        {"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"},
                    ],
                },
                {
                    "AsyncInvoke": True,
                    "AsyncConfig": {"PollIntervalSeconds": 0},
                    "Input": {"mode": "async"},
                },
            ],
        },
    )
    invoker = Invoker(stack_name="test-stack")
    invoke = Mock(return_value=_invocation("arn:one"))
    invoke_async = Mock(return_value=_invocation("arn:two"))
    monkeypatch.setattr(invoker, "invoke", invoke)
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
    assert invoke.call_count == 1
    assert invoke_async.call_count == 1
    assert json.loads((tmp_path / "test-1" / "execution-1_event.json").read_text()) == {"Input": {"mode": "sync"}}
    assert json.loads((tmp_path / "test-1" / "execution-2_event.json").read_text()) == {"Input": {"mode": "async"}}
    assert (tmp_path / "history" / "test-1" / "execution-1.json").is_file()
    assert (tmp_path / "history" / "test-1" / "execution-2.json").is_file()
