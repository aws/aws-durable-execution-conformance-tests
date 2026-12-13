# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the command-line interface."""

from __future__ import annotations

import argparse
import json
import time
from threading import Barrier, Lock, get_ident
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pytest
import yaml

import aws_durable_execution_conformance_tests.app as app_module
from aws_durable_execution_conformance_tests.app import (
    _run_extension_validation,
    _status_for_result,
    _validate_descriptions,
    _validate_test_description,
    parse_args,
)
from aws_durable_execution_conformance_tests.clients import AwsClients
from aws_durable_execution_conformance_tests.config import (
    DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
    DEFAULT_MAX_WORKERS,
    DEFAULT_REGION,
)
from aws_durable_execution_conformance_tests.extensions import (
    ExtensionRegistry,
    RequirementCase,
    RequirementSuite,
)
from aws_durable_execution_conformance_tests.report import ReportStatus
from aws_durable_execution_conformance_tests.sam import InvocationResult, Invoker
from aws_durable_execution_conformance_tests.validate import DescriptionResult

if TYPE_CHECKING:
    from pathlib import Path

    from aws_durable_execution_conformance_tests.extensions import ValidationContext


def test_region_defaults_to_configured_region() -> None:
    args = parse_args(["--template", "template.yaml", "--language", "python"])

    assert args.region == DEFAULT_REGION


def test_load_requirement_metadata_reads_optional_flag(tmp_path: Path) -> None:
    path = tmp_path / "test-1.yaml"
    path.write_text("description: Optional capability\noptional: true\n", encoding="utf-8")
    suite = RequirementSuite(name="test", root=tmp_path)

    description, optional = app_module._load_requirement_metadata(RequirementCase("test-1", path, suite))

    assert description == "Optional capability"
    assert optional is True


def test_region_accepts_override() -> None:
    args = parse_args(
        [
            "--template",
            "template.yaml",
            "--language",
            "python",
            "--region",
            "eu-west-1",
        ]
    )

    assert args.region == "eu-west-1"


def test_suite_defaults_to_all() -> None:
    args = parse_args(["--template", "template.yaml", "--language", "python"])

    assert args.suite == ["all"]


def test_log_poll_timeout_defaults_to_configured_value() -> None:
    args = parse_args(["--template", "template.yaml", "--language", "python"])

    assert args.log_poll_timeout == DEFAULT_LOG_POLL_TIMEOUT_SECONDS


def test_log_poll_timeout_accepts_positive_override() -> None:
    args = parse_args(["--template", "template.yaml", "--language", "python", "--log-poll-timeout", "45"])

    assert args.log_poll_timeout == 45


@pytest.mark.parametrize("value", ["0", "-1", "1.5", "invalid"])
def test_log_poll_timeout_rejects_invalid_values(value: str) -> None:
    with pytest.raises(SystemExit) as exc:
        parse_args(["--template", "template.yaml", "--language", "python", "--log-poll-timeout", value])

    assert exc.value.code == 2


def test_suite_accepts_discovered_suite() -> None:
    args = parse_args(
        [
            "--template",
            "template.yaml",
            "--language",
            "python",
            "--suite",
            "step",
        ]
    )

    assert args.suite == ["step"]


def test_max_workers_defaults_to_configured_value() -> None:
    args = parse_args(["--template", "template.yaml", "--language", "python"])

    assert args.max_workers == DEFAULT_MAX_WORKERS


def test_max_workers_accepts_positive_override() -> None:
    args = parse_args(
        [
            "--template",
            "template.yaml",
            "--language",
            "python",
            "--max-workers",
            "2",
        ]
    )

    assert args.max_workers == 2


def test_max_workers_rejects_non_positive_values() -> None:
    with pytest.raises(SystemExit):
        parse_args(
            [
                "--template",
                "template.yaml",
                "--language",
                "python",
                "--max-workers",
                "0",
            ]
        )


def test_cleanup_enabled_by_default() -> None:
    args = parse_args(["--template", "template.yaml", "--language", "python"])

    assert args.cleanup is True


def test_cleanup_can_be_disabled() -> None:
    args = parse_args(
        [
            "--template",
            "template.yaml",
            "--language",
            "python",
            "--no-cleanup",
        ]
    )

    assert args.cleanup is False


def test_cleanup_explicit_enable() -> None:
    args = parse_args(
        [
            "--template",
            "template.yaml",
            "--language",
            "python",
            "--cleanup",
        ]
    )

    assert args.cleanup is True


def test_parameter_overrides_accept_repeated_key_value_pairs() -> None:
    args = parse_args(
        [
            "--template",
            "template.yaml",
            "--language",
            "python",
            "--parameter-overrides",
            "LambdaExecutionRoleArn=arn:aws:iam::123456789012:role/lambda",
            "OptionalValue=",
        ]
    )

    assert args.parameter_overrides == [
        ("LambdaExecutionRoleArn", "arn:aws:iam::123456789012:role/lambda"),
        ("OptionalValue", ""),
    ]


def test_parameter_overrides_reject_invalid_values() -> None:
    with pytest.raises(SystemExit):
        parse_args(
            [
                "--template",
                "template.yaml",
                "--language",
                "python",
                "--parameter-overrides",
                "MissingEquals",
            ]
        )


def test_extension_hook_failure_uses_core_description_result(tmp_path: Path) -> None:
    requirement = tmp_path / "otel-1.yaml"
    requirement.write_text("description: telemetry\n", encoding="utf-8")
    received: list[ValidationContext] = []

    def _hook(context: ValidationContext) -> list[str]:
        received.append(context)
        return ["trace was not correlated"]

    result = _run_extension_validation(
        result=DescriptionResult(
            description_id="otel-1",
            function_name="TelemetrySuccess",
            passed=True,
            placeholders={"STEP1": "step-id"},
            execution_arn="arn:test",
            invocation_started_at_ms=1,
            invocation_finished_at_ms=2,
            execution_history={"Events": []},
        ),
        hook=_hook,
        requirement_path=requirement,
        args=argparse.Namespace(
            region="us-west-2",
            language="python",
            history_dir=str(tmp_path),
        ),
        aws_clients=AwsClients(
            {
                "lambda": object(),
                "cloudformation": object(),
                "logs": object(),
            }
        ),
    )

    assert result.passed is False
    assert result.errors == ["trace was not correlated"]
    assert received[0].execution_arn == "arn:test"
    assert received[0].placeholders == {
        "STEP1": "step-id",
        "EXECUTION_ARN": "arn:test",
    }


def test_validates_descriptions_concurrently_and_preserves_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    suite = RequirementSuite(name="test", root=tmp_path)
    requirements: dict[str, RequirementCase] = {}
    for description_id in ("test-1", "test-2"):
        path = tmp_path / f"{description_id}.yaml"
        path.write_text("description: test\n", encoding="utf-8")
        requirements[description_id] = RequirementCase(description_id, path, suite)

    barrier = Barrier(2)
    lock = Lock()
    active = 0
    max_active = 0
    completion_order: list[str] = []
    validation_thread_ids: list[int] = []
    received_clients: list[AwsClients] = []
    received_timeouts: list[float] = []
    aws_clients = AwsClients(
        {
            "lambda": object(),
            "cloudformation": object(),
            "logs": object(),
        }
    )

    def _validate_description(
        function_name: str,
        description_id: str,
        test_file: str,
        invoker: Invoker,
        tmp_dir: str,
        region: str,
        aws_clients: AwsClients,
        output_dir: str | None = None,
        log_poll_timeout_seconds: float = DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
    ) -> DescriptionResult:
        del test_file, invoker, tmp_dir, region, output_dir
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
            validation_thread_ids.append(get_ident())
            received_clients.append(aws_clients)
            received_timeouts.append(log_poll_timeout_seconds)
        barrier.wait(timeout=1)
        if description_id == "test-1":
            time.sleep(0.02)
        with lock:
            active -= 1
            completion_order.append(description_id)
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=True,
        )

    monkeypatch.setattr(app_module, "validate_description", _validate_description)

    main_thread_id = get_ident()
    results = _validate_descriptions(
        [("Function1", "test-1"), ("Function2", "test-2")],
        requirements=requirements,
        invoker=Invoker(stack_name="test-stack"),
        tmp_dir=str(tmp_path),
        args=parse_args(
            [
                "--template",
                "template.yaml",
                "--language",
                "python",
                "--history-dir",
                str(tmp_path),
                "--max-workers",
                "2",
                "--log-poll-timeout",
                "45",
            ]
        ),
        aws_clients=aws_clients,
    )

    assert max_active == 2
    assert completion_order == ["test-2", "test-1"]
    assert [result.description_id for result in results] == ["test-1", "test-2"]
    assert all(thread_id != main_thread_id for thread_id in validation_thread_ids)
    assert received_clients == [aws_clients, aws_clients]
    assert received_timeouts == [45, 45]


@pytest.mark.parametrize(
    ("passed", "optional", "expected"),
    [
        (True, False, ReportStatus.PASSED),
        (True, True, ReportStatus.PASSED),
        (False, False, ReportStatus.FAILED),
        (False, True, ReportStatus.OPTIONAL_FAILED),
    ],
)
def test_status_for_result(passed: bool, optional: bool, expected: ReportStatus) -> None:
    result = DescriptionResult(
        description_id="test-1",
        function_name="TestFunction",
        passed=passed,
        optional=optional,
    )

    assert _status_for_result(result) is expected


class _ExecutionHistoryClient:
    def __init__(self, task_ids: list[str]) -> None:
        self._task_ids = iter(task_ids)

    def get_durable_execution_history(self, **_kwargs: object) -> dict:
        return {"Events": [{"EventId": 2, "EventType": "ContextStarted", "Id": next(self._task_ids)}]}


def test_multi_execution_optional_failure_reports_optional_failed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    requirement = tmp_path / "test-1.yaml"
    requirement.write_text(
        yaml.safe_dump(
            {
                "optional": True,
                "Executions": [
                    {
                        "ExpectedExecutionHistory": [
                            {"EventId": 2, "EventType": "ContextStarted", "Id": "${TASK}"},
                        ],
                    },
                    {
                        "ExpectedExecutionHistory": [
                            {"EventId": 2, "EventType": "ContextStarted", "Id": "${TASK}"},
                        ],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    suite = RequirementSuite(name="test", root=tmp_path)
    requirements = {"test-1": RequirementCase("test-1", requirement, suite)}
    invoker = Invoker(stack_name="test-stack")
    invocations = [
        InvocationResult(
            success=True,
            command="invoke",
            output=json.dumps({"DurableExecutionArn": arn}),
            stderr="",
            function_name="TestFunction",
        )
        for arn in ("arn:one", "arn:two")
    ]
    monkeypatch.setattr(invoker, "invoke", Mock(side_effect=invocations))

    result = _validate_test_description(
        "TestFunction",
        "test-1",
        requirements=requirements,
        invoker=invoker,
        tmp_dir=str(tmp_path),
        args=argparse.Namespace(
            region="us-west-2",
            language="python",
            history_dir=str(tmp_path / "history"),
            log_poll_timeout=DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
        ),
        aws_clients=AwsClients({"lambda": _ExecutionHistoryClient(["task-1", "task-2"])}),
    )

    assert result.passed is False
    assert result.optional is True
    assert _status_for_result(result) is ReportStatus.OPTIONAL_FAILED


def test_multi_execution_requirement_with_validation_hook_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    requirement = tmp_path / "test-1.yaml"
    requirement.write_text(
        yaml.safe_dump({"Executions": [{"Input": {"order": "first"}}, {"Input": {"order": "second"}}]}),
        encoding="utf-8",
    )
    hook = Mock(return_value=[])
    suite = RequirementSuite(name="test", root=tmp_path, validation_hook=hook)
    requirements = {"test-1": RequirementCase("test-1", requirement, suite)}
    invoker = Invoker(stack_name="test-stack")
    invoke = Mock()
    monkeypatch.setattr(invoker, "invoke", invoke)

    result = _validate_test_description(
        "TestFunction",
        "test-1",
        requirements=requirements,
        invoker=invoker,
        tmp_dir=str(tmp_path),
        args=argparse.Namespace(
            region="us-west-2",
            language="python",
            history_dir=str(tmp_path / "history"),
            log_poll_timeout=DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
        ),
        aws_clients=AwsClients({"lambda": object()}),
    )

    assert result.passed is False
    assert "Executions" in result.errors[0]
    assert "validation hook" in result.errors[0]
    invoke.assert_not_called()
    hook.assert_not_called()


@pytest.mark.parametrize(
    ("actual_id", "optional", "fail_on", "expected_status", "expected_exit"),
    [
        ("task-1", False, "failed", "PASSED", 0),
        ("other", False, "failed", "FAILED", 1),
        ("other", True, "failed", "OPTIONAL_FAILED", 0),
        ("task-1", False, "failed+uncovered", "PASSED", 1),
    ],
)
def test_multi_execution_report_integration(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    actual_id: str,
    optional: bool,
    fail_on: str,
    expected_status: str,
    expected_exit: int,
) -> None:
    requirements_dir = tmp_path / "requirements"
    requirements_dir.mkdir()
    expected_history = [{"EventId": 2, "EventType": "ContextStarted", "Id": "task-1"}]
    for description_id in ("test-1", "test-2", "test-3"):
        requirement: dict[str, Any] = {
            "description": f"Requirement {description_id}",
            "Executions": [
                {"ExpectedExecutionHistory": expected_history},
                {"ExpectedExecutionHistory": expected_history},
            ],
        }
        if description_id == "test-1":
            requirement["optional"] = optional
        (requirements_dir / f"{description_id}.yaml").write_text(
            yaml.safe_dump(requirement),
            encoding="utf-8",
        )

    template = tmp_path / "template.yaml"
    template.write_text(
        yaml.safe_dump(
            {
                "Resources": {
                    "TestFunction": {
                        "Type": "AWS::Serverless::Function",
                        "TestingMetadata": {
                            "TestDescription": ["test-1"],
                            "NotImplemented": [
                                {"id": "test-2", "reason": "declared gap"},
                            ],
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    suite = RequirementSuite(name="test", root=requirements_dir)
    registry = ExtensionRegistry(extensions=(), suites={"test": suite})
    args = parse_args(
        [
            "--template",
            str(template),
            "--language",
            "python",
            "--history-dir",
            str(tmp_path / "history"),
            "--report",
            "json",
            "--report-file",
            str(tmp_path / "report"),
            "--fail-on",
            fail_on,
        ],
        extension_registry=registry,
    )
    lambda_client = _ExecutionHistoryClient([actual_id, actual_id])
    monkeypatch.setattr(
        AwsClients,
        "create",
        Mock(
            return_value=AwsClients(
                {
                    "lambda": lambda_client,
                    "cloudformation": object(),
                    "logs": object(),
                }
            )
        ),
    )
    invocations = [
        InvocationResult(
            success=True,
            command="invoke",
            output=json.dumps({"DurableExecutionArn": arn}),
            stderr="",
            function_name="TestFunction",
        )
        for arn in ("arn:one", "arn:two")
    ]
    monkeypatch.setattr(Invoker, "invoke", Mock(side_effect=invocations))

    with pytest.raises(SystemExit) as exc:
        app_module._deploy_validate_report(
            args,
            Mock(),
            "test-stack",
            str(template),
            time.monotonic(),
            "2026-01-01T00:00:00+00:00",
        )

    assert exc.value.code == expected_exit
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    statuses = {entry["id"]: entry["status"] for entry in report["results"]}
    assert statuses == {
        "test-1": expected_status,
        "test-2": "NOT_IMPLEMENTED",
        "test-3": "UNCOVERED",
    }
