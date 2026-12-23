# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the SAM cleanup helper."""

from __future__ import annotations

import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock
from typing import TYPE_CHECKING

import pytest
from botocore.exceptions import BotoCoreError, ClientError

from aws_durable_execution_conformance_tests import sam
from aws_durable_execution_conformance_tests.sam import Deployer, delete_stack

if TYPE_CHECKING:
    from pathlib import Path


def test_delete_stack_returns_true_on_success(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, object] = {}

    class _FakeClient:
        def delete_stack(self, **kwargs: object) -> None:
            calls.update(kwargs)

    def _fake_boto3_client(service: str, region_name: str | None = None) -> _FakeClient:
        calls["service"] = service
        calls["region_name"] = region_name
        return _FakeClient()

    monkeypatch.setattr(sam.boto3, "client", _fake_boto3_client)

    assert delete_stack("my-stack", "us-west-2") is True
    assert calls["service"] == "cloudformation"
    assert calls["region_name"] == "us-west-2"
    assert calls["StackName"] == "my-stack"


def test_delete_stack_is_best_effort_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeClient:
        def delete_stack(self, **_kwargs: object) -> None:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "DeleteStack")

    monkeypatch.setattr(sam.boto3, "client", lambda *_a, **_k: _FakeClient())

    # Never raises; returns False so the caller can note the best-effort miss.
    assert delete_stack("my-stack", "us-west-2") is False


def test_deploy_passes_but_redacts_secret_parameters(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    template = tmp_path / "template.yaml"
    template.write_text("Resources: {}\n", encoding="utf-8")
    commands: list[list[str]] = []

    def _run(command: list[str]) -> subprocess.CompletedProcess:
        commands.append(command)
        output = "deployed header-secret" if "deploy" in command else "built"
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")

    monkeypatch.setattr(sam.SamExecutor, "run", _run)
    deployer = Deployer(str(template), build_dir=str(tmp_path / "build"))
    deployer.build()

    result = deployer.deploy(
        "stack",
        secret_parameter_overrides={"OtelExporterHeaders": "header-secret"},
    )

    assert "header-secret" in " ".join(commands[-1])
    assert "header-secret" not in result.command
    assert "header-secret" not in result.output
    assert "[REDACTED]" in result.command
    assert "[REDACTED]" in result.output


def test_sam_cli_error_limits_only_displayed_stdout() -> None:
    tail = "x" * 4000
    error = sam.SamCliError("sam deploy", 1, "failed", stdout=tail)
    assert str(error).endswith(f"SAM CLI stdout:\n{tail}")

    error = sam.SamCliError("sam deploy", 1, "failed", stdout="y" + tail)
    assert str(error) == f"SAM CLI command failed (exit code 1): failed\nSAM CLI stdout (last 4000 characters):\n{tail}"
    assert error.stdout == "y" + tail


@pytest.mark.parametrize("stderr", ["", "Stack update failed: stderr-secret"])
@pytest.mark.parametrize("long_output", [False, True])
def test_failed_deploy_preserves_redacted_stdout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stderr: str, long_output: bool
) -> None:
    template = tmp_path / "template.yaml"
    template.write_text("Resources: {}\n", encoding="utf-8")
    resource_failure = "CREATE_FAILED TestResource: access denied, stdout-secret"
    if long_output:
        resource_failure = "stdout-secret\n" + "event row\n" * 500 + resource_failure

    def run(command: list[str]) -> subprocess.CompletedProcess:
        if "build" in command:
            return subprocess.CompletedProcess(command, 0, stdout="built", stderr="")
        return subprocess.CompletedProcess(command, 2, stdout=resource_failure, stderr=stderr)

    monkeypatch.setattr(sam.SamExecutor, "run", run)
    deployer = Deployer(str(template), build_dir=str(tmp_path / "build"))
    deployer.build()
    with pytest.raises(sam.SamCliError) as raised:
        deployer.deploy("stack", secret_parameter_overrides={"One": "stdout-secret", "Two": "stderr-secret"})

    error = raised.value
    assert "CREATE_FAILED TestResource: access denied" in str(error)
    assert error.exit_code == 2
    assert error.stderr == stderr.replace("stderr-secret", "[REDACTED]")
    assert error.stdout == resource_failure.replace("stdout-secret", "[REDACTED]")
    for text in (str(error), repr(error), error.command, error.stderr, error.stdout):
        assert "stdout-secret" not in text
        assert "stderr-secret" not in text


@pytest.mark.parametrize("stream", ["stdout", "stderr"])
def test_deploy_noop_output_still_succeeds_and_is_redacted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stream: str
) -> None:
    template = tmp_path / "template.yaml"
    template.write_text("Resources: {}\n", encoding="utf-8")
    message = "No changes to deploy, stack is up to date: header-secret"

    def run(command: list[str]) -> subprocess.CompletedProcess:
        if "build" in command:
            return subprocess.CompletedProcess(command, 0, stdout="built", stderr="")
        return subprocess.CompletedProcess(
            command, 1, stdout=message if stream == "stdout" else "", stderr=message if stream == "stderr" else ""
        )

    monkeypatch.setattr(sam.SamExecutor, "run", run)
    deployer = Deployer(str(template), build_dir=str(tmp_path / "build"))
    deployer.build()
    result = deployer.deploy("stack", secret_parameter_overrides={"OtelExporterHeaders": "header-secret"})
    assert result.success
    assert result.output == message.replace("header-secret", "[REDACTED]")
    assert "header-secret" not in result.command


def test_sam_cli_error_preserves_legacy_arguments_and_message() -> None:
    error = sam.SamCliError("sam build", 2, "build failed")
    assert error.command == "sam build"
    assert error.exit_code == 2
    assert error.stderr == "build failed"
    assert str(error) == "SAM CLI command failed (exit code 2): build failed"


# region Invoker (direct boto3 invocation)


class _FakePayload:
    def __init__(self, body: bytes):
        self._body = body

    def read(self) -> bytes:
        return self._body


class _FakeCfnClient:
    """Fake CloudFormation client returning one Lambda resource page."""

    def __init__(self, resources: dict[str, str], page_delay_seconds: float = 0):
        self._resources = resources
        self._page_delay_seconds = page_delay_seconds
        self._list_lock = Lock()
        self.list_calls = 0

    def get_paginator(self, name: str) -> object:
        assert name == "list_stack_resources"
        outer = self

        class _Paginator:
            def paginate(self, **_kwargs: object) -> list[dict]:
                with outer._list_lock:
                    outer.list_calls += 1
                if outer._page_delay_seconds:
                    time.sleep(outer._page_delay_seconds)
                return [
                    {
                        "StackResourceSummaries": [
                            {
                                "ResourceType": "AWS::Lambda::Function",
                                "LogicalResourceId": logical,
                                "PhysicalResourceId": physical,
                            }
                            for logical, physical in outer._resources.items()
                        ]
                    }
                ]

        return _Paginator()


class _FakeLambdaClient:
    def __init__(self, response: dict):
        self._response = response
        self.invocations: list[dict] = []

    def invoke(self, **kwargs: object) -> dict:
        self.invocations.append(kwargs)
        return self._response


def _make_invoker(response: dict, resources: dict[str, str] | None = None) -> tuple:
    cfn = _FakeCfnClient(resources or {"StepBasic": "physical-step-basic"})
    lam = _FakeLambdaClient(response)
    invoker = sam.Invoker(stack_name="my-stack", region="us-west-2", lambda_client=lam, cfn_client=cfn)
    return invoker, lam, cfn


def test_invoke_output_is_sam_compatible_json_with_arn() -> None:
    response = {
        "StatusCode": 200,
        "DurableExecutionArn": "arn:aws:lambda:us-west-2:123:function:f:$LATEST/durable-execution/a/b",
        "ExecutedVersion": "$LATEST",
        "Payload": _FakePayload(b'"Hello, World!"'),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }
    invoker, lam, _cfn = _make_invoker(response)

    result = invoker.invoke("StepBasic")

    assert result.success is True
    assert lam.invocations[0]["FunctionName"] == "physical-step-basic"
    assert lam.invocations[0]["Qualifier"] == "$LATEST"
    assert lam.invocations[0]["InvocationType"] == "RequestResponse"
    output = json.loads(result.output)
    assert output["DurableExecutionArn"].endswith("/durable-execution/a/b")
    assert output["StatusCode"] == 200
    assert output["Payload"] == '"Hello, World!"'


def test_invoke_async_uses_event_type_and_returns_arn() -> None:
    response = {
        "StatusCode": 202,
        "DurableExecutionArn": "arn:aws:lambda:us-west-2:123:function:f:$LATEST/durable-execution/c/d",
        "Payload": _FakePayload(b""),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }
    invoker, lam, _cfn = _make_invoker(response)

    result = invoker.invoke_async("StepBasic")

    assert lam.invocations[0]["InvocationType"] == "Event"
    output = json.loads(result.output)
    assert output["DurableExecutionArn"].endswith("/durable-execution/c/d")
    assert output["Payload"] == ""


def test_invoke_falls_back_to_arn_header_when_field_missing() -> None:
    response = {
        "StatusCode": 200,
        "Payload": _FakePayload(b"{}"),
        "ResponseMetadata": {"HTTPHeaders": {"x-amz-durable-execution-arn": "arn:from-header"}},
    }
    invoker, _lam, _cfn = _make_invoker(response)

    output = json.loads(invoker.invoke("StepBasic").output)

    assert output["DurableExecutionArn"] == "arn:from-header"


def test_invoke_resolves_stack_once_and_caches() -> None:
    response = {
        "StatusCode": 200,
        "Payload": _FakePayload(b"{}"),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }
    invoker, _lam, cfn = _make_invoker(response)

    invoker.invoke("StepBasic")
    invoker.invoke("StepBasic")

    assert cfn.list_calls == 1


def test_invoke_resolves_stack_once_across_concurrent_invocations() -> None:
    resources = {f"Function{index}": f"physical-function-{index}" for index in range(4)}
    response = {
        "StatusCode": 200,
        "Payload": _FakePayload(b"{}"),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }
    cfn = _FakeCfnClient(resources, page_delay_seconds=0.02)
    lam = _FakeLambdaClient(response)
    invoker = sam.Invoker(
        stack_name="my-stack",
        region="us-west-2",
        lambda_client=lam,
        cfn_client=cfn,
    )
    barrier = Barrier(len(resources))

    def _invoke(function_name: str) -> None:
        barrier.wait(timeout=1)
        invoker.invoke(function_name)

    with ThreadPoolExecutor(max_workers=len(resources)) as executor:
        futures = [executor.submit(_invoke, function_name) for function_name in resources]
        for future in futures:
            future.result()

    assert cfn.list_calls == 1
    assert {call["FunctionName"] for call in lam.invocations} == set(resources.values())


def test_invoke_unknown_logical_id_raises_invoke_error() -> None:
    response = {"StatusCode": 200, "Payload": _FakePayload(b"{}"), "ResponseMetadata": {}}
    invoker, _lam, _cfn = _make_invoker(response)

    with pytest.raises(sam.InvokeError, match="no Lambda function"):
        invoker.invoke("DoesNotExist")


def test_invoke_client_error_wrapped_as_invoke_error() -> None:
    class _ErrLambdaClient:
        def invoke(self, **_kwargs: object) -> dict:
            raise ClientError(
                {"Error": {"Code": "TooManyRequestsException", "Message": "Rate exceeded"}},
                "Invoke",
            )

    cfn = _FakeCfnClient({"StepBasic": "physical-step-basic"})
    invoker = sam.Invoker(stack_name="my-stack", region="us-west-2", lambda_client=_ErrLambdaClient(), cfn_client=cfn)

    with pytest.raises(sam.InvokeError, match="Rate exceeded"):
        invoker.invoke("StepBasic")


def test_invoke_function_error_surfaces_in_output() -> None:
    response = {
        "StatusCode": 200,
        "FunctionError": "Unhandled",
        "Payload": _FakePayload(b'{"errorMessage": "boom", "errorType": "TypeError"}'),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }
    invoker, _lam, _cfn = _make_invoker(response)

    result = invoker.invoke("StepBasic")

    # Parity with `sam remote invoke`: a handler-side error is not an invoke
    # failure -- the error payload and FunctionError marker pass through for
    # the validator/diagnostics to interpret.
    assert result.success is True
    output = json.loads(result.output)
    assert output["FunctionError"] == "Unhandled"
    assert "boom" in output["Payload"]


def test_invoke_rejects_unsupported_parameters() -> None:
    response = {"StatusCode": 200, "Payload": _FakePayload(b"{}"), "ResponseMetadata": {}}
    invoker, _lam, _cfn = _make_invoker(response)

    with pytest.raises(sam.InvokeError, match="unsupported invoke parameter"):
        invoker.invoke("StepBasic", parameters=["ClientContext=abc"])


def test_invoke_payload_stream_error_wrapped_as_invoke_error() -> None:
    class _StreamError(BotoCoreError):
        fmt = "connection interrupted while reading payload"

    class _ExplodingPayload:
        def read(self) -> bytes:
            raise _StreamError

    response = {
        "StatusCode": 200,
        "Payload": _ExplodingPayload(),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }
    invoker, _lam, _cfn = _make_invoker(response)

    # A post-200 stream failure must surface as InvokeError so validate.py
    # records one failed requirement instead of aborting the whole run.
    with pytest.raises(sam.InvokeError, match="connection interrupted"):
        invoker.invoke("StepBasic")


def test_local_invoke_does_not_create_aws_clients(monkeypatch: pytest.MonkeyPatch) -> None:
    """local_invoke must work offline -- no boto3 client construction."""

    def _forbidden(*_a: object, **_k: object) -> object:
        raise AssertionError("boto3.client must not be called for local invocation")

    monkeypatch.setattr(sam.boto3, "client", _forbidden)

    def _run(command: list[str]) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(command, 0, stdout="Execution Summary", stderr="")

    monkeypatch.setattr(sam.SamExecutor, "run", _run)

    invoker = sam.Invoker(stack_name="unused", template_file="template.yaml")
    result = invoker.local_invoke("StepBasic")

    assert result.success is True


# endregion
