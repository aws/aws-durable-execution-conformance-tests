# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Validation logic for durable execution test descriptions.

Handles both synchronous and asynchronous invocation validation, including
execution history retrieval, event matching, and callback handling.
"""

from __future__ import annotations

import contextlib
import json
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from botocore.exceptions import BotoCoreError, ClientError

from aws_durable_execution_conformance_tests.callback import (
    CallbackAction,
    CallbackError,
    CallbackSender,
)
from aws_durable_execution_conformance_tests.clients import AwsClients
from aws_durable_execution_conformance_tests.cloudwatch import (
    CloudWatchLogRetriever,
    CloudWatchLogValidator,
)
from aws_durable_execution_conformance_tests.config import (
    DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
    OUTPUT_DIR,
    POLL_INTERVAL_SECONDS,
    POLL_NO_PROGRESS_TIMEOUT_SECONDS,
)
from aws_durable_execution_conformance_tests.history import (
    EventHistoryMatcher,
    get_regex_pattern,
    load_yaml_file,
)
from aws_durable_execution_conformance_tests.sam import (
    EventFileError,
    InvokeError,
    Invoker,
    SamCliError,
)
from aws_durable_execution_conformance_tests.variables import PlaceholderContext

# region Constants

_TERMINAL_STATUSES: frozenset[str] = frozenset(
    {
        "SUCCEEDED",
        "FAILED",
        "TIMED_OUT",
        "CANCELLED",
    }
)

_CALLBACK_CREATED_EVENT_TYPE: str = "CallbackStarted"
_WAIT_FOR_CALLBACK_SUBTYPE: str = "WaitForCallback"
_WAIT_FOR_CALLBACK_CHILD_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "CallbackStarted",
        "StepStarted",
        "StepSucceeded",
    }
)

# Fields that belong to one execution. A requirement with an ``Executions``
# list inherits these from the top level and lets each entry override them.
_EXECUTION_FIELDS: tuple[str, ...] = (
    "AsyncInvoke",
    "AsyncConfig",
    "CallbackActions",
    "ExpectedExecutionHistory",
    "ExpectedLogs",
    "ExpectedResult",
    "Input",
)


# endregion


# region Models


@dataclass(frozen=True)
class DescriptionResult:
    """Result of validating a single test description."""

    description_id: str
    function_name: str
    passed: bool
    optional: bool = False
    errors: list[str] = field(default_factory=list)
    placeholders: dict = field(default_factory=dict)
    execution_arn: str | None = None
    invocation_started_at_ms: int | None = None
    invocation_finished_at_ms: int | None = None
    execution_history: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class AsyncValidationConfig:
    """Configuration for async validation polling.

    Attributes:
        poll_interval_seconds: Seconds between each poll.
        no_progress_timeout_seconds: Seconds to wait with no new events
            before timing out.
    """

    poll_interval_seconds: float = POLL_INTERVAL_SECONDS
    no_progress_timeout_seconds: float = POLL_NO_PROGRESS_TIMEOUT_SECONDS

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AsyncValidationConfig:
        """Create config from a dictionary (e.g. from YAML).

        Args:
            data: Dictionary with optional polling configuration keys.

        Returns:
            A new AsyncValidationConfig instance.
        """
        return cls(
            poll_interval_seconds=float(data.get("PollIntervalSeconds", POLL_INTERVAL_SECONDS)),
            no_progress_timeout_seconds=float(
                data.get(
                    "NoProgressTimeoutSeconds",
                    POLL_NO_PROGRESS_TIMEOUT_SECONDS,
                )
            ),
        )


@dataclass(frozen=True)
class AsyncValidationResult:
    """Result of an async validation run.

    Attributes:
        passed: Whether all assertions passed.
        errors: List of error messages if validation failed.
        placeholders: Resolved placeholder values from event matching.
        callbacks_sent: Number of callbacks successfully sent.
        final_status: The execution status when polling stopped.
        event_count: Total number of events observed.
        execution_history: Last service history snapshot observed during polling.
    """

    passed: bool
    errors: list[str] = field(default_factory=list)
    placeholders: dict[str, Any] = field(default_factory=dict)
    callbacks_sent: int = 0
    final_status: str | None = None
    event_count: int = 0
    execution_history: dict[str, Any] = field(default_factory=dict)


# endregion


# region Template parsing


def _cfn_tag_constructor(loader: yaml.SafeLoader, tag_suffix: str, node: yaml.Node) -> dict:
    """Handle CloudFormation intrinsic function tags like !GetAtt, !Ref, !Sub, etc."""
    match node:
        case yaml.ScalarNode():
            return {tag_suffix: loader.construct_scalar(node)}
        case yaml.SequenceNode():
            return {tag_suffix: loader.construct_sequence(node)}
        case yaml.MappingNode():
            return {tag_suffix: loader.construct_mapping(node)}
        case _:
            return {tag_suffix: None}


class _CfnSafeLoader(yaml.SafeLoader):
    """Custom YAML loader that handles CloudFormation intrinsic function tags."""


_CfnSafeLoader.add_multi_constructor("!", _cfn_tag_constructor)


def load_cfn_template(template_path: str | Path) -> Any:
    """Load a CloudFormation or SAM template, keeping intrinsic tags as dicts.

    Use this helper instead of ``yaml.load(stream, Loader=_CfnSafeLoader)``.
    Security scanners (bandit B506, ruff S506) flag every ``yaml.load`` call
    whose loader is not literally ``yaml.SafeLoader``. They cannot see that
    ``_CfnSafeLoader`` subclasses ``yaml.SafeLoader``. So this helper builds
    the loader directly, and ruff S506 rejects new ``yaml.load`` calls in CI.
    """
    with open(template_path, encoding="utf-8") as f:
        loader = _CfnSafeLoader(f)
        try:
            return loader.get_single_data()
        finally:
            loader.dispose()


def parse_function_descriptions(template_path: str) -> list[tuple[str, str]]:
    """Parse template.yaml and return (function_name, description_id) pairs.

    Each AWS::Serverless::Function with a TestingMetadata.TestDescription field
    yields one tuple per description ID in the list.

    We use TestingMetadata (a custom top-level key on the resource) instead of
    Metadata to avoid conflicts with SAM CLI, which reserves Metadata for its
    own purposes (BuildMethod, BuildProperties, DockerTag, etc.).
    """
    template = load_cfn_template(template_path)

    results: list[tuple[str, str]] = []
    for name, resource in template.get("Resources", {}).items():
        if resource.get("Type") != "AWS::Serverless::Function":
            continue
        testing_metadata: dict = resource.get("TestingMetadata", {})
        description_ids: list = testing_metadata.get("TestDescription", [])
        results.extend((name, did) for did in description_ids)
    return results


def parse_not_implemented(template_path: str) -> dict[str, str]:
    """Parse declared intentional SDK gaps from a SAM template.

    A ``NotImplemented`` block declares requirement IDs this SDK's template
    intentionally does not satisfy, each with a human-readable reason. Put it
    under any function resource's ``TestingMetadata`` so the SAM template
    remains valid for deployment. The legacy top-level form is also parsed for
    compatibility, but CloudFormation rejects it. Each entry is a mapping
    ``{ id: <requirement id>, reason: <str> }``::

        Resources:
          ParallelBasic:
            Type: AWS::Serverless::Function
            TestingMetadata:
              NotImplemented:
                - id: "8-13"
                  reason: "toleratedFailurePercentage rejected at build() in this SDK"

    Args:
        template_path: Path to the SAM template file.

    Returns:
        Mapping of requirement ID -> reason. When an ID is declared more than
        once, the first reason wins. Empty when nothing is declared.
    """
    template = load_cfn_template(template_path)

    result: dict[str, str] = {}
    if not isinstance(template, dict):
        return result

    def _ingest(metadata: Any) -> None:
        if not isinstance(metadata, dict):
            return
        for entry in metadata.get("NotImplemented", []) or []:
            if not isinstance(entry, dict):
                continue
            description_id = entry.get("id")
            if not description_id or description_id in result:
                continue
            result[description_id] = str(entry.get("reason") or "")

    # Legacy top-level form, which is not valid for CloudFormation deployment.
    _ingest(template.get("TestingMetadata", {}))

    # Per-resource TestingMetadata blocks.
    for resource in template.get("Resources", {}).values():
        if isinstance(resource, dict):
            _ingest(resource.get("TestingMetadata", {}))

    return result


def discover_test_files(
    tests_dir: str | Path,
    suite: str | list[str] | None = None,
) -> dict[str, str]:
    """Scan the tests directory recursively and return a map of description_id -> file path.

    Args:
        tests_dir: Root directory containing test requirement YAML files.
        suite: If a string or list of strings, only scan the subdirectories
            matching those suite names (e.g. "step", "serdes"). If None,
            "all", or a list containing "all", scan all subdirectories.

    Returns:
        Mapping of description_id (file stem) to absolute file path.
    """
    tests_path: Path = Path(tests_dir)
    if not tests_path.is_dir():
        return {}

    # Normalize to a list
    if isinstance(suite, str):
        suites: list[str] = [suite]
    elif suite is None:
        suites = ["all"]
    else:
        suites = suite

    # If "all" is anywhere in the list, scan everything
    if "all" in suites:
        result: dict[str, str] = {}
        for yaml_file in tests_path.rglob("*.yaml"):
            result[yaml_file.stem] = str(yaml_file)
        return result

    result = {}
    for suite_name in suites:
        scan_path: Path = tests_path / suite_name
        if not scan_path.is_dir():
            continue
        for yaml_file in scan_path.rglob("*.yaml"):
            result[yaml_file.stem] = str(yaml_file)
    return result


def discover_suites(tests_dir: str | Path) -> list[str]:
    """Discover the available suites from the requirements tree.

    Scans the immediate subdirectories of ``tests_dir`` and returns the names
    of those that contain at least one requirement YAML file (searched
    recursively). This lets the CLI validate ``--suite`` values against the
    suites that actually exist on disk, so newly added operation, capability,
    or integration suites are picked up without editing a hardcoded list.

    Args:
        tests_dir: Root directory containing requirement suite folders.

    Returns:
        Sorted list of suite names (folder names). Empty when ``tests_dir`` is
        not a directory or contains no requirement suite folders.
    """
    tests_path: Path = Path(tests_dir)
    if not tests_path.is_dir():
        return []

    suites: list[str] = []
    for child in sorted(tests_path.iterdir()):
        if not child.is_dir():
            continue
        if next(child.rglob("*.yaml"), None) is not None:
            suites.append(child.name)
    return suites


# endregion


# region Execution history retrieval


def get_execution_history(execution_arn: str, client: Any) -> dict[str, Any] | None:
    """Retrieve durable execution event history via the boto3 SDK.

    Args:
        execution_arn: The durable execution ARN.
        client: Pre-created low-level Lambda client.

    Returns:
        Parsed response dict, or None on failure.
    """
    try:
        response: dict[str, Any] = client.get_durable_execution_history(
            DurableExecutionArn=execution_arn,
            IncludeExecutionData=True,
        )
    except (ClientError, BotoCoreError) as e:
        print(f"  Failed to get execution history: {e}", file=sys.stderr)
        return None
    else:
        return response


def get_durable_execution(execution_arn: str, client: Any) -> dict[str, Any] | None:
    """Retrieve durable execution details including status and result.

    Uses the get_durable_execution API to retrieve the execution's current
    status, result (if succeeded), and error information (if failed).

    Args:
        execution_arn: The durable execution ARN.
        client: Pre-created low-level Lambda client.

    Returns:
        Parsed response dict, or None on failure.
    """
    try:
        response: dict[str, Any] = client.get_durable_execution(
            DurableExecutionArn=execution_arn,
        )
    except (ClientError, BotoCoreError) as e:
        print(f"  Failed to get durable execution: {e}", file=sys.stderr)
        return None
    else:
        return response


def get_execution_status(history: dict) -> str | None:
    """Extract the execution status from a history response.

    Checks the top-level ExecutionStatus field first. If absent, scans
    the event list for terminal event types (ExecutionSucceeded, etc.).

    Args:
        history: The parsed history response dict.

    Returns:
        The execution status string, or None if not determined.
    """
    explicit: str | None = history.get("ExecutionStatus")
    if explicit:
        return explicit

    # Fall back to scanning the last terminal event
    events: list[dict[str, Any]] = history.get("Events", history.get("events", []))
    for event in reversed(events):
        match event.get("EventType"):
            case "ExecutionSucceeded":
                return "SUCCEEDED"
            case "ExecutionFailed":
                return "FAILED"
            case "ExecutionTimedOut":
                return "TIMED_OUT"
            case "ExecutionCancelled":
                return "CANCELLED"
    return None


def _extract_execution_output(events: list[dict[str, Any]]) -> Any | None:
    """Extract the execution output from the ExecutionSucceeded event.

    The output is stored in ExecutionSucceededDetails.Result.Payload.

    Args:
        events: List of event dicts from the execution history.

    Returns:
        The parsed output value, or None if not found.
    """
    for event in reversed(events):
        if event.get("EventType") != "ExecutionSucceeded":
            continue
        details: dict[str, Any] = event.get("ExecutionSucceededDetails", {})
        result: dict[str, Any] | None = details.get("Result")
        if result is None:
            return None
        payload: str | None = result.get("Payload")
        if payload is None:
            return None
        with contextlib.suppress(json.JSONDecodeError, TypeError):
            return json.loads(payload)
        return payload
    return None


def save_execution_history(description_id: str, history: dict, output_dir: str | Path | None = None) -> str:
    """Save execution history JSON to output/<description_id>.json.

    Args:
        description_id: The test description ID (e.g. "1-8"), or a relative
            path such as "1-8/execution-1" for a multi-execution requirement.
        history: The raw execution history dict from the AWS CLI.
        output_dir: Optional directory to save the history file. Defaults to OUTPUT_DIR.

    Returns:
        The path to the saved file.
    """
    resolved_dir: Path = Path(output_dir) if output_dir is not None else Path(OUTPUT_DIR)
    output_path: Path = resolved_dir / f"{description_id}.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(history, f, indent=4, default=str)
    print(f"  Saved execution history to {output_path}")
    return str(output_path)


def _validate_execution_result(
    execution_arn: str,
    expected_result: dict[str, Any],
    lambda_client: Any,
    context: PlaceholderContext | None = None,
) -> list[str]:
    """Validate execution status and result using get_durable_execution.

    Retrieves the execution details and validates:
    - Status first (always checked).
    - If SUCCEEDED, validates the Result field when expected.
    - If non-success, validates the Error field when expected.

    Args:
        execution_arn: The durable execution ARN.
        expected_result: Dict with ExpectedResult fields from the test
            requirement (ExecutionStatus, Result, Error).
            Note: expected result is compared against the actual after a single json.loads;
                  YAML authors should write the post-decode form they expect
        context: Optional PlaceholderContext for substituting placeholders
            in expected values.
        lambda_client: Pre-created low-level Lambda client.

    Returns:
        A list of error strings. Empty list means validation passed.
    """
    errors: list[str] = []

    execution: dict[str, Any] | None = get_durable_execution(execution_arn, lambda_client)
    if execution is None:
        errors.append("Failed to retrieve durable execution details")
        return errors

    actual_status: str | None = execution.get("Status")

    # Validate status
    expected_status: str | None = expected_result.get("ExecutionStatus")
    if expected_status and actual_status != expected_status:
        errors.append(f"Expected ExecutionStatus={expected_status!r}, got {actual_status!r}")
        return errors

    # If non-success, validate the service-visible error when requested.
    if actual_status != "SUCCEEDED":
        if "Error" in expected_result:
            if "Error" not in execution:
                errors.append("ExpectedResult.Error: key missing in actual execution")
                return errors
            matcher = EventHistoryMatcher(context=context)
            match_result = matcher.match_value(
                expected_result["Error"],
                execution["Error"],
                path="ExpectedResult.Error",
            )
            errors.extend(match_result.errors)
        return errors

    # If succeeded, validate the result
    if "Result" not in expected_result:
        return errors
    expected_output: Any = expected_result.get("Result")

    actual_result_raw: str | None = execution.get("Result")
    actual_output: Any = None
    if actual_result_raw is not None:
        try:
            actual_output = json.loads(actual_result_raw)
        except (json.JSONDecodeError, TypeError):
            actual_output = actual_result_raw

    # Substitute placeholders in expected output
    if context is not None:
        expected_output = context.substitute(expected_output)

    if actual_output != expected_output:
        errors.append(f"Expected Result={expected_output!r}, got {actual_output!r}")

    return errors


# endregion


# region Callback helpers


def extract_callback_events(
    events: list[dict[str, Any]],
    already_handled: set[str],
) -> list[dict[str, Any]]:
    """Find CallbackStarted events that haven't been handled yet.

    Args:
        events: List of event dicts from the execution history.
        already_handled: Set of callback IDs already processed.

    Returns:
        List of new CallbackStarted event dicts.
    """
    new_callbacks: list[dict[str, Any]] = []
    for event in events:
        if event.get("EventType") != _CALLBACK_CREATED_EVENT_TYPE:
            continue
        details: dict[str, Any] = event.get("CallbackStartedDetails", {})
        callback_id: str | None = details.get("CallbackId")
        if callback_id and callback_id not in already_handled:
            new_callbacks.append(event)
    return new_callbacks


def inherit_wait_for_callback_event_names(events: list[dict[str, Any]]) -> None:
    """Restore child event names omitted by newer execution history responses."""
    events_by_id = {event.get("Id"): event for event in events if event.get("Id") is not None}
    for event in events:
        if event.get("Name") or event.get("EventType") not in _WAIT_FOR_CALLBACK_CHILD_EVENT_TYPES:
            continue
        parent = events_by_id.get(event.get("ParentId"))
        if parent is None or parent.get("SubType") != _WAIT_FOR_CALLBACK_SUBTYPE:
            continue
        parent_name = parent.get("Name")
        if isinstance(parent_name, str) and parent_name:
            event["Name"] = parent_name


def find_matching_action(
    callback_event: dict[str, Any],
    actions: list[CallbackAction],
    used_indices: set[int],
    context: PlaceholderContext | None = None,
) -> tuple[CallbackAction | None, int | None]:
    """Find the first matching CallbackAction for a callback event.

    Matching is done by callback name. Wildcard "*" matches any name and
    ``${/pattern/}`` applies a regular expression.
    Each action is used at most once (tracked by used_indices).
    Placeholder references in action callback_name are resolved via context.

    Args:
        callback_event: The CallbackStarted event dict.
        actions: List of configured CallbackActions.
        used_indices: Set of action indices already consumed.
        context: Optional PlaceholderContext for resolving placeholders
            in action callback names.

    Returns:
        Tuple of (matching action, index) or (None, None) if no match.
    """
    event_callback_name: str = callback_event.get("Name", "")

    for i, action in enumerate(actions):
        if i in used_indices:
            continue
        resolved_name: str = action.callback_name
        if context is not None:
            resolved_name = str(context.substitute(resolved_name))
        name_pattern = get_regex_pattern(resolved_name)
        if resolved_name in ("*", event_callback_name) or (
            name_pattern is not None and name_pattern.search(event_callback_name)
        ):
            return action, i
    return None, None


# endregion


# region Async validator


def _callback_invocation_completed(callback_event: dict[str, Any], events: list[dict[str, Any]]) -> bool:
    callback_event_id = callback_event.get("EventId")
    return type(callback_event_id) is int and any(
        event.get("EventType") == "InvocationCompleted"
        and type(event.get("EventId")) is int
        and event["EventId"] > callback_event_id
        for event in events
    )


class PollingValidator:
    """Polls execution history, handles callbacks, and asserts results.

    Args:
        region: AWS region for API calls.
        config: Polling configuration. Uses defaults if not provided.
        context: PlaceholderContext for placeholder resolution during matching.
    """

    def __init__(
        self,
        lambda_client: Any,
        config: AsyncValidationConfig | None = None,
        context: PlaceholderContext | None = None,
    ):
        self._lambda_client = lambda_client
        self._config: AsyncValidationConfig = config or AsyncValidationConfig()
        self._context: PlaceholderContext = context or PlaceholderContext()
        self._callback_sender = CallbackSender(client=lambda_client)

    def validate(
        self,
        execution_arn: str,
        expected_events: list[dict[str, Any]],
        expected_result: dict[str, Any] | None,
        callback_actions: list[CallbackAction] | None = None,
    ) -> AsyncValidationResult:
        """Poll execution history, handle callbacks, and assert results.

        When expected_result is None, polling stops as soon as the expected
        event history is fully matched and matching callback follow-ups have
        been delivered, without waiting for a terminal state. When expected_result is provided, polling
        continues until a terminal status is reached.

        Args:
            execution_arn: The durable execution ARN to monitor.
            expected_events: Expected event history for matching.
            expected_result: Expected final result (ExecutionStatus, Output).
                If None, polling ends when all expected events are matched.
            callback_actions: List of callback actions to perform when
                CallbackCreated events appear.

        Returns:
            AsyncValidationResult with pass/fail status and details.
        """
        actions: list[CallbackAction] = callback_actions or []
        handled_callback_ids: set[str] = set()
        used_action_indices: set[int] = set()
        pending_action_indices: dict[str, int] = {}
        deferred_callback_ids: set[str] = set()
        callbacks_sent: int = 0
        last_event_count: int = 0
        last_progress_time: float = time.time()
        errors: list[str] = []
        callback_delivery_failed = False
        final_status: str | None = None
        actual_events: list[dict[str, Any]] = []
        last_history: dict[str, Any] = {}
        history_only_mode: bool = expected_result is None
        action: CallbackAction | None

        while True:
            time.sleep(self._config.poll_interval_seconds)

            history: dict | None = get_execution_history(execution_arn, self._lambda_client)
            if history is None:
                errors.append("Failed to retrieve execution history during polling")
                return AsyncValidationResult(
                    passed=False,
                    errors=errors,
                    callbacks_sent=callbacks_sent,
                    final_status=final_status,
                    execution_history=last_history,
                )

            last_history = history
            # Name inheritance is a matching aid, not part of the service
            # response retained for artifacts and extension validation.
            actual_events = [dict(event) for event in history.get("Events", history.get("events", []))]
            inherit_wait_for_callback_event_names(actual_events)
            current_event_count: int = len(actual_events)
            final_status = get_execution_status(history)

            # Check if execution reached a terminal state (before
            # no-progress check so quick completions exit cleanly)
            if final_status in _TERMINAL_STATUSES:
                terminal_action_indices = used_action_indices | set(pending_action_indices.values())
                for cb_event in extract_callback_events(actual_events, handled_callback_ids):
                    callback_id = cb_event["CallbackStartedDetails"]["CallbackId"]
                    idx = pending_action_indices.get(callback_id)
                    if idx is not None:
                        action = actions[idx]
                    else:
                        action, idx = find_matching_action(cb_event, actions, terminal_action_indices, self._context)
                    if idx is not None:
                        terminal_action_indices.add(idx)
                    if action is not None and action.after_invocation_completed:
                        deferred_callback_ids.add(cb_event["CallbackStartedDetails"]["CallbackId"])
                break

            # Check for progress
            if current_event_count > last_event_count:
                last_event_count = current_event_count
                last_progress_time = time.time()
            else:
                elapsed: float = time.time() - last_progress_time
                if elapsed >= self._config.no_progress_timeout_seconds:
                    errors.append(
                        f"No new events for {elapsed:.1f}s (timeout: {self._config.no_progress_timeout_seconds}s)"
                    )
                    break

            # Handle new CallbackStarted events
            new_callbacks: list[dict[str, Any]] = extract_callback_events(actual_events, handled_callback_ids)
            for cb_event in new_callbacks:
                details: dict[str, Any] = cb_event.get("CallbackStartedDetails", {})
                callback_id = details.get("CallbackId", "")

                idx = pending_action_indices.get(callback_id)
                if idx is not None:
                    action = actions[idx]
                else:
                    action, idx = find_matching_action(
                        cb_event, actions, used_action_indices | set(pending_action_indices.values()), self._context
                    )
                if action is None:
                    # An unmatched callback has no pending phase requirement.
                    deferred_callback_ids.discard(callback_id)
                    if not actions:
                        # No actions configured — timeout test, expected behaviour
                        print(
                            f"  No CallbackAction configured for"
                            f" '{cb_event.get('Name', '<anonymous>')}'; leaving callback open"
                        )
                    else:
                        event_name: str = cb_event.get("Name", "<anonymous>")
                        errors.append(f"No matching CallbackAction for callback '{event_name}' (id={callback_id})")
                    handled_callback_ids.add(callback_id)
                    continue

                if action.after_invocation_completed and not _callback_invocation_completed(cb_event, actual_events):
                    # Retain this allocation across polls so another callback
                    # can use the next action, including an immediate response
                    # needed to let this invocation finish.
                    if idx is not None:
                        pending_action_indices[callback_id] = idx
                    deferred_callback_ids.add(callback_id)
                    continue

                deferred_callback_ids.discard(callback_id)
                pending_action_indices.pop(callback_id, None)
                if idx is not None:
                    used_action_indices.add(idx)

                # Heartbeat is a keep-alive, not terminal — don't
                # consume the callback so it remains matchable for a
                # follow-up success/failure action.
                if action.operation != "heartbeat":
                    handled_callback_ids.add(callback_id)

                try:
                    if action.delay_seconds > 0:
                        time.sleep(action.delay_seconds)
                    resolved_action: CallbackAction = CallbackAction(
                        callback_name=action.callback_name,
                        operation=action.operation,
                        payload=self._context.substitute(action.payload),
                    )
                    self._callback_sender.send(callback_id, resolved_action)
                    callbacks_sent += 1
                    print(f"  Sent {action.operation} callback for '{action.callback_name}' (id={callback_id})")
                except CallbackError as e:
                    errors.append(str(e))
                    callback_delivery_failed = True

            # In history-only mode, stop polling once all expected
            # events are matched rather than waiting for terminal status.
            if history_only_mode and expected_events and not deferred_callback_ids:
                # A heartbeat leaves its callback open for a matching follow-up.
                # Deliver that action before accepting an already matched history.
                if any(
                    find_matching_action(
                        callback, actions, used_action_indices | set(pending_action_indices.values()), self._context
                    )[0]
                    is not None
                    for callback in extract_callback_events(actual_events, handled_callback_ids)
                ):
                    continue
                matcher = EventHistoryMatcher(context=self._context)
                match_result = matcher.match(expected_events, actual_events)
                if match_result.success:
                    return AsyncValidationResult(
                        passed=not callback_delivery_failed,
                        errors=errors if callback_delivery_failed else [],
                        placeholders=match_result.resolved_placeholders,
                        callbacks_sent=callbacks_sent,
                        final_status=final_status,
                        event_count=len(actual_events),
                        execution_history=last_history,
                    )

        if deferred_callback_ids:
            errors.append("Callback actions gated on InvocationCompleted were not delivered")

        # --- Final assertion: match event history ---
        if expected_events:
            matcher = EventHistoryMatcher(context=self._context)
            match_result = matcher.match(expected_events, actual_events)
            if not match_result.success:
                errors.extend(match_result.errors)
                return AsyncValidationResult(
                    passed=False,
                    errors=errors,
                    placeholders=match_result.resolved_placeholders,
                    callbacks_sent=callbacks_sent,
                    final_status=final_status,
                    event_count=len(actual_events),
                    execution_history=last_history,
                )
            placeholders: dict[str, Any] = match_result.resolved_placeholders
        else:
            placeholders = {}

        # --- Assert expected result (status + result) ---
        if expected_result:
            result_errors: list[str] = _validate_execution_result(
                execution_arn=execution_arn,
                expected_result=expected_result,
                context=self._context,
                lambda_client=self._lambda_client,
            )
            errors.extend(result_errors)

        return AsyncValidationResult(
            passed=len(errors) == 0,
            errors=errors,
            placeholders=placeholders,
            callbacks_sent=callbacks_sent,
            final_status=final_status,
            event_count=len(actual_events),
            execution_history=last_history,
        )


# endregion


# region Single test description validation


def _validate_expected_logs(
    description_data: dict[str, Any],
    stack_name: str,
    function_name: str,
    execution_arn: str,
    start_time_ms: int,
    aws_clients: AwsClients,
    context: PlaceholderContext | None = None,
    log_poll_timeout_seconds: float = DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
) -> list[str]:
    """Validate ExpectedLogs from a test description against CloudWatch Logs.

    Args:
        description_data: Parsed YAML test description.
        stack_name: CloudFormation stack name for resolving the log group.
        function_name: Logical resource ID of the Lambda function.
        execution_arn: Durable execution ARN used to isolate its log events.
        start_time_ms: Epoch milliseconds marking the start of the invocation.
        context: Optional PlaceholderContext for substituting placeholders.
        aws_clients: Pre-created AWS clients.
        log_poll_timeout_seconds: Maximum polling budget for log validation.

    Returns:
        A list of error strings. Empty list means all log expectations passed.
    """
    expected_logs: list[dict[str, Any]] | None = description_data.get("ExpectedLogs")
    if not expected_logs:
        return []

    log_validator = CloudWatchLogValidator()
    log_retriever = CloudWatchLogRetriever(
        cloudformation_client=aws_clients["cloudformation"],
        logs_client=aws_clients["logs"],
        event_poll_timeout_seconds=log_poll_timeout_seconds,
    )

    log_group: str = log_retriever.get_log_group_name(stack_name, function_name)

    log_events: list[dict] = log_retriever.get_execution_log_events(
        log_group_name=log_group,
        execution_arn=execution_arn,
        start_time_ms=start_time_ms,
        wait_seconds=0,
        completion_check=lambda events: bool(log_validator.validate(expected_logs, events, context=context)),
    )

    log_result = log_validator.validate(expected_logs, log_events, context=context)
    return log_result.errors


def _execution_data(description_data: dict[str, Any]) -> list[dict[str, Any]]:
    """Return one execution mapping per declared execution.

    A requirement without ``Executions`` describes one execution. With
    ``Executions``, each list entry is one execution. Top-level execution
    fields are defaults, and an entry overrides them.
    """
    if "Executions" not in description_data:
        return [description_data]

    raw_executions: Any = description_data["Executions"]
    if not isinstance(raw_executions, list) or not raw_executions:
        raise ValueError("Executions must be a non-empty list of mappings")

    defaults: dict[str, Any] = {key: description_data[key] for key in _EXECUTION_FIELDS if key in description_data}
    executions: list[dict[str, Any]] = []
    for index, entry in enumerate(raw_executions):
        if not isinstance(entry, dict):
            raise ValueError(f"Executions[{index}] must be a mapping")
        for key in entry:
            if key not in _EXECUTION_FIELDS:
                message = (
                    f"Executions[{index}] has unsupported key {key!r}. Allowed keys: {', '.join(_EXECUTION_FIELDS)}."
                )
                if key in ("Variables", "optional"):
                    message += " Variables and optional belong at the requirement level."
                raise ValueError(message)
        executions.append({**defaults, **entry})
    return executions


def _execution_artifact_stem(description_id: str, index: int, total: int) -> str:
    """Return the artifact path stem for one execution.

    A single-execution requirement keeps its id as the file name in the base
    directory. A multi-execution requirement uses a directory named after its
    id, with one file per execution inside it. So requirement ``a`` with two
    executions writes ``a/execution-1`` and ``a/execution-2``. These paths
    cannot collide with a single-execution requirement whose id is
    ``a-execution-1``, which writes ``a-execution-1`` in the base directory.
    """
    if total == 1:
        return description_id
    return f"{description_id}/execution-{index}"


def validate_description(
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
    """Invoke a function for a given test description and assert the execution history.

    A requirement can declare several executions with ``Executions``. The
    runner executes them in order in one placeholder scope. So a placeholder
    bound by one execution must have the same value in every later execution.
    """
    if not Path(test_file).is_file():
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            errors=[f"Test file not found: {test_file}"],
        )

    description_data = load_yaml_file(test_file)

    # --- Read optional flag ---
    is_optional: bool = bool(description_data.get("optional", False))

    # --- Resolve variables once for the whole requirement ---
    context: PlaceholderContext = PlaceholderContext()
    context.resolve_variables(description_data.get("Variables"))

    try:
        executions: list[dict[str, Any]] = _execution_data(description_data)
    except ValueError as e:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=[str(e)],
        )

    results: list[DescriptionResult] = [
        _validate_execution(
            function_name=function_name,
            description_id=description_id,
            execution_data=execution,
            artifact_stem=_execution_artifact_stem(description_id, index, len(executions)),
            invoker=invoker,
            tmp_dir=tmp_dir,
            region=region,
            aws_clients=aws_clients,
            output_dir=output_dir,
            log_poll_timeout_seconds=log_poll_timeout_seconds,
            context=context,
            is_optional=is_optional,
        )
        for index, execution in enumerate(executions, start=1)
    ]

    # A single-execution requirement keeps its existing result shape.
    if len(results) == 1:
        return results[0]

    errors: list[str] = []
    for index, result in enumerate(results, start=1):
        errors.extend(f"Execution {index}: {error}" for error in result.errors)

    last: DescriptionResult = results[-1]
    return DescriptionResult(
        description_id=description_id,
        function_name=function_name,
        passed=all(result.passed for result in results),
        optional=is_optional,
        errors=errors,
        placeholders=context.bindings,
        execution_arn=last.execution_arn,
        invocation_started_at_ms=last.invocation_started_at_ms,
        invocation_finished_at_ms=last.invocation_finished_at_ms,
        execution_history=last.execution_history,
    )


def _validate_execution(
    function_name: str,
    description_id: str,
    execution_data: dict[str, Any],
    *,
    artifact_stem: str,
    invoker: Invoker,
    tmp_dir: str,
    region: str,
    aws_clients: AwsClients,
    output_dir: str | None = None,
    log_poll_timeout_seconds: float = DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
    context: PlaceholderContext | None = None,
    is_optional: bool = False,
) -> DescriptionResult:
    """Run one execution of a requirement and validate its history."""
    if context is None:
        context = PlaceholderContext()

    # --- Check if this is an async test ---
    is_async: bool = bool(execution_data.get("AsyncInvoke", False))
    if is_async:
        return _validate_description_async(
            function_name=function_name,
            description_id=description_id,
            description_data=execution_data,
            invoker=invoker,
            tmp_dir=tmp_dir,
            is_optional=is_optional,
            context=context,
            output_dir=output_dir,
            region=region,
            aws_clients=aws_clients,
            log_poll_timeout_seconds=log_poll_timeout_seconds,
            artifact_stem=artifact_stem,
        )

    # --- Substitute placeholders in Input ---
    raw_input: Any = execution_data.get("Input")
    resolved_input: Any = context.substitute(raw_input)

    # --- Write a temporary JSON event file for the invoker ---
    event_payload = {"Input": resolved_input}
    event_file: str = str(Path(tmp_dir) / f"{artifact_stem}_event.json")
    Path(event_file).parent.mkdir(parents=True, exist_ok=True)
    with open(event_file, "w") as ef:
        json.dump(event_payload, ef)

    # --- Invoke ---
    print(f"  Invoking {function_name} with event from {description_id}.yaml ...")
    invocation_start_ms = int(time.time() * 1000)
    try:
        inv_result = invoker.invoke(
            function_name=function_name,
            event_file_path=event_file,
        )
    except (FileNotFoundError, EventFileError, SamCliError, InvokeError) as e:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=[f"Invocation failed: {e}"],
        )

    # --- Extract execution ARN ---
    try:
        response = json.loads(inv_result.output)
    except json.JSONDecodeError:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=["Could not parse invocation output as JSON"],
        )
    execution_arn = response.get("DurableExecutionArn")
    if not execution_arn:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=["No DurableExecutionArn in invocation response"],
        )

    # --- Get history ---
    history = get_execution_history(execution_arn, aws_clients["lambda"])
    if history is None:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=["Failed to retrieve execution history"],
        )

    # --- Save history before asserting ---
    save_execution_history(artifact_stem, history, output_dir=output_dir)

    # --- Assert execution history ---
    expected_events = (
        execution_data.get("ExpectedExecutionHistory") if isinstance(execution_data, dict) else execution_data
    )
    if not expected_events:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=["No ExpectedExecutionHistory found in description file"],
        )

    actual_events = history.get("Events", history.get("events", []))
    matcher = EventHistoryMatcher(context=context)
    match_result = matcher.match(expected_events, actual_events)

    if not match_result.success:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=match_result.errors,
            placeholders=match_result.resolved_placeholders,
        )

    # --- Assert expected result (status + result) ---
    expected_result: dict[str, Any] | None = execution_data.get("ExpectedResult")
    if expected_result:
        result_errors: list[str] = _validate_execution_result(
            execution_arn=execution_arn,
            expected_result=expected_result,
            context=context,
            lambda_client=aws_clients["lambda"],
        )
        if result_errors:
            return DescriptionResult(
                description_id=description_id,
                function_name=function_name,
                passed=False,
                optional=is_optional,
                errors=result_errors,
                placeholders=match_result.resolved_placeholders,
            )

    # --- Assert expected logs (if specified) ---
    log_errors: list[str] = _validate_expected_logs(
        description_data=execution_data,
        stack_name=invoker.stack_name,
        function_name=function_name,
        execution_arn=execution_arn,
        start_time_ms=invocation_start_ms,
        context=context,
        aws_clients=aws_clients,
        log_poll_timeout_seconds=log_poll_timeout_seconds,
    )
    if log_errors:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=log_errors,
            placeholders=match_result.resolved_placeholders,
        )

    return DescriptionResult(
        description_id=description_id,
        function_name=function_name,
        passed=True,
        optional=is_optional,
        errors=[],
        placeholders=match_result.resolved_placeholders,
        execution_arn=execution_arn,
        invocation_started_at_ms=invocation_start_ms,
        invocation_finished_at_ms=int(time.time() * 1000),
        execution_history=history,
    )


def _validate_description_async(
    function_name: str,
    description_id: str,
    description_data: dict,
    invoker: Invoker,
    tmp_dir: str,
    region: str,
    aws_clients: AwsClients,
    is_optional: bool = False,
    context: PlaceholderContext | None = None,
    output_dir: str | None = None,
    log_poll_timeout_seconds: float = DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
    artifact_stem: str | None = None,
) -> DescriptionResult:
    """Validate a test description using async invocation with polling.

    Flow:
    1. Invoke the function asynchronously (InvocationType=Event)
    2. Poll execution history, handling callbacks as they appear
    3. Assert final event history and execution result

    Args:
        function_name: Logical resource ID of the Lambda function.
        description_id: The test requirement ID.
        description_data: Parsed YAML test description.
        invoker: The Invoker instance for SAM remote invoke.
        tmp_dir: Temporary directory for event files.
        is_optional: Whether this test requirement is optional.
        context: PlaceholderContext with pre-resolved variables.
        output_dir: Optional directory for execution history files.
        region: AWS region.
        aws_clients: Pre-created AWS clients.
        log_poll_timeout_seconds: Maximum polling budget for log validation.
        artifact_stem: File stem for the event and history files. Defaults to
            ``description_id``.

    Returns:
        DescriptionResult with pass/fail status.
    """
    if context is None:
        context = PlaceholderContext()

    stem: str = artifact_stem or description_id

    # --- Substitute placeholders in Input ---
    raw_input: Any = description_data.get("Input")
    resolved_input: Any = context.substitute(raw_input)

    # --- Write event file ---
    event_payload: dict = {"Input": resolved_input}
    event_file: str = str(Path(tmp_dir) / f"{stem}_event.json")
    Path(event_file).parent.mkdir(parents=True, exist_ok=True)
    with open(event_file, "w") as ef:
        json.dump(event_payload, ef)

    # --- Parse callback actions ---
    callback_actions: list[CallbackAction] = []
    raw_actions: list[dict] = description_data.get("CallbackActions", [])
    for raw in raw_actions:
        try:
            callback_actions.append(CallbackAction.from_dict(raw))
        except ValueError as e:
            return DescriptionResult(
                description_id=description_id,
                function_name=function_name,
                passed=False,
                optional=is_optional,
                errors=[f"Invalid CallbackAction: {e}"],
            )

    # --- Parse async config overrides ---
    async_config_data: dict = description_data.get("AsyncConfig", {})
    async_config: AsyncValidationConfig = AsyncValidationConfig.from_dict(async_config_data)

    # --- Async invoke ---
    print(f"  Async invoking {function_name} with event from {description_id}.yaml ...")
    invocation_start_ms: int = int(time.time() * 1000)
    try:
        inv_result = invoker.invoke_async(
            function_name=function_name,
            event_file_path=event_file,
        )
    except (FileNotFoundError, EventFileError, SamCliError, InvokeError) as e:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=[f"Async invocation failed: {e}"],
        )

    # --- Extract execution ARN from async response ---
    execution_arn: str | None = None
    try:
        response: dict = json.loads(inv_result.output)
        execution_arn = response.get("DurableExecutionArn")
    except (json.JSONDecodeError, TypeError):
        pass

    if not execution_arn:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=[f"No DurableExecutionArn in async invocation response. Output: {inv_result.output[:200]}"],
        )

    # --- Poll and validate ---
    expected_events: list[dict] = description_data.get("ExpectedExecutionHistory", [])
    expected_result: dict | None = description_data.get("ExpectedResult")

    validator = PollingValidator(
        lambda_client=aws_clients["lambda"],
        config=async_config,
        context=context,
    )
    print(f"  Polling execution history for {execution_arn} ...")
    async_result: AsyncValidationResult = validator.validate(
        execution_arn=execution_arn,
        expected_events=expected_events,
        expected_result=expected_result,
        callback_actions=callback_actions,
    )

    # Retain the same snapshot that was matched; a separate refetch could fail
    # or return a different history after polling has already passed.
    final_history = async_result.execution_history
    if final_history:
        save_execution_history(stem, final_history, output_dir=output_dir)

    if not async_result.passed:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=async_result.errors,
            placeholders=async_result.placeholders,
        )

    # --- Assert expected logs (if specified) ---
    log_errors: list[str] = _validate_expected_logs(
        description_data=description_data,
        stack_name=invoker.stack_name,
        function_name=function_name,
        execution_arn=execution_arn,
        start_time_ms=invocation_start_ms,
        context=context,
        aws_clients=aws_clients,
        log_poll_timeout_seconds=log_poll_timeout_seconds,
    )
    if log_errors:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            optional=is_optional,
            errors=log_errors,
            placeholders=async_result.placeholders,
        )

    return DescriptionResult(
        description_id=description_id,
        function_name=function_name,
        passed=True,
        optional=is_optional,
        errors=[],
        placeholders=async_result.placeholders,
        execution_arn=execution_arn,
        invocation_started_at_ms=invocation_start_ms,
        invocation_finished_at_ms=int(time.time() * 1000),
        execution_history=final_history,
    )


# endregion
