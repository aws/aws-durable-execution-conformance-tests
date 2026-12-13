# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Main pipeline for the durable execution conformance test framework.

1. Deploy all functions in template.yaml via SAM CLI
2. Parse TestingMetadata.TestDescription from each function to discover test IDs
3. For each test description, invoke the function and validate execution history
4. Print a summary of which test descriptions passed / failed
"""

import argparse
import os
import shutil
import sys
import tempfile
import time
import uuid
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from aws_durable_execution_conformance_tests.clients import AwsClients
from aws_durable_execution_conformance_tests.config import (
    BUILD_DIR,
    DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
    DEFAULT_MAX_WORKERS,
    DEFAULT_REGION,
    OUTPUT_DIR,
    STACK_NAME_PREFIX,
    TESTS_DIR,
)
from aws_durable_execution_conformance_tests.extensions import (
    ExtensionError,
    ExtensionRegistry,
    RequirementCase,
    ValidationContext,
    load_extensions,
)
from aws_durable_execution_conformance_tests.history import load_yaml_file
from aws_durable_execution_conformance_tests.report import (
    Report,
    ReportEntry,
    ReportStatus,
    RunMetadata,
)
from aws_durable_execution_conformance_tests.reporters import (
    append_github_summary,
    render_console,
    write_report,
)
from aws_durable_execution_conformance_tests.sam import (
    BuildRequiredError,
    Deployer,
    Invoker,
    SamCliError,
    delete_stack,
)
from aws_durable_execution_conformance_tests.validate import (
    DescriptionResult,
    parse_function_descriptions,
    parse_not_implemented,
    validate_description,
)


def _parse_parameter_override(value: str) -> tuple[str, str]:
    """Parse one ``KEY=VALUE`` SAM parameter override."""
    key, separator, parameter_value = value.partition("=")
    if not separator or not key:
        raise argparse.ArgumentTypeError("parameter overrides must use KEY=VALUE")
    return key, parameter_value


def _positive_int(value: str) -> int:
    """Parse a positive integer command-line value."""
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("value must be at least 1")
    return parsed


def _load_requirement_metadata(requirement: RequirementCase | None) -> tuple[str | None, bool]:
    """Return a requirement's description and optional flag."""
    if requirement is None:
        return None, False
    try:
        data = load_yaml_file(str(requirement.path))
    except (OSError, ValueError, yaml.YAMLError):
        return None, False
    if not isinstance(data, dict):
        return None, False
    return data.get("description"), bool(data.get("optional", False))


def parse_args(
    argv: list[str] | None = None,
    *,
    extension_registry: ExtensionRegistry | None = None,
) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate durable execution SDK test requirements against SDK test cases.",
    )
    try:
        registry = extension_registry or load_extensions(TESTS_DIR)
    except ExtensionError as exc:
        parser.error(f"Failed to load conformance extensions: {exc}")
    parser.add_argument(
        "--template",
        required=True,
        help="Path to the SAM template.yaml file.",
    )
    parser.add_argument(
        "--region",
        default=DEFAULT_REGION,
        help=f"AWS region for deployment and validation. Defaults to {DEFAULT_REGION}.",
    )
    parser.add_argument(
        "--name",
        default=uuid.uuid4().hex[:8],
        help="Test run name used as the CloudFormation stack name suffix. "
        "If not provided, a random string is generated.",
    )
    parser.add_argument(
        "--history-dir",
        default=str(OUTPUT_DIR),
        help="Directory to save execution history JSON files. Defaults to output/.",
    )
    parser.add_argument(
        "--max-workers",
        type=_positive_int,
        default=DEFAULT_MAX_WORKERS,
        metavar="N",
        help=f"Maximum test descriptions to validate concurrently. Defaults to {DEFAULT_MAX_WORKERS}; use 1 "
        "for sequential execution.",
    )
    # Discover suites from the requirements tree so accepted values track the
    # folders that actually exist without a hardcoded list. Suites may cover
    # operations, cross-cutting capabilities, or integrations.
    discovered_suites: list[str] = sorted(registry.suites)
    valid_suites: list[str] = [*discovered_suites, "all"]

    parser.add_argument(
        "--suite",
        nargs="+",
        default=["all"],
        choices=valid_suites,
        metavar="SUITE",
        help="Only validate requirements from specific suites. "
        "Accepts one or more values (e.g. --suite step serdes). "
        f"Discovered suites: {', '.join(discovered_suites) or '(none)'}. "
        "Defaults to 'all' (validate all suites).",
    )
    parser.add_argument(
        "--image-uri",
        default=None,
        help="Pre-built container image URI (ECR). When provided, the URI is "
        "passed as an ImageUri parameter override during sam deploy.",
    )
    parser.add_argument(
        "--parameter-overrides",
        action="extend",
        nargs="+",
        default=[],
        type=_parse_parameter_override,
        metavar="KEY=VALUE",
        help="Additional SAM template parameter overrides. Explicit values take "
        "precedence over extension-provided parameters.",
    )
    parser.add_argument(
        "--cleanup",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Delete the CloudFormation stack after the run (best-effort, "
        "fire-and-forget). Enabled by default; pass --no-cleanup to keep the "
        "deployed stack for debugging.",
    )
    parser.add_argument(
        "--language",
        required=True,
        metavar="LANGUAGE",
        help="SDK language/runtime under test (free-form, e.g. python, js, java, "
        "dotnet, go). Recorded in the report and used to scope NOT_IMPLEMENTED "
        "resolution (the validator runs one SDK per run).",
    )
    parser.add_argument(
        "--report",
        nargs="+",
        default=["console"],
        choices=["console", "json", "junit", "github"],
        help="Report format(s) to emit. Repeatable (e.g. --report console json junit github). Defaults to 'console'.",
    )
    parser.add_argument(
        "--report-file",
        default=None,
        help="Base path for machine reports (json/junit). The format extension is "
        "appended (.json / .xml). Defaults to <history-dir>/report.",
    )
    parser.add_argument(
        "--fail-on",
        default="failed",
        choices=["failed", "failed+uncovered"],
        help="Exit-code policy: which statuses cause a non-zero exit. "
        "'failed' (default) blocks only on FAILED; 'failed+uncovered' also blocks "
        "on non-optional UNCOVERED. Optional requirements, NOT_IMPLEMENTED, and "
        "OPTIONAL_FAILED never block.",
    )
    parser.add_argument(
        "--log-poll-timeout",
        type=_positive_int,
        default=DEFAULT_LOG_POLL_TIMEOUT_SECONDS,
        metavar="SECONDS",
        help="Maximum polling budget in seconds for a requirement's ExpectedLogs. "
        "Successful validation may finish early after at least 20 seconds of observation "
        "and 10 seconds with no new log events; a shorter timeout still caps polling. "
        "FilterLogEvents is eventually consistent, so a larger budget allows for log ingestion lag. "
        f"Defaults to {DEFAULT_LOG_POLL_TIMEOUT_SECONDS}.",
    )
    try:
        registry.add_arguments(parser)
    except Exception as exc:
        parser.error(f"Failed to configure conformance extensions: {exc}")
    args = parser.parse_args(argv)
    try:
        registry.validate_configuration(args)
    except (ExtensionError, ValueError) as exc:
        parser.error(str(exc))
    args._extension_registry = registry
    return args


def run(argv: list[str] | None = None) -> None:
    command_args = sys.argv[1:] if argv is None else argv
    if command_args and command_args[0] == "lmi-lifecycle":
        from aws_durable_execution_conformance_tests.lmi.app import run as run_lmi

        run_lmi(command_args[1:])
        return
    args = parse_args(argv)
    template_path = args.template
    stack_name = f"{STACK_NAME_PREFIX}-{args.name}"
    run_start = time.monotonic()
    started_at = datetime.now(UTC).isoformat()

    # 1. Deploy
    print(f"=== Deploying stack '{stack_name}' ===")
    deployer = Deployer(template_path=template_path, build_dir=str(BUILD_DIR / stack_name), region=args.region)
    try:
        deployer.build()
        print("  Build succeeded.")
    except SamCliError as e:
        print(f"  Build failed: {e}", file=sys.stderr)
        sys.exit(1)

    try:
        _deploy_validate_report(args, deployer, stack_name, template_path, run_start, started_at)
    finally:
        _maybe_cleanup(args, stack_name)


def _maybe_cleanup(args: argparse.Namespace, stack_name: str) -> None:
    """Best-effort stack teardown after a run (enabled unless --no-cleanup).

    Fire-and-forget: initiates deletion and returns immediately. Never raises --
    a cleanup failure must not mask the run's own exit code.
    """
    if not args.cleanup:
        print(f"\n=== Cleanup skipped (--no-cleanup); stack '{stack_name}' left deployed ===")
        return
    print(f"\n=== Cleanup: deleting stack '{stack_name}' (best-effort, not waiting) ===")
    if delete_stack(stack_name, args.region):
        print("  Delete request submitted.")
    else:
        print(
            "  Cleanup request could not be issued; delete the stack manually if it exists.",
            file=sys.stderr,
        )


def _status_for_result(result: DescriptionResult) -> ReportStatus:
    """Return the report status for one validation result."""
    if result.passed:
        return ReportStatus.PASSED
    if result.optional:
        return ReportStatus.OPTIONAL_FAILED
    return ReportStatus.FAILED


def _deploy_validate_report(
    args: argparse.Namespace,
    deployer: Deployer,
    stack_name: str,
    template_path: str,
    run_start: float,
    started_at: str,
) -> None:
    """Deploy the stack, validate every test description, and emit the report.

    Calls ``sys.exit`` with the report's exit code (or 0/1 for early outcomes).
    """
    try:
        registry: ExtensionRegistry = args._extension_registry
        parameter_overrides: dict[str, str] = registry.deployment_parameters(args)
        parameter_overrides.update(dict(args.parameter_overrides))
        secret_parameter_overrides: dict[str, str] = registry.deployment_secrets(args)
        resolve_image_repos: bool = True
        image_repository: str | None = None
        if args.image_uri:
            parameter_overrides["ImageUri"] = args.image_uri
            resolve_image_repos = False
            # Extract repo URI for SAM's --image-repository requirement.
            # Handles both tag format (repo:tag) and digest format (repo@sha256:...).
            if "@" in args.image_uri:
                image_repository = args.image_uri.split("@", 1)[0]
            else:
                image_repository = args.image_uri.rsplit(":", 1)[0]
        deployer.deploy(
            stack_name=stack_name,
            parameter_overrides=parameter_overrides or None,
            secret_parameter_overrides=secret_parameter_overrides or None,
            resolve_image_repos=resolve_image_repos,
            image_repository=image_repository,
        )
        print("  Deploy succeeded.")
    except (BuildRequiredError, SamCliError) as e:
        print(f"  Deploy failed: {e}", file=sys.stderr)
        sys.exit(1)

    # 2. Discover test descriptions from template
    function_descriptions = parse_function_descriptions(template_path)
    if not function_descriptions:
        print("No functions with TestingMetadata.TestDescription found in template.")
        sys.exit(0)

    # 3. Filter by suite if specified
    try:
        requirements = registry.discover_requirements(args.suite)
    except ExtensionError as exc:
        print(f"Could not discover test requirements: {exc}", file=sys.stderr)
        sys.exit(1)

    if "all" not in args.suite:
        function_descriptions = [(fn, did) for fn, did in function_descriptions if did in requirements]
        if not function_descriptions:
            print(f"No test descriptions match suite(s) {args.suite!r} in the template.")
            sys.exit(0)

    print(f"\n=== Found {len(function_descriptions)} test description(s) to validate ===")
    for fn, did in function_descriptions:
        print(f"  {fn} -> {did}")

    # 4 & 5. Invoke and assert each test description
    active_suites = {
        requirement.suite.name
        for _, description_id in function_descriptions
        if (requirement := requirements.get(description_id)) is not None
    }
    additional_services = registry.validation_client_services(args, active_suites)
    aws_clients = AwsClients.create(args.region, additional_services)
    invoker = Invoker(
        stack_name=stack_name,
        region=args.region,
        lambda_client=aws_clients["lambda"],
        cfn_client=aws_clients["cloudformation"],
    )

    tmp_dir = tempfile.mkdtemp(prefix="sdk-test-events-")
    try:
        results = _validate_descriptions(
            function_descriptions,
            requirements=requirements,
            invoker=invoker,
            tmp_dir=tmp_dir,
            args=args,
            aws_clients=aws_clients,
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    # 5. Build the report model from results + coverage.
    # Coverage check -- descriptions in tests/ with no example in template.
    all_description_ids = sorted(requirements)
    referenced_description_ids = {did for _, did in function_descriptions}
    uncovered = [did for did in all_description_ids if did not in referenced_description_ids]

    # Declared intentional gaps for this SDK's template.
    not_implemented = parse_not_implemented(template_path)

    # Warn on stale declarations: an id declared NotImplemented that is actually
    # covered by an example (e.g. the SDK gained the feature and an example was
    # added, but the declaration was never removed). Only uncovered ids consult
    # not_implemented, so such a declaration would otherwise be silently ignored.
    report_warnings: list[str] = []
    for did in sorted(set(not_implemented) & referenced_description_ids):
        message = (
            f"'{did}' is declared NotImplemented but is covered by an example in "
            f"the template; the declaration may be stale."
        )
        report_warnings.append(message)
        print(f"  WARNING: {message}", file=sys.stderr)

    def _suite_for(description_id: str) -> str | None:
        requirement = requirements.get(description_id)
        return requirement.suite.name if requirement else None

    _metadata_cache: dict[str, tuple[str | None, bool]] = {}

    def _metadata_for(description_id: str) -> tuple[str | None, bool]:
        if description_id not in _metadata_cache:
            _metadata_cache[description_id] = _load_requirement_metadata(requirements.get(description_id))
        return _metadata_cache[description_id]

    def _description_for(description_id: str) -> str | None:
        return _metadata_for(description_id)[0]

    def _is_optional(description_id: str) -> bool:
        return _metadata_for(description_id)[1]

    report = Report(
        run=RunMetadata(
            name=args.name,
            template=template_path,
            region=args.region,
            language=args.language,
            suites=list(args.suite),
            started_at=started_at,
            finished_at=datetime.now(UTC).isoformat(),
            duration_seconds=time.monotonic() - run_start,
        ),
        fail_on=args.fail_on,
        warnings=report_warnings,
    )

    for r in results:
        status = _status_for_result(r)
        report.add(
            ReportEntry(
                id=r.description_id,
                suite=_suite_for(r.description_id),
                status=status,
                function=r.function_name,
                description=_description_for(r.description_id),
                is_optional=r.optional,
                errors=list(r.errors),
            )
        )

    for did in uncovered:
        is_optional = _is_optional(did)
        if did in not_implemented:
            report.add(
                ReportEntry(
                    id=did,
                    suite=_suite_for(did),
                    status=ReportStatus.NOT_IMPLEMENTED,
                    description=_description_for(did),
                    reason=not_implemented[did],
                    is_optional=is_optional,
                )
            )
        else:
            report.add(
                ReportEntry(
                    id=did,
                    suite=_suite_for(did),
                    status=ReportStatus.UNCOVERED,
                    description=_description_for(did),
                    is_optional=is_optional,
                )
            )

    # 6. Emit reports.
    if "console" in args.report:
        print("\n" + render_console(report))

    machine_formats = [fmt for fmt in args.report if fmt in ("json", "junit")]
    if machine_formats:
        report_base = args.report_file or str(Path(args.history_dir) / "report")
        for fmt in machine_formats:
            path = write_report(report, fmt, report_base)
            print(f"  Wrote {fmt} report to {path}")

    if "github" in args.report:
        summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_path:
            path = append_github_summary(report, summary_path)
            print(f"  Appended GitHub job summary to {path}")
        else:
            print("  Skipped GitHub job summary because GITHUB_STEP_SUMMARY is not set")

    sys.exit(report.exit_code())


def _validate_descriptions(
    function_descriptions: list[tuple[str, str]],
    *,
    requirements: Mapping[str, RequirementCase],
    invoker: Invoker,
    tmp_dir: str,
    args: argparse.Namespace,
    aws_clients: AwsClients,
) -> list[DescriptionResult]:
    """Validate test descriptions concurrently while preserving input order."""

    if not function_descriptions:
        return []

    worker_count = min(args.max_workers, len(function_descriptions))
    if worker_count > 1:
        print(f"\n=== Validating with up to {worker_count} concurrent workers ===")

    if worker_count == 1:
        results = [
            _validate_test_description(
                function_name,
                description_id,
                requirements=requirements,
                invoker=invoker,
                tmp_dir=tmp_dir,
                args=args,
                aws_clients=aws_clients,
            )
            for function_name, description_id in function_descriptions
        ]
    else:
        with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="conformance") as executor:
            futures = [
                executor.submit(
                    _validate_test_description,
                    function_name,
                    description_id,
                    requirements=requirements,
                    invoker=invoker,
                    tmp_dir=tmp_dir,
                    args=args,
                    aws_clients=aws_clients,
                )
                for function_name, description_id in function_descriptions
            ]
            results = [future.result() for future in futures]

    for result in results:
        _print_description_result(result)
    return results


def _validate_test_description(
    function_name: str,
    description_id: str,
    *,
    requirements: Mapping[str, RequirementCase],
    invoker: Invoker,
    tmp_dir: str,
    args: argparse.Namespace,
    aws_clients: AwsClients,
) -> DescriptionResult:
    """Validate one requirement and run its extension hook when applicable."""

    print(f"\n--- Validating test description {description_id} ({function_name}) ---")
    requirement = requirements.get(description_id)
    if not requirement:
        return DescriptionResult(
            description_id=description_id,
            function_name=function_name,
            passed=False,
            errors=[f"Test file not found for description: {description_id}"],
        )

    if requirement.suite.validation_hook is not None:
        try:
            requirement_data = load_yaml_file(str(requirement.path))
        except (OSError, ValueError, yaml.YAMLError):
            requirement_data = None
        if isinstance(requirement_data, dict) and "Executions" in requirement_data:
            message = (
                f"Requirement '{description_id}' declares Executions, but suite "
                f"'{requirement.suite.name}' has a validation hook. A validation hook "
                "receives one execution's ARN, timing, and history. Split the executions "
                "into separate requirements or remove the validation hook."
            )
            return DescriptionResult(
                description_id=description_id,
                function_name=function_name,
                passed=False,
                optional=bool(requirement_data.get("optional", False)),
                errors=[message],
            )

    result = validate_description(
        function_name,
        description_id,
        str(requirement.path),
        invoker,
        tmp_dir,
        output_dir=args.history_dir,
        region=args.region,
        aws_clients=aws_clients,
        log_poll_timeout_seconds=args.log_poll_timeout,
    )
    if result.passed and requirement.suite.validation_hook is not None:
        result = _run_extension_validation(
            result=result,
            hook=requirement.suite.validation_hook,
            requirement_path=requirement.path,
            args=args,
            aws_clients=aws_clients,
        )
    return result


def _print_description_result(result: DescriptionResult) -> None:
    """Print one completed validation result."""

    if result.passed:
        print(f"  ✅ {result.description_id} PASSED")
        if result.placeholders:
            print(f"     Placeholders: {result.placeholders}")
    elif result.optional:
        print(f"  ⚠️  {result.description_id} FAILED (optional)")
        for error in result.errors:
            print(f"     {error}")
    else:
        print(f"  ❌ {result.description_id} FAILED")
        for error in result.errors:
            print(f"     {error}")


def _run_extension_validation(
    *,
    result: DescriptionResult,
    hook: Any,
    requirement_path: Path,
    args: argparse.Namespace,
    aws_clients: AwsClients,
) -> DescriptionResult:
    """Run an extension hook and preserve the core result/report model."""

    if (
        result.execution_arn is None
        or result.invocation_started_at_ms is None
        or result.invocation_finished_at_ms is None
    ):
        return replace(
            result,
            passed=False,
            errors=["Extension validation could not run because execution metadata is missing"],
        )

    try:
        requirement = load_yaml_file(str(requirement_path))
        if not isinstance(requirement, dict):
            raise ValueError("requirement YAML must contain a mapping")
        context = ValidationContext(
            description_id=result.description_id,
            function_name=result.function_name,
            execution_arn=result.execution_arn,
            invocation_started_at_ms=result.invocation_started_at_ms,
            invocation_finished_at_ms=result.invocation_finished_at_ms,
            region=args.region,
            language=args.language,
            requirement=requirement,
            execution_history=result.execution_history,
            output_dir=Path(args.history_dir),
            placeholders={
                **result.placeholders,
                "EXECUTION_ARN": result.execution_arn,
            },
            options={key: value for key, value in vars(args).items() if not key.startswith("_")},
            aws_clients=aws_clients,
        )
        errors = list(hook(context))
    except Exception as exc:
        errors = [f"Extension validation failed to run: {exc}"]

    if not errors:
        return result
    return replace(result, passed=False, errors=errors)


if __name__ == "__main__":
    run()
