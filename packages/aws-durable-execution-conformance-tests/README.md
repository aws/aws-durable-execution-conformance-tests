# aws-durable-execution-conformance-tests

Conformance test suite for the AWS Durable Execution SDK. Validates SDK test requirements against test cases by deploying Lambda functions, invoking them, and asserting execution history matches expected results.

This repository contains the test runner and language-neutral requirements.

-----

## Prerequisites

- Python 3.14+
- [Hatch](https://hatch.pypa.io/dev/install/) (build system and environment manager)
- SAM CLI configured with appropriate credentials

## Setup

```bash
cd aws-durable-execution-conformance-tests
hatch env create
```

-----

## Test Requirements

Test requirements are language-agnostic YAML specifications that define the **expected behavior** of durable execution SDKs. They live in the `test-requirements/` directory, organized into suites. A suite is a related group of requirements and is not limited to an SDK operation: suites may cover durable operations, cross-cutting capabilities such as serialization and deserialization, or integrations such as an OpenTelemetry plugin.

```
test-requirements/
├── step/                # 1-N: Step operation suite
├── wait/                # 2-N: Wait operation suite
├── child/               # 3-N: Child context suite
├── callback/            # 4-N: Callback suite
├── invoke/              # 5-N: Invoke (chained) suite
├── wait_for_condition/  # 6-N: Wait-for-condition suite
├── wait_for_callback/   # 7-N: Wait-for-callback suite
├── parallel/            # 8-N: Parallel operation suite
├── map/                 # 9-N: Map operation suite
├── plugin/              # 10-N: Instrumentation plugin suite
├── general/             # 11-N: Tests not specific to one operation
└── static_typing/       # 12-N: Capabilities specific to statically typed SDKs
```

Each YAML file defines a single conformance test. The naming convention is `{suite_prefix}-{number}.yaml` (e.g., `1-1.yaml` is the first step test, `4-7.yaml` is the seventh callback test).

The `general` suite contains cross-cutting SDK behavior that is not specific
to one durable operation, such as replay consistency across operation types.

The optional `static_typing` suite covers API guarantees that apply specifically
to statically typed SDKs. Dynamically typed SDKs may leave this suite uncovered.

### Placeholders and Wildcards

Test requirements use placeholders to handle values that vary between executions:

- **`'*'` (wildcard):** Matches any value. Used for timestamps and other non-deterministic fields.
- **`${ID1}`, `${ID2}`, ...:** Auto-bound ID placeholders. The validator binds these on first encounter and asserts consistency across subsequent references. For example, if `${ID1}` first matches `"abc-123"`, all later `${ID1}` references must also equal `"abc-123"`.
- **`${GEN_STR:N}`:** Generates a random alphanumeric string of length N. Used in the `Variables` section to create unique test inputs.
- **Named variables (`${VAR_NAME}`):** Defined in the `Variables` section, substituted into `Input`, `ExpectedResult`, `CallbackActions`, and `ExpectedExecutionHistory` before validation.

An expected history event can require an exact field absence with `$absent`:

```yaml
ExpectedExecutionHistory:
  - EventId: 7
    EventType: CallbackFailed
    $absent:
      - [CallbackFailedDetails, Error]
```

Each entry is a non-empty path of literal string keys. A missing parent or final
key satisfies the assertion. A present final key fails, even when its value is
`null` or `{}`; a present intermediate value must be an object. This control is
reserved at the root of an expected history event. Nested payload dictionaries
and `ExpectedResult` retain normal matching semantics. In particular, `null`
still requires a present null value and `{}` still skips a present value; neither
means that the key must be absent.

### Async Test Requirements

Tests for operations that suspend execution (wait, callback, invoke) include additional fields:

```yaml
AsyncInvoke: true
```

The validator handles the full lifecycle: invoke the function, wait for suspension, perform callback actions (if any), wait for completion, then assert the final execution history.

Callback actions can opt into a specific resume boundary:

```yaml
CallbackActions:
  - CallbackName: callback-name
    Operation: failure
    AfterInvocationCompleted: true
```

The runner waits for an `InvocationCompleted` event in the same execution whose
`EventId` is greater than the target `CallbackStarted` event's ID. Until then,
neither the action nor the callback is consumed, and history-only validation
cannot finish while that action is deferred. The existing polling timeout still
applies. If the execution becomes terminal before a matching gated action is
sent, validation fails even if that snapshot contains the completion event.
This option accepts only a boolean and defaults to `false`; missing or
false preserves immediate delivery. `Delay` is an additional delay after the
phase gate and does not itself prove that an invocation completed. Omitting
`Payload` on a failure omits `Error` from the request. The service may still
return an error-history wrapper with an empty payload. Case 25 combines an
exact empty-object regex with nested `$absent` paths that require object parents;
a literal `{}` alone remains a wildcard and must not be used to assert emptiness.

Failed executions can also assert the service-visible error. Error fields use
the same wildcards, regexes, placeholders, and partial-object matching as
execution history:

```yaml
ExpectedResult:
  ExecutionStatus: FAILED
  Error:
    ErrorType: '${/(?i).*non[-_ ]?determin.*/}'
    ErrorMessage: '${/(?i).*expected.*wait.*step.*/}'
```

### Multiple Executions

A requirement can run its handler more than once. Use this to compare values
that must be equal across executions.

Set `Executions` to a list. Each entry describes one execution:

```yaml
description: Task IDs do not depend on completion order
Executions:
  - Input:
      slowSeconds: 2
      fastSeconds: 1
    ExpectedExecutionHistory:
      - EventId: 2
        EventType: ContextStarted
        Id: ${TASK}
  - Input:
      slowSeconds: 1
      fastSeconds: 2
    ExpectedExecutionHistory:
      - EventId: 2
        EventType: ContextStarted
        Id: ${TASK}
```

The runner executes the entries in order. It also uses one placeholder scope
for the whole requirement. A placeholder binds on its first match. Every later
match must equal that value. So `${TASK}` in the first execution must equal
`${TASK}` in the second execution. A difference fails the requirement. The
error names the placeholder and shows both values. Use different placeholder
names for values that may differ between executions.

An execution entry accepts `Input`, `ExpectedExecutionHistory`, `ExpectedResult`,
`ExpectedLogs`, `CallbackActions`, `AsyncInvoke`, and `AsyncConfig`. Any other
key is an error. A top-level field of the same name applies to every entry. The
entry overrides it. `Variables` and `optional` apply to the whole requirement,
so set them at the requirement level. A requirement passes only when every
execution passes. With `optional: true`, a failure reports `OPTIONAL_FAILED`.

A suite can define a validation hook. The hook receives one execution's ARN,
timing, and history. So a suite with a validation hook rejects a requirement
that declares `Executions`. The runner reports an error before it invokes the
function. Split the executions into separate requirements to use the hook.

A requirement without `Executions` runs exactly as before. The runner saves
`<id>.json` for a single-execution requirement. For multiple executions it
saves `<id>/execution-<n>.json`.

-----

## Running the Validator

The runner accepts a SAM template whose functions map to requirement IDs through
`TestingMetadata.TestDescription`. Configure AWS credentials for an account with
permission to deploy and invoke the test resources, then run:

```bash
hatch run validate \
  --template path/to/template.yaml \
  --language python \
  --region us-west-2 \
  --suite step \
  --report console
```

The validator will:

1. Parse `TestingMetadata.TestDescription` from the supplied template
2. Load the corresponding requirement YAML for each ID
3. Deploy and invoke the mapped Lambda functions
4. Retrieve each durable execution's result and event history
5. Validate the result and history against the requirement
6. Report the status of every selected requirement

Test descriptions are validated concurrently after deployment, with up to four
workers by default. Use `--max-workers N` to tune concurrency for the test
account, or `--max-workers 1` to run sequentially.

Use `--parameter-overrides KEY=VALUE` to pass additional SAM template
parameters, such as a pre-created Lambda execution role. Explicit overrides
take precedence over values supplied by extensions.

-----

## Test Reports

The validator can emit reports in four formats via `--report` (repeatable;
defaults to `console`). Machine formats are written next to `--report-file`
(default `<history-dir>/report`), with the extension appended per format:

| Format | `--report` value | Audience | Output |
|---|---|---|---|
| Console | `console` | Human | Grouped summary printed to stdout |
| JSON | `json` | Machine | `<report-file>.json` (schema-versioned) |
| JUnit XML | `junit` | Machine → CI viewers | `<report-file>.xml` |
| GitHub summary | `github` | Human | Appended to `$GITHUB_STEP_SUMMARY` when available |

```bash
hatch run validate --template path/to/template.yaml \
                   --language python --suite step \
                   --report console json junit github --report-file build/report
```

### CloudWatch log polling

For requirements with `ExpectedLogs`, `--log-poll-timeout SECONDS` sets the
maximum polling window (default: 120 seconds). Polling starts immediately and
accumulates events across all responses, deduplicating by CloudWatch event ID.
A later response that omits a previously seen event does not remove it from
validation, and distinct events with identical messages still count separately.

A freshly deployed Lambda's log group may not yet be visible. Polling retries
`ResourceNotFoundException` within the same timeout and starts a fresh quiet
window when retrieval recovers. Records from successful pages remain accumulated
even if a later page fails. If the log group is still unavailable at the deadline,
validation raises the retrieval error instead of treating unavailable logs as an
empty result. Other retrieval errors, including access-denied errors, propagate
immediately.

Successful validation can finish early once all log expectations pass, polling
has observed at least 20 seconds, and no new execution events have appeared for
10 seconds. The 20-second minimum preserves the former 10-second pre-wait plus
10-second polling window. New events restart the quiet window, allowing late
duplicates, forbidden records, and ordering violations to be detected. Missing
or failing expectations continue until the polling timeout. An explicitly shorter
timeout still caps polling, including when it is shorter than these windows.
CloudWatch provides no completeness signal, so the quiet window is an ingestion
heuristic: records that become visible after polling stops cannot be checked.

Programmatic callers may override `log_poll_timeout_seconds` on
`validate_description` or `event_poll_timeout_seconds` on
`CloudWatchLogRetriever`; both default to the same 120-second limit. Direct
retriever calls without a `completion_check` collect events for the full window.
Timeouts must be finite and nonnegative; zero requests a single poll. An explicit
`event_poll_interval_seconds` must be finite and positive. Invalid timing values
raise `ValueError` when the retriever is constructed.

### Result statuses

Every requirement resolves to one status:

| Status | Meaning | Blocks the run? |
|---|---|---|
| `PASSED` | History + result matched | no |
| `FAILED` | Real mismatch or error | **yes** |
| `OPTIONAL_FAILED` | Failed, but requirement marked `optional: true` | no |
| `NOT_IMPLEMENTED` | Declared intentional SDK gap (see below) | no |
| `UNCOVERED` | No mapped test case in the template, and not declared | no for optional requirements; otherwise see `--fail-on` |

**Exit code** follows `--fail-on`: `failed` (default) exits non-zero only on
`FAILED`; `failed+uncovered` also treats non-optional `UNCOVERED` as blocking.
Optional requirements, `NOT_IMPLEMENTED`, and `OPTIONAL_FAILED` never block —
intentional gaps stay visible without failing the run.

### Declaring an intentional gap (`NOT_IMPLEMENTED`)

When an SDK genuinely cannot satisfy a requirement, declare it under any
function resource's `TestingMetadata.NotImplemented` list instead of silently
omitting it. The runner reports it as `NOT_IMPLEMENTED` (non-blocking) with the
reason, so the gap is tracked rather than hidden:

```yaml
Resources:
  ParallelBasic:
    Type: AWS::Serverless::Function
    TestingMetadata:
      TestDescription: ["8-1"]
      NotImplemented:
        - id: "8-13"
          reason: "toleratedFailurePercentage is rejected at build() in this SDK"
```

### JUnit details (CI correlation)

Each `<testcase>` uses `classname="{language}.{suite}"` and `name="{id}"`
(the stable key). `FAILED` maps to `<failure>`; every other non-passing status
maps to `<skipped>` so CI viewers render gaps as skipped, not failed. A
`<properties>` block plus `<system-out>` carry the correlation metadata:

```xml
<testcase classname="python.step" name="1-6" time="0.000">
  <properties>
    <property name="requirement_id" value="1-6"/>
    <property name="description"    value="Custom serdes (per-step)"/>
    <property name="language"       value="python"/>
    <property name="example"        value="StepCustomSerdes"/>
  </properties>
  <failure message="Expected Result='HELLO WORLD', got 'hello world'"/>
  <system-out>Custom serdes (per-step)</system-out>
</testcase>
```

Because `name` is the bare requirement id, JUnit files from all three SDKs can
be merged and lined up per requirement, with `classname` telling them apart.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development commands, pull-request
guidance, and rules for adding language-neutral requirement suites.

## Security

Report potential security issues through the
[AWS vulnerability reporting page](https://aws.amazon.com/security/vulnerability-reporting/).
Do not create a public GitHub issue for a security vulnerability.

## Code of Conduct

This project follows the [Amazon Open Source Code of Conduct](CODE_OF_CONDUCT.md).

## License

`aws-durable-execution-conformance-tests` is distributed under the terms of the
[Apache-2.0](https://spdx.org/licenses/Apache-2.0.html) license. See
[NOTICE](NOTICE) for additional attribution information.
