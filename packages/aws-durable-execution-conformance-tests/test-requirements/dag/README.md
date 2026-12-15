# DAG requirements

This suite defines the history contracts for the experimental DAG API. The
requirement files are language-neutral. Each SDK repository supplies handlers
through its own conformance template.

## Task API

Each task uses the DAG context's public method for its operation. A handler names
the operation and the task, for example "a step task fetch". The public methods
cover step, wait, invoke, waitForCondition, runInChildContext, map, parallel,
waitForCallback, and `dag` for a nested DAG. Method names follow each SDK's native operation
names. Go uses package functions because Go methods cannot have type parameters.

Each public method registers exactly one task. The task name is the operation
name. The task adds no operation of its own. Requirements use only the public
per-operation task methods.

Every operation callback takes `deps` first. This applies to tasks with no deps.
An ordering-only dependency adds no entry to `deps`.

## Callback task history

A waitForCallback task uses the native one-level shape. The `WaitForCallback`
context carries the task name and explicit task ID. Its `ParentId` is the DAG
context. `CallbackStarted`, the submitter step events, and `CallbackSucceeded`
use the `WaitForCallback` context as their parent. No `SubType: Callback` context
wraps the `WaitForCallback` context.

## Requirement IDs

The suite uses the `13` prefix. The `10` prefix already belongs to the plugin
suite, so the DAG suite cannot use the `10-*` IDs used by older DAG branches.

Each file names its implementation-plan task in a top comment. The task must
land before the requirement can pass.

## Result convention

Most handlers return this JSON object:

```json
{
  "reason": "ALL_COMPLETED",
  "statuses": {
    "fetch": "SUCCEEDED",
    "merge": "SUCCEEDED"
  },
  "counts": [2, 0, 0, 2],
  "skipReasons": {},
  "started": [],
  "values": {
    "merge": 23
  }
}
```

`counts` contains `[successCount, failureCount, skippedCount, totalCount]`.
`skipReasons` maps a skipped task name to `RUN_IF_PREDICATE` or `TRIGGER_RULE`. It
is empty when no task was skipped. `started` contains task names in registration
order. A scenario can omit `started` or `values` when they do not add information.

Handlers read task outcomes through the SDK's task-outcome accessor. TypeScript
uses `tasks[name]`. Python uses `results[name]`. Java uses `getTask`. Go uses
`TaskByName`. Rust uses `task`.

## Why every requirement is disabled

Every DAG requirement has `optional: true`. No SDK on `main` has a DAG handler.
The runner therefore reports the requirements as `UNCOVERED`. If an SDK adds a
handler before the requirement's plan task lands, a passing handler reports
`PASSED`. A failing handler reports `OPTIONAL_FAILED`. Only the failing early
handler is `OPTIONAL_FAILED`. `UNCOVERED`, `OPTIONAL_FAILED`, and
`NOT_IMPLEMENTED` never block the `failed` or `failed+uncovered` exit-code policy.

The suite also remains discoverable through `--suite all`. The optional flag is
the existing per-requirement mechanism that keeps this change from breaking an
SDK's current CI.

## Enable one requirement

Use this sequence for each requirement:

1. Implement the plan task named in the file's top comment.
2. Add the handler and its `TestingMetadata.TestDescription` ID to the SDK's
   `template_dag.yaml`.
3. Run the requirement against that SDK and fix failures.
4. Remove `optional: true` from the requirement file in this repository.
5. For any SDK that is not ready, declare the ID under a function's
   `TestingMetadata.NotImplemented` list in that SDK's own template. Remove the
   declaration when its handler is ready. This is the per-SDK transition
   mechanism.
6. Add `--fail-on failed+uncovered` only to the DAG suite's runner call. Every
   SDK runs one runner call per suite. The JS, Python, Java, and Go workflows in
   `.github/workflows/conformance-tests.yml` run one matrix job per suite. Each
   job calls the runner once with `--suite ${{ matrix.suite }}`. Add the flag in
   that call only when `${{ matrix.suite }}` is `dag`. Rust's
   `scripts/conformance.sh` loops over `SUITES` and calls the runner once per
   suite. Add the flag only to the `dag` iteration. Every other suite call omits
   `--fail-on` and keeps the default `failed` policy. Under `failed`, a
   non-optional `UNCOVERED` does not block, so existing gaps in the `parallel`
   and `plugin` suites do not fail CI. If an SDK later runs all suites in one
   runner call, split the DAG suite into its own call before adding the flag.
7. Keep at least one DAG handler in the SDK's `template_dag.yaml`. The runner
   exits 0 before it builds a report when the selected suite has no handler in
   the template (`app.py:338-342`). The `--fail-on` policy cannot catch that
   case.

Step 5 prevents one unready SDK from blocking while another SDK enables the
same requirement. A `NotImplemented` declaration must not hide a handler that
already exists. The runner warns about that stale state.

## Start order

Several requirements assert EventIds for start events. The DAG spec fixes those
ids. When several tasks become ready at the same moment, the scheduler starts
them in registration order, up to `maxConcurrency`. A DAG uses `maxConcurrency`
40 when the handler omits it. An explicit value wins. `map` and `parallel` tasks
keep their own default. A task becomes ready when its last dependency reaches a
terminal state. Completion order of concurrent tasks is not part of the
contract. The requirements assert only the start events fixed by this rule.

## Cross-run ID stability

Requirement `13-3` runs the same handler twice with different completion orders.
Requirement `13-4` is merged into `13-3`.

The two `Executions` entries set different wait durations. They share one
placeholder scope. The wait task IDs bind in the first execution. The histories also
assert the `after_slow`, `after_fast`, and `merge` start events with shared
placeholders. The second execution must bind the same task ID for each task name.
A difference fails the requirement.

This requirement needs the runner change from PR #235. The runner on `main` does
not support `Executions`.

## Event counts

The suite asserts no event counts (decision 13.6).
