# DAG requirements

This suite defines the history contracts for the experimental DAG API. The
requirement files are language-neutral. Each SDK repository supplies handlers
through its own conformance template.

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
  "started": [],
  "values": {
    "merge": 23
  }
}
```

`counts` contains `[successCount, failureCount, skippedCount, totalCount]`.
`started` contains task names in registration order. A scenario can omit
`started` or `values` when they do not add information.

## Why every requirement is disabled

Every DAG requirement has `optional: true`. No SDK on `main` has a DAG handler.
The runner therefore reports the requirements as `UNCOVERED` with
`optional: true`, or as `OPTIONAL_FAILED` if a handler appears before its task.
Neither status blocks the `failed` or `failed+uncovered` exit-code policy.

The suite also remains discoverable through `--suite all`. The optional flag is
the existing per-requirement mechanism that keeps this change from breaking an
SDK's current CI.

## Enable one requirement

Use this sequence for each requirement:

1. Implement the plan task named in the file's top comment.
2. Add the handler and its `TestingMetadata.TestDescription` ID to the SDK's
   conformance template.
3. Run the requirement against that SDK and fix failures.
4. Remove `optional: true` from the requirement file in this repository.
5. For any SDK that is not ready, declare the ID under a function's
   `TestingMetadata.NotImplemented` list in that SDK's own template. Remove the
   declaration when its handler is ready. This is the per-SDK transition
   mechanism.
6. Run the SDK conformance job with `--fail-on failed+uncovered`. Once the
   optional flag is removed, a ready SDK without a handler blocks on
   `UNCOVERED`.

Step 5 prevents one unready SDK from blocking while another SDK enables the
same requirement. A `NotImplemented` declaration must not hide a handler that
already exists. The runner warns about that stale state.

## Cross-run ID stability

Requirements `13-3` and `13-4` use the same DAG with different completion
orders. The task IDs must be equal for equal task names across the two runs.
The current runner validates one execution at a time, so it cannot compare two
history files. The files assert the initial task events and names. A later CI
check must compare the saved history JSON for the two IDs.

Do not add `ExpectedEventCount` to these files yet. The runner on `main` does
not implement that field. A separate runner change must add and test it before
the requirements can use it.
