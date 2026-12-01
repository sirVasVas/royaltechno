# royaltechno Constitution

## Core Principles

### I. Python Compatibility
Runtime code MUST support Python 3.11 and newer, matching the `requires-python`
value in `pyproject.toml`. Syntax and standard-library APIs MUST remain available
on the oldest supported Python version.

### II. Installable Package Structure
Importable application code MUST live under `src/royaltechno/`. Package metadata
and dependency declarations MUST be maintained in `pyproject.toml`. Runtime
dependencies MUST be added only when needed by a project requirement.

### III. Tested Behavior
New or changed behavior MUST have automated coverage using pytest. Tests MUST live
under `tests/` and MUST be runnable with the documented `pytest` command. Tests
for API integrations MUST use mocked HTTP responses by default and MUST NOT
submit billable live jobs.

### IV. Consistent Code Quality
Python code MUST pass the repository's configured Ruff checks. Ruff's configured
Python target and line length in `pyproject.toml` define the lint and formatting
baseline.

### V. Specification Before Feature Implementation
Feature work MUST begin with a reviewed specification, followed by a plan and
actionable tasks. Implementation MUST be checked against those artifacts, and
remaining work MUST be resolved through implementation and convergence.

### VI. RoyalTechno API Contract and Resilience
The RoyalTechno client MUST follow the published API contract at
`https://royaltechno.ai/api-docs` and use the configured API base URL
`https://api.royaltechno.cc/v1`. API keys MUST come from runtime secret
configuration; they MUST NOT be committed or written to logs. Billable job
submissions MUST use one `Idempotency-Key` per logical job, reuse that key only
for retries, and retain returned cost information for reconciliation. The client
MUST NOT resubmit queued or processing jobs. Polling, concurrency, and retries
MUST honor the documented intervals, ETag behavior, `Retry-After` header, and
current account limits; `queue_full` submissions MUST wait for capacity rather
than retrying the POST. Non-retryable 4xx responses MUST be surfaced for
correction instead of retried.

## Additional Constraints

The supported runtime baseline is Python 3.11 or newer. Development dependencies
belong in the `dev` optional extra. RoyalTechno API model capabilities, pricing,
and account limits can change; client behavior MUST use live API data where the
contract provides it instead of treating documentation examples as current
catalog data.

## Development Workflow

Use the Codex Spec Kit skills for feature work: `$speckit-specify`,
`$speckit-clarify` when needed, `$speckit-plan`, `$speckit-tasks`,
`$speckit-analyze`, `$speckit-implement`, and `$speckit-converge`. Review each
artifact before proceeding. Run `ruff check .` and `pytest` when validating a
change, and use `ruff format .` to apply the configured formatting.

## Governance

This constitution governs project planning and implementation. Amendments MUST
be recorded in this file and reviewed with the change they govern. Version
changes follow semantic versioning: increment the major version for incompatible
principle changes, the minor version for new or materially expanded principles,
and the patch version for clarifications. Changes MUST be reviewed for alignment
with the constitution and its affected specifications.

**Version**: 2.1.0 | **Ratified**: 2026-12-01 | **Last Amended**: 2026-12-01
