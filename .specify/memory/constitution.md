# royaltechno Constitution

## Core Principles

### I. Python Compatibility
Runtime code MUST support Python 3.13 and newer, matching the `requires-python`
value in `pyproject.toml`. Syntax and standard-library APIs MUST remain available
on the oldest supported Python version.

### II. Installable Package Structure
Importable application code MUST live under `src/royaltechno/`. Package metadata
and dependency declarations MUST be maintained in `pyproject.toml`. Runtime
dependencies MUST be added only when needed by a project requirement.

### III. Tested Behavior
New or changed behavior MUST have automated coverage using pytest. Tests MUST live
under `tests/` and MUST be runnable with the documented `pytest` command. Tests
for API integrations MUST use mocked HTTP responses by default, verify API-limit
enforcement, retries, and idempotency-key handling, and MUST NOT submit billable
live jobs.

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
configuration; they MUST NOT be committed or written to logs. The utility MUST
enforce request-rate and job-concurrency limits before dispatch, using current
account limits and never exceeding 20 in-flight jobs per API key or any lower
account or model-family limit. Under the current API contract, request rates
MUST stay within 25 requests per second per key with bursts up to 100 and 50
requests per second per IP with bursts up to 200, or any lower account limits.
The utility MUST follow updated published ceilings if they change. A shared
scheduler MUST poll images and audio no more often than every 5 seconds, video
every 10 seconds, and chains every 30 seconds; it MUST use ETags when available
and preserve the polling interval on 304 responses. Every HTTP request MUST
have a bounded timeout, defaulting to 30 seconds. The utility MUST not resubmit
queued or processing jobs. It MUST honor `Retry-After`, documented backoff of 2
seconds doubling up to 60 seconds with up to 20% jitter and a maximum of six
attempts. Only eligible 429 and 503 responses may be retried, and the same
idempotency key MUST be reused for retries of one logical job. A `queue_full`
response MUST defer submission until capacity is available; other non-retryable
4xx responses MUST be surfaced for correction. Returned cost information MUST
be preserved for reconciliation.

### VII. Agent-Usable Interface
The utility MUST provide agents with a documented, predictable interface.
Inputs MUST be validated before an API request is sent. Results MUST be
machine-readable and distinguish accepted or queued jobs, processing jobs,
successful jobs, failed jobs, and canceled jobs. Results MUST preserve the job
identifier and, when supplied by the API, output URLs, cost, notices, and
structured error details. The utility MUST report success only after the API
reports a successful terminal status. The first release MUST expose
agent-facing capabilities only through a command-line interface (CLI). An MCP
server or standalone public Python library interface MUST remain out of scope
for the first release. For each new billable job, the utility MUST generate a
unique idempotency key, send it to the API, and return it in the CLI's
machine-readable result after the submission attempt, including when the outcome
is ambiguous. The CLI MUST let an external caller pass that returned key back to
retry the same logical operation. It MUST bind the key to the original request
and reject reuse with different input; it MUST NOT silently generate a new key
for a retry. Adding another agent-facing transport MUST be handled through a
reviewed feature specification.

### VIII. Upstream API Version Tracking and Migration
The first release MUST target RoyalTechno API v1. The upstream API version is
distinct from this project's version and MUST be explicit in the client
configuration and contract tests. Before each project release and before
changing API behavior, maintainers MUST review RoyalTechno's published API
documentation and OpenAPI contract for new versions, changes, or deprecations.
Each new API version MUST receive a compatibility assessment and a reviewed
feature specification before adoption. The client MUST NOT switch versions
automatically. A migration MUST include updated contract tests and a reviewed
plan for existing v1 users before v1 support is removed.

### IX. Configurable API Policy
All tunable API policy values MUST be represented in one documented
configuration file. Defaults MUST be defined by this constitution: API version
v1; no more than 20 in-flight jobs per API key; published request-rate ceilings
and polling intervals in Principle VI; a 30-second HTTP timeout; and the retry
statuses, backoff, jitter, and attempt limit in Principle VI. If the file is
absent, the utility MUST use those defaults. If it is present but omits values,
the omitted values MUST inherit the defaults. Valid configured values MUST
override defaults within the limits of this constitution and the live API
contract. A configuration MUST NOT relax published service ceilings, live
account limits, minimum polling intervals, or retry safeguards. Utility-managed
idempotency-key generation, return, and same-request reuse MUST NOT be disabled
or replaced by configuration. Invalid configuration MUST fail with an
actionable error instead of being silently ignored. API keys MUST NOT be stored
in this configuration file. Its path and format MUST be set through a reviewed
feature specification.

## Additional Constraints

The supported runtime baseline is Python 3.13 or newer. Development dependencies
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

**Version**: 2.5.1 | **Ratified**: 2026-12-01 | **Last Amended**: 2026-12-02
