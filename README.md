# royaltechno

An agent-facing command line client for RoyalTechno API v1. The CLI returns one
JSON object on stdout for each operation and never reports generation success
until the API returns a successful terminal job state.

## Getting started

Create a Python 3.13 virtual environment with uv, then activate it:

```bash
uv venv --python 3.13 .venv
source .venv/bin/activate
```

Install the project and its development tools:

```bash
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

The package source lives in `src/royaltechno/`. Add tests under `tests/`.

## CLI use

Install the package to register the `royaltechno` command, then provide the API
key through the runtime environment:

```bash
export ROYALTECHNO_API_KEY="…"
royaltechno models
royaltechno account
royaltechno submit --input request.json
royaltechno status JOB_ID
royaltechno wait JOB_ID --timeout 120
royaltechno cancel JOB_ID
royaltechno history --operation-id OPERATION_UUID
royaltechno history --job-id JOB_ID --since 2026-12-01T12:00:00Z --limit 100
```

`submit --input -` reads JSON from stdin. Save the returned `idempotency_key`
and pass it back with `submit --idempotency-key UUID` when retrying the same
request. The key is bound locally to the canonical request and API-key
fingerprint. For an ambiguous submission past the API's 24-hour idempotency
window, use `royaltechno reconcile UUID --job-id JOB_ID` or provide an explicit
RoyalTechno confirmation with `--resolution not_created|completed` and
`--confirmation-ref REF`.

The CLI reads optional policy values from `./royaltechno.toml` in its current
working directory. Omitted values use the constitutional v1 defaults; invalid
or unsafe values fail before any HTTP request. The API key is never read from
that file or persisted. Local state is shared by processes in
`~/.local/state/royaltechno` unless `ROYALTECHNO_STATE_DIR` is set.

## Execution history

Logging is enabled automatically for `submit`, `status`, `wait`, `cancel`,
`reconcile`, `models`, and `account`; no extra launch flag or logging service is
required. `history` reads the saved events locally and does not submit billable
jobs. Help and history reads do not create history events.

Each command that operates on a job or reads models/account data returns an
`operation_id`. Use it to inspect that invocation, including validation
failures:

```bash
royaltechno history --operation-id OPERATION_UUID
royaltechno history --idempotency-key IDEMPOTENCY_UUID --limit 50
royaltechno history --job-id JOB_ID --since 2026-12-01T12:00:00Z --until 2026-12-06T12:00:00Z
```

Choose exactly one selector. The full command syntax is:

```text
royaltechno history (--operation-id UUID | --idempotency-key UUID | --job-id ID)
                    [--since RFC3339] [--until RFC3339]
                    [--limit N] [--cursor TOKEN]
```

`--operation-id` selects one invocation, including an invocation rejected before
a job was created. `--idempotency-key` selects a logical submission across
invocations, and `--job-id` selects observations of the server job. UUID selectors
require UUID v4 values. Time filters require a timezone, for example
`2026-12-06T12:00:00Z` or `2026-12-06T13:00:00+01:00`; `--since` is inclusive and
`--until` is exclusive. When both are supplied, `--since` must precede `--until`.

Use `royaltechno history --help` for argument help. After installing the package,
the equivalent module invocation is `python -m royaltechno.cli history ...`.

History is local JSON from `history.sqlite3` in the state directory. Operation
selectors work without an API key. Job and idempotency selectors require
`ROYALTECHNO_API_KEY`; it is used only to calculate a local scope and is never
sent over the network. The history command does not load API policy or initialize
the API client. Results retain events for 120 hours and use ascending timestamps.
The default page size is 100; set `--limit` from 1 to 1000. Read events from
`data.events` and pass `data.next_cursor` back as `--cursor` until it is `null`:

```bash
royaltechno history --job-id JOB_ID --limit 50
# Copy data.next_cursor from the response; keep the same key, selector,
# time filters, and limit on subsequent pages.
royaltechno history --job-id JOB_ID --limit 50 --cursor 'NEXT_CURSOR'
```

Pagination excludes events inserted after the first page's snapshot. Start a new
query to see newer events. Retention can remove expired events between pages;
`next_cursor: null` means the end of the selection, not a complete job lifetime.

Results include `completeness` and `completeness_reasons`. `full` is available
only when an operation has contiguous persisted sequence evidence and a clean
final marker. Job and idempotency searches cannot prove a job's entire lifetime,
so they report `unknown/lifecycle_not_proven` unless the store proves a gap.
When history writing or cleanup fails, the current command still returns its
normal result and exit code with a bounded `diagnostics.warnings` list and
`history_incomplete: true`.

### Storage, retention, and troubleshooting

Use the same state directory for related invocations. To choose another location,
set the environment variable before launching the commands:

```bash
export ROYALTECHNO_STATE_DIR="$HOME/.local/state/royaltechno"
royaltechno history --operation-id OPERATION_UUID
```

Each event is retained for 120 hours from its occurrence, independently of job
completion. Expired events are cleaned automatically on ordinary command startup
and at least hourly during long-running operations; the history command also
attempts cleanup after reading. After inactivity, cleanup resumes on the next
invocation. It never removes operational job or idempotency state. No separate
scheduled cleanup command is needed, and events from before logging was introduced
cannot be reconstructed.

The history directory is private to the local user (0700), and history files use
0600 permissions. SQLite may create `history.sqlite3-wal`, `history.sqlite3-shm`,
and `history.sqlite3.init.lock` alongside the database. Leave these files in place
while commands are running; do not remove the shared state directory to clear
logs, because it also contains submission and recovery state. History excludes
API keys, authorization headers, prompts, request/response payloads, and media.

An empty successful selection has `data.events: []` and exit code 0. It can mean
that the identifier has no retained events, the time filters exclude them, or the
history file does not exist. A failed history read instead returns
`outcome: "error"` and exit code 1. Check `error.code`:

| Code | Action |
|---|---|
| `invalid_arguments` | Check the selector, UUID, timezone, time range, and page limit. |
| `invalid_cursor` | Restart the query without a cursor, then keep the returned token and original filters together. |
| `missing_api_key` | Supply the original runtime API key for job or idempotency searches, or search by operation UUID. |
| `history_unavailable` | Check the state directory, user permissions, free disk space, and competing processes. Preserve a damaged database for diagnosis instead of deleting operational state. |

For `diagnostics.warnings`, inspect `history_write_failed`,
`history_cleanup_failed`, or `history_sanitization_failed`. The current business
operation continues with its normal result and exit code, but its history may be
incomplete. Resolve the storage problem before relying on subsequent history;
missing events are not backfilled and a logging warning is not a reason to submit
the same paid job again.

The local command contract is documented in
[history-cli.md](specs/002-job-execution-logging/contracts/history-cli.md).
For maintenance and mocked validation scenarios, see the
[logging quickstart](specs/002-job-execution-logging/quickstart.md) and
[history data model](specs/002-job-execution-logging/data-model.md).

All operations emit one machine-readable JSON object. Exit code `0` means the
requested data or a confirmed job state was returned. Exit code `1` means an
error, deferral, ambiguous result, reconciliation requirement, or wait timeout.
For generation, inspect `job.status`; only `succeeded` indicates success.

See the [CLI contract](specs/001-api-v1-cli/contracts/cli.md) for request and
response fields and [quickstart scenarios](specs/001-api-v1-cli/quickstart.md)
for the mocked integration checks.

## Development commands

```bash
ruff check .
ruff format .
pytest
```

## Spec-driven development

This project uses GitHub Spec Kit with its Codex integration. The generated
skills live in `.agents/skills/` and are available when you open this project
in Codex.

For each feature, use the skills in Codex chat, reviewing each artifact before
moving on:

1. `$speckit-specify` to describe the feature.
2. `$speckit-clarify` when requirements need clarification.
3. `$speckit-plan` and `$speckit-tasks` to plan the implementation.
4. `$speckit-analyze` to check the specification, plan, and tasks for consistency.
5. `$speckit-implement` to implement the tasks.
6. `$speckit-converge` to check for remaining work; repeat implementation and
   convergence until it reports `Converged`.

The project requires Python 3.13 or newer. The Spec Kit CLI requires Python
3.11 or newer. To install the CLI when you need its project-management commands,
use `uv tool install specify-cli`.

## License

This project is licensed under the [MIT License](LICENSE).
