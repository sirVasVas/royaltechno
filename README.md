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
