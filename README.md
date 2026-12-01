# royaltechno

A Python project.

## Getting started

Create a Python 3.11 virtual environment with uv, then activate it:

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate
```

Install the project and its development tools:

```bash
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

The package source lives in `src/royaltechno/`. Add tests under `tests/`.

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

The project and Spec Kit CLI require Python 3.11 or newer. To install the CLI
when you need its project-management commands, use `uv tool install specify-cli`.
