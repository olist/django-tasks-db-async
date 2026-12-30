# Contributing to django-tasks-db-async

## Setup

Install [Hatch](https://hatch.pypa.io/) 1.18 or newer. It manages every environment,
so there is no virtual environment to create or activate.

Changes must work on every Python and Django version declared in `pyproject.toml`.

## Checks

CI runs all of these:

```console
hatch test                                  # current Python
hatch test tests/test_db_async_worker.py    # a single file
hatch test --all                            # the full Python/Django matrix
hatch check code                            # Ruff lint
hatch check fmt                             # Ruff formatting
hatch check types                           # mypy and Pyrefly, strict mode
hatch run deptry .                          # dependency declarations
```

## Tests

Every behavior change needs tests:

- Group the tests for a class or module in one `Test<Name>` class, with methods named
  `test_<method>_<scenario>` (e.g. `test_run_stops_processing_when_stop_sign_is_set`), in
  the same order as the source file.
- Cover both successful and failed task execution, including the signals and the span
  each one produces.

## Conventions

- Import anything that varies between Python or Django versions from
  `src/django_tasks_db_async/_compat.py` or `django_tasks_db.compat`.
- Never call the ORM directly from a coroutine; wrap it with `sync_to_async`.
- Follow the OpenTelemetry messaging semantic conventions for span names and attributes.
- Keep task arguments and return values out of logs and span attributes.

## GitHub Actions

- Every action used in `.github/workflows/` (and local `action.yml` files) is pinned by
  `.github/workflows/actions.lock`, managed by the `gh actions-lock` extension.
- After editing a workflow or `action.yml`, run `gh actions-lock` and commit the lockfile in
  the same change. Never edit `actions.lock` by hand.
- Check with `gh actions-lock --verify` (read-only). If a tag moved upstream, investigate
  before running `gh actions-lock --relock`; never use `--accept-moved` without confirming
  why the commit disappeared.
- New workflows must declare minimal `permissions` and use `persist-credentials: false` on
  `actions/checkout`.

## Documentation

- Update `README.md` when a change affects documented behavior.
- Add user-visible changes to the `[Unreleased]` section of `CHANGELOG.md`.

## Pull requests

Keep them small and focused. Describe what changed and why, how it was tested, and any
breaking changes, migrations, or actions required from users.

## Issues

Include the django-tasks-db-async, Python, and Django versions, steps to reproduce, the expected
and observed behavior, and any traceback. Leave out tokens, credentials, and private
data.
