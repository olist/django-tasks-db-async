# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-31

### Added

- `django.tasks.stuck` metric, which counts the tasks that `requeue_stuck_tasks` requeues or marks as
  failed, by task, queue, backend and outcome.

### Changed

- The tasks that `requeue_stuck_tasks --max-attempts` marks as failed have the new
  `django_tasks_db_async.exceptions.MaxAttemptsExceededError` as their exception, instead of
  `RuntimeError`, which it inherits from, so they can be told apart from other failures. Their
  traceback starts with the new name too.

### Fixed

- `requeue_stuck_tasks` sends the `task_finished` signal for each task that `--max-attempts` marks
  as failed, so the code that reacts to failed tasks also learns about them.

## [0.1.0] - 2026-12-30

### Added

- `requeue_stuck_tasks` command, which makes the tasks that have been in the `RUNNING` state for
  too long, such as the ones of a worker that was killed, ready to run again. With
  `--max-attempts`, it marks the ones that were already claimed that many times as failed.
- Python 3.15 support (with Django 6.1).
- `--exclude-queues` option to `db_async_worker`, mirroring the same option in `db_worker`:
  the queues to skip when `--queue-name` is `*`.
- `--no-startup-delay` flag to `db_async_worker`, mirroring the same option in `db_worker`.
- `--suppress-polling-instrumentation` flag to `db_async_worker`, which suppresses the
  OpenTelemetry instrumentation of the queries that poll the queue and claim tasks. Requires
  the new `instrumentation` extra (`opentelemetry-instrumentation` 0.55b0 or newer).
- A `django-tasks-db-async` Agent Skill, following the
  [Library Skills](https://library-skills.io/) project, bundled with the package.

### Changed

- `db_async_worker` polls the queue from a single coroutine, instead of one per
  `--concurrency` slot, and claims in one transaction as many tasks as there are idle slots.
  An idle worker now runs one polling query per `--interval`, whatever its concurrency. As a
  consequence, a new task can wait up to `--interval` to start; lower it if that matters.
- Tasks are claimed with the `--worker-id` itself: the `worker_ids` of a task and the
  `messaging.client.id` span attribute no longer end in a `-NN` suffix.
- `--max-tasks` is now the total number of tasks the process executes. It used to stop the
  process when any of its `--concurrency` coroutines reached the limit, so more tasks ran.
- The random delay of up to 1 second before the first poll now happens once per process, and can
  be skipped with `--no-startup-delay`.
- A second `SIGTERM` or `SIGINT` cancels the running tasks, which are recorded as failed, and
  `db_async_worker` exits with an error. It used to be ignored. A third one kills the process.
- `SIGQUIT` stops `db_async_worker` as `SIGTERM` does, instead of killing it.
- An idle `db_async_worker` stops as soon as it receives a signal, instead of after `--interval`.
- `db_async_worker` rejects invalid options on startup, as `db_worker` does: a `--backend`
  that is not configured or is not a database backend, a negative or non-finite `--interval`,
  a `--max-tasks` lower than 1, and a `--worker-id` that is empty or longer than 64 characters.
- `db_async_worker` rejects a `--concurrency` lower than 1, instead of running no task.
  `Worker` raises `ValueError` for it.

### Fixed

- `db_async_worker` no longer crashes when the database is locked while it claims tasks, which
  happened on SQLite when several workers competed for them. It now tries again after `--interval`, and
  claims tasks in an exclusive transaction on SQLite, as `db_worker` does.
- `db_async_worker` works on MySQL and MariaDB. Claiming a task used to fail, because it
  required `FOR NO KEY UPDATE`, which only PostgreSQL supports.
- `db_async_worker` claims tasks in a transaction of the database that stores them, instead of
  always the `default` one, so it works with a database router.
- `--queue-name` processes all queues when `*` is one of several names, as `db_worker` does.
  It used to look for a queue named `*`.
- `db_async_worker` reuses database connections between tasks when `CONN_MAX_AGE` allows it.
  Each task used to run in a new thread, so its connection was never reused, and was left
  open instead of being closed when the task finished. The worker now also closes its
  connections when it stops.
- `db_async_worker` no longer crashes on startup on Python 3.10 and 3.11, where
  `asyncio.Runner` and/or `asyncio.eager_task_factory` are unavailable.

## [0.0.2] - 2026-09-21

### Changed

- Refreshed project metadata and test coverage for Django 5.2 through 6.1 and Python
  3.10 through 3.14.

### Fixed

- Declared the missing direct runtime dependencies and added a `deptry` check to CI.
- Added compatibility shims for `TaskGroup` and signal dispatch across supported Django and
  Python versions.

### Added

- Added workspace-level Python configuration to streamline local development and testing.
- Added `--reload` / `--no-reload` flag to `db_async_worker`, mirroring the same option in
  `db_worker`. When enabled, the worker restarts automatically on code changes using Django's
  autoreloader. Defaults to `DEBUG`. Incompatible with `--batch` (reload is silently disabled
  when both are specified).

### Removed

- Support for Django 4.2, 5.0 and 5.1. Django 5.2 or newer is now required.

## [0.0.1] - 2026-04-30

### Added

- `db_async_worker` management command with configurable queue names, polling interval,
  batch mode, concurrency, max-tasks limit, and graceful SIGTERM/SIGINT shutdown.
- Atomic task claiming using `SELECT FOR UPDATE SKIP LOCKED` to avoid double-processing
  under concurrent workers.
- OpenTelemetry instrumentation: each task execution produces a `CONSUMER` span following
  the messaging semantic conventions (`messaging.system`, `messaging.destination.name`,
  `messaging.message.id`, `messaging.operation.name`, etc.).
- `task_started` and `task_finished` signals dispatched around every task execution.
- Support for Django 4.2, 5.0, 5.1, 5.2, and 6.0.
- Support for Python 3.10, 3.11, 3.12, 3.13, and 3.14.

### Fixed

- Added compatibility support for `TaskGroup` on Python 3.10 via the backport package.
- Correct signal dispatching on Django versions prior to 5.0 by using sync send.

### Changed

- Extracted the Django task compatibility layer into a dedicated `_compat` module.
- Improved linting and project metadata declarations.

[Unreleased]: https://github.com/olist/django-tasks-db-async/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/olist/django-tasks-db-async/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/olist/django-tasks-db-async/compare/v0.0.2...v0.1.0
[0.0.2]: https://github.com/olist/django-tasks-db-async/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/olist/django-tasks-db-async/releases/tag/v0.0.1
