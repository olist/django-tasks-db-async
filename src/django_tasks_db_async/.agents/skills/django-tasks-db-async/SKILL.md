---
name: django-tasks-db-async
description: Official django-tasks-db-async usage guidance. Use when integrating, running, or troubleshooting the db_async_worker and requeue_stuck_tasks commands in a Django project, including queues, concurrency, batch mode, reload, shutdown, stuck tasks, signals, and OpenTelemetry tracing.
---

# django-tasks-db-async

Official skill for running tasks stored by `django-tasks-db` with an async worker.

Use this skill when changing a Django application where `django-tasks-db-async` is
already installed. It describes consumer-side integration and usage; do not modify the
library itself unless the user asks to change it.

## Configure

1. On Django 5.2, install `django-tasks-db-async[compat]`. Django 6.0+ needs no extra.
2. Add `"django_tasks_db"` and `"django_tasks_db_async"` to `INSTALLED_APPS`.
3. Configure the backend, listing every queue the project uses:

   ```python
   TASKS = {
       "default": {
           "BACKEND": "django_tasks_db.DatabaseBackend",
           "QUEUES": ["default", "emails"],
       },
   }
   ```

4. Apply migrations with `python manage.py migrate`.

## Define and enqueue tasks

This package only provides the worker. Define tasks with the standard API, from
`django.tasks` on Django 6.0+ or `django_tasks` on Django 5.2:

```python
from django.tasks import task


@task(queue_name="emails")
async def send_welcome(user_id: int) -> None: ...


send_welcome.enqueue(user_id=1)
```

Both `async def` and regular functions work. Prefer `async def` for I/O-bound work, and
never block the event loop inside one: all worker coroutines share it.

## Run the worker

```console
python manage.py db_async_worker --queue-name=default,emails --concurrency=4
```

- `--queue-name`: comma-separated queues, or `'*'` for all. Defaults to `default` only.
- `--exclude-queues`: comma-separated queues to skip. Only valid with `--queue-name='*'`.
- `--concurrency`: maximum number of tasks running at the same time, 10 by default. Each
  running task can hold a database connection, and polling uses one more, so size it to
  the database's connection limit.
- `--interval`: seconds between polls when the queue has fewer ready tasks than idle
  slots. A single coroutine polls for the whole process, so a new task can wait up to
  this long; lower it when tasks must start sooner. Must be 0 or greater.
  Also the wait before trying again when the database is locked, including with `--batch`.
- `--batch`: process outstanding tasks and exit, for cron jobs.
- `--max-tasks`: maximum number of tasks the process executes before stopping. Must be
  greater than 0. With `--reload`, the process stays alive after that, watching for code
  changes.
- `--no-startup-delay`: skip the random delay of up to 1 second before the first poll, which
  keeps workers that start together from polling at the same time. Also skipped when
  `--interval` is 0.
- `--worker-id`: recorded in the `worker_ids` of every task the process claims. Must be
  unique across the worker pool, with up to 64 characters; generated when omitted.
- `--backend`: alias of the backend in `TASKS`, `default` when omitted. Must be a database
  backend.
- `--reload` / `--no-reload`: restart on code changes. Defaults to `DEBUG`; do not use
  it in production, because a restart or shutdown does not let running tasks finish cleanly:
  their result is not saved and they stay in the `RUNNING` state.
- `--suppress-polling-instrumentation`: create no telemetry for the queries that poll the
  queue and claim tasks. Requires `django-tasks-db-async[instrumentation]`.

Without `--reload`, SIGTERM, SIGINT and SIGQUIT stop polling and wait for running tasks to
finish, so give the process a long enough termination grace period. A second signal cancels the
running tasks, which are recorded as failed; regular functions cannot be cancelled, so the
worker still waits for them, but records them as failed. A third one kills the process.

## Requeue stuck tasks

The tasks of a worker that is killed stay in the `RUNNING` state. Schedule this command, e.g. in a
cron job, to make them ready again:

```console
python manage.py requeue_stuck_tasks --queue-name='*' --min-age-minutes=60 --max-attempts=3
```

- `--queue-name`: comma-separated queues, or `'*'` for all. Defaults to `default` only.
- `--min-age-minutes`: how long ago a running task must have started to be requeued, 30 by
  default. Keep it above the duration of the longest task: the command cannot tell whether the
  worker is alive, so a task still running past it runs twice.
- `--backend`: alias of the backend in `TASKS`, `default` when omitted.
- `--max-attempts`: mark a stuck task as failed, instead of requeuing it, when workers have already
  claimed it this many times. Unlimited by default, so set it when scheduling the command: a task
  that kills its worker is otherwise requeued forever, interrupting the tasks that run beside it.
  The tasks marked as failed have `django_tasks_db_async.exceptions.MaxAttemptsExceededError`, a
  `RuntimeError`, as their exception: use it to find them by `exception_class_path`, or to handle them
  apart in a receiver, with `task_result.errors[-1].exception_class`, which needs this package
  installed in the process that reads it.
  `task_finished` is sent for each task marked as failed, unless its function or queue no longer
  exists. The receivers run in the process of the command, and their errors are only logged. If the
  worker of the task is still alive, it overwrites the failure when the task ends and sends the
  signal again, so receivers must tolerate a second one for the same task.
- `--dry-run`: only show how many tasks would be requeued or marked as failed.

Make tasks idempotent before using it, as the killed worker may have executed part of them.

## Observability

Each execution creates an OpenTelemetry `CONSUMER` span using the active
`TracerProvider`; configure the SDK and exporter in the application. The worker also sends
the `task_started` and `task_finished` signals.

`requeue_stuck_tasks` counts the tasks it changes in the `django.tasks.stuck` metric, by
`django.tasks.task.name`, `messaging.destination.name` (the queue), `django.tasks.backend` and
`django.tasks.stuck.outcome` (`requeued` or `failed`). Use it to alert on workers that are being
killed. It needs a `MeterProvider` in the process of the command, not only in the worker. Each run
exports its own count, starting from zero: sum the points instead of using `rate()` or `increase()`,
or export with delta temporality if the backend supports it.

When the database driver is instrumented, each poll creates traces of its own, even with an
empty queue. Use `--suppress-polling-instrumentation` to drop their spans and metrics; task
executions, including their queries, are still traced.

## Troubleshooting

- The worker logs nothing, or only failures: configure the `django_tasks_db_async` logger in
  `LOGGING`, with the `INFO` level and a handler. The command does not configure logging, and
  ignores `--verbosity`.
- Tasks stay ready: check that `--queue-name` and `--backend` match the enqueued task.
- Tasks stay running after a worker was killed: schedule `requeue_stuck_tasks`.
- Import error mentioning the `compat` extra: Django is older than 6.0 and the extra is
  not installed.
- Polling is still traced with `--suppress-polling-instrumentation`: check that
  `opentelemetry-instrumentation` is 0.55b0 or newer. Older versions ignore the option
  without an error; installing the `instrumentation` extra enforces the minimum.
- Too many database connections: lower `--concurrency`.
