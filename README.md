# django-tasks-db-async

[![PyPI - Version](https://img.shields.io/pypi/v/django-tasks-db-async.svg)](https://pypi.org/project/django-tasks-db-async)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/django-tasks-db-async.svg)](https://pypi.org/project/django-tasks-db-async)

Async worker for [django-tasks-db](https://github.com/RealOrangeOne/django-tasks-db) with OpenTelemetry instrumentation.

Following the [Library Skills](https://library-skills.io/) project, the
installed package includes a `django-tasks-db-async` Agent Skill under
`django_tasks_db_async/.agents/skills/django-tasks-db-async/SKILL.md` to help
coding agents integrate and use the library in Django projects.

---

## Table of Contents

- [Requirements](#requirements)
- [Installation](#installation)
- [Configuration](#configuration)
- [Running the worker](#running-the-worker)
- [Requeuing stuck tasks](#requeuing-stuck-tasks)
- [OpenTelemetry](#opentelemetry)
- [License](#license)

## Requirements

- Python 3.10+
- Django 5.2+
- Linux or macOS (the worker relies on POSIX signal handling)

## Installation

```console
pip install django-tasks-db-async
```

On Django 5.2, which does not include `django.tasks`, install the `compat` extra:

```console
pip install "django-tasks-db-async[compat]"
```

To use `--suppress-polling-instrumentation`, install the `instrumentation` extra:

```console
pip install "django-tasks-db-async[instrumentation]"
```

## Configuration

Add both `django_tasks_db` and `django_tasks_db_async` to `INSTALLED_APPS`, then configure the `TASKS` setting to use `django_tasks_db.DatabaseBackend`:

```python
INSTALLED_APPS = [
    ...
    "django_tasks_db",
    "django_tasks_db_async",
]

TASKS = {
    "default": {
        "BACKEND": "django_tasks_db.DatabaseBackend",
        "QUEUES": ["default"],
    },
}
```

Run the database migrations to create the task result table:

```console
python manage.py migrate
```

## Running the worker

Start the worker with the `db_async_worker` management command:

```console
python manage.py db_async_worker
```

### Options

| Option | Default | Description |
|---|---|---|
| `--queue-name` | `default` | Queue(s) to process. Separate multiple with a comma. Use `*` to process all queues. |
| `--exclude-queues` | none | Queue(s) to skip. Separate multiple with a comma. Can only be used with `--queue-name='*'`. |
| `--interval` | `1` | Seconds to wait before polling again when the queue is empty or the database is locked. Must be 0 or greater. |
| `--concurrency` | `10` | Maximum number of tasks running at the same time. |
| `--batch` | `False` | Process all outstanding tasks and exit. |
| `--max-tasks` | unlimited | Maximum number of tasks the worker will execute before stopping. Must be greater than 0. With `--reload`, the process stays alive after that, watching for code changes. |
| `--backend` | `default` | Backend alias to operate on (as configured in `TASKS`). Must be a database backend. |
| `--no-startup-delay` | `False` | Do not wait up to 1 second, at random, before the first poll. The delay keeps workers that start together from polling at the same time, and is also skipped when `--interval` is 0. |
| `--worker-id` | auto | Worker identifier, must be unique across the pool. Up to 64 characters. |
| `--reload` / `--no-reload` | `DEBUG` | Restart the worker on code changes. Disabled when combined with `--batch`. Not recommended for production: a restart or shutdown does not let running tasks finish cleanly: their result is not saved and they stay in the `RUNNING` state. |
| `--suppress-polling-instrumentation` | `False` | Do not create telemetry for the queries that poll the queue and claim tasks. See [OpenTelemetry](#opentelemetry). |

> [!NOTE]
> Each running task can hold one database connection, and polling the queue uses one more.
> A `--concurrency` of 10 (the default) can therefore open up to 11 simultaneous connections.
> Make sure your database connection pool (or `CONN_MAX_AGE`) is sized accordingly, and consider
> lowering `--concurrency` if your database has a low connection limit.

### How tasks are claimed

A single coroutine polls the queue, however high `--concurrency` is, and claims in one
transaction as many tasks as there are idle slots. It only polls while a slot is idle, so a
claimed task always starts right away and no task waits in a worker that is busy while another
one is free. When the queue has fewer ready tasks than idle slots, the next poll happens after
`--interval`; lower it if new tasks must start sooner.

### Examples

Process tasks from all queues with 4 concurrent workers:

```console
python manage.py db_async_worker --queue-name='*' --concurrency=4
```

Process tasks from specific queues:

```console
python manage.py db_async_worker --queue-name=default,emails,notifications
```

Process tasks from all queues, except some:

```console
python manage.py db_async_worker --queue-name='*' --exclude-queues=emails,notifications
```

Run in batch mode — process outstanding tasks and exit (useful for cron jobs):

```console
python manage.py db_async_worker --batch
```

### Stopping the worker

Send `SIGTERM`, `SIGINT` (Ctrl+C) or `SIGQUIT` to stop the worker:

1. The first signal stops polling and waits for the running tasks to finish.
2. The second one cancels the running tasks, which are recorded as failed, and the command exits
   with an error. Regular functions cannot be cancelled, so the worker still waits for the ones
   that are running, but records them as failed.
3. The third one kills the process. The tasks still running stay in the `RUNNING` state.

With `--reload`, the worker stops at the first signal, without waiting.

### Signals

The worker dispatches the standard `task_started` and `task_finished` Django signals around each task execution, compatible with both `django.tasks` (Django 6.0+) and the standalone `django-tasks` package.

### Logging

The worker logs its startup and shutdown, and the start and end of each task, to the
`django_tasks_db_async` logger. Unlike `db_worker`, it does not configure logging itself, and
`--verbosity` does not change what it logs. Most of these messages have the `INFO` level, which
Python does not show by default, so configure the logger in the settings of your project:

```python
LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {
        "console": {"class": "logging.StreamHandler"},
    },
    "loggers": {
        "django_tasks_db_async": {"handlers": ["console"], "level": "INFO"},
    },
}
```

## Requeuing stuck tasks

When a worker is killed, the tasks it was running stay in the `RUNNING` state, and no worker picks
them up again. Run the `requeue_stuck_tasks` management command periodically, e.g. in a cron job, to
make them ready again:

```console
python manage.py requeue_stuck_tasks --queue-name='*' --min-age-minutes=60 --max-attempts=3
```

| Option | Default | Description |
|---|---|---|
| `--queue-name` | `default` | Queue(s) to process. Separate multiple with a comma. Use `*` to process all queues. |
| `--min-age-minutes` | `30` | How long ago, in minutes, a running task must have started to be requeued. Must be 0 or greater. |
| `--backend` | `default` | Backend alias to operate on (as configured in `TASKS`). Must be a database backend. |
| `--max-attempts` | unlimited | Mark a stuck task as failed, instead of requeuing it, when workers have already claimed it this many times. Must be greater than 0. |
| `--dry-run` | `False` | Show how many tasks would be requeued or marked as failed, without changing them. |

> [!WARNING]
> The command only knows when a task started, not whether its worker is still alive. A task that
> takes longer than `--min-age-minutes` is requeued while it runs, and then runs twice. Set the
> option higher than the duration of your longest task, and make tasks idempotent: a killed worker may
> have already executed part of them.

Set `--max-attempts` when you schedule the command. Without it, a task that kills its worker, e.g. by
running out of memory, is requeued forever, and each time interrupts the other tasks of the worker
that claims it.

The tasks marked as failed have `django_tasks_db_async.exceptions.MaxAttemptsExceededError` as their
exception, which tells them apart from the ones that raised an error:

```python
DBTaskResult.objects.failed().filter(
    exception_class_path="django_tasks_db_async.exceptions.MaxAttemptsExceededError",
)
```

The command sends the `task_finished` signal for each task that it marks as failed, from its own
process, so the receivers have to be connected there too, as the ones connected in `AppConfig.ready()`
are. An error in a receiver is logged and does not stop the command. The signal is not sent for a task
whose function or queue no longer exists.

If the worker of a task marked as failed is still alive, it records the result of the task when it
ends, over the failure, and sends `task_finished` again, possibly with another status. Keep
`--min-age-minutes` higher than the duration of your longest task to avoid it, and make the receivers
tolerate a second signal for the same task.

## OpenTelemetry

The worker records a span for each task execution using the [OpenTelemetry messaging semantic conventions](https://opentelemetry.io/docs/specs/semconv/messaging/). No additional configuration is required — the worker picks up whatever `TracerProvider` is active in the process.

Each span includes the following attributes:

| Attribute | Value |
|---|---|
| `messaging.system` | `django_tasks_db` |
| `messaging.operation.type` | `process` |
| `messaging.destination.name` | queue name |
| `messaging.message.id` | task result UUID |
| `messaging.client.id` | worker ID |
| `messaging.operation.name` | fully qualified task function name |

Failed tasks set the span status to `ERROR` and record the exception as a span event.

### Stuck tasks

`requeue_stuck_tasks` counts the tasks it changes in the `django.tasks.stuck` metric, with the
`MeterProvider` active in its process. A stuck task most likely means that its worker was killed. The
counter has the following attributes:

| Attribute | Value |
|---|---|
| `django.tasks.task.name` | import path of the task function |
| `messaging.destination.name` | queue name |
| `django.tasks.backend` | backend alias |
| `django.tasks.stuck.outcome` | `requeued` or `failed`, when it ran out of `--max-attempts` |

The command ends quickly, so the SDK must export the metrics when the process exits, as the
`MeterProvider` of the OpenTelemetry SDK does by default.

> [!IMPORTANT]
> Each run is a new process, so it exports its own count, starting from zero. With the default
> cumulative temporality, functions that compare consecutive points, such as `rate()` and `increase()`
> in PromQL, do not see the tasks. Sum the points instead, or set
> `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta` if your backend supports it.

### Suppressing the telemetry of queue polling

When the database driver is instrumented (e.g. with `opentelemetry-instrumentation-psycopg`), every
poll creates spans outside of any parent, so even an idle worker keeps creating traces. Use
`--suppress-polling-instrumentation`, which requires the `instrumentation` extra, to avoid them:

```console
python manage.py db_async_worker --concurrency=5 --suppress-polling-instrumentation
```

The queries that poll the queue and claim tasks then create neither spans nor database client
metrics. Errors in these queries are still raised, but without a span. The execution of each task,
including the queries it runs, is still traced.

> [!IMPORTANT]
> The option requires `opentelemetry-instrumentation` 0.55b0 or newer. The `instrumentation` extra
> enforces it, but if the package was installed another way, check its version: with 0.44b0 to
> 0.54b1 the option is accepted without an error and has no effect, because the database
> instrumentations of those versions ignore the suppression.

## License

`django-tasks-db-async` is distributed under the terms of the [MIT](https://spdx.org/licenses/MIT.html) license.
