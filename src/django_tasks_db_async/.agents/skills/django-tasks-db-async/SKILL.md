---
name: django-tasks-db-async
description: Official django-tasks-db-async usage guidance. Use when integrating, running, or troubleshooting the db_async_worker command in a Django project, including queues, concurrency, batch mode, reload, shutdown, signals, and OpenTelemetry tracing.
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
- `--concurrency`: worker coroutines, 10 by default. Each can hold a database
  connection, so size it to the database's connection limit.
- `--interval`: seconds between polls when the queue is empty.
- `--batch`: process outstanding tasks and exit, for cron jobs.
- `--max-tasks`: maximum number of tasks each worker executes before stopping.
- `--reload` / `--no-reload`: restart on code changes. Defaults to `DEBUG`; do not use
  it in production.

SIGTERM and SIGINT stop polling and wait for running tasks to finish, so give the process
a long enough termination grace period.

## Observability

Each execution creates an OpenTelemetry `CONSUMER` span using the active
`TracerProvider`; configure the SDK and exporter in the application. The worker also sends
the `task_started` and `task_finished` signals.

## Troubleshooting

- Tasks stay ready: check that `--queue-name` and `--backend` match the enqueued task.
- Import error mentioning the `compat` extra: Django is older than 6.0 and the extra is
  not installed.
- Too many database connections: lower `--concurrency`.
