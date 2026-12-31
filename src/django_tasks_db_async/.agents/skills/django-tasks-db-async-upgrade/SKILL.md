---
name: django-tasks-db-async-upgrade
description: Official django-tasks-db-async upgrade guidance. Use when upgrading django-tasks-db-async in a Django project, to find and rewrite the commands, settings, and code that a new release affects.
---

# Upgrading django-tasks-db-async

Official skill for upgrading `django-tasks-db-async` in a project that already uses it.

For each release between the installed version and the target one, apply the section
below. Search the whole project, including deployment files (Dockerfiles, Procfiles,
Kubernetes manifests, Helm charts, systemd units, CI workflows), not only Python code.

## Unreleased

### Tasks out of attempts fail with `MaxAttemptsExceededError`

`requeue_stuck_tasks --max-attempts` used to record `builtins.RuntimeError` in the tasks it marks as
failed. It now records `django_tasks_db_async.exceptions.MaxAttemptsExceededError`, a subclass of
`RuntimeError`, so `issubclass()` checks keep working. The traceback starts with the new name too,
instead of `RuntimeError: `, followed by the same message. The tasks that already failed keep the old
ones.

Find code, queries, dashboards, and alerts that compare the name of the exception or the traceback:

```console
grep -rnE "exception_class|builtins\.RuntimeError|RuntimeError: The task|traceback__" .
```

Compare the new name, instead of the traceback, along with the old one while there are tasks that
failed before the upgrade:

```python
# Before
DBTaskResult.objects.filter(exception_class_path="builtins.RuntimeError")

# After
DBTaskResult.objects.filter(
    exception_class_path__in=[
        "django_tasks_db_async.exceptions.MaxAttemptsExceededError",
        "builtins.RuntimeError",  # Remove once no task that failed before the upgrade is left.
    ],
)
```

Reading `task_result.errors[].exception_class` imports the exception, and raises `ImportError` where it
does not exist. Upgrade the processes that read it before the command, or together with it, and install
this package in the ones that only have `django-tasks-db`. Uninstalling or downgrading the package has
the same effect on the tasks that already failed; `exception_class_path` can always be read.

## 0.1.0

### `--max-tasks` counts the tasks of the whole process

`--max-tasks` used to stop the process when any of its `--concurrency` coroutines had
executed that many tasks, so the process executed up to `max-tasks × concurrency` tasks.
It is now the total number of tasks the process executes.

Find the commands that use it:

```console
grep -rnE "db_async_worker.*--max-tasks|max_tasks" .
```

To keep the process running about as long as before, multiply the value by the
concurrency (10 when `--concurrency` is not given):

```console
# Before
python manage.py db_async_worker --concurrency=4 --max-tasks=100

# After
python manage.py db_async_worker --concurrency=4 --max-tasks=400
```

### `*` among several queue names processes all queues

`--queue-name='*,emails'` used to process only the `emails` queue, because `*` was a wildcard
only when it was the single name. It now processes all queues.

Find the commands that combine `*` with other names:

```console
grep -rnE "queue[-_]name.*(\*,|,\*)" .
```

To keep processing the same queues, remove the `*`:

```console
# Before
python manage.py db_async_worker --queue-name='*,emails'

# After
python manage.py db_async_worker --queue-name=emails
```

### Tasks are claimed with the worker id, without a suffix

The worker used to claim each task with `<worker-id>-NN`, where `NN` was the number of
the coroutine that ran it. It now claims every task with the `--worker-id` itself. The
value shows up in `DBTaskResult.worker_ids` and in the `messaging.client.id` span
attribute.

Find code, queries, and dashboards that expect the suffix:

```console
grep -rnE "worker_ids|messaging\.client\.id" .
```

Match the worker id exactly, instead of as a prefix:

```python
# Before
DBTaskResult.objects.filter(worker_ids__contains=[f"{worker_id}-00"])

# After
DBTaskResult.objects.filter(worker_ids__contains=[worker_id])
```

### `--concurrency` must be at least 1

`--concurrency=0` used to start no worker, so the command exited without running any
task. The command now fails with an error for any value lower than 1.

Find the commands and calls that pass it:

```console
grep -rnE "concurrency[= ]+0\b" .
```

Remove a command that was disabled this way, or give it a real concurrency:

```console
# Before
python manage.py db_async_worker --concurrency=0

# After
python manage.py db_async_worker --concurrency=1
```

### Invalid options are rejected on startup

The command used to accept these values, and now fails with an error:

- `--backend` with an alias that is not in `TASKS`, or whose backend is not a
  `django_tasks_db.DatabaseBackend`. The worker used to run without finding any task. This
  includes the default alias, so a project whose database backend is not named `default`
  must pass `--backend`.
- `--interval` that is negative, infinite or not a number.
- `--max-tasks` lower than 1.
- `--worker-id` that is empty or longer than 64 characters.

Find the commands that use these options, and check their values and the backends in `TASKS`:

```console
grep -rnE "db_async_worker|--(backend|interval|max-tasks|worker-id)" .
```

Rewrite the invalid values:

```console
# Before
python manage.py db_async_worker --interval=-1

# After
python manage.py db_async_worker --interval=0
```

When the `default` alias is not a database backend, `call_command()` also fails if it receives
the backend as a keyword, because the default is validated anyway. Pass it as an argument:

```python
# Before
call_command("db_async_worker", batch=True, backend_name="db")

# After
call_command("db_async_worker", "--backend=db", batch=True)
```

### A second signal cancels the running tasks

A repeated `SIGTERM` or `SIGINT` used to be ignored, and the worker waited for the running tasks
to finish. The second signal now cancels them and records them as failed, and a third one kills
the process.

`SIGQUIT` used to kill the worker immediately. It now stops it as `SIGTERM` does, waiting for the
running tasks. To kill it without waiting, send `SIGKILL`.

Find what stops the worker, such as deployment scripts, process managers and container
settings, and check whether it can send more than one signal:

```console
grep -rnE "SIGTERM|SIGINT|SIGQUIT|kill |killall|pkill|stopsignal|grace_?period" -i .
```

Send a single signal, and give the tasks enough time to finish:

```console
# Before
kill -TERM "$WORKER_PID"; sleep 10; kill -TERM "$WORKER_PID"

# After
kill -TERM "$WORKER_PID"; wait "$WORKER_PID"
```

### A new task can wait up to `--interval` to start

One coroutine now polls the queue for the whole process, instead of one per
`--concurrency` slot polling at different moments. An idle worker therefore notices a new
task up to `--interval` seconds later (1 by default), where it used to take about
`interval / concurrency`.

Nothing breaks. If tasks must start sooner, lower the interval; each poll is a single
query, whatever the concurrency:

```console
# Before
python manage.py db_async_worker --concurrency=10

# After
python manage.py db_async_worker --concurrency=10 --interval=0.2
```
