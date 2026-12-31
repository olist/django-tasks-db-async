from collections.abc import Callable, Generator
from contextlib import contextmanager
from datetime import timedelta
from functools import partial
from io import StringIO
from typing import Any
from unittest import mock

import pytest
from django.core.management import CommandError, call_command
from django.db import connection
from django.test import override_settings
from django.utils import timezone
from django_tasks_db.backend import DatabaseBackend
from django_tasks_db.compat import BaseTaskResult, TaskResultStatus, task_finished
from django_tasks_db.models import DBTaskResult
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from django_tasks_db_async._compat import task
from django_tasks_db_async.exceptions import MaxAttemptsExceededError

pytestmark = pytest.mark.django_db


@task()
def _noop_task() -> str:
    return "ok"


def _create_task(
    *,
    minutes: int = 31,
    attempts: int = 1,
    status: str = TaskResultStatus.RUNNING,
    queue_name: str = "default",
    backend: str = "default",
) -> DBTaskResult[Any, Any]:
    """Create a task that a worker claimed some minutes ago."""
    task_result = _noop_task.using(queue_name=queue_name, backend=backend).enqueue()
    db_task_result = DBTaskResult.objects.get(id=task_result.id)
    for _ in range(attempts):
        db_task_result.claim("worker")
    db_task_result.status = status
    db_task_result.started_at = timezone.now() - timedelta(minutes=minutes)
    db_task_result.save()
    return db_task_result


def _requeue(*args: str) -> str:
    stdout = StringIO()
    call_command("requeue_stuck_tasks", *args, stdout=stdout)
    return stdout.getvalue().strip()


@contextmanager
def _on_task_finished(callback: Callable[[type, BaseTaskResult[Any, Any]], None]) -> Generator[None, Any]:
    """Call the callback with the sender and the result of each task_finished signal."""

    def receiver(sender: type, task_result: BaseTaskResult[Any, Any], **_kwargs: object) -> None:
        callback(sender, task_result)

    task_finished.connect(receiver)
    try:
        yield
    finally:
        task_finished.disconnect(receiver)


class TestCommand:
    @pytest.fixture(autouse=True)
    def _tasks_settings(self) -> Generator[None, Any]:
        backend = {"BACKEND": "django_tasks_db.DatabaseBackend", "QUEUES": ["default", "emails", "other"]}
        with override_settings(
            TASKS={
                "default": backend,
                "second": backend,
                "dummy": {"BACKEND": f"{type(_noop_task).__module__.rsplit('.', 1)[0]}.backends.dummy.DummyBackend"},
            },
        ):
            yield

    @pytest.fixture
    def stuck_metric(self) -> Generator[Callable[[], dict[tuple[str, ...], int]], Any]:
        """Return a function that gives the count of the metric by task, queue, backend and outcome."""
        reader = InMemoryMetricReader()
        counter = MeterProvider(metric_readers=[reader]).get_meter("test").create_counter("django.tasks.stuck")

        def collect() -> dict[tuple[str, ...], int]:
            data = reader.get_metrics_data()
            if data is None:
                return {}
            return {
                (
                    point.attributes["django.tasks.task.name"].rpartition(".")[2],
                    point.attributes["messaging.destination.name"],
                    point.attributes["django.tasks.backend"],
                    point.attributes["django.tasks.stuck.outcome"],
                ): point.value
                for resource in data.resource_metrics
                for scope in resource.scope_metrics
                for metric in scope.metrics
                for point in metric.data.data_points
            }

        with mock.patch("django_tasks_db_async.management.commands.requeue_stuck_tasks.stuck_tasks", counter):
            yield collect

    def test_handle_counts_stuck_tasks_by_task_queue_and_outcome(
        self, stuck_metric: Callable[[], dict[tuple[str, ...], int]]
    ) -> None:
        """Test if the metric counts each task once, with its function, its queue and what was done with it."""
        for _ in range(2):
            _create_task()
            _create_task(attempts=3)
        _create_task(queue_name="emails")
        DBTaskResult.objects.filter(id=_create_task().id).update(task_path="tests.tasks._other_task")
        _create_task(minutes=1)
        assert _requeue("--queue-name=*", "--max-attempts=3") == "Marked 2 task(s) as failed\nRequeued 4 task(s)"
        assert stuck_metric() == {
            ("_noop_task", "default", "default", "requeued"): 2,
            ("_noop_task", "emails", "default", "requeued"): 1,
            ("_other_task", "default", "default", "requeued"): 1,
            ("_noop_task", "default", "default", "failed"): 2,
        }

    @pytest.mark.parametrize("args", [[], ["--dry-run"]])
    def test_handle_counts_nothing_when_no_task_changes(
        self, args: list[str], stuck_metric: Callable[[], dict[tuple[str, ...], int]]
    ) -> None:
        """Test if the metric has no value without stuck tasks nor with --dry-run."""
        _create_task(minutes=31 if args else 1)
        _requeue(*args)
        assert stuck_metric() == {}

    def test_handle_counts_stuck_tasks_of_the_backend(
        self, stuck_metric: Callable[[], dict[tuple[str, ...], int]]
    ) -> None:
        """Test if the metric tells the backend of the tasks, whatever was done with them."""
        for attempts in (1, 2):
            _create_task(backend="second", attempts=attempts)
        _requeue("--backend=second", "--max-attempts=2")
        assert stuck_metric() == {
            ("_noop_task", "default", "second", "requeued"): 1,
            ("_noop_task", "default", "second", "failed"): 1,
        }

    def test_handle_does_not_count_task_that_finishes_meanwhile(
        self, stuck_metric: Callable[[], dict[tuple[str, ...], int]]
    ) -> None:
        """Test if the tasks that finish after the command finds them keep their result and are not counted."""
        requeued = _create_task()
        finishing = [_create_task(), _create_task(queue_name="emails")]

        def finish_before_update(execute: Callable[..., Any], sql: str, *args: Any) -> Any:  # noqa: ANN401
            if sql.startswith("UPDATE"):
                while finishing:
                    finishing.pop().set_successful("ok")
            return execute(sql, *args)

        with connection.execute_wrapper(finish_before_update):
            assert _requeue("--queue-name=*") == "Requeued 1 task(s)"
        assert DBTaskResult.objects.ready().get() == requeued
        assert DBTaskResult.objects.successful().count() == 2  # noqa: PLR2004
        assert stuck_metric() == {("_noop_task", "default", "default", "requeued"): 1}

    def test_handle_requeues_stuck_task(self) -> None:
        """Test if a stuck task becomes ready, keeping the workers that claimed it, and can run again."""
        stuck = _create_task()
        assert _requeue() == "Requeued 1 task(s)"
        stuck.refresh_from_db()
        assert stuck.status == TaskResultStatus.READY
        assert stuck.started_at is None
        assert stuck.worker_ids == ["worker"]
        assert DBTaskResult.objects.ready().get() == stuck

    def test_handle_ignores_task_that_started_recently(self) -> None:
        """Test if a task running for less than the default age is left alone."""
        running = _create_task(minutes=29)
        assert _requeue() == "Requeued 0 task(s)"
        running.refresh_from_db()
        assert running.status == TaskResultStatus.RUNNING
        assert running.started_at is not None

    @pytest.mark.parametrize("status", [TaskResultStatus.SUCCESSFUL, TaskResultStatus.FAILED])
    def test_handle_ignores_finished_task(self, status: str) -> None:
        """Test if a finished task is left alone, however old it is."""
        finished = _create_task(status=status)
        assert _requeue() == "Requeued 0 task(s)"
        finished.refresh_from_db()
        assert finished.status == status

    @pytest.mark.parametrize(("min_age", "expected"), [("0", 2), ("10", 1), ("60", 0)])
    def test_handle_min_age_minutes_sets_the_threshold(self, min_age: str, expected: int) -> None:
        """Test if only the tasks at least as old as the option are requeued."""
        _create_task(minutes=5)
        _create_task(minutes=15)
        assert _requeue(f"--min-age-minutes={min_age}") == f"Requeued {expected} task(s)"

    @pytest.mark.parametrize(
        ("args", "expected"),
        [
            ([], {"default"}),
            (["--queue-name=default,emails"], {"default", "emails"}),
            (["--queue-name=*"], {"default", "emails", "other"}),
        ],
    )
    def test_handle_queue_name_selects_the_queues(self, args: list[str], expected: set[str]) -> None:
        """Test if only the tasks of the selected queues are requeued."""
        for queue_name in ("default", "emails", "other"):
            _create_task(queue_name=queue_name)
        _requeue(*args)
        assert set(DBTaskResult.objects.ready().values_list("queue_name", flat=True)) == expected

    @pytest.mark.parametrize(("args", "expected"), [([], "default"), (["--backend=second"], "second")])
    def test_handle_backend_selects_the_backend(self, args: list[str], expected: str) -> None:
        """Test if only the tasks of the selected backend are requeued."""
        for backend in ("default", "second"):
            _create_task(backend=backend)
        assert _requeue(*args) == "Requeued 1 task(s)"
        assert DBTaskResult.objects.ready().get().backend_name == expected

    def test_handle_max_attempts_fails_exhausted_tasks(self) -> None:
        """Test if the tasks claimed as many times as the option, or more, fail, and the others are requeued."""
        tasks = {attempts: _create_task(attempts=attempts) for attempts in (1, 2, 3)}
        assert _requeue("--max-attempts=2") == "Marked 2 task(s) as failed\nRequeued 1 task(s)"
        assert DBTaskResult.objects.ready().get() == tasks[1]
        for attempts in (2, 3):
            failed = DBTaskResult.objects.failed().get(id=tasks[attempts].id)
            assert failed.finished_at is not None
            assert failed.started_at is not None
            # Stored in the database of the users, so it cannot change.
            assert failed.exception_class_path == "django_tasks_db_async.exceptions.MaxAttemptsExceededError"
            [error] = failed.task_result.errors
            assert error.exception_class is MaxAttemptsExceededError
            assert error.traceback == (
                "django_tasks_db_async.exceptions.MaxAttemptsExceededError: "
                "The task was still running after 2 or more attempts\n"
            )

    def test_handle_max_attempts_sends_task_finished_only_for_failed_tasks(self) -> None:
        """Test if the receivers of task_finished get the failed task, and not the requeued one."""
        _create_task(attempts=1)
        exhausted = _create_task(attempts=2)
        finished: list[tuple[type, BaseTaskResult[Any, Any]]] = []
        with _on_task_finished(lambda sender, task_result: finished.append((sender, task_result))):
            _requeue("--max-attempts=2")
        [(sender, task_result)] = finished
        assert sender is DatabaseBackend
        assert task_result.id == str(exhausted.id)
        assert task_result.status == TaskResultStatus.FAILED
        assert task_result.finished_at is not None
        [error] = task_result.errors
        assert error.exception_class is MaxAttemptsExceededError

    def test_handle_max_attempts_receiver_error_does_not_stop_the_command(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Test if an error in a receiver is logged, and the other tasks still fail or are requeued."""

        def fail(_sender: type, _task_result: BaseTaskResult[Any, Any]) -> None:
            msg = "broken receiver"
            raise ValueError(msg)

        for attempts in (1, 2, 2):
            _create_task(attempts=attempts)
        with _on_task_finished(fail):
            assert _requeue("--max-attempts=2") == "Marked 2 task(s) as failed\nRequeued 1 task(s)"
        assert caplog.text.count("ValueError: broken receiver") == 2  # noqa: PLR2004

    def test_handle_max_attempts_receiver_without_name_does_not_stop_the_command(self) -> None:
        """Test if the command goes on after an error in a receiver without __qualname__, which Django fails to log."""

        def fail(message: str, **_kwargs: object) -> None:
            raise ValueError(message)

        receiver = partial(fail, "broken receiver")
        for attempts in (1, 2, 2):
            _create_task(attempts=attempts)
        task_finished.connect(receiver)
        try:
            assert _requeue("--max-attempts=2") == "Marked 2 task(s) as failed\nRequeued 1 task(s)"
        finally:
            task_finished.disconnect(receiver)

    @pytest.mark.parametrize("changes", [{"task_path": "tests.missing.task"}, {"queue_name": "removed"}])
    def test_handle_max_attempts_fails_task_that_no_longer_resolves(
        self, changes: dict[str, str], caplog: pytest.LogCaptureFixture
    ) -> None:
        """Test if a task whose function or queue no longer exists fails without the signal nor stopping the others."""
        broken = _create_task(attempts=2)
        DBTaskResult.objects.filter(id=broken.id).update(**changes)
        others = [_create_task(attempts=2), _create_task(attempts=1)]
        finished: list[str] = []
        with _on_task_finished(lambda _sender, task_result: finished.append(task_result.id)):
            assert _requeue("--queue-name=*", "--max-attempts=2") == ("Marked 2 task(s) as failed\nRequeued 1 task(s)")
        assert finished == [str(others[0].id)]
        broken.refresh_from_db()
        assert broken.status == TaskResultStatus.FAILED
        assert f"Could not send task_finished task_id={broken.id!r}" in caplog.text

    def test_handle_max_attempts_skips_task_that_finishes_meanwhile(self) -> None:
        """Test if a task that finishes while the command runs keeps its result and gets no other signal."""
        tasks = {str(db_task_result.id): db_task_result for db_task_result in (_create_task(), _create_task())}
        finished: list[str] = []

        def finish_the_other(_sender: type, task_result: BaseTaskResult[Any, Any]) -> None:
            finished.append(task_result.id)
            [other] = [db_task_result for task_id, db_task_result in tasks.items() if task_id != task_result.id]
            other.set_successful("ok")

        with _on_task_finished(finish_the_other):
            assert _requeue("--max-attempts=1") == "Marked 1 task(s) as failed\nRequeued 0 task(s)"
        assert len(finished) == 1
        assert DBTaskResult.objects.failed().count() == 1
        assert DBTaskResult.objects.successful().get().return_value == "ok"

    def test_handle_max_attempts_ignores_tasks_that_are_not_stuck(self) -> None:
        """Test if a task that started recently or finished is left alone, however many attempts it had."""
        tasks = [_create_task(minutes=29, attempts=2), _create_task(status=TaskResultStatus.SUCCESSFUL, attempts=2)]
        assert _requeue("--max-attempts=1") == "Marked 0 task(s) as failed\nRequeued 0 task(s)"
        for db_task_result in tasks:
            status = db_task_result.status
            db_task_result.refresh_from_db()
            assert db_task_result.status == status

    def test_handle_without_max_attempts_always_requeues(self) -> None:
        """Test if the number of attempts is unlimited by default."""
        _create_task(attempts=20)
        assert _requeue() == "Requeued 1 task(s)"

    def test_handle_max_attempts_dry_run_only_counts_tasks(self) -> None:
        """Test if --dry-run reports the exhausted and the requeued tasks apart, without changing them."""
        for attempts in (1, 2, 3):
            _create_task(attempts=attempts)
        assert _requeue("--max-attempts=2", "--dry-run") == "Would mark 2 task(s) as failed\nWould requeue 1 task(s)"
        assert DBTaskResult.objects.running().count() == 3  # noqa: PLR2004

    def test_handle_dry_run_counts_on_the_write_database(self) -> None:
        """Test if --dry-run does not count the tasks on a read replica, which may be outdated."""

        class ReplicaRouter:
            def db_for_read(self, _model: object, **_hints: object) -> str:
                return "replica"

        _create_task()
        with override_settings(DATABASE_ROUTERS=[ReplicaRouter()]):
            assert _requeue("--dry-run") == "Would requeue 1 task(s)"

    def test_handle_dry_run_only_counts_tasks(self) -> None:
        """Test if --dry-run reports the stuck tasks without changing them."""
        stuck = _create_task()
        assert _requeue("--dry-run") == "Would requeue 1 task(s)"
        stuck.refresh_from_db()
        assert stuck.status == TaskResultStatus.RUNNING

    @pytest.mark.parametrize(
        ("arg", "message"),
        [
            ("--backend=missing", "argument --backend: .*missing"),
            ("--backend=dummy", "argument --backend: Backend 'dummy' is not a database backend"),
            ("--min-age-minutes=-1", "argument --min-age-minutes: Must be zero or greater"),
            ("--min-age-minutes=abc", "argument --min-age-minutes: invalid"),
            ("--max-attempts=0", "argument --max-attempts: Must be greater than zero"),
        ],
    )
    def test_handle_rejects_invalid_options(self, arg: str, message: str) -> None:
        """Test if invalid options fail with a clear error."""
        with pytest.raises(CommandError, match=message):
            _requeue(arg)
