from collections.abc import Generator
from datetime import timedelta
from io import StringIO
from typing import Any

import pytest
from django.core.management import CommandError, call_command
from django.test import override_settings
from django.utils import timezone
from django_tasks_db.compat import TaskResultStatus
from django_tasks_db.models import DBTaskResult

from django_tasks_db_async._compat import task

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
            [error] = failed.task_result.errors
            assert error.exception_class is RuntimeError
            assert "2 or more attempts" in error.traceback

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
