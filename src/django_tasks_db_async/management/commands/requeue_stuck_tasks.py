"""Django management command that makes tasks stuck in the RUNNING state ready to run again."""

import logging
from argparse import ArgumentParser, ArgumentTypeError
from datetime import timedelta
from traceback import format_exception
from typing import TYPE_CHECKING, Any, Literal

from django.core.management.base import BaseCommand
from django.db import router
from django.utils import timezone
from django_tasks_db.compat import (
    DEFAULT_TASK_BACKEND_ALIAS,
    DEFAULT_TASK_QUEUE_NAME,
    TaskResultStatus,
    task_finished,
)
from django_tasks_db.management.commands.db_worker import valid_backend_name, valid_max_tasks
from django_tasks_db.models import DBTaskResult
from opentelemetry import metrics
from opentelemetry.semconv._incubating.attributes.messaging_attributes import MESSAGING_DESTINATION_NAME

from django_tasks_db_async._compat import override
from django_tasks_db_async.exceptions import MaxAttemptsExceededError

if TYPE_CHECKING:
    from django_tasks_db.models import DBTaskResultQuerySet

logger = logging.getLogger(__name__)
meter = metrics.get_meter(__name__)

stuck_tasks = meter.create_counter(
    "django.tasks.stuck",
    unit="{task}",
    description="Number of tasks found running for too long, which were requeued or marked as failed.",
)


def valid_min_age_minutes(val: str) -> int:
    """Parse a number of minutes, rejecting negative ones."""
    num = int(val)
    if num < 0:
        msg = "Must be zero or greater"
        raise ArgumentTypeError(msg)
    return num


def _count_stuck_tasks(
    count: int,
    task_path: str,
    queue_name: str,
    backend_name: str,
    outcome: Literal["requeued", "failed"],
) -> None:
    """Add the tasks to the metric, which tells them apart by task, queue, backend and what was done with them."""
    stuck_tasks.add(
        count,
        {
            "django.tasks.task.name": task_path,
            MESSAGING_DESTINATION_NAME: queue_name,
            "django.tasks.backend": backend_name,
            "django.tasks.stuck.outcome": outcome,
        },
    )


def _send_task_finished(db_task_result: DBTaskResult[Any, Any]) -> None:
    """Send the signal of a task marked as failed, logging what goes wrong so that the other tasks go on."""
    try:
        # Django logs the errors of the receivers, but raises when one that fails has no __qualname__.
        task_finished.send_robust(
            type(db_task_result.task.get_backend()),
            task_result=db_task_result.task_result,
        )
    except Exception:
        # The function or the queue of the task may no longer exist.
        logger.exception("Could not send task_finished task_id=%r", db_task_result.id)


def fail_tasks(tasks: "DBTaskResultQuerySet", max_attempts: int) -> int:
    """Mark the running tasks as failed and send task_finished for each one, returning how many they are."""
    error = MaxAttemptsExceededError(f"The task was still running after {max_attempts} or more attempts")
    failed = 0
    for db_task_result in tasks:
        failure = {
            "status": TaskResultStatus.FAILED,
            "finished_at": timezone.now(),
            "return_value": None,
            "exception_class_path": f"{type(error).__module__}.{type(error).__qualname__}",
            "traceback": "".join(format_exception(error)),
        }
        # One at a time and only if still running, to only send the signal of the tasks changed here: another
        # process may have finished or requeued the task in the meantime.
        if tasks.running().filter(pk=db_task_result.pk).update(**failure):
            failed += 1
            # The signal needs the values just saved, without another query to read them.
            for field, value in failure.items():
                setattr(db_task_result, field, value)
            _count_stuck_tasks(
                1,
                db_task_result.task_path,
                db_task_result.queue_name,
                db_task_result.backend_name,
                "failed",
            )
            _send_task_finished(db_task_result)
    return failed


def requeue_tasks(tasks: "DBTaskResultQuerySet") -> int:
    """Make the running tasks ready to run again, returning how many they are."""
    requeued = 0
    # One query for each task function, queue and backend, as the number of updated rows is what tells how many
    # there were of each, without locking them. order_by() keeps the default ordering out of the DISTINCT.
    groups = tasks.order_by().values_list("task_path", "queue_name", "backend_name").distinct()
    for task_path, queue_name, backend_name in groups:
        updated = (
            tasks.running()
            .filter(task_path=task_path, queue_name=queue_name, backend_name=backend_name)
            .update(status=TaskResultStatus.READY, started_at=None)
        )
        if updated:
            requeued += updated
            _count_stuck_tasks(updated, task_path, queue_name, backend_name, "requeued")
    return requeued


class Command(BaseCommand):
    """Management command that requeues the tasks that started too long ago and never finished."""

    help = "Requeue tasks that have been running for too long, such as the ones of a worker that was killed."

    @override
    def add_arguments(self, parser: ArgumentParser) -> None:
        """Register the options that select the tasks to requeue."""
        parser.add_argument(
            "--backend",
            default=DEFAULT_TASK_BACKEND_ALIAS,
            type=valid_backend_name,
            dest="backend_name",
            help="The backend to operate on (default: %(default)r)",
        )
        parser.add_argument(
            "--queue-name",
            default=DEFAULT_TASK_QUEUE_NAME,
            help="The queues to process. Separate multiple with a comma. To process all queues, use '*' (default: %(default)r)",  # noqa: E501
        )
        parser.add_argument(
            "--min-age-minutes",
            default=30,
            type=valid_min_age_minutes,
            help="How long ago (in minutes) a running task must have started to be requeued. Must exceed the duration of the longest task (default: %(default)r)",  # noqa: E501
        )
        parser.add_argument(
            "--max-attempts",
            default=None,
            type=valid_max_tasks,
            help="Mark a stuck task as failed, instead of requeuing it, when workers have already claimed it this many times (default: unlimited)",  # noqa: E501
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Don't change the tasks, just show how many would be requeued or marked as failed",
        )

    # Deliberately narrows the inherited handle() to the parsed options.
    @override
    def handle(  # pyrefly: ignore[bad-override]
        self,
        *,
        backend_name: str,
        queue_name: str,
        min_age_minutes: int,
        max_attempts: int | None,
        dry_run: bool,
        **_options: Any,
    ) -> None:
        """Requeue or fail the stuck tasks with queries that check their status, to skip the ones that finish."""
        # Also count on the database that is updated, as a replica may be outdated.
        tasks = (
            DBTaskResult.objects.using(router.db_for_write(DBTaskResult))
            .running()
            .filter(
                backend_name=backend_name,
                started_at__lte=timezone.now() - timedelta(minutes=min_age_minutes),
            )
        )
        queue_names = queue_name.split(",")
        if "*" not in queue_names:
            tasks = tasks.filter(queue_name__in=queue_names)

        if max_attempts is not None:
            # Each claim adds a worker ID, and databases have no common function for the length of an array.
            has_attempts_left = f"worker_ids__{max_attempts - 1}__isnull"
            exhausted = tasks.filter(**{has_attempts_left: False})
            tasks = tasks.filter(**{has_attempts_left: True})
            if dry_run:
                self.stdout.write(f"Would mark {exhausted.count()} task(s) as failed")
            else:
                self.stdout.write(f"Marked {fail_tasks(exhausted, max_attempts)} task(s) as failed")

        if dry_run:
            self.stdout.write(f"Would requeue {tasks.count()} task(s)")
        else:
            self.stdout.write(f"Requeued {requeue_tasks(tasks)} task(s)")
