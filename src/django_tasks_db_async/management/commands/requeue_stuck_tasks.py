"""Django management command that makes tasks stuck in the RUNNING state ready to run again."""

from argparse import ArgumentParser, ArgumentTypeError
from datetime import timedelta
from typing import Any

from django.core.management.base import BaseCommand
from django.utils import timezone
from django_tasks_db.compat import DEFAULT_TASK_BACKEND_ALIAS, DEFAULT_TASK_QUEUE_NAME, TaskResultStatus
from django_tasks_db.management.commands.db_worker import valid_backend_name
from django_tasks_db.models import DBTaskResult

from django_tasks_db_async._compat import override


def valid_min_age_minutes(val: str) -> int:
    """Parse a number of minutes, rejecting negative ones."""
    num = int(val)
    if num < 0:
        msg = "Must be zero or greater"
        raise ArgumentTypeError(msg)
    return num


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
            "--dry-run",
            action="store_true",
            help="Don't requeue the tasks, just show how many would be requeued",
        )

    # Deliberately narrows the inherited handle() to the parsed options.
    @override
    def handle(  # pyrefly: ignore[bad-override]
        self,
        *,
        backend_name: str,
        queue_name: str,
        min_age_minutes: int,
        dry_run: bool,
        **_options: Any,
    ) -> None:
        """Requeue the stuck tasks with a single query, so that one finishing meanwhile is not requeued."""
        tasks = DBTaskResult.objects.running().filter(
            backend_name=backend_name,
            started_at__lte=timezone.now() - timedelta(minutes=min_age_minutes),
        )
        queue_names = queue_name.split(",")
        if "*" not in queue_names:
            tasks = tasks.filter(queue_name__in=queue_names)

        if dry_run:
            self.stdout.write(f"Would requeue {tasks.count()} task(s)")
        else:
            requeued = tasks.update(status=TaskResultStatus.READY, started_at=None)
            self.stdout.write(f"Requeued {requeued} task(s)")
