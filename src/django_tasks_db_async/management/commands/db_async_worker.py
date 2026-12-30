"""Django management command that runs async task workers backed by django-tasks-db."""

import asyncio
import gc
import logging
import os
import random
import signal
import sys
import threading
from argparse import ArgumentParser
from collections.abc import AsyncGenerator, Coroutine, Generator, Iterable, Sequence
from contextlib import asynccontextmanager, contextmanager, nullcontext
from typing import TYPE_CHECKING, Any, cast

from asgiref.sync import ThreadSensitiveContext, sync_to_async
from django.core.exceptions import SuspiciousOperation
from django.core.management.base import CommandError
from django.db import OperationalError, close_old_connections, connections, router, transaction
from django.utils.autoreload import DJANGO_AUTORELOAD_ENV, run_with_reloader
from django_tasks_db.compat import (
    TaskContext,
    task_finished,
    task_started,
)
from django_tasks_db.management.commands.db_worker import Command as DBWorkerCommand
from django_tasks_db.models import DBTaskResult
from django_tasks_db.utils import exclusive_transaction, is_locked_database_exception
from opentelemetry import trace
from opentelemetry.semconv._incubating.attributes.messaging_attributes import (
    MESSAGING_CLIENT_ID,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_MESSAGE_ID,
    MESSAGING_OPERATION_NAME,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
    MessagingOperationTypeValues,
)

from django_tasks_db_async._compat import Runner, TaskGroup, override

try:
    from opentelemetry.instrumentation.utils import suppress_instrumentation
except ImportError:  # The "instrumentation" extra is not installed.
    suppress_instrumentation = None  # type: ignore[assignment]

if TYPE_CHECKING:
    from datetime import timedelta

    from django_tasks_db.compat import BaseTaskBackend, BaseTaskResult

logger = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)


def _get_duration(db_task_result: DBTaskResult[Any, Any]) -> float | None:
    """Return the execution time in seconds, or ``None`` if the task has not started and finished."""
    if db_task_result.started_at is None or db_task_result.finished_at is None:
        return None
    duration: timedelta = db_task_result.finished_at - db_task_result.started_at
    return duration.total_seconds()


@asynccontextmanager
async def releasing_connections() -> AsyncGenerator[None, None]:
    """Drop expired or broken connections before and after the block, as Django does around a request."""
    await sync_to_async(close_old_connections)()
    try:
        yield
    finally:
        await sync_to_async(close_old_connections)()


@asynccontextmanager
async def database_thread() -> AsyncGenerator[None, None]:
    """Run the sync code of the block in a thread of its own, closing the connections of the thread at the end.

    Connections belong to a thread, so keeping the thread lets CONN_MAX_AGE reuse them.
    """
    async with ThreadSensitiveContext():
        try:
            yield
        finally:
            await sync_to_async(connections.close_all)()


def cancel_all(tasks: Iterable[asyncio.Task[Any]]) -> None:
    """Request the cancellation of all the asyncio tasks, without waiting for them to stop."""
    for task in tasks:
        task.cancel()


async def wait_first(*coroutines: Coroutine[Any, Any, Any]) -> None:
    """Wait until one of the coroutines finishes, and cancel the others."""
    async with TaskGroup() as tg:
        waited = [tg.create_task(coroutine) for coroutine in coroutines]
        _, pending = await asyncio.wait(waited, return_when=asyncio.FIRST_COMPLETED)
        cancel_all(pending)


class Worker:
    """Async worker that claims ready tasks in batches and hands them to a pool of consumers."""

    def __init__(  # noqa: PLR0913
        self,
        worker_id: str,
        backend_name: str,
        interval: float,
        *,
        concurrency: int = 1,
        excluded_queue_names: Sequence[str] = (),
        startup_delay: bool = False,
        suppress_polling_instrumentation: bool = False,
    ) -> None:
        """Initialize the worker with a unique ID, target backend, polling interval, and concurrency."""
        self.worker_id = worker_id
        self.backend_name = backend_name
        if concurrency < 1:
            msg = f"concurrency must be at least 1, got {concurrency!r}"
            raise ValueError(msg)

        self.interval = interval
        self.concurrency = concurrency
        self.excluded_queue_names = excluded_queue_names
        self.startup_delay = startup_delay
        self._polling_context = suppress_instrumentation if suppress_polling_instrumentation else nullcontext
        self._tasks_run = 0
        # Tasks claimed and not finished yet, whether queued or running.
        self._busy = 0
        # Tasks that a consumer finished, whatever their result.
        self._finished = 0
        self._closing = False
        self._running: set[asyncio.Task[Any]] = set()
        self._cancelled = False

    def cancel_running_tasks(self) -> None:
        """Cancel the tasks that are running, and the ones already claimed, which are then recorded as failed."""
        self._cancelled = True
        cancel_all(self._running)

    @contextmanager
    def _cancellable(self) -> Generator[None, None, None]:
        """Let cancel_running_tasks() cancel the block, and only it, so that results are always recorded."""
        if self._cancelled:
            raise asyncio.CancelledError
        running = asyncio.current_task()
        if running is None:
            msg = "There is no asyncio task to cancel"
            raise RuntimeError(msg)
        self._running.add(running)
        try:
            yield
        finally:
            self._running.discard(running)

    @sync_to_async
    def _claim_tasks(self, queue_names: Sequence[str], limit: int) -> list[DBTaskResult[Any, Any]]:
        connection = transaction.get_connection(router.db_for_write(DBTaskResult))
        tasks = DBTaskResult.objects.using(connection.alias).ready().filter(backend_name=self.backend_name)
        if "*" not in queue_names:
            tasks = tasks.filter(queue_name__in=queue_names)
        if self.excluded_queue_names:
            tasks = tasks.exclude(queue_name__in=self.excluded_queue_names)
        # Only PostgreSQL supports no_key, and the other databases that lock rows reject it.
        tasks = tasks.select_for_update(skip_locked=True, no_key=connection.features.has_select_for_no_key_update)

        # Command.handle() rejects the option when suppress_instrumentation is missing.
        with self._polling_context():  # pyrefly: ignore[not-callable]
            # Opening the connection inside exclusive_transaction() would reset its transaction mode.
            connection.ensure_connection()
            with exclusive_transaction(connection.alias):
                claimed = list(tasks[:limit])
                for task in claimed:
                    task.claim(self.worker_id)
                return claimed

    async def run(
        self,
        queue_names: Sequence[str],
        *,
        batch: bool,
        stop_sign: asyncio.Event,
        max_tasks: int | None = None,
    ) -> None:
        """Run the consumers and feed them claimed tasks until stop_sign is set or max_tasks is reached."""
        logger.info(
            "Worker started worker_id=%r queue_names=%r backend=%r concurrency=%r interval=%r batch=%r",
            self.worker_id,
            queue_names,
            self.backend_name,
            self.concurrency,
            self.interval,
            batch,
        )

        queue: asyncio.Queue[DBTaskResult[Any, Any]] = asyncio.Queue(self.concurrency)
        idle = asyncio.Event()
        idle.set()

        self._closing = False

        async with TaskGroup() as tg:
            consumers = [tg.create_task(self._consume(queue, idle)) for _ in range(self.concurrency)]
            try:
                try:
                    await self._provide(
                        queue,
                        idle,
                        queue_names,
                        batch=batch,
                        stop_sign=stop_sign,
                        max_tasks=max_tasks,
                    )
                finally:
                    # Also when polling fails or the worker is cancelled, so that claimed tasks still finish.
                    await self._drain(queue, consumers)
            finally:
                # A consumer running a task does not stop when cancelled: run_task() handles the cancellation.
                self._closing = True
                cancel_all(consumers)

        logger.info("Worker stopped worker_id=%r tasks_run=%r", self.worker_id, self._tasks_run)

    @database_thread()
    async def _provide(  # noqa: C901, PLR0913
        self,
        queue: asyncio.Queue[DBTaskResult[Any, Any]],
        idle: asyncio.Event,
        queue_names: Sequence[str],
        *,
        batch: bool,
        stop_sign: asyncio.Event,
        max_tasks: int | None,
    ) -> None:
        """Claim as many tasks as there are idle consumers, polling only while one is idle."""
        if self.startup_delay and self.interval:
            # Workers that start together should not poll the database at the same time.
            await wait_first(asyncio.sleep(random.random()), stop_sign.wait())  # noqa: S311

        claimed = 0
        while True:
            # A claimed task is hidden from other workers, so it must start right away.
            await idle.wait()
            if stop_sign.is_set():
                break

            limit = self.concurrency - self._busy
            if max_tasks is not None:
                limit = min(limit, max_tasks - claimed)
                if limit <= 0:
                    logger.info(
                        "Max tasks reached, stopping worker_id=%r backend_name=%r max_tasks=%r",
                        self.worker_id,
                        self.backend_name,
                        max_tasks,
                    )
                    break

            finished = self._finished
            try:
                count = await self._hand_over(queue, idle, queue_names, limit)
            except OperationalError as e:
                if not is_locked_database_exception(e):
                    raise
                # Another process holds the lock, and should release it eventually. No task was claimed.
                await wait_first(asyncio.sleep(self.interval), stop_sign.wait())
                continue
            claimed += count

            if count < limit:
                if not batch:
                    await wait_first(asyncio.sleep(self.interval), stop_sign.wait())
                elif self._busy:
                    # The running tasks may enqueue more: poll again when one of them finishes.
                    idle.clear()
                elif self._finished == finished:
                    break
                # Otherwise a task finished during the poll, which may have missed what it enqueued: poll again.

    async def _hand_over(
        self,
        queue: asyncio.Queue[DBTaskResult[Any, Any]],
        idle: asyncio.Event,
        queue_names: Sequence[str],
        limit: int,
    ) -> int:
        """Claim up to limit tasks and hand them over to the consumers, returning how many they are."""
        async with releasing_connections():
            tasks = await self._claim_tasks(queue_names, limit)

        for task in tasks:
            self._busy += 1
            queue.put_nowait(task)
        if self._busy >= self.concurrency:
            idle.clear()
        return len(tasks)

    @staticmethod
    async def _drain(queue: asyncio.Queue[DBTaskResult[Any, Any]], consumers: Sequence[asyncio.Task[None]]) -> None:
        """Wait for the claimed tasks to finish, unless there is no consumer left to run them."""
        await wait_first(queue.join(), asyncio.wait(consumers))

    @database_thread()
    async def _consume(self, queue: asyncio.Queue[DBTaskResult[Any, Any]], idle: asyncio.Event) -> None:
        """Run the queued tasks one at a time, until the worker closes."""
        while not self._closing:
            task = await queue.get()
            try:
                async with releasing_connections(), TaskGroup() as tg:
                    await tg.create_task(self.run_task(task))
            finally:
                self._busy -= 1
                self._finished += 1
                idle.set()
                queue.task_done()

    async def run_task(self, db_task_result: DBTaskResult[Any, Any]) -> None:
        """Execute the task, fire task signals, and record success or failure on the DBTaskResult."""
        with tracer.start_as_current_span(
            f"{db_task_result.queue_name} process",
            kind=trace.SpanKind.CONSUMER,
            attributes={
                MESSAGING_SYSTEM: "django_tasks_db",
                MESSAGING_OPERATION_TYPE: MessagingOperationTypeValues.PROCESS.value,
                MESSAGING_DESTINATION_NAME: db_task_result.queue_name,
                MESSAGING_MESSAGE_ID: str(db_task_result.id),
                MESSAGING_CLIENT_ID: self.worker_id,
            },
        ) as span:
            task_func_name: str | None = None
            backend_type: type[BaseTaskBackend] | None = None
            try:
                task = db_task_result.task
                task_result = cast("BaseTaskResult[Any, Any]", db_task_result.task_result)
                backend_type = type(task.get_backend())
                task_func_name = f"{task.func.__module__}.{task.func.__qualname__}"
                span.set_attribute(MESSAGING_OPERATION_NAME, task_func_name)

                logger.info(
                    "Running task worker_id=%r task_id=%r queue=%r task=%r",
                    self.worker_id,
                    db_task_result.id,
                    db_task_result.queue_name,
                    task_func_name,
                )
                await task_started.asend(backend_type, task_result=task_result)
                with self._cancellable():
                    if task.takes_context:
                        return_value = await task.acall(
                            TaskContext(task_result=task_result),
                            *task_result.args,
                            **task_result.kwargs,
                        )
                    else:
                        return_value = await task.acall(*task_result.args, **task_result.kwargs)

                # Setting the return and success value inside the error handling,
                # So errors setting it (eg JSON encode) can still be recorded
                await sync_to_async(db_task_result.set_successful)(return_value)
                await task_finished.asend(backend_type, task_result=db_task_result.task_result)
                duration = _get_duration(db_task_result)
                logger.info(
                    "Task complete worker_id=%r task_id=%r queue=%r task=%r duration=%r",
                    self.worker_id,
                    db_task_result.id,
                    db_task_result.queue_name,
                    task_func_name,
                    duration,
                )
            except BaseException as e:
                span.record_exception(e)
                span.set_status(trace.StatusCode.ERROR)
                await sync_to_async(db_task_result.set_failed)(e)
                duration = _get_duration(db_task_result)
                logger.exception(
                    "Task failed worker_id=%r task_id=%r queue=%r task=%r duration=%r",
                    self.worker_id,
                    db_task_result.id,
                    db_task_result.queue_name,
                    task_func_name,
                    duration,
                )

                try:
                    task_result = cast("BaseTaskResult[Any, Any]", db_task_result.task_result)
                except (ImportError, SuspiciousOperation):
                    pass
                else:
                    if backend_type is not None:
                        await task_finished.asend(backend_type, task_result=task_result)
            finally:
                self._tasks_run += 1


class Command(DBWorkerCommand):
    """Management command that takes the options of db_worker, and its own, and runs the async worker pool."""

    help = "Run an async worker that processes tasks from the database."

    @override
    def add_arguments(self, parser: ArgumentParser) -> None:
        """Register the options of db_worker and the ones that only the async worker has."""
        super().add_arguments(parser)
        parser.add_argument(
            "--concurrency",
            type=int,
            default=10,
            help="Maximum number of concurrent operations (default: %(default)r)",
        )
        parser.add_argument(
            "--suppress-polling-instrumentation",
            action="store_true",
            help="Do not create telemetry for the queries that poll the queue and claim tasks. Requires the 'instrumentation' extra.",  # noqa: E501
        )

    # Deliberately narrows the inherited handle() to the parsed options, including the ones db_worker lacks.
    @override
    def handle(  # type: ignore[override]  # pyrefly: ignore[bad-override]
        self,
        *,
        queue_name: str,
        exclude_queues: str | None,
        interval: float,
        batch: bool,
        backend_name: str,
        startup_delay: bool,
        max_tasks: int | None,
        worker_id: str,
        concurrency: int,
        reload: bool,
        suppress_polling_instrumentation: bool,
        **_options: Any,
    ) -> None:
        """Freeze GC, create an event loop (with eager tasks on Python 3.12+), and delegate to ahandle."""
        if suppress_polling_instrumentation and suppress_instrumentation is None:
            msg = (
                "--suppress-polling-instrumentation requires the 'instrumentation' extra: "
                'pip install "django-tasks-db-async[instrumentation]"'
            )
            raise CommandError(msg)

        if concurrency < 1:
            msg = "--concurrency must be at least 1"
            raise CommandError(msg)

        if exclude_queues and "*" not in queue_name.split(","):
            msg = "--exclude-queues can only be used with --queue-name=*"
            raise CommandError(msg)

        if reload and batch:
            logger.warning("Warning: --reload and --batch cannot be specified together. Disabling autoreload.")
            reload = False

        def _run() -> None:
            gc.collect()
            gc.freeze()

            with Runner() as runner:
                if sys.version_info >= (3, 12):
                    runner.get_loop().set_task_factory(asyncio.eager_task_factory)
                runner.run(
                    self.ahandle(
                        queue_name=queue_name,
                        exclude_queues=exclude_queues,
                        interval=interval,
                        batch=batch,
                        backend_name=backend_name,
                        startup_delay=startup_delay,
                        max_tasks=max_tasks,
                        worker_id=worker_id,
                        concurrency=concurrency,
                        suppress_polling_instrumentation=suppress_polling_instrumentation,
                    ),
                )

        if reload:
            if os.environ.get(DJANGO_AUTORELOAD_ENV) != "true":
                logger.info("Starting worker with autoreload enabled.")
            run_with_reloader(_run)
        else:
            _run()

    async def ahandle(  # noqa: PLR0913
        self,
        *,
        queue_name: str,
        interval: float,
        batch: bool,
        backend_name: str,
        max_tasks: int | None,
        worker_id: str,
        concurrency: int,
        exclude_queues: str | None = None,
        startup_delay: bool = False,
        suppress_polling_instrumentation: bool = False,
    ) -> None:
        """Run a Worker with concurrency consumers, stopping it on SIGTERM, SIGINT and SIGQUIT.

        The first signal waits for the running tasks to finish, and the second one cancels them.
        """
        queue_names = queue_name.split(",")
        excluded_queue_names = exclude_queues.split(",") if exclude_queues else []
        stop_sign = asyncio.Event()

        logger.info(
            "Starting db_async_worker worker_id=%r backend_name=%r queue_names=%r excluded_queue_names=%r"
            " concurrency=%r interval=%r batch=%r max_tasks=%r",
            worker_id,
            backend_name,
            queue_names,
            excluded_queue_names,
            concurrency,
            interval,
            batch,
            max_tasks,
        )

        worker = Worker(
            worker_id,
            backend_name,
            interval,
            concurrency=concurrency,
            excluded_queue_names=excluded_queue_names,
            startup_delay=startup_delay,
            suppress_polling_instrumentation=suppress_polling_instrumentation,
        )
        # SIGQUIT does not exist on Windows.
        signals = [getattr(signal, name) for name in ("SIGTERM", "SIGINT", "SIGQUIT") if hasattr(signal, name)]
        forced = False

        def request_shutdown(signum: int) -> None:
            if stop_sign.is_set():
                force_shutdown(signum)
                return
            logger.info(
                "Shutdown requested, waiting for running tasks to finish, repeat the signal to cancel them"
                " worker_id=%r backend_name=%r signal=%r",
                worker_id,
                backend_name,
                signal.Signals(signum).name,
            )
            stop_sign.set()

        def force_shutdown(signum: int) -> None:
            nonlocal forced
            forced = True
            logger.warning(
                "Shutdown forced, cancelling running tasks worker_id=%r backend_name=%r signal=%r",
                worker_id,
                backend_name,
                signal.Signals(signum).name,
            )
            # Sync code cannot be cancelled, so let the next signal kill the process.
            for handled in signals:
                loop.remove_signal_handler(handled)
                signal.signal(handled, signal.SIG_DFL)
            worker.cancel_running_tasks()

        loop = asyncio.get_running_loop()
        if threading.current_thread() is threading.main_thread():
            for signum in signals:
                loop.add_signal_handler(signum, request_shutdown, signum)

        await worker.run(queue_names, batch=batch, stop_sign=stop_sign, max_tasks=max_tasks)
        if forced:
            msg = "The worker was forced to stop"
            raise CommandError(msg)
