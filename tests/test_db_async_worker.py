import asyncio
import inspect
import signal
import sqlite3
import threading
from collections.abc import Callable, Generator
from typing import Any
from unittest import mock

import pytest
from asgiref.sync import async_to_sync, sync_to_async
from django.core.management import BaseCommand, CommandError, call_command
from django.db import OperationalError, connection, connections
from django.db.backends.signals import connection_created
from django.dispatch import Signal
from django.test import override_settings
from django.test.utils import CaptureQueriesContext
from django_tasks_db.compat import Task, TaskResultStatus, task_finished, task_started
from django_tasks_db.models import DBTaskResult
from opentelemetry import trace
from opentelemetry.instrumentation.sqlite3 import SQLite3Instrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from django_tasks_db_async._compat import task
from django_tasks_db_async.management.commands.db_async_worker import (
    Command,
    Worker,
    database_thread,
    releasing_connections,
)

pytestmark = pytest.mark.django_db


@task()
def _noop_task() -> str:
    return "ok"


@task()
async def _failing_task() -> None:
    msg = "task error"
    raise ValueError(msg)


@task()
async def _signalling_task(signum: int, times: int) -> str:
    """Send a signal to the process, and keep running for a while if it was sent more than once."""
    for _ in range(times):
        signal.raise_signal(signum)
        await asyncio.sleep(0.01)
    if times > 1:
        await asyncio.sleep(5)
    return "ok"


class TestReleasingConnections:
    def test_releasing_connections_closes_old_connections_before_and_after_the_block(self) -> None:
        """Test if releasing_connections drops old connections around the block, also when it raises."""

        async def fail() -> None:
            async with releasing_connections():
                assert mock_close.call_count == 1
                msg = "block error"
                raise ValueError(msg)

        with (
            mock.patch(
                "django_tasks_db_async.management.commands.db_async_worker.close_old_connections",
            ) as mock_close,
            pytest.raises(ValueError, match="block error"),
        ):
            async_to_sync(fail)()
        assert mock_close.call_count == 2  # noqa: PLR2004


class TestDatabaseThread:
    def test_database_thread_closes_the_connections_of_the_thread_at_the_end(self) -> None:
        """Test if database_thread closes all the connections when the block ends, also when it raises."""

        async def fail() -> None:
            async with database_thread():
                mock_connections.close_all.assert_not_called()
                msg = "block error"
                raise ValueError(msg)

        with (
            mock.patch(
                "django_tasks_db_async.management.commands.db_async_worker.connections",
            ) as mock_connections,
            pytest.raises(ValueError, match="block error"),
        ):
            async_to_sync(fail)()
        mock_connections.close_all.assert_called_once_with()


class TestWorker:
    @pytest.fixture(autouse=True)
    def _tasks_settings(self) -> Generator[None, Any]:
        with override_settings(
            TASKS={
                "default": {
                    "BACKEND": "django_tasks_db.DatabaseBackend",
                    "QUEUES": ["default", "other"],
                },
            },
        ):
            yield

    @pytest.fixture(autouse=True)
    def mock_close_old_connections(self) -> Generator[mock.AsyncMock, Any]:
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.close_old_connections",
        ) as mock_close:
            yield mock_close

    @pytest.fixture(autouse=True)
    def mock_close_all(self) -> Generator[mock.Mock, Any]:
        """Keep the connection of the test, which the worker shares when it runs in the thread of the test."""
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.connections",
        ) as mock_connections:
            yield mock_connections.close_all

    @pytest.fixture
    def instrumented_database(self, span_exporter: InMemorySpanExporter) -> Generator[None, Any]:
        """Record the database queries in span_exporter, starting from a new connection."""
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(span_exporter))
        instrumentor = SQLite3Instrumentor()
        connections.close_all()
        instrumentor.instrument(tracer_provider=provider)
        try:
            yield
        finally:
            instrumentor.uninstrument()
            connections.close_all()

    # --- __init__ ---

    def test_init_concurrency_below_one_raises_error(self) -> None:
        """Test if a worker without consumers, which would never run a task, cannot be created."""
        with pytest.raises(ValueError, match="concurrency must be at least 1"):
            Worker("w-00", "default", interval=0, concurrency=0)

    # --- _claim_tasks ---

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("instrumented_database")
    def test_claim_tasks_creates_spans_by_default(self, span_exporter: InMemorySpanExporter) -> None:
        """Test if polling an empty queue is still traced without the option."""
        worker = Worker("w-00", "default", interval=0)
        assert async_to_sync(worker._claim_tasks)(["*"], 1) == []  # noqa: SLF001
        assert "SELECT" in [span.name for span in span_exporter.get_finished_spans()]

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("instrumented_database")
    def test_claim_tasks_empty_queue_creates_no_spans_when_suppressed(
        self,
        span_exporter: InMemorySpanExporter,
    ) -> None:
        """Test if polling an empty queue creates no spans with the option."""
        worker = Worker("w-00", "default", interval=0, suppress_polling_instrumentation=True)
        assert async_to_sync(worker._claim_tasks)(["*"], 1) == []  # noqa: SLF001
        assert not span_exporter.get_finished_spans()

    def test_claim_tasks_claims_up_to_limit_in_queue_order(self) -> None:
        """Test if _claim_tasks claims the first tasks of the queue, up to limit, and leaves the rest ready."""
        enqueued_ids = [_noop_task.enqueue().id for _ in range(3)]
        worker = Worker("w-00", "default", interval=0)
        claimed = async_to_sync(worker._claim_tasks)(["*"], 2)  # noqa: SLF001
        assert [str(claimed_task.id) for claimed_task in claimed] == enqueued_ids[:2]
        for claimed_task in claimed:
            claimed_task.refresh_from_db()
            assert claimed_task.status == TaskResultStatus.RUNNING
            assert claimed_task.worker_ids == ["w-00"]
        assert [str(ready_task.id) for ready_task in DBTaskResult.objects.ready()] == enqueued_ids[2:]

    @pytest.mark.django_db(transaction=True)
    def test_claim_tasks_uses_an_exclusive_transaction_on_sqlite(self) -> None:
        """Test if _claim_tasks locks the database before reading, so that workers cannot block each other."""
        _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0)
        with CaptureQueriesContext(connection) as queries:
            # Without persistent connections, each poll opens a new one.
            connection.close()
            async_to_sync(worker._claim_tasks)(["*"], 1)  # noqa: SLF001
        assert queries[0]["sql"] == "BEGIN EXCLUSIVE"

    @pytest.mark.parametrize("supports_no_key", [True, False])
    def test_claim_tasks_locks_rows_with_no_key_only_when_supported(
        self,
        supports_no_key: bool,  # noqa: FBT001
    ) -> None:
        """Test if _claim_tasks works on databases that lock rows but have no FOR NO KEY UPDATE, such as MySQL."""
        task_result = _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0)
        with (
            mock.patch.multiple(
                connection.features,
                has_select_for_update=True,
                has_select_for_update_skip_locked=True,
                has_select_for_no_key_update=supports_no_key,
            ),
            mock.patch.object(connection.ops, "for_update_sql", return_value="") as mock_for_update,
        ):
            claimed = async_to_sync(worker._claim_tasks)(["*"], 1)  # noqa: SLF001
        assert [str(claimed_task.id) for claimed_task in claimed] == [task_result.id]
        assert mock_for_update.call_args.kwargs["skip_locked"] is True
        assert mock_for_update.call_args.kwargs["no_key"] is supports_no_key

    def test_claim_tasks_uses_the_database_for_writes(self) -> None:
        """Test if _claim_tasks does not use the database that a router chooses for reads, such as a replica."""
        task_result = _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0)
        router = mock.Mock(spec=["db_for_read", "db_for_write"])
        router.db_for_read.return_value = "replica"
        router.db_for_write.return_value = "default"
        with override_settings(DATABASE_ROUTERS=[router]):
            claimed = async_to_sync(worker._claim_tasks)(["*"], 1)  # noqa: SLF001
        assert [str(claimed_task.id) for claimed_task in claimed] == [task_result.id]

    @pytest.mark.parametrize(
        ("queue_names", "excluded_queue_names", "expected"),
        [
            (["*"], [], {"default", "emails", "reports"}),
            (["*"], ["emails"], {"default", "reports"}),
            (["*"], ["emails", "reports"], {"default"}),
            (["*", "emails"], ["reports"], {"default", "emails"}),
        ],
    )
    def test_claim_tasks_skips_excluded_queues(
        self,
        queue_names: list[str],
        excluded_queue_names: list[str],
        expected: set[str],
    ) -> None:
        """Test if _claim_tasks claims from every queue but the excluded ones, whose tasks stay ready."""
        queues = {"default", "emails", "reports"}
        for queue_name in queues:
            db_task_result = DBTaskResult.objects.get(id=_noop_task.enqueue().id)
            db_task_result.queue_name = queue_name
            db_task_result.save()
        worker = Worker("w-00", "default", interval=0, excluded_queue_names=excluded_queue_names)
        claimed = async_to_sync(worker._claim_tasks)(queue_names, 10)  # noqa: SLF001
        assert {claimed_task.queue_name for claimed_task in claimed} == expected
        assert {ready_task.queue_name for ready_task in DBTaskResult.objects.ready()} == queues - expected

    # --- run ---

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("instrumented_database")
    @pytest.mark.parametrize(
        ("enqueued_task", "status", "span_status"),
        [
            (_noop_task, TaskResultStatus.SUCCESSFUL, trace.StatusCode.UNSET),
            (_failing_task, TaskResultStatus.FAILED, trace.StatusCode.ERROR),
        ],
    )
    def test_run_traces_only_task_execution_when_polling_is_suppressed(
        self,
        span_exporter: InMemorySpanExporter,
        enqueued_task: Task,
        status: TaskResultStatus,
        span_status: trace.StatusCode,
    ) -> None:
        """Test if run creates no spans for claiming a task, but still traces its execution."""
        task_result = enqueued_task.enqueue()
        span_exporter.clear()
        worker = Worker("w-00", "default", interval=0, suppress_polling_instrumentation=True)
        async_to_sync(worker.run)(
            ["*"],
            batch=True,
            stop_sign=asyncio.Event(),
        )
        spans = span_exporter.get_finished_spans()
        assert DBTaskResult.objects.get(id=task_result.id).status == status
        [process_span] = [span for span in spans if span.parent is None]
        assert process_span.name == "default process"
        assert process_span.status.status_code == span_status
        # The query that stores the result.
        assert [span.name for span in spans if span.parent == process_span.context] == ["UPDATE"]

    def test_run_batch_mode_exits_immediately_when_no_tasks_available(
        self,
        mock_close_old_connections: mock.Mock,
    ) -> None:
        """Test if run in batch mode exits without processing when the queue is empty."""
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        mock_run_task.assert_not_awaited()
        # Before and after the only poll.
        assert mock_close_old_connections.call_count == 2  # noqa: PLR2004

    @pytest.mark.parametrize(
        ("startup_delay", "interval", "expected"),
        [(True, 1, [mock.call(0.25)]), (False, 1, []), (True, 0, [])],
    )
    def test_run_waits_before_the_first_poll_when_startup_delay_is_enabled(
        self,
        startup_delay: bool,  # noqa: FBT001
        interval: float,
        expected: list[Any],
    ) -> None:
        """Test if run waits a random time before polling, unless the delay is disabled or there is no interval."""
        worker = Worker("w-00", "default", interval=interval, startup_delay=startup_delay)
        calls = mock.Mock()
        calls.claim.return_value = []
        with (
            mock.patch("random.random", return_value=0.25),
            mock.patch("asyncio.sleep", side_effect=calls.sleep),
            mock.patch.object(worker, "_claim_tasks", new=mock.AsyncMock(side_effect=calls.claim)),
        ):
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert calls.sleep.call_args_list == expected
        assert calls.mock_calls[-1] == mock.call.claim(["*"], 1)
        assert calls.claim.call_count == 1

    def test_run_claims_no_tasks_when_stopped_during_the_startup_delay(self) -> None:
        """Test if run exits without polling when stop_sign is set while it waits to start."""
        worker = Worker("w-00", "default", interval=1, startup_delay=True)
        stop_sign = asyncio.Event()

        async def stop_worker(_delay: float) -> None:
            stop_sign.set()

        with (
            mock.patch("asyncio.sleep", side_effect=stop_worker),
            mock.patch.object(worker, "_claim_tasks", new=mock.AsyncMock(return_value=[])) as mock_claim,
        ):
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=stop_sign)
        mock_claim.assert_not_awaited()

    def test_run_wildcard_queue_processes_tasks_from_any_queue(self) -> None:
        """Test if run with queue_names=['*'] processes tasks regardless of their queue."""
        _noop_task.using(queue_name="other").enqueue()
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        mock_run_task.assert_awaited_once()

    def test_run_specific_queue_skips_tasks_in_other_queues(self, mock_close_old_connections: mock.Mock) -> None:
        """Test if run with a specific queue name does not process tasks in other queues."""
        _noop_task.using(queue_name="other").enqueue()
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(["my-queue"], batch=True, stop_sign=asyncio.Event())
        mock_run_task.assert_not_awaited()
        # Before and after the only poll.
        assert mock_close_old_connections.call_count == 2  # noqa: PLR2004

    def test_run_batch_mode_processes_all_available_tasks_then_exits(
        self,
        mock_close_old_connections: mock.Mock,
    ) -> None:
        """Test if run in batch mode processes all available tasks before exiting."""
        enqueued_tasks = [_noop_task.enqueue(), _noop_task.enqueue()]
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert mock_run_task.await_count == len(enqueued_tasks)
        # Two per task run, two per poll: a poll per task and the one that finds the queue empty.
        assert mock_close_old_connections.call_count == 4 * len(enqueued_tasks) + 2

    def test_run_closes_the_connections_of_its_threads_when_it_stops(self, mock_close_all: mock.Mock) -> None:
        """Test if run closes the connections of the poller and of each consumer before exiting."""
        concurrency = 3
        worker = Worker("w-00", "default", interval=0, concurrency=concurrency)
        async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert mock_close_all.call_count == concurrency + 1

    def test_run_runs_tasks_concurrently(self) -> None:
        """Test if run executes as many tasks at the same time as the concurrency allows."""
        concurrency = 3
        for _ in range(concurrency):
            _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0, concurrency=concurrency)
        running = 0
        all_running = asyncio.Event()

        async def wait_for_the_others(_db_task_result: DBTaskResult) -> None:
            nonlocal running
            running += 1
            if running == concurrency:
                all_running.set()
            await asyncio.wait_for(all_running.wait(), timeout=5)

        with mock.patch.object(worker, "run_task", side_effect=wait_for_the_others) as mock_run_task:
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert mock_run_task.await_count == concurrency

    def test_run_claims_only_as_many_tasks_as_idle_consumers(self) -> None:
        """Test if run never holds more claimed tasks than it can run right away."""
        concurrency = 2
        task_ids = [_noop_task.enqueue().id for _ in range(5)]
        worker = Worker("w-00", "default", interval=0, concurrency=concurrency)
        run_task = worker.run_task
        claimed_counts = []

        async def count_claimed(db_task_result: DBTaskResult) -> None:
            claimed_counts.append(await sync_to_async(DBTaskResult.objects.running().count)())
            await run_task(db_task_result)

        with mock.patch.object(worker, "run_task", side_effect=count_claimed):
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert len(claimed_counts) == len(task_ids)
        assert max(claimed_counts) == concurrency
        assert DBTaskResult.objects.successful().count() == len(task_ids)

    def test_run_batch_mode_processes_tasks_enqueued_by_running_tasks(self) -> None:
        """Test if run in batch mode waits for the running tasks, which may enqueue more, before exiting."""
        _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0, concurrency=3)
        run_task = worker.run_task
        enqueued_follow_up = False

        async def enqueue_follow_up(db_task_result: DBTaskResult) -> None:
            nonlocal enqueued_follow_up
            if not enqueued_follow_up:
                enqueued_follow_up = True
                await sync_to_async(_noop_task.enqueue)()
            await run_task(db_task_result)

        with mock.patch.object(worker, "run_task", side_effect=enqueue_follow_up):
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert DBTaskResult.objects.successful().count() == 2  # noqa: PLR2004

    def test_run_batch_mode_polls_again_when_a_task_finishes_during_a_poll(self) -> None:
        """Test if run in batch mode does not exit on a poll that a task, finishing meanwhile, made stale."""
        concurrency = 2
        for _ in range(concurrency):
            _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0, concurrency=concurrency)
        claim_tasks = worker._claim_tasks  # noqa: SLF001
        run_task = worker.run_task
        polled = asyncio.Event()
        claims = 0
        runs = 0

        async def finish_a_task_during_second_claim(queue_names: list[str], limit: int) -> list[DBTaskResult]:
            nonlocal claims
            claims += 1
            claimed = await claim_tasks(queue_names, limit)
            if claims == 2:  # noqa: PLR2004
                polled.set()
                while worker._busy:  # noqa: ASYNC110, SLF001
                    await asyncio.sleep(0)
            return claimed

        async def enqueue_follow_up_after_poll(db_task_result: DBTaskResult) -> None:
            nonlocal runs
            runs += 1
            if runs == 2:  # noqa: PLR2004
                await polled.wait()
                await sync_to_async(_noop_task.enqueue)()
            await run_task(db_task_result)

        with (
            mock.patch.object(worker, "_claim_tasks", finish_a_task_during_second_claim),
            mock.patch.object(worker, "run_task", side_effect=enqueue_follow_up_after_poll),
        ):
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())
        assert DBTaskResult.objects.successful().count() == concurrency + 1
        assert not DBTaskResult.objects.ready().exists()

    def test_run_raises_after_running_tasks_finish_when_claiming_fails(self) -> None:
        """Test if run lets the claimed tasks finish, then raises, when polling the queue fails."""
        task_result = _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0, concurrency=2)
        claim_tasks = worker._claim_tasks  # noqa: SLF001
        run_task = worker.run_task
        claim_failed = asyncio.Event()
        claims = 0

        async def fail_second_claim(queue_names: list[str], limit: int) -> list[DBTaskResult]:
            nonlocal claims
            claims += 1
            if claims == 1:
                return await claim_tasks(queue_names, limit)
            claim_failed.set()
            msg = "database is down"
            raise RuntimeError(msg)

        async def run_after_claim_fails(db_task_result: DBTaskResult) -> None:
            await claim_failed.wait()
            await run_task(db_task_result)

        async def run() -> None:
            await asyncio.wait_for(worker.run(["*"], batch=False, stop_sign=asyncio.Event()), timeout=5)

        with (
            mock.patch.object(worker, "_claim_tasks", fail_second_claim),
            mock.patch.object(worker, "run_task", side_effect=run_after_claim_fails),
            pytest.RaisesGroup(pytest.RaisesExc(RuntimeError, match="database is down")),
        ):
            async_to_sync(run)()
        assert DBTaskResult.objects.get(id=task_result.id).status == TaskResultStatus.SUCCESSFUL

    def test_run_raises_when_claiming_fails_with_another_database_error(self) -> None:
        """Test if run only ignores the errors of a locked database."""
        worker = Worker("w-00", "default", interval=0)
        with (
            mock.patch.object(worker, "_claim_tasks", side_effect=OperationalError("no such table")),
            pytest.RaisesGroup(pytest.RaisesExc(OperationalError, match="no such table")),
        ):
            async_to_sync(worker.run)(["*"], batch=True, stop_sign=asyncio.Event())

    def test_run_does_not_wait_for_the_interval_when_stop_sign_is_set(self) -> None:
        """Test if an idle worker stops right away, instead of when it would poll again."""
        worker = Worker("w-00", "default", interval=60)

        async def run() -> None:
            stop_sign = asyncio.Event()
            asyncio.get_running_loop().call_later(0.05, stop_sign.set)
            await asyncio.wait_for(worker.run(["*"], batch=False, stop_sign=stop_sign), timeout=5)

        async_to_sync(run)()

    @pytest.mark.parametrize("concurrency", [1, 4])
    def test_run_stops_processing_after_max_tasks_is_reached(self, concurrency: int) -> None:
        """Test if run stops claiming tasks once the max_tasks limit is reached, whatever the concurrency."""
        max_tasks = 2
        for _ in range(5):
            _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0, concurrency=concurrency)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(["*"], batch=False, stop_sign=asyncio.Event(), max_tasks=max_tasks)
        assert mock_run_task.await_count == max_tasks
        assert DBTaskResult.objects.ready().count() == 5 - max_tasks

    def test_run_stops_processing_when_stop_sign_is_set(self, mock_close_old_connections: mock.Mock) -> None:
        """Test if run exits immediately when stop_sign is already set, without processing tasks."""
        _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0)
        stop_sign = asyncio.Event()
        stop_sign.set()
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(["*"], batch=False, stop_sign=stop_sign)
        mock_run_task.assert_not_awaited()
        mock_close_old_connections.assert_not_called()

    def test_run_waits_for_running_tasks_when_stop_sign_is_set(self) -> None:
        """Test if run lets the tasks already claimed finish after stop_sign is set, and claims no more."""
        task_ids = [_noop_task.enqueue().id for _ in range(2)]
        worker = Worker("w-00", "default", interval=0)
        stop_sign = asyncio.Event()
        run_task = worker.run_task

        async def stop_then_run(db_task_result: DBTaskResult) -> None:
            stop_sign.set()
            await run_task(db_task_result)

        with mock.patch.object(worker, "run_task", side_effect=stop_then_run):
            async_to_sync(worker.run)(["*"], batch=False, stop_sign=stop_sign)
        assert [str(result.id) for result in DBTaskResult.objects.successful()] == task_ids[:1]
        assert [str(result.id) for result in DBTaskResult.objects.ready()] == task_ids[1:]

    def test_run_non_batch_sleeps_interval_when_queue_is_empty(self) -> None:
        """Test if run sleeps for the configured interval when no task is found in the queue."""
        interval = 5.0
        worker = Worker("w-00", "default", interval=interval)
        stop = asyncio.Event()

        async def stop_worker(_duration: float) -> None:
            stop.set()

        with mock.patch("asyncio.sleep", side_effect=stop_worker) as mock_sleep:
            async_to_sync(worker.run)(["*"], batch=False, stop_sign=stop)
        assert mock_sleep.await_args_list == [mock.call(pytest.approx(interval))]

    def test_run_non_batch_does_not_sleep_interval_after_processing_task(self) -> None:
        """Test if run polls again right away, without sleeping, after claiming all the tasks it asked for."""
        _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=5.0)
        stop = asyncio.Event()

        async def stop_worker(_db_task_result: DBTaskResult) -> None:
            stop.set()

        with (
            mock.patch("asyncio.sleep") as mock_sleep,
            mock.patch.object(worker, "run_task", side_effect=stop_worker),
        ):
            async_to_sync(worker.run)(["*"], batch=False, stop_sign=stop)

        mock_sleep.assert_not_awaited()

    @pytest.fixture
    def signal_collector(self) -> Generator[Callable[[Signal], list], Any]:
        connected: list[tuple[Signal, Any]] = []

        def collect(signal: Signal) -> list:
            received: list = []

            def receiver(sender: object, **kwargs: object) -> None:
                received.append({"sender": sender, **kwargs})

            signal.connect(receiver, weak=False)
            connected.append((signal, receiver))
            return received

        yield collect

        for connected_signal, receiver in connected:
            connected_signal.disconnect(receiver)

    @pytest.fixture
    def span_exporter(self) -> Generator[InMemorySpanExporter, Any]:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.tracer",
            provider.get_tracer("test"),
        ):
            yield exporter

    # --- run_task ---

    def test_run_task_successful_task_marks_as_successful_stores_return_value_and_sends_signal(
        self,
        span_exporter: InMemorySpanExporter,
        signal_collector: Callable[[Signal], list],
    ) -> None:
        """Test if run_task marks as SUCCESSFUL, stores the return value, sends signal and records a span."""
        started = signal_collector(task_started)
        finished = signal_collector(task_finished)
        worker = Worker("w-00", "default", interval=0)
        db_task_result = DBTaskResult.objects.get(id=_noop_task.enqueue().id)
        db_task_result.claim(worker.worker_id)
        async_to_sync(worker.run_task)(db_task_result)
        db_task_result.refresh_from_db()
        assert db_task_result.status == TaskResultStatus.SUCCESSFUL
        assert db_task_result.return_value == "ok"
        assert worker._tasks_run == 1  # noqa: SLF001
        assert len(started) == 1
        assert len(finished) == 1
        [span] = span_exporter.get_finished_spans()
        expected_operation_name = f"{_noop_task.func.__module__}.{_noop_task.func.__qualname__}"
        assert span.name == "default process"
        assert span.kind == trace.SpanKind.CONSUMER
        assert span.attributes["messaging.system"] == "django_tasks_db"
        assert span.attributes["messaging.operation.type"] == "process"
        assert span.attributes["messaging.destination.name"] == "default"
        assert span.attributes["messaging.message.id"] == str(db_task_result.id)
        assert span.attributes["messaging.client.id"] == "w-00"
        assert span.attributes["messaging.operation.name"] == expected_operation_name

    def test_run_task_failed_task_marks_as_failed_records_exception_and_sends_signal(
        self,
        span_exporter: InMemorySpanExporter,
        signal_collector: Callable[[Signal], list],
    ) -> None:
        """Test if run_task marks as FAILED, sends task_finished, records exception and sets span to ERROR."""
        started = signal_collector(task_started)
        finished = signal_collector(task_finished)
        worker = Worker("w-00", "default", interval=0)
        db_task_result = DBTaskResult.objects.get(id=_failing_task.enqueue().id)
        db_task_result.claim(worker.worker_id)
        async_to_sync(worker.run_task)(db_task_result)
        db_task_result.refresh_from_db()
        assert db_task_result.status == TaskResultStatus.FAILED
        assert worker._tasks_run == 1  # noqa: SLF001
        assert len(started) == 1
        assert len(finished) == 1
        [span] = span_exporter.get_finished_spans()
        assert span.status.status_code == trace.StatusCode.ERROR
        assert len(span.events) == 1
        assert span.events[0].name == "exception"
        assert span.events[0].attributes["exception.type"] == "ValueError"

    def test_run_task_task_path_not_importable_does_not_send_signal(
        self,
        signal_collector: Callable[[Signal], list],
    ) -> None:
        """Test if run_task does not send task_started or task_finished when task_path is not importable."""
        started = signal_collector(task_started)
        finished = signal_collector(task_finished)
        worker = Worker("w-00", "default", interval=0)
        db_task_result = DBTaskResult.objects.get(id=_noop_task.enqueue().id)
        db_task_result.task_path = "nonexistent.module.deleted_function"
        db_task_result.claim(worker.worker_id)
        async_to_sync(worker.run_task)(db_task_result)
        assert not started
        assert not finished

    @pytest.mark.parametrize("enqueued_task", [_noop_task, _failing_task])
    def test_run_task_cancelled_before_it_starts_marks_as_failed(
        self,
        enqueued_task: Task,
        signal_collector: Callable[[Signal], list],
    ) -> None:
        """Test if a task claimed during a forced shutdown is recorded as failed, without running."""
        finished = signal_collector(task_finished)
        worker = Worker("w-00", "default", interval=0)
        db_task_result = DBTaskResult.objects.get(id=enqueued_task.enqueue().id)
        db_task_result.claim(worker.worker_id)
        worker.cancel_running_tasks()
        async_to_sync(worker.run_task)(db_task_result)
        db_task_result.refresh_from_db()
        assert db_task_result.status == TaskResultStatus.FAILED
        assert db_task_result.exception_class_path.endswith("CancelledError")
        assert [kwargs["task_result"].status for kwargs in finished] == [TaskResultStatus.FAILED]

    @pytest.mark.parametrize(
        ("enqueued_task", "method", "status", "exception"),
        [
            (_noop_task, "set_successful", TaskResultStatus.SUCCESSFUL, ""),
            (_failing_task, "set_failed", TaskResultStatus.FAILED, "builtins.ValueError"),
        ],
    )
    def test_run_task_cancelled_while_recording_keeps_the_result(
        self,
        enqueued_task: Task,
        method: str,
        status: TaskResultStatus,
        exception: str,
        signal_collector: Callable[[Signal], list],
    ) -> None:
        """Test if cancelling a task that already finished neither changes its result nor skips the signal."""
        finished = signal_collector(task_finished)
        worker = Worker("w-00", "default", interval=0)
        db_task_result = DBTaskResult.objects.get(id=enqueued_task.enqueue().id)
        db_task_result.claim(worker.worker_id)
        record = getattr(db_task_result, method)

        def cancel_and_record(value: object) -> None:
            worker.cancel_running_tasks()
            record(value)

        with mock.patch.object(db_task_result, method, cancel_and_record):
            async_to_sync(worker.run_task)(db_task_result)
        db_task_result.refresh_from_db()
        assert db_task_result.status == status
        assert db_task_result.exception_class_path == exception
        assert [kwargs["task_result"].status for kwargs in finished] == [status]


class TestCommand:
    @pytest.fixture
    def restore_signals(self) -> Generator[None, Any]:
        """Restore the signal handlers, which the command replaces."""
        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGQUIT)}
        yield
        for signum, handler in handlers.items():
            signal.signal(signum, handler)

    def test_add_arguments_registers_only_options_that_handle_uses(self) -> None:
        """Test if handle names every option, as one that db_worker adds would otherwise be accepted and ignored."""

        def get_options(command: BaseCommand) -> set[str]:
            return set(vars(command.create_parser("manage.py", "db_async_worker").parse_args([])))

        parameters = inspect.signature(Command.handle).parameters.values()
        handled = {parameter.name for parameter in parameters if parameter.kind is parameter.KEYWORD_ONLY}
        assert get_options(Command()) - get_options(BaseCommand()) == handled

    @pytest.mark.django_db(transaction=True)
    def test_handle_batch_processes_task_and_exits(self) -> None:
        """Test if the command runs end to end on every supported Python version."""
        task_result = _noop_task.enqueue()
        call_command("db_async_worker", batch=True, reload=False, startup_delay=False, concurrency=1)
        db_task_result = DBTaskResult.objects.get(id=task_result.id)
        assert db_task_result.status == TaskResultStatus.SUCCESSFUL
        assert db_task_result.return_value == "ok"

    @pytest.mark.parametrize(
        ("debug", "args", "expected"),
        [
            (True, [], True),
            (False, [], False),
            (False, ["--reload"], True),
            (True, ["--no-reload"], False),
            (True, ["--reload", "--batch"], False),
        ],
    )
    def test_handle_runs_with_reloader_when_enabled(
        self,
        debug: bool,  # noqa: FBT001
        args: list[str],
        expected: bool,  # noqa: FBT001
    ) -> None:
        """Test if reload defaults to DEBUG, can be overridden, is disabled by --batch, and always runs the worker."""

        def run_in_thread(main_func: Callable[[], None]) -> None:
            # Django's reloader runs the function outside the main thread, where signal handlers cannot be added.
            thread = threading.Thread(target=main_func)
            thread.start()
            thread.join()

        with (
            override_settings(DEBUG=debug),
            mock.patch(
                "django_tasks_db_async.management.commands.db_async_worker.run_with_reloader",
                side_effect=run_in_thread,
            ) as mock_reloader,
            mock.patch.object(Worker, "run") as mock_run,
        ):
            call_command("db_async_worker", "--concurrency=1", *args)
        assert mock_reloader.called is expected
        mock_run.assert_awaited_once()

    @pytest.mark.parametrize(("args", "expected"), [([], False), (["--suppress-polling-instrumentation"], True)])
    def test_handle_passes_suppress_polling_instrumentation_to_workers(
        self,
        args: list[str],
        expected: bool,  # noqa: FBT001
    ) -> None:
        """Test if the option is disabled by default and reaches the workers when used."""
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.Worker",
            autospec=True,
        ) as mock_worker:
            call_command("db_async_worker", "--batch", "--no-reload", "--concurrency=1", *args)
        mock_worker.assert_called_once_with(
            mock.ANY,
            "default",
            1,
            concurrency=1,
            excluded_queue_names=[],
            startup_delay=True,
            suppress_polling_instrumentation=expected,
        )

    def test_handle_suppress_polling_instrumentation_without_extra_raises_error(self) -> None:
        """Test if the option fails with a clear error when opentelemetry-instrumentation is missing."""
        with (
            mock.patch("django_tasks_db_async.management.commands.db_async_worker.suppress_instrumentation", None),
            pytest.raises(CommandError, match=r"django-tasks-db-async\[instrumentation\]"),
        ):
            call_command("db_async_worker", "--batch", "--no-reload", "--suppress-polling-instrumentation")

    @pytest.mark.django_db(transaction=True)
    def test_handle_reuses_persistent_connections_between_tasks(self) -> None:
        """Test if the command opens one connection to poll and one per consumer when CONN_MAX_AGE allows it."""
        task_ids = [_noop_task.enqueue().id for _ in range(3)]
        created = []

        def count_connection(**_kwargs: object) -> None:
            created.append(1)

        connection_created.connect(count_connection)
        try:
            with mock.patch.dict(connections.settings["default"], {"CONN_MAX_AGE": None}):
                call_command("db_async_worker", batch=True, reload=False, startup_delay=False, concurrency=1)
        finally:
            connection_created.disconnect(count_connection)
        assert DBTaskResult.objects.filter(id__in=task_ids, status=TaskResultStatus.SUCCESSFUL).count() == len(task_ids)
        assert len(created) == 2  # noqa: PLR2004

    @pytest.mark.parametrize(
        ("arg", "message"),
        [
            ("--backend=missing", "argument --backend: .*missing"),
            ("--interval=-1", "argument --interval: Must be zero or greater"),
            ("--interval=nan", "argument --interval: Must be a finite floating point value"),
            ("--interval=inf", "argument --interval: Must be a finite floating point value"),
            ("--interval=soon", "argument --interval: invalid"),
            ("--max-tasks=0", "argument --max-tasks: Must be greater than zero"),
            ("--max-tasks=-1", "argument --max-tasks: Must be greater than zero"),
            ("--worker-id=", "argument --worker-id: Worker id must not be empty"),
            (f"--worker-id={'w' * 65}", "argument --worker-id: Worker ids must be shorter than 64 characters"),
        ],
    )
    def test_handle_invalid_option_raises_error(self, arg: str, message: str) -> None:
        """Test if the command rejects invalid values with an error that names the option."""
        with pytest.raises(CommandError, match=message):
            call_command("db_async_worker", "--batch", "--no-reload", arg)

    def test_handle_backend_not_in_database_raises_error(self) -> None:
        """Test if the command rejects a backend whose tasks are not stored in the database."""
        with (
            mock.patch(
                "django_tasks_db.management.commands.db_worker.task_backends",
                {"default": mock.Mock()},
            ),
            pytest.raises(CommandError, match="Backend 'default' is not a database backend"),
        ):
            call_command("db_async_worker", "--batch", "--no-reload")

    def test_handle_accepts_boundary_values(self) -> None:
        """Test if the smallest interval and maximum of tasks, and the longest worker id, reach the worker."""
        worker_id = "w" * 64
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.Worker",
            autospec=True,
        ) as mock_worker:
            call_command(
                "db_async_worker",
                "--batch",
                "--no-reload",
                "--interval=0",
                "--max-tasks=1",
                f"--worker-id={worker_id}",
            )
        assert mock_worker.call_args.args == (worker_id, "default", 0)
        assert mock_worker.return_value.run.call_args.kwargs["max_tasks"] == 1

    def test_handle_concurrency_below_one_raises_error(self) -> None:
        """Test if the command rejects a concurrency that would never run a task."""
        with pytest.raises(CommandError, match="--concurrency must be at least 1"):
            call_command("db_async_worker", "--batch", "--no-reload", "--concurrency=0")

    @pytest.mark.parametrize(("args", "expected"), [([], True), (["--no-startup-delay"], False)])
    def test_handle_passes_startup_delay_to_the_worker(
        self,
        args: list[str],
        expected: bool,  # noqa: FBT001
    ) -> None:
        """Test if the startup delay is enabled by default and the option disables it."""
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.Worker",
            autospec=True,
        ) as mock_worker:
            call_command("db_async_worker", "--batch", "--no-reload", *args)
        assert mock_worker.call_args.kwargs["startup_delay"] is expected

    @pytest.mark.django_db(transaction=True)
    def test_handle_batch_waits_for_a_locked_database(self) -> None:
        """Test if the command tries again after the interval, instead of failing or exiting, on a locked database."""
        task_result = _noop_task.enqueue()
        interval = 5.0
        lock = sqlite3.connect(connection.settings_dict["NAME"])
        lock.execute("BEGIN EXCLUSIVE")

        async def release_lock(_delay: float) -> None:
            lock.close()

        try:
            with (
                mock.patch.dict(connections.settings["default"], {"OPTIONS": {"timeout": 0}}),
                mock.patch("asyncio.sleep", side_effect=release_lock) as mock_sleep,
            ):
                call_command(
                    "db_async_worker", "--batch", "--no-reload", "--no-startup-delay", f"--interval={interval}"
                )
        finally:
            lock.close()
        assert mock_sleep.await_args_list == [mock.call(interval)]
        assert DBTaskResult.objects.get(id=task_result.id).status == TaskResultStatus.SUCCESSFUL

    def test_handle_exclude_queues_reaches_the_worker(self) -> None:
        """Test if the command splits the comma-separated queues to exclude and gives them to the worker."""
        with mock.patch(
            "django_tasks_db_async.management.commands.db_async_worker.Worker",
            autospec=True,
        ) as mock_worker:
            call_command("db_async_worker", "--batch", "--queue-name=*", "--exclude-queues=emails,reports")
        assert mock_worker.call_args.kwargs["excluded_queue_names"] == ["emails", "reports"]

    def test_handle_exclude_queues_without_wildcard_raises_error(self) -> None:
        """Test if the command rejects excluding queues when it does not process all of them."""
        with pytest.raises(CommandError, match="--exclude-queues can only be used with --queue-name"):
            call_command("db_async_worker", "--batch", "--queue-name=default", "--exclude-queues=emails")

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("restore_signals")
    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT, signal.SIGQUIT])
    def test_handle_first_signal_waits_for_running_tasks(self, signum: signal.Signals) -> None:
        """Test if the command stops after a signal, once the running task finishes."""
        task_result = _signalling_task.enqueue(signum.value, 1)
        call_command("db_async_worker", "--no-reload", "--no-startup-delay", "--concurrency=1", "--interval=60")
        assert DBTaskResult.objects.get(id=task_result.id).status == TaskResultStatus.SUCCESSFUL

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("restore_signals")
    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT, signal.SIGQUIT])
    def test_handle_second_signal_cancels_running_tasks(self, signum: signal.Signals) -> None:
        """Test if a repeated signal records the running task as failed, and the command exits with an error."""
        finished = []

        def on_finished(task_result: DBTaskResult, **_kwargs: object) -> None:
            finished.append(task_result.status)

        task_result = _signalling_task.enqueue(signum.value, 2)
        task_finished.connect(on_finished)
        try:
            with pytest.raises(CommandError, match="forced to stop"):
                call_command("db_async_worker", "--no-reload", "--no-startup-delay", "--concurrency=1", "--interval=60")
        finally:
            task_finished.disconnect(on_finished)
        db_task_result = DBTaskResult.objects.get(id=task_result.id)
        assert db_task_result.status == TaskResultStatus.FAILED
        assert db_task_result.exception_class_path.endswith("CancelledError")
        assert finished == [TaskResultStatus.FAILED]
        # The next signal kills the process, as sync code cannot be cancelled.
        assert signal.getsignal(signum) is signal.SIG_DFL

    def test_ahandle_splits_comma_separated_queue_names(self) -> None:
        """Test if ahandle splits a comma-separated queue_name into individual queue names."""
        with mock.patch.object(Worker, "run") as mock_run:
            async_to_sync(Command().ahandle)(
                queue_name="queue-a,queue-b",
                interval=0,
                batch=True,
                backend_name="default",
                max_tasks=1,
                worker_id="test-worker",
                concurrency=1,
            )
        mock_run.assert_awaited_once_with(
            ["queue-a", "queue-b"],
            batch=True,
            stop_sign=mock.ANY,
            max_tasks=1,
        )
        stop_sign = mock_run.await_args_list[0].kwargs["stop_sign"]

        assert isinstance(stop_sign, asyncio.Event)
        assert stop_sign.is_set() is False

    @pytest.mark.django_db(transaction=True)
    def test_ahandle_runs_one_worker_with_the_given_concurrency(self) -> None:
        """Test if ahandle runs a single worker, which claims tasks with the id given to the command."""
        concurrency = 3
        task_ids = [_noop_task.enqueue().id for _ in range(5)]
        async_to_sync(Command().ahandle)(
            queue_name="default",
            interval=0,
            batch=True,
            backend_name="default",
            max_tasks=None,
            worker_id="test-worker",
            concurrency=concurrency,
        )
        db_task_results = DBTaskResult.objects.filter(id__in=task_ids)
        assert {result.status for result in db_task_results} == {TaskResultStatus.SUCCESSFUL}
        assert {tuple(result.worker_ids) for result in db_task_results} == {("test-worker",)}
