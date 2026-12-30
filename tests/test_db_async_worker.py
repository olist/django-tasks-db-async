import asyncio
import itertools
from collections.abc import Callable, Generator, Iterator
from typing import Any
from unittest import mock

import pytest
from asgiref.sync import async_to_sync
from django.core.management import CommandError, call_command
from django.db import connections
from django.dispatch import Signal
from django.test import override_settings
from django_tasks_db.compat import Task, TaskResultStatus, task_finished, task_started
from django_tasks_db.models import DBTaskResult
from opentelemetry import trace
from opentelemetry.instrumentation.sqlite3 import SQLite3Instrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from django_tasks_db_async._compat import task
from django_tasks_db_async.management.commands.db_async_worker import Command, Worker

pytestmark = pytest.mark.django_db


@task()
def _noop_task() -> str:
    return "ok"


@task()
async def _failing_task() -> None:
    msg = "task error"
    raise ValueError(msg)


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

    # --- _claim_task ---

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("instrumented_database")
    def test_claim_task_creates_spans_by_default(self, span_exporter: InMemorySpanExporter) -> None:
        """Test if polling an empty queue is still traced without the option."""
        worker = Worker("w-00", "default", interval=0)
        assert async_to_sync(worker._claim_task)(["*"]) is None  # noqa: SLF001
        assert "SELECT" in [span.name for span in span_exporter.get_finished_spans()]

    @pytest.mark.django_db(transaction=True)
    @pytest.mark.usefixtures("instrumented_database")
    def test_claim_task_empty_queue_creates_no_spans_when_suppressed(self, span_exporter: InMemorySpanExporter) -> None:
        """Test if polling an empty queue creates no spans with the option."""
        worker = Worker("w-00", "default", interval=0, suppress_polling_instrumentation=True)
        assert async_to_sync(worker._claim_task)(["*"]) is None  # noqa: SLF001
        assert not span_exporter.get_finished_spans()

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
            task_counter=itertools.repeat(None),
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
            async_to_sync(worker.run)(
                ["*"],
                batch=True,
                stop_sign=asyncio.Event(),
                task_counter=itertools.repeat(None),
            )
        mock_run_task.assert_not_awaited()
        mock_close_old_connections.assert_called_once()

    def test_run_wildcard_queue_processes_tasks_from_any_queue(
        self,
        mock_close_old_connections: mock.Mock,
    ) -> None:
        """Test if run with queue_names=['*'] processes tasks regardless of their queue."""
        enqueued_tasks = [_noop_task.using(queue_name="other").enqueue()]
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(
                ["*"],
                batch=True,
                stop_sign=asyncio.Event(),
                task_counter=itertools.repeat(None),
            )
        assert mock_run_task.await_count == len(enqueued_tasks)
        assert mock_close_old_connections.call_count == len(enqueued_tasks) + 1

    def test_run_specific_queue_skips_tasks_in_other_queues(self, mock_close_old_connections: mock.Mock) -> None:
        """Test if run with a specific queue name does not process tasks in other queues."""
        _noop_task.using(queue_name="other").enqueue()
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(
                ["my-queue"],
                batch=True,
                stop_sign=asyncio.Event(),
                task_counter=itertools.repeat(None),
            )
        mock_run_task.assert_not_awaited()
        mock_close_old_connections.assert_called_once()

    def test_run_batch_mode_processes_all_available_tasks_then_exits(
        self,
        mock_close_old_connections: mock.Mock,
    ) -> None:
        """Test if run in batch mode processes all available tasks before exiting."""
        enqueued_tasks = [_noop_task.enqueue(), _noop_task.enqueue()]
        worker = Worker("w-00", "default", interval=0)
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(
                ["*"],
                batch=True,
                stop_sign=asyncio.Event(),
                task_counter=itertools.repeat(None),
            )
        assert mock_run_task.await_count == len(enqueued_tasks)
        assert mock_close_old_connections.call_count == len(enqueued_tasks) + 1

    def test_run_stops_processing_after_max_tasks_is_reached(self, mock_close_old_connections: mock.Mock) -> None:
        """Test if run stops processing tasks once the max_tasks limit is reached."""
        for _ in range(5):
            _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0)
        stop = asyncio.Event()
        counter_yields = [None, None]

        def dummy_counter() -> Iterator[None]:
            for i, _ in enumerate(counter_yields):
                if i == len(counter_yields) - 1:
                    stop.set()
                yield

        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(
                ["*"],
                batch=True,
                stop_sign=stop,
                task_counter=dummy_counter(),
            )
        assert mock_run_task.await_count == len(counter_yields)
        assert mock_close_old_connections.call_count == len(counter_yields)

    def test_run_stops_processing_when_stop_sign_is_set(self, mock_close_old_connections: mock.Mock) -> None:
        """Test if run exits immediately when stop_sign is already set, without processing tasks."""
        _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=0)
        stop_sign = asyncio.Event()
        stop_sign.set()
        with mock.patch.object(worker, "run_task") as mock_run_task:
            async_to_sync(worker.run)(
                ["*"],
                batch=False,
                stop_sign=stop_sign,
                task_counter=itertools.repeat(None),
            )
        mock_run_task.assert_not_awaited()
        mock_close_old_connections.assert_not_called()

    def test_run_non_batch_sleeps_interval_when_queue_is_empty(self) -> None:
        """Test if run sleeps for the configured interval when no task is found in the queue."""
        interval = 5.0
        worker = Worker("w-00", "default", interval=interval)
        stop = asyncio.Event()
        slept = False

        async def sleep_and_stop(_duration: float) -> None:
            nonlocal slept
            if not slept:
                slept = True
            else:
                stop.set()

        with mock.patch("asyncio.sleep", side_effect=sleep_and_stop) as mock_sleep:
            async_to_sync(worker.run)(
                ["*"],
                batch=False,
                stop_sign=stop,
                task_counter=itertools.repeat(None),
            )
        assert mock_sleep.await_args_list == [mock.ANY, mock.call(pytest.approx(interval))]

    def test_run_non_batch_does_not_sleep_interval_after_processing_task(self) -> None:
        """Test if run does not sleep for the configured interval after a task is processed."""
        _noop_task.enqueue()
        worker = Worker("w-00", "default", interval=5.0)
        stop = asyncio.Event()

        def dummy_counter() -> Iterator[None]:
            stop.set()
            yield

        with mock.patch("asyncio.sleep") as mock_sleep:
            async_to_sync(worker.run)(
                ["*"],
                batch=False,
                stop_sign=stop,
                task_counter=dummy_counter(),
            )

        mock_sleep.assert_awaited_once()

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

        for signal, receiver in connected:
            signal.disconnect(receiver)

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


class TestCommand:
    @pytest.mark.django_db(transaction=True)
    def test_handle_batch_processes_task_and_exits(self) -> None:
        """Test if the command runs end to end on every supported Python version."""
        task_result = _noop_task.enqueue()
        call_command("db_async_worker", batch=True, reload=False, concurrency=1)
        db_task_result = DBTaskResult.objects.get(id=task_result.id)
        assert db_task_result.status == TaskResultStatus.SUCCESSFUL
        assert db_task_result.return_value == "ok"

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
        mock_worker.assert_called_once_with(mock.ANY, "default", 1, suppress_polling_instrumentation=expected)

    def test_handle_suppress_polling_instrumentation_without_extra_raises_error(self) -> None:
        """Test if the option fails with a clear error when opentelemetry-instrumentation is missing."""
        with (
            mock.patch("django_tasks_db_async.management.commands.db_async_worker.suppress_instrumentation", None),
            pytest.raises(CommandError, match=r"django-tasks-db-async\[instrumentation\]"),
        ):
            call_command("db_async_worker", "--batch", "--no-reload", "--suppress-polling-instrumentation")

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
            task_counter=mock.ANY,
        )
        stop_sign = mock_run.await_args_list[0].kwargs["stop_sign"]
        task_counter = mock_run.await_args_list[0].kwargs["task_counter"]

        assert isinstance(stop_sign, asyncio.Event)
        assert stop_sign.is_set() is False

        assert isinstance(task_counter, Iterator)
        assert next(task_counter) is None
        assert stop_sign.is_set() is True

    def test_ahandle_creates_concurrency_number_of_workers(self) -> None:
        """Test if ahandle spawns exactly as many workers as specified by concurrency."""
        concurrency = 3
        with mock.patch.object(Worker, "run") as mock_run:
            async_to_sync(Command().ahandle)(
                queue_name="default",
                interval=0,
                batch=True,
                backend_name="default",
                max_tasks=0,
                worker_id="test-worker",
                concurrency=concurrency,
            )
        assert mock_run.await_count == concurrency
