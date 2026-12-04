from __future__ import annotations

import os
import threading
import time
from multiprocessing.pool import ApplyResult, ThreadPool
from typing import TYPE_CHECKING, Any, TypeVar
from weakref import WeakSet

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType


class ParallelException(Exception):
    pass


class TaskFailed(ParallelException):
    def __init__(
        self,
        message: str,
        task: ApplyResult[Any],
        exception: Exception,
    ) -> None:
        super().__init__(message)
        self.task = task
        self.task_name = _get_task_name(task)
        self.exception = exception


class TasksFailed(ParallelException):
    def __init__(self, message: str, exception_map: dict[str, Exception]) -> None:
        super().__init__(message)
        self.exception_map = exception_map

    @property
    def failed_task_names(self) -> set[str]:
        return set(self.exception_map)


RT = TypeVar("RT")
ParallelRunType = TypeVar("ParallelRunType", bound="BaseParallelRun")


def _get_task_name(task: ApplyResult[Any]) -> str:
    return str(getattr(task, "name", None))


def _peek_task_result(task: ApplyResult[Any]) -> tuple[bool, Any]:
    """
    Get the (success, value) of a ready task.

    We're accessing `_success` directly instead of using `.successful()` to
    avoid re-locking (as `.ready()` would). Similarly, we access `._value` in
    order to avoid actually raising the exception directly.
    """
    return task._success, task._value  # ty: ignore[missing-attribute]


class BaseParallelRun:
    pool: ThreadPool

    def __init__(self) -> None:
        self.task_complete_event = threading.Event()
        self.tasks: list[ApplyResult[Any]] = []
        self.completed_tasks: WeakSet[ApplyResult[Any]] = WeakSet()

    def _set_task_complete_event(self, value: Any = None) -> None:
        self.task_complete_event.set()

    def add_task(
        self,
        task: Callable[..., RT],
        name: str | None = None,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
    ) -> ApplyResult[RT]:
        """
        Begin running a function (in a secondary thread).

        :param task: The function to run.
        :param name: A name for the task.
                     If none is specified, it's derived from the callable.
        :param args: Positional arguments, if any.
        :param kwargs: Keyword arguments, if any.
        """
        if not name:
            name = getattr(task, "__name__", None) or str(task)
        p_task = self.pool.apply_async(
            task,
            args=args,
            kwds=(kwargs or {}),
            callback=self._set_task_complete_event,
            error_callback=self._set_task_complete_event,
        )
        setattr(p_task, "name", str(name))  # noqa: B010
        self.tasks.append(p_task)

        # Clear completed tasks, in case someone calls `add_task`
        # while `.wait()` is in progress.  This will of course cause `.wait()`
        # to have to do some extra work, but that's fine.
        self.completed_tasks.clear()

        return p_task

    def wait(
        self: ParallelRunType,
        fail_fast: bool = True,
        interval: float = 0.5,
        callback: Callable[[ParallelRunType], None] | None = None,
        max_wait: float | None = None,
    ) -> list[ApplyResult[Any]]:
        """
        Wait until all of the current tasks have finished,
        or until `max_wait` seconds (if set) has been waited for.

        If `fail_fast` is True and any of them raises an exception,
        the exception is reraised within a ParallelException.
        In this case, the rest of the tasks will continue to run.

        :param fail_fast: Whether to abort the `wait` as
                          soon as a task crashes.

        :param interval: Loop sleep interval.

        :param callback: A function that is called on each wait loop iteration.
                         Receives one parameter, the parallel run
                         instance itself.

        :param max_wait: Maximum wait time, in seconds. Infinity if not set or zero.

        :raises TaskFailed: If any task crashes (only when fail_fast is true).
        :raises TimeoutError: If max_wait seconds have elapsed.
        """

        # Keep track of tasks we've certifiably seen completed,
        # to avoid having to acquire a lock for the `ready` event
        # when we don't need to.
        self.completed_tasks.clear()

        start_time = time.time()

        while True:
            if max_wait:
                waited_for = time.time() - start_time
                if waited_for > max_wait:
                    raise TimeoutError(f"Waited for {waited_for}/{max_wait} seconds.")

            had_any_incomplete_task = self._wait_tick(fail_fast)

            if callback:
                callback(self)

            # If there were no incomplete tasks left last iteration, quit.
            if not had_any_incomplete_task:
                break

            # If the number of completed tasks equals the number of tasks to process,
            # we're likewise done.
            if len(self.completed_tasks) == len(self.tasks):
                break

            # Otherwise wait for a bit before trying again (unless a task completes)
            self.task_complete_event.wait(interval)
            # Reset the flag in case it had been set
            self.task_complete_event.clear()

        return list(
            self.completed_tasks,
        )  # We can just as well return the completed tasks.

    def _wait_tick(self, fail_fast: bool) -> bool:
        # Keep track of whether there were any incomplete tasks this loop.
        had_any_incomplete_task = False
        for task in self.tasks:  # :type: ApplyResult
            # If we've already seen this task completed, don't bother.
            if task in self.completed_tasks:
                continue

            # Poll the task to see if it's ready.
            is_ready = task.ready()

            if not is_ready:
                # If it's not yet ready, we need to loop once more,
                # and we can't check for success now.
                had_any_incomplete_task = True
                continue

            # Mark this task as completed (for good or for worse),
            # so we don't need to re-check it.
            self.completed_tasks.add(task)

            # Raise an exception if we're failing fast.
            if not fail_fast:
                continue
            success, exc = _peek_task_result(task)
            if not success:
                message = f"[{_get_task_name(task)}] {exc!s}"
                raise TaskFailed(
                    message,
                    task=task,
                    exception=exc,
                ) from exc
        return had_any_incomplete_task

    def maybe_raise(self) -> None:
        """
        Raise a `TasksFailed` if any of the run tasks
        ended up raising an exception.
        """
        exceptions = self.exceptions
        if exceptions:
            raise TasksFailed(
                f"{len(exceptions)} exceptions occurred",
                exception_map=exceptions,
            )

    @property
    def return_values(self) -> dict[str, Any]:
        """
        Get the return values (if resolved yet) of the tasks.
        :return: dictionary of name to return value.
        """
        return {_get_task_name(t): _peek_task_result(t)[1] for t in self.tasks if t.ready()}

    @property
    def exceptions(self) -> dict[str, Exception]:
        """
        Get the exceptions (if any) of the tasks.

        :return: dictionary of task name to exception.
        """
        exceptions = {}
        for t in self.tasks:
            if t.ready():
                success, value = _peek_task_result(t)
                if not success:
                    exceptions[_get_task_name(t)] = value
        return exceptions


class ChordParallelRun(BaseParallelRun):
    """Parallel run that inherits the thread pool from another parallel run
    instead of managing its own
    """

    def __init__(self, main_run: ParallelRun) -> None:
        super().__init__()
        self.main_run = main_run
        self.pool = main_run.pool

    def ready(self) -> bool:
        return all(t.ready() for t in self.tasks)


class ParallelRun(BaseParallelRun):
    """
    Encapsulates running several functions in parallel.

    Due to the GIL, this is mainly useful for IO-bound threads, such as
    downloading stuff from the Internet, or writing big buffers of data.

    It's recommended to use this in a `with` block, to ensure the thread pool
    gets properly shut down.
    """

    def __init__(self, parallelism: int | None = None) -> None:
        super().__init__()
        self.pool = ThreadPool(
            processes=(parallelism or (int(os.cpu_count() or 1) * 2)),
        )

    def chord(self) -> ChordParallelRun:
        """Return a ChordParallelRun that can run a separate set of tasks using
        the same thread pool as this ParallelRun. This avoids creating nested thread pools
        for tasks that can themselves utilize multiple threads.

        Tasks added to chords are handled separately by the chord and are not also
        added to this ParallelRun's tasks. ParallelRun.wait() will not wait for them
        to complete. Instead, call the wait() method on each ChordParallelRun separately
        to wait for that chord to complete.

        Exiting this ParallelRun will terminate the thread pool even if there are
        incomplete chords.
        """
        return ChordParallelRun(main_run=self)

    def __enter__(self) -> ParallelRun:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.pool.terminate()

    def __del__(self) -> None:  # opportunistic cleanup
        pool = self.__dict__.pop("pool", None)
        if pool is not None:
            pool.terminate()
