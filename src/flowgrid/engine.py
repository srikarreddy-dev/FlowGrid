"""Validated DAG execution with bounded concurrency and optional journaling."""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from enum import Enum
import math
import time
from types import MappingProxyType
from typing import Any, Callable, Mapping, Protocol


class WorkflowError(ValueError):
    """Raised when a workflow definition is invalid."""


class State(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


class Journal(Protocol):
    def begin_run(self, run_id: str, task_names: list[str]) -> None: ...
    def record(self, run_id: str, task_name: str, state: State, attempts: int, error: str | None) -> None: ...
    def finish_run(self, run_id: str, status: str) -> None: ...


@dataclass(frozen=True, slots=True)
class Task:
    name: str
    run: Callable[[Mapping[str, Any]], Any]
    dependencies: tuple[str, ...] = ()
    retries: int = 0
    retry_delay: float = 0.0
    backoff_multiplier: float = 2.0

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise WorkflowError("task name must be non-empty")
        if not math.isfinite(self.retry_delay) or not 0 <= self.retry_delay <= 60:
            raise WorkflowError("retry_delay must be between 0 and 60 seconds")
        if not math.isfinite(self.backoff_multiplier) or not 1 <= self.backoff_multiplier <= 10:
            raise WorkflowError("backoff_multiplier must be between 1 and 10")
        if self.retries < 0:
            raise WorkflowError("retries cannot be negative")
        if len(set(self.dependencies)) != len(self.dependencies):
            raise WorkflowError(f"duplicate dependency in task {self.name}")


@dataclass(frozen=True, slots=True)
class TaskOutcome:
    state: State
    attempts: int
    error: str | None = None


@dataclass(frozen=True, slots=True)
class ExecutionReport:
    outcomes: Mapping[str, TaskOutcome]
    results: Mapping[str, Any]

    @property
    def succeeded(self) -> bool:
        return all(x.state == State.SUCCEEDED for x in self.outcomes.values())

    @property
    def failed(self) -> bool:
        return any(x.state == State.FAILED for x in self.outcomes.values())


@dataclass
class _Runtime:
    state: State = State.PENDING
    attempts: int = 0
    error: str | None = None


@dataclass(frozen=True, slots=True)
class Workflow:
    tasks: tuple[Task, ...]

    def __init__(self, tasks: list[Task] | tuple[Task, ...]):
        object.__setattr__(self, "tasks", tuple(tasks))
        self._validate()

    def _validate(self) -> None:
        by_name = {task.name: task for task in self.tasks}
        if len(by_name) != len(self.tasks):
            raise WorkflowError("task names must be unique")
        for task in self.tasks:
            missing = set(task.dependencies) - by_name.keys()
            if missing:
                raise WorkflowError(f"{task.name} has unknown dependencies: {sorted(missing)}")
            if task.name in task.dependencies:
                raise WorkflowError(f"{task.name} cannot depend on itself")
        indegree = {name: len(task.dependencies) for name, task in by_name.items()}
        children: dict[str, list[str]] = {name: [] for name in by_name}
        for task in self.tasks:
            for dep in task.dependencies:
                children[dep].append(task.name)
        ready = [name for name, degree in indegree.items() if degree == 0]
        visited = 0
        while ready:
            name = ready.pop()
            visited += 1
            for child in children[name]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    ready.append(child)
        if visited != len(by_name):
            raise WorkflowError("workflow contains a dependency cycle")

    def execute(self, max_workers: int = 4, *, journal: Journal | None = None,
                run_id: str | None = None) -> ExecutionReport:
        if max_workers < 1:
            raise ValueError("max_workers must be at least one")
        if journal is not None and (not run_id or not run_id.strip()):
            raise ValueError("run_id is required when a journal is supplied")
        by_name = {task.name: task for task in self.tasks}
        runtime = {name: _Runtime() for name in by_name}
        results: dict[str, Any] = {}
        running: dict[Future[Any], str] = {}
        if journal is not None:
            journal.begin_run(run_id, list(by_name))
            for name in by_name:
                journal.record(run_id, name, State.PENDING, 0, None)

        def invoke(task: Task, snapshot: Mapping[str, Any]) -> tuple[Any, int]:
            last_error: Exception | None = None
            delay = task.retry_delay
            for attempt in range(1, task.retries + 2):
                try:
                    return task.run(snapshot), attempt
                except Exception as exc:
                    last_error = exc
                    if attempt <= task.retries and delay > 0:
                        time.sleep(delay)
                        delay = min(60.0, delay * task.backoff_multiplier)
            assert last_error is not None
            raise _TaskFailed(str(last_error), task.retries + 1) from last_error

        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="flowgrid") as pool:
            while True:
                changed = False
                for name, task in by_name.items():
                    item = runtime[name]
                    if item.state != State.PENDING:
                        continue
                    dependency_states = [runtime[dep].state for dep in task.dependencies]
                    if any(state in (State.FAILED, State.SKIPPED) for state in dependency_states):
                        item.state = State.SKIPPED
                        item.error = "one or more dependencies did not succeed"
                        if journal is not None:
                            journal.record(run_id, name, item.state, item.attempts, item.error)
                        changed = True
                        continue
                    if len(running) < max_workers and all(state == State.SUCCEEDED for state in dependency_states):
                        snapshot = MappingProxyType(dict(results))
                        item.state = State.RUNNING
                        if journal is not None:
                            journal.record(run_id, name, item.state, item.attempts, None)
                        running[pool.submit(invoke, task, snapshot)] = name
                        changed = True
                if not running:
                    if all(item.state not in (State.PENDING, State.RUNNING) for item in runtime.values()):
                        break
                    if not changed:
                        raise RuntimeError("scheduler made no progress; workflow state is inconsistent")
                    continue
                completed, _ = wait(tuple(running), return_when=FIRST_COMPLETED)
                for future in completed:
                    name = running.pop(future)
                    item = runtime[name]
                    try:
                        value, attempts = future.result()
                        results[name] = value
                        item.attempts = attempts
                        item.state = State.SUCCEEDED
                    except _TaskFailed as exc:
                        item.attempts = exc.attempts
                        item.error = str(exc)
                        item.state = State.FAILED
                    except Exception as exc:
                        item.attempts = 1
                        item.error = str(exc)
                        item.state = State.FAILED
                    if journal is not None:
                        journal.record(run_id, name, item.state, item.attempts, item.error)

        outcomes = {name: TaskOutcome(item.state, item.attempts, item.error)
                    for name, item in runtime.items()}
        report = ExecutionReport(MappingProxyType(outcomes), MappingProxyType(dict(results)))
        if journal is not None:
            journal.finish_run(run_id, "failed" if report.failed else "succeeded")
        return report


class _TaskFailed(RuntimeError):
    def __init__(self, message: str, attempts: int):
        super().__init__(message)
        self.attempts = attempts
