"""Validated DAG execution with bounded concurrency and explicit task states."""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Any, Callable, Mapping


class WorkflowError(ValueError):
    """Raised when a workflow definition is invalid."""


class State(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass(frozen=True, slots=True)
class Task:
    name: str
    run: Callable[[Mapping[str, Any]], Any]
    dependencies: tuple[str, ...] = ()
    retries: int = 0

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise WorkflowError("task name must be non-empty")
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
        return all(x.state in (State.SUCCEEDED, State.SKIPPED) for x in self.outcomes.values()) and all(
            x.state != State.SKIPPED for x in self.outcomes.values()
        )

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

    def execute(self, max_workers: int = 4) -> ExecutionReport:
        if max_workers < 1:
            raise ValueError("max_workers must be at least one")
        by_name = {task.name: task for task in self.tasks}
        runtime = {name: _Runtime() for name in by_name}
        results: dict[str, Any] = {}
        running: dict[Future[Any], str] = {}

        def invoke(task: Task, snapshot: Mapping[str, Any]) -> tuple[Any, int]:
            last_error: Exception | None = None
            for attempt in range(1, task.retries + 2):
                try:
                    return task.run(snapshot), attempt
                except Exception as exc:
                    last_error = exc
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
                        changed = True
                        continue
                    if all(state == State.SUCCEEDED for state in dependency_states):
                        snapshot = MappingProxyType(dict(results))
                        item.state = State.RUNNING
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

        outcomes = {
            name: TaskOutcome(item.state, item.attempts, item.error)
            for name, item in runtime.items()
        }
        return ExecutionReport(MappingProxyType(outcomes), MappingProxyType(dict(results)))


class _TaskFailed(RuntimeError):
    def __init__(self, message: str, attempts: int):
        super().__init__(message)
        self.attempts = attempts
