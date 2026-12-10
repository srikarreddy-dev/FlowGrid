from threading import Barrier
from time import monotonic

import pytest

from flowgrid import State, Task, Workflow, WorkflowError


def test_dependency_order_and_results():
    workflow = Workflow([
        Task("source", lambda _: 4),
        Task("double", lambda ctx: ctx["source"] * 2, ("source",)),
        Task("label", lambda ctx: f"value={ctx['double']}", ("double",)),
    ])
    report = workflow.execute()
    assert report.succeeded
    assert dict(report.results) == {"source": 4, "double": 8, "label": "value=8"}


def test_independent_tasks_can_run_concurrently():
    barrier = Barrier(2, timeout=2)
    workflow = Workflow([
        Task("a", lambda _: barrier.wait() or "a"),
        Task("b", lambda _: barrier.wait() or "b"),
    ])
    report = workflow.execute(max_workers=2)
    assert report.succeeded


def test_retries_are_bounded():
    calls = {"count": 0}

    def flaky(_):
        calls["count"] += 1
        if calls["count"] < 3:
            raise RuntimeError("temporary")
        return "ok"

    report = Workflow([Task("flaky", flaky, retries=2)]).execute()
    assert report.outcomes["flaky"].state == State.SUCCEEDED
    assert report.outcomes["flaky"].attempts == 3


def test_failure_skips_dependents_but_not_independent_work():
    workflow = Workflow([
        Task("broken", lambda _: 1 / 0),
        Task("downstream", lambda ctx: ctx["broken"], ("broken",)),
        Task("independent", lambda _: "still ran"),
    ])
    report = workflow.execute()
    assert report.failed
    assert report.outcomes["downstream"].state == State.SKIPPED
    assert report.outcomes["independent"].state == State.SUCCEEDED


@pytest.mark.parametrize("tasks", [
    [Task("a", lambda _: 1), Task("a", lambda _: 2)],
    [Task("a", lambda _: 1, ("missing",))],
    [Task("a", lambda _: 1, ("b",)), Task("b", lambda _: 2, ("a",))],
])
def test_invalid_graphs_are_rejected(tasks):
    with pytest.raises(WorkflowError):
        Workflow(tasks)


def test_worker_count_must_be_positive():
    with pytest.raises(ValueError):
        Workflow([]).execute(0)
