# FlowGrid

A dependency-aware workflow engine with DAG validation, bounded concurrent execution, retries and explicit task states.

## Quick start

    python -m pip install -e .
    python examples/basic.py
    pytest

## Example

    from flowgrid import Task, Workflow
    workflow = Workflow([
        Task("extract", lambda _: [1, 2, 3]),
        Task("sum", lambda ctx: sum(ctx["extract"]), ("extract",)),
    ])
    report = workflow.execute(max_workers=2)
    assert report.results["sum"] == 6

## v0.1.0 scope

- DAG validation: missing dependencies, duplicate names and cycles rejected.
- Bounded parallel execution of independent tasks.
- Immutable result snapshots for task inputs.
- Bounded retries and explicit succeeded, failed and skipped states.
- Independent branches continue after another branch fails.

See docs/design.md. This is an in-process educational engine, not a durable distributed orchestrator. Task timeouts, persistence, cancellation and worker recovery are not implemented.
