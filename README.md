# FlowGrid

## v0.9.0 development preview

Explicit JSON-result checkpoint recovery, workflow revision checks, read-only journal pagination and a synthetic resume demo. See [milestones and limits](docs/v0.9.md). AI-assisted educational implementation.

## v0.4.0 milestone

Task retry_delay and backoff_multiplier configure bounded exponential delay between attempts. Retry waits occupy a worker; no hard timeout or forced cancellation.

## v0.3.0 milestone

Export a workflow and optional execution report as Graphviz DOT via flowgrid.visualize.to_dot. Scheduling now limits outstanding futures to max_workers, not just active threads. DOT rendering is external.

A dependency-aware workflow engine with DAG validation, bounded concurrent execution, retries, explicit task states and an optional SQLite run journal.

## Quick start

    python -m pip install -e .
    python examples/basic.py
    pytest

## SQLite journal

    from flowgrid import RunJournal, Task, Workflow
    workflow = Workflow([Task("extract", lambda _: 3)])
    with RunJournal("runs.sqlite") as journal:
        report = workflow.execute(journal=journal, run_id="demo-001")
        print(journal.run_status("demo-001"))
        print(journal.events("demo-001"))

## v0.2.0

- DAG validation and bounded parallel execution.
- Bounded task retries and fail/skip dependency semantics.
- SQLite audit journal for task-state transitions and run outcomes.
- Reopenable run history; task results and callables are intentionally not persisted.
- Python 3.11–3.13 CI.

See docs/design.md. This is an in-process educational engine, not a durable distributed orchestrator. Timeouts, cancellation, process isolation and automatic recovery are not implemented.
