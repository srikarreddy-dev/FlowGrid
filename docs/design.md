# Design and guarantees

FlowGrid executes a validated directed acyclic graph. Task names are unique, dependencies must exist, self-edges and cycles are rejected before execution. Ready tasks are submitted to a bounded thread pool. Each task receives a read-only snapshot of results completed before it was scheduled.

Retries are local to one task and bounded by its retries setting. A failed task marks its dependents skipped; unrelated branches continue. Results and outcome maps are read-only views.

## SQLite execution journal

Version 0.2 adds an optional SQLite journal. When supplied to execute, a caller must also supply a unique run_id. The journal records PENDING, RUNNING and terminal task transitions, attempt counts, errors, and overall run status. It deliberately does not serialize task results or callable objects. The journal is an audit trail, not a recovery engine: reopening the database does not resume or replay tasks.

Task functions are user code: they may have side effects, may block indefinitely, and are not forcibly cancelled on timeout. There is no distributed worker protocol, exactly-once guarantee, sandbox or isolation between task functions.
