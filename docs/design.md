# Design and guarantees

FlowGrid executes a validated directed acyclic graph. Task names are unique, dependencies must exist, self-edges and cycles are rejected before execution. Ready tasks are submitted to a bounded thread pool. Each task receives an immutable snapshot of results completed before it was scheduled.

Retries are local to one task and bounded by its retries setting. A failed task marks its dependents skipped; unrelated branches continue. Results and outcome maps are read-only views. Task functions are user code: they may have side effects, may block indefinitely, and are not forcibly cancelled on timeout. There is no durable queue, distributed worker protocol, scheduler persistence, or exactly-once guarantee in v0.1.0.

The engine is intended for deterministic educational workflows. It does not provide sandboxing or isolation between task functions.
