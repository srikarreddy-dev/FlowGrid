# FlowGrid

[Product guide and edition roadmap](docs/product-guide.md) — usage, limits and planned commercial tiers.

**A bounded-concurrency DAG workflow engine for Python.**  
**Version:** 1.0.0-rc.1 · **Status:** Release candidate, not a distributed orchestrator.

FlowGrid validates task dependencies, executes ready work with bounded concurrency, applies retries and records execution history. Its opt-in recovery runner checkpoints JSON-compatible task results in SQLite.

## Capabilities

- DAG validation, deterministic scheduling and bounded concurrent execution.
- Explicit task states, dependency failure/skip behavior and bounded retries.
- SQLite run journal with task-state events and read-only run inspection.
- Graphviz DOT export for workflow visualization.
- Opt-in checkpoint/recovery for JSON-compatible, idempotent tasks.
- Workflow revision/graph fingerprint checks and resumable execution demo.

## Quick start

Requires Python 3.11+.

\`\`\`bash
python -m pip install -e .
pytest
python examples/basic.py
python examples/recovery_demo.py
\`\`\`

## Recovery contract and limits

The original concurrent executor and the opt-in recovery runner are separate. Recovery is sequential and requires a caller-supplied workflow revision. Only JSON-compatible task outputs are checkpointed. A crash after a side effect but before its checkpoint can repeat that side effect; tasks must be idempotent. Use one owner per run. No process isolation, hard timeout, forced cancellation or distributed scheduler is provided.

See [v0.9 implementation notes](docs/v0.9.md) and the [v1.0 release gate](docs/v1.0-release-checklist.md).

## License

MIT; see [LICENSE](LICENSE).
