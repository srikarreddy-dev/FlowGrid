"""Compare run summaries without resuming or changing any workflow."""

import sqlite3
from pathlib import Path


def compare_runs(path, baseline, candidate):
    """Read two run statuses in one SQLite statement snapshot."""
    if any(not isinstance(x, str) or not x or len(x) > 256
           for x in (baseline, candidate)):
        raise ValueError("invalid run ID")
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    try:
        rows = {row[0]: row[1] for row in db.execute(
            "SELECT run_id,status FROM runs WHERE run_id IN (?,?)",
            (baseline, candidate))}
    finally:
        db.close()
    if baseline not in rows or candidate not in rows:
        raise ValueError("run not found")
    return {"version": 1, "baseline": rows[baseline], "candidate": rows[candidate],
            "changed": rows[baseline] != rows[candidate]}


def compare_task_states(path, baseline, candidate):
    """Compare latest recorded task metadata; never read results or error text."""
    if any(not isinstance(x, str) or not x or len(x) > 256
           for x in (baseline, candidate)):
        raise ValueError("invalid run ID")
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    try:
        rows = db.execute(
            """
            WITH latest AS (
                SELECT run_id, task_name, state, attempts,
                    ROW_NUMBER() OVER (
                        PARTITION BY run_id, task_name ORDER BY sequence DESC
                    ) AS rn
                FROM events WHERE run_id IN (?, ?)
            )
            SELECT r.run_id, l.task_name, l.state, l.attempts
            FROM runs r LEFT JOIN latest l ON r.run_id=l.run_id AND l.rn=1
            WHERE r.run_id IN (?, ?)
            ORDER BY r.run_id, l.task_name LIMIT 10001
            """, (baseline, candidate, baseline, candidate)
        ).fetchall()
    finally:
        db.close()
    if len(rows) > 10000:
        raise ValueError("task comparison row limit exceeded")
    states = {}
    for run_id, task, state, attempts in rows:
        tasks = states.setdefault(run_id, {})
        if task is not None:
            tasks[task] = {"state": state, "attempts": attempts}
    if baseline not in states or candidate not in states:
        raise ValueError("run not found")
    before, after = states[baseline], states[candidate]
    return {"version": 1, "changes": [
        {"task": name, "baseline": before.get(name), "candidate": after.get(name)}
        for name in sorted(before.keys() | after.keys())
        if before.get(name) != after.get(name)
    ]}


def workflow_fingerprint(workflow, revision):
    """Hash structural configuration, not callable implementations or closure state."""
    import hashlib
    import json

    if not isinstance(revision, str) or not revision.strip() or len(revision) > 128:
        raise ValueError("invalid workflow revision")
    if len(workflow.tasks) > 10000:
        raise ValueError("workflow too large")
    tasks = [{"name": task.name, "dependencies": sorted(task.dependencies),
              "retries": task.retries, "retry_delay": task.retry_delay,
              "backoff_multiplier": task.backoff_multiplier}
             for task in sorted(workflow.tasks, key=lambda task: task.name)]
    raw = json.dumps({"schema_version": 1, "revision": revision, "tasks": tasks},
                     sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    if len(raw) > 1048576:
        raise ValueError("workflow profile too large")
    return hashlib.sha256(raw).hexdigest()


def verify_workflow_revision(workflow, revision, expected_sha256):
    """Fail closed if a reviewed structural fingerprint changes; does not execute tasks."""
    actual = workflow_fingerprint(workflow, revision)
    if actual != expected_sha256:
        raise ValueError("workflow fingerprint mismatch")
    return {"schema_version": 1, "revision": revision, "sha256": actual,
            "execution_authorized": False}


def execution_evidence(path, run_id):
    """Capture ordered journal metadata in one read-only transaction."""
    import hashlib
    import json

    if not isinstance(run_id, str) or not run_id or len(run_id) > 256:
        raise ValueError("invalid run ID")
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    try:
        db.execute("BEGIN")
        row = db.execute("SELECT status FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise ValueError("run not found")
        events = db.execute(
            "SELECT sequence,task_name,state,attempts FROM events WHERE run_id=? "
            "ORDER BY sequence LIMIT 10001", (run_id,)).fetchall()
        if len(events) > 10000:
            raise ValueError("audit row limit exceeded")
    finally:
        db.close()
    body = {"schema_version": 1, "run_id": run_id, "status": row[0],
            "events": [{"sequence": seq, "task": task, "state": state, "attempts": attempts}
                       for seq, task, state, attempts in events]}
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return {**body, "evidence_sha256": hashlib.sha256(raw.encode()).hexdigest()}


def verify_execution_evidence(evidence, expected_sha256):
    import hashlib
    import json

    try:
        body = {key: value for key, value in evidence.items() if key != "evidence_sha256"}
        raw = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
        return evidence["evidence_sha256"] == expected_sha256 == hashlib.sha256(raw.encode()).hexdigest()
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        return False
