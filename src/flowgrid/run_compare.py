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
