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
