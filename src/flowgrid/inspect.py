"""Read-only run status and event pagination for the existing journal."""
import sqlite3
from pathlib import Path

def list_runs(path,limit=50,offset=0):
    if type(limit) is not int or not 1<=limit<=500 or type(offset) is not int or offset<0:
        raise ValueError("invalid pagination")
    uri=Path(path).resolve().as_uri()+"?mode=ro"
    db=sqlite3.connect(uri,uri=True)
    try:
        return [dict(zip(("run_id","status","started_at","finished_at"),row)) for row in db.execute(
            "SELECT run_id,status,started_at,finished_at FROM runs ORDER BY started_at DESC,run_id LIMIT ? OFFSET ?",(limit,offset))]
    finally:
        db.close()
