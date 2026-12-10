"""Explicit local resume for JSON-compatible, idempotent tasks.

This sequential runner is separate from the parallel engine. One owner per run.
"""
from __future__ import annotations
import hashlib
import json
import sqlite3
import time
from pathlib import Path
from types import MappingProxyType
from .engine import Workflow, State, TaskOutcome, ExecutionReport

MAX_VALUE = 1024*1024

def encode(value):
    raw=json.dumps(value,allow_nan=False,sort_keys=True,separators=(",",":"))
    if len(raw.encode())>MAX_VALUE:
        raise ValueError("checkpoint result too large")
    return raw

def fingerprint(workflow,revision):
    if not isinstance(revision,str) or not revision.strip():
        raise ValueError("explicit workflow revision required")
    contract=[(t.name,t.dependencies,t.retries,t.retry_delay,t.backoff_multiplier) for t in workflow.tasks]
    return hashlib.sha256(encode([revision,contract]).encode()).hexdigest()

class RecoveryStore:
    def __init__(self,path: str | Path):
        self.db=sqlite3.connect(path)
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS recovery_runs(id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS recovery_results(run_id TEXT REFERENCES recovery_runs(id),
            task TEXT, value TEXT NOT NULL, attempts INTEGER NOT NULL, PRIMARY KEY(run_id,task));
        """)
    def begin(self,run_id,signature):
        if not isinstance(run_id,str) or not run_id.strip():
            raise ValueError("run ID required")
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO recovery_runs VALUES (?,?)",(run_id,signature))
            row=self.db.execute("SELECT fingerprint FROM recovery_runs WHERE id=?",(run_id,)).fetchone()
            if row[0]!=signature:
                raise ValueError("workflow revision or graph differs")
    def completed(self,run_id):
        return {name:(json.loads(raw),attempts) for name,raw,attempts in self.db.execute(
            "SELECT task,value,attempts FROM recovery_results WHERE run_id=? ORDER BY task",(run_id,))}
    def commit(self,run_id,task,result,attempts):
        raw=encode(result)
        with self.db:
            self.db.execute("INSERT INTO recovery_results VALUES (?,?,?,?)",(run_id,task,raw,attempts))
        return json.loads(raw)
    def close(self): self.db.close()
    def __enter__(self): return self
    def __exit__(self,*_): self.close()

def execute_recoverable(workflow: Workflow, store: RecoveryStore, run_id: str, revision: str,
                        *, stop_after: int | None = None):
    """Explicitly resume completed outputs; incomplete tasks may execute again."""
    if stop_after is not None and (type(stop_after) is not int or stop_after<0):
        raise ValueError("invalid stop_after")
    store.begin(run_id,fingerprint(workflow,revision))
    tasks={t.name:t for t in workflow.tasks}
    completed=store.completed(run_id)
    for name in completed:
        if name not in tasks or any(dep not in completed for dep in tasks[name].dependencies):
            raise ValueError("inconsistent checkpoint dependencies")
    results={name:v for name,(v,_) in completed.items()}
    outcomes={name:TaskOutcome(State.SUCCEEDED,a) for name,(_,a) in completed.items()}
    newly_completed=0
    while len(outcomes)<len(tasks):
        changed=False
        for name,task in tasks.items():
            if name in outcomes or any(dep not in outcomes for dep in task.dependencies):
                continue
            if stop_after is not None and newly_completed>=stop_after:
                return _report(tasks,outcomes,results)
            changed=True
            if any(outcomes[dep].state!=State.SUCCEEDED for dep in task.dependencies):
                outcomes[name]=TaskOutcome(State.SKIPPED,0,"dependency failure")
                continue
            delay=task.retry_delay
            for attempt in range(1,task.retries+2):
                try:
                    # JSON round-trip isolates task mutations from committed results.
                    value=task.run(MappingProxyType(json.loads(encode({d:results[d] for d in task.dependencies}))))
                except Exception as exc:
                    if attempt==task.retries+1:
                        outcomes[name]=TaskOutcome(State.FAILED,attempt,type(exc).__name__)
                    elif delay:
                        time.sleep(delay)
                        delay=min(60,delay*task.backoff_multiplier)
                    continue
                # Storage failures propagate, never silently mark a task committed.
                results[name]=store.commit(run_id,name,value,attempt)
                outcomes[name]=TaskOutcome(State.SUCCEEDED,attempt)
                newly_completed+=1
                break
        if not changed:
            raise RuntimeError("checkpoint scheduler made no progress")
    return _report(tasks,outcomes,results)

def _report(tasks,outcomes,results):
    return ExecutionReport(MappingProxyType({n:outcomes.get(n,TaskOutcome(State.PENDING,0)) for n in tasks}),
                           MappingProxyType(results.copy()))
