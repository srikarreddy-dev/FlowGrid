import sqlite3

import pytest

from flowgrid.run_compare import compare_runs


def test_read_only_comparison(tmp_path):
    path = tmp_path / "runs.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE runs(run_id TEXT PRIMARY KEY,status TEXT)")
        db.executemany("INSERT INTO runs VALUES (?,?)", [("a", "failed"), ("b", "succeeded")])
    assert compare_runs(path, "a", "b")["changed"]
    assert not compare_runs(path, "a", "a")["changed"]
    with pytest.raises(ValueError):
        compare_runs(path, "a", "missing")
    assert not (tmp_path / "missing.db").exists()
    with pytest.raises(sqlite3.OperationalError):
        compare_runs(tmp_path / "missing.db", "a", "b")
    assert not (tmp_path / "missing.db").exists()


def test_compare_latest_task_states(tmp_path):
    from flowgrid.engine import State
    from flowgrid.journal import RunJournal
    from flowgrid.run_compare import compare_task_states

    path = tmp_path / "journal.db"
    with RunJournal(path) as journal:
        journal.begin_run("a", ["task"])
        journal.record("a", "task", State.RUNNING, 0, None)
        journal.record("a", "task", State.FAILED, 1, "sensitive details")
        journal.finish_run("a", "failed")
        journal.begin_run("b", ["task", "new"])
        journal.record("b", "task", State.SUCCEEDED, 2, None)
        journal.record("b", "new", State.SUCCEEDED, 1, None)
        journal.finish_run("b", "succeeded")
    result = compare_task_states(path, "a", "b")
    assert result["changes"] == [
        {"task": "new", "baseline": None, "candidate": {"state": "succeeded", "attempts": 1}},
        {"task": "task", "baseline": {"state": "failed", "attempts": 1},
         "candidate": {"state": "succeeded", "attempts": 2}},
    ]
    assert compare_task_states(path, "a", "a")["changes"] == []
    with pytest.raises(ValueError):
        compare_task_states(path, "a", "missing")


def test_workflow_revision():
    from flowgrid.engine import Task, Workflow
    from flowgrid.run_compare import verify_workflow_revision, workflow_fingerprint

    calls = []
    a = Task("a", lambda _: calls.append("a"))
    b = Task("b", lambda _: calls.append("b"), dependencies=("a",))
    digest = workflow_fingerprint(Workflow([a, b]), "r1")
    assert digest == workflow_fingerprint(Workflow([b, a]), "r1")
    assert not verify_workflow_revision(Workflow([a, b]), "r1", digest)["execution_authorized"]
    with pytest.raises(ValueError, match="fingerprint"):
        verify_workflow_revision(Workflow([a, b]), "r2", digest)
    assert workflow_fingerprint(Workflow([a, Task("b", b.run, retries=1)]), "r1") != digest
    assert calls == []


def test_execution_evidence(tmp_path):
    from flowgrid.engine import State
    from flowgrid.journal import RunJournal
    from flowgrid.run_compare import execution_evidence, verify_execution_evidence

    path = tmp_path / "journal.db"
    with RunJournal(path) as journal:
        journal.begin_run("a", ["task"])
        journal.record("a", "task", State.RUNNING, 0, None)
        journal.record("a", "task", State.FAILED, 1, "private-error")
        journal.finish_run("a", "failed")
    evidence = execution_evidence(path, "a")
    digest = evidence["evidence_sha256"]
    assert evidence == execution_evidence(path, "a")
    assert "private-error" not in str(evidence)
    assert verify_execution_evidence(evidence, digest)
    evidence["events"].pop()
    assert not verify_execution_evidence(evidence, digest)
    with pytest.raises(ValueError):
        execution_evidence(path, "missing")
