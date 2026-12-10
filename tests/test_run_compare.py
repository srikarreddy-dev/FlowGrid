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
