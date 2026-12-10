import pytest
from flowgrid import Task, Workflow, State, RunJournal
from flowgrid.recovery import RecoveryStore, execute_recoverable
from flowgrid.inspect import list_runs

def test_resume_and_revision(tmp_path):
    calls=[]
    w=Workflow([Task("a",lambda _:calls.append("a") or [2]),Task("b",lambda c:c["a"][0]*3,("a",))])
    path=tmp_path/"runs.db"
    with RecoveryStore(path) as s:
        partial=execute_recoverable(w,s,"one","r1",stop_after=1)
        assert partial.outcomes["b"].state==State.PENDING
    with RecoveryStore(path) as s:
        done=execute_recoverable(w,s,"one","r1")
        assert done.succeeded and done.results["b"]==6 and calls==["a"]
        with pytest.raises(ValueError):execute_recoverable(w,s,"one","r2")

def test_failed_work_is_not_cached(tmp_path):
    calls=[]
    def task(_):
        calls.append(1)
        if len(calls)==1:raise RuntimeError("interruption")
        return 5
    w=Workflow([Task("a",task),Task("b",lambda c:c["a"],("a",))])
    with RecoveryStore(tmp_path/"runs.db") as s:
        assert execute_recoverable(w,s,"run","r").failed
        assert execute_recoverable(w,s,"run","r").succeeded

def test_non_json_fails_without_checkpoint(tmp_path):
    with RecoveryStore(tmp_path/"runs.db") as s:
        with pytest.raises(ValueError):
            execute_recoverable(Workflow([Task("bad",lambda _:float("nan"))]),s,"run","r")
        assert s.completed("run")=={}

def test_read_only_listing(tmp_path):
    path=tmp_path/"journal.db"
    with RunJournal(path) as journal:
        Workflow([]).execute(journal=journal,run_id="a")
        Workflow([]).execute(journal=journal,run_id="b")
    assert len(list_runs(path,1))==1
    assert {r["run_id"] for r in list_runs(path)}=={"a","b"}
