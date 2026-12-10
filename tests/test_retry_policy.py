import pytest
from flowgrid import Task, Workflow, WorkflowError

def test_backoff(monkeypatch):
    delays=[]
    monkeypatch.setattr("flowgrid.engine.time.sleep",delays.append)
    calls=[]
    def task(_):
        calls.append(1)
        if len(calls)<4: raise ValueError("retry")
        return 7
    result=Workflow([Task("retry",task,retries=3,retry_delay=20,backoff_multiplier=2)]).execute()
    assert result.results["retry"]==7 and delays==[20,40,60]

def test_invalid_policy():
    with pytest.raises(WorkflowError):
        Task("bad",lambda _:0,retry_delay=float("nan"))
