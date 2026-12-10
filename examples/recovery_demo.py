import tempfile
import time
from pathlib import Path
from flowgrid import Task, Workflow
from flowgrid.recovery import RecoveryStore, execute_recoverable

with tempfile.TemporaryDirectory() as d:
    workflow=Workflow([Task(f"t{i}",lambda _:1) for i in range(200)])
    with RecoveryStore(Path(d)/"runs.sqlite") as s:
        start=time.perf_counter()
        execute_recoverable(workflow,s,"demo","1",stop_after=100)
        first=time.perf_counter()
        done=execute_recoverable(workflow,s,"demo","1")
        assert done.succeeded
        print({"tasks":200,"resumed_from":100,"first_ms":(first-start)*1000,
               "resume_ms":(time.perf_counter()-first)*1000})
