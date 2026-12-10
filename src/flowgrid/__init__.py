"""FlowGrid: a small dependency-aware workflow execution engine."""
from .engine import ExecutionReport, State, Task, Workflow, WorkflowError

__all__ = ["ExecutionReport", "State", "Task", "Workflow", "WorkflowError"]
__version__ = "0.1.0"
