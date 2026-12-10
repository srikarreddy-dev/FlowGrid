"""Graphviz DOT export; no renderer dependency."""
import json
from .engine import Workflow, ExecutionReport

def to_dot(workflow: Workflow, report: ExecutionReport | None = None) -> str:
    lines = ["digraph workflow {", "  rankdir=LR;"]
    ids = {task.name: f"n{i}" for i, task in enumerate(workflow.tasks)}
    for task in workflow.tasks:
        label = task.name
        if report is not None:
            outcome = report.outcomes[task.name]
            label += "\n" + outcome.state.value
        lines.append(f"  {ids[task.name]} [label={json.dumps(label, ensure_ascii=False)}];")
    for task in workflow.tasks:
        for dep in task.dependencies:
            lines.append(f"  {ids[dep]} -> {ids[task.name]};")
    return "\n".join(lines + ["}"]) + "\n"
