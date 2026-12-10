from flowgrid import Task, Workflow

workflow = Workflow([
    Task("extract", lambda _: ["contract-a", "contract-b"]),
    Task("validate", lambda context: [item.upper() for item in context["extract"]], ("extract",)),
    Task("count", lambda context: len(context["validate"]), ("validate",)),
])
report = workflow.execute(max_workers=2)
print(dict(report.results))
print({name: outcome.state.value for name, outcome in report.outcomes.items()})
