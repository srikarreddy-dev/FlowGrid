from flowgrid import RunJournal, State, Task, Workflow


def test_journal_persists_task_transitions(tmp_path):
    path = tmp_path / "runs.sqlite"
    workflow = Workflow([
        Task("extract", lambda _: [1, 2]),
        Task("transform", lambda ctx: [x * 2 for x in ctx["extract"]], ("extract",)),
    ])
    with RunJournal(path) as journal:
        report = workflow.execute(journal=journal, run_id="run-001")
        assert report.succeeded
        assert journal.run_status("run-001") == "succeeded"
        events = journal.events("run-001")
        assert [event["state"] for event in events].count(State.PENDING.value) == 2
        assert [event["state"] for event in events].count(State.RUNNING.value) == 2
        assert [event["state"] for event in events].count(State.SUCCEEDED.value) == 2
    with RunJournal(path) as reopened:
        assert reopened.run_status("run-001") == "succeeded"
        assert len(reopened.events("run-001")) == 6


def test_journal_records_failure_and_skipped_tasks(tmp_path):
    with RunJournal(tmp_path / "runs.sqlite") as journal:
        report = Workflow([
            Task("bad", lambda _: 1 / 0),
            Task("downstream", lambda ctx: ctx["bad"], ("bad",)),
        ]).execute(journal=journal, run_id="failure-run")
        assert report.failed
        assert journal.run_status("failure-run") == "failed"
        states = [event["state"] for event in journal.events("failure-run")]
        assert State.FAILED.value in states
        assert State.SKIPPED.value in states


def test_journal_requires_run_id(tmp_path):
    with RunJournal(tmp_path / "runs.sqlite") as journal:
        try:
            Workflow([]).execute(journal=journal)
        except ValueError as error:
            assert "run_id" in str(error)
        else:
            raise AssertionError("missing run ID should fail")
