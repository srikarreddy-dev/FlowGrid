from flowgrid import Task, Workflow
from flowgrid.visualize import to_dot

def test_graph_and_result():
    workflow = Workflow([Task('a"b', lambda _: 1), Task("second", lambda c: 2, ('a"b',))])
    result = to_dot(workflow, workflow.execute())
    assert "n0 -> n1" in result
    assert r'a\"b' in result
    assert "succeeded" in result
    assert result == to_dot(workflow, workflow.execute())
