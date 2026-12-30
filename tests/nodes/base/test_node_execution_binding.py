import pytest

from graphon.engine_events.node import NodeRunStreamChunkEvent
from graphon.entities.base_node_data import BaseNodeData
from graphon.enums import BuiltinNodeTypes, WorkflowNodeExecutionStatus
from graphon.node_events.base import NodeRunResult
from graphon.nodes.base.node import Node
from graphon.runtime.runtime_state import RuntimeState
from tests.helpers import build_init_params, build_variable_pool


class _RunnableNode(Node[BaseNodeData]):
    node_type = BuiltinNodeTypes.CODE

    @classmethod
    def version(cls) -> str:
        return "1"

    def _run(self) -> NodeRunResult:
        return NodeRunResult(status=WorkflowNodeExecutionStatus.SUCCEEDED)


@pytest.fixture
def node() -> _RunnableNode:
    return _RunnableNode(
        node_id="node",
        data=BaseNodeData(type=BuiltinNodeTypes.CODE),
        init_params=build_init_params(),
        runtime_state=RuntimeState(
            workflow_id="workflow",
            variable_pool=build_variable_pool(),
            start_at=1,
        ),
    )


def test_node_run_requires_bound_execution_id(node: _RunnableNode) -> None:
    with pytest.raises(RuntimeError, match="execution_id must be bound"):
        list(node.run())


def test_node_binds_the_execution_id_without_changing_the_source_chunk(
    node: _RunnableNode, monkeypatch: pytest.MonkeyPatch
) -> None:
    source_chunk = NodeRunStreamChunkEvent(
        id="source-run",
        node_id="node",
        node_type=BuiltinNodeTypes.CODE,
        selector=["node", "text"],
        chunk="hello",
    )
    monkeypatch.setattr(node, "_run", lambda: iter([source_chunk]))
    node.bind_execution_id("bound-run")

    chunks = [
        event for event in node.run() if isinstance(event, NodeRunStreamChunkEvent)
    ]

    assert [chunk.id for chunk in chunks] == ["bound-run"]
    assert source_chunk.id == "source-run"
