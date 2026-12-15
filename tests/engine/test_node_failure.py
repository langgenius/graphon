from typing import Any, override

import pytest

from graphon.engine.event.node_failure import NodeFailureHandler
from graphon.engine_events.node import NodeRunExceptionEvent, NodeRunFailedEvent
from graphon.entities.base_node_data import BaseNodeData, DefaultValue, DefaultValueType
from graphon.enums import ErrorStrategy, NodeExecutionType, WorkflowNodeExecutionStatus
from graphon.graph.graph import Graph
from graphon.node_events.base import NodeRunResult
from graphon.nodes.base.node import Node
from tests.helpers.builders import build_init_params, build_runtime_state


class ExternalSourceNode(Node[BaseNodeData]):
    node_type = "external-source"
    execution_type = NodeExecutionType.ROOT
    ambiguous_output = False

    @classmethod
    @override
    def version(cls) -> str:
        return "1"

    @override
    def _get_error_strategy(self) -> ErrorStrategy | None:
        return None if self.ambiguous_output else super()._get_error_strategy()

    @override
    def _get_default_value_dict(self) -> dict[str, Any]:
        return {"text": self.node_data.default_value_dict["text"].strip()}

    @override
    def _run(self) -> NodeRunResult:
        return NodeRunResult(
            status=WorkflowNodeExecutionStatus.FAILED, error="Invalid output"
        )


@pytest.mark.parametrize("ambiguous_output", [True, False])
def test_external_node_can_reject_or_normalize_default_output(
    ambiguous_output: bool,
) -> None:
    state = build_runtime_state({})
    node = ExternalSourceNode(
        node_id="source",
        data=BaseNodeData(
            type=ExternalSourceNode.node_type,
            error_strategy=ErrorStrategy.DEFAULT_VALUE,
            default_value=[
                DefaultValue(
                    key="text", type=DefaultValueType.STRING, value=" fallback "
                )
            ],
        ),
        init_params=build_init_params(),
        runtime_state=state,
    )
    node.ambiguous_output = ambiguous_output
    node.bind_execution_id("source-run")
    graph = Graph.new().add_root(node).build()
    failure = next(
        event for event in node.run() if isinstance(event, NodeRunFailedEvent)
    )

    continuation = NodeFailureHandler(graph, state.graph_execution).handle(
        frame_id="root", event=failure
    )

    if ambiguous_output:
        assert continuation is None
    else:
        assert isinstance(continuation, NodeRunExceptionEvent)
        assert continuation.node_run_result.outputs["text"] == "fallback"
