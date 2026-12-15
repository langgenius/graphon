from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, cast

from graphon.engine.filter import EngineEventFilterContext
from graphon.engine_events.node import NodeRunStreamChunkEvent
from graphon.engine_events.traversal import GraphEdgeTakenEvent
from graphon.enums import BuiltinNodeTypes, NodeExecutionType, NodeState, NodeType
from graphon.nodes.base.template import Template, TemplateSegmentUnion, VariableSegment
from graphon.runtime.execution import ROOT_FRAME_ID
from graphon.runtime.read_only_wrappers import ReadOnlyRuntimeStateWrapper
from graphon.runtime.runtime_state import (
    EdgeProtocol,
    GraphProtocol,
    NodeProtocol,
    RuntimeState,
)
from graphon.runtime.variable_pool import VariablePool


class StubNode(NodeProtocol):
    node_type: ClassVar[NodeType] = BuiltinNodeTypes.END

    def __init__(
        self,
        node_id: str,
        *,
        execution_type: NodeExecutionType = NodeExecutionType.EXECUTABLE,
        template: Template | None = None,
    ) -> None:
        self.id = node_id
        self.execution_type = execution_type
        self.state = NodeState.UNKNOWN
        self.template = template or Template(segments=[])

    def get_streaming_template(self) -> Template:
        return self.template

    def get_streaming_text_selector(self) -> list[str]:
        return [self.id, "answer"]

    def blocks_variable_output(
        self,
        variable_selectors: set[tuple[str, ...]],
    ) -> bool:
        return bool({(self.id, "answer")} & variable_selectors)


class StubEdge(EdgeProtocol):
    def __init__(self, edge_id: str, tail: str, head: str) -> None:
        self.id = edge_id
        self.state = NodeState.UNKNOWN
        self.tail = tail
        self.head = head
        self.source_handle = "success"


class StubGraph:
    def __init__(
        self,
        *,
        nodes: dict[str, StubNode],
        edges: dict[str, StubEdge],
        root_node_id: str,
        graph_config: Mapping[str, Any] | None = None,
    ) -> None:
        self.nodes = nodes
        self.edges = edges
        self.root_node = nodes[root_node_id]
        self.graph_config: Mapping[str, Any] | None = graph_config or {
            "edges": [
                {
                    "id": edge.id,
                    "source": edge.tail,
                    "target": edge.head,
                }
                for edge in edges.values()
            ]
        }

    def get_outgoing_edges(self, node_id: str) -> Sequence[StubEdge]:
        return [edge for edge in self.edges.values() if edge.tail == node_id]

    def get_incoming_edges(self, node_id: str) -> Sequence[StubEdge]:
        return [edge for edge in self.edges.values() if edge.head == node_id]


def filter_context(
    graph: GraphProtocol,
    variable_pool: VariablePool | None = None,
) -> EngineEventFilterContext:
    state = RuntimeState(
        workflow_id="workflow",
        variable_pool=variable_pool or VariablePool(),
        start_at=0,
    )
    state.attach_graph(graph)
    return EngineEventFilterContext(
        graph=cast(Any, graph),
        runtime_state=ReadOnlyRuntimeStateWrapper(state),
    )


def variable_response_graph(
    *,
    source_id: str = "source",
    answer_id: str = "answer",
    selector: Sequence[str] | None = None,
    segments: Sequence[TemplateSegmentUnion] | None = None,
    edge_id: str = "edge-1",
) -> StubGraph:
    source = StubNode(source_id)
    response_segments: list[TemplateSegmentUnion]
    if segments is None:
        response_segments = [
            VariableSegment(selector=list(selector or [source_id, "answer"])),
        ]
    else:
        response_segments = list(segments)
    answer = StubNode(
        answer_id,
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=response_segments),
    )
    edge = StubEdge(edge_id, source_id, answer_id)
    return StubGraph(
        nodes={source_id: source, answer_id: answer},
        edges={edge_id: edge},
        root_node_id=source_id,
    )


def edge_taken(
    *,
    edge_id: str = "edge-1",
    source_id: str = "source",
    target_id: str = "answer",
    frame_id: str = ROOT_FRAME_ID,
) -> GraphEdgeTakenEvent:
    return GraphEdgeTakenEvent(
        frame_id=frame_id,
        edge_id=edge_id,
        source_node_id=source_id,
        target_node_id=target_id,
        source_handle="success",
    )


def stream_chunk(
    chunk: str,
    *,
    execution_id: str = "source-run",
    source_id: str = "source",
    selector: Sequence[str] | None = None,
    is_final: bool = True,
) -> NodeRunStreamChunkEvent:
    return NodeRunStreamChunkEvent(
        id=execution_id,
        node_id=source_id,
        node_type=BuiltinNodeTypes.CODE,
        selector=list(selector or [source_id, "answer"]),
        chunk=chunk,
        is_final=is_final,
    )
