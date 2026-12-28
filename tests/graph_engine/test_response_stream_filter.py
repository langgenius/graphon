import json
import random
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, ClassVar, cast

import pytest

from graphon.enums import BuiltinNodeTypes, NodeExecutionType, NodeState, NodeType
from graphon.filters import (
    GraphEventFilterContext,
    ResponseStreamFilter,
    filter_graph_events,
)
from graphon.graph_events.graph import GraphRunStartedEvent
from graphon.graph_events.node import (
    NodeRunReasoningChunkEvent,
    NodeRunRetryEvent,
    NodeRunStartedEvent,
    NodeRunStreamChunkEvent,
)
from graphon.graph_events.traversal import GraphEdgeSkippedEvent, GraphEdgeTakenEvent
from graphon.nodes.base.template import (
    Template,
    TemplateSegmentUnion,
    TextSegment,
    VariableSegment,
)
from graphon.runtime.graph_runtime_state import (
    EdgeProtocol,
    GraphProtocol,
    GraphRuntimeState,
    NodeProtocol,
)
from graphon.runtime.read_only_wrappers import ReadOnlyGraphRuntimeStateWrapper
from graphon.runtime.variable_pool import VariablePool
from graphon.variables.segments import StringSegment


class _TestNode(NodeProtocol):
    node_type: ClassVar[NodeType] = BuiltinNodeTypes.END

    def __init__(
        self,
        node_id: str,
        *,
        execution_type: NodeExecutionType = NodeExecutionType.EXECUTABLE,
        template: Template | None = None,
        assigned_selector: tuple[str, ...] | None = None,
    ) -> None:
        self.id = node_id
        self.execution_type = execution_type
        self.state = NodeState.UNKNOWN
        self._template = template or Template(segments=[])
        self._assigned_selector = assigned_selector

    def get_streaming_template(self) -> Template:
        return self._template

    def get_streaming_text_selector(self) -> list[str]:
        return [self.id, "answer"]

    def blocks_variable_output(
        self,
        variable_selectors: set[tuple[str, ...]],
    ) -> bool:
        if self._assigned_selector is not None:
            return self._assigned_selector in variable_selectors
        return bool({(self.id, "answer")} & variable_selectors)


class _BrokenResponseNode:
    node_type: ClassVar[NodeType] = BuiltinNodeTypes.END

    def __init__(self, node_id: str) -> None:
        self.id = node_id
        self.execution_type = NodeExecutionType.RESPONSE
        self.state = NodeState.UNKNOWN

    def blocks_variable_output(
        self,
        _variable_selectors: set[tuple[str, ...]],
    ) -> bool:
        return False


class _TestEdge(EdgeProtocol):
    def __init__(self, edge_id: str, tail: str, head: str) -> None:
        self.id = edge_id
        self.state = NodeState.UNKNOWN
        self.tail = tail
        self.head = head
        self.source_handle = "success"


class _TestGraph(GraphProtocol):
    def __init__(
        self,
        *,
        nodes: dict[str, _TestNode],
        edges: dict[str, _TestEdge],
        root_node_id: str,
    ) -> None:
        self._nodes = nodes
        self._edges = edges
        self._root_node = nodes[root_node_id]

    @property
    def nodes(self) -> dict[str, _TestNode]:
        return self._nodes

    @property
    def edges(self) -> dict[str, _TestEdge]:
        return self._edges

    @property
    def root_node(self) -> _TestNode:
        return self._root_node

    def get_outgoing_edges(self, node_id: str) -> Sequence[_TestEdge]:
        return [edge for edge in self.edges.values() if edge.tail == node_id]

    def get_incoming_edges(self, node_id: str) -> Sequence[_TestEdge]:
        return [edge for edge in self.edges.values() if edge.head == node_id]


def _context(
    graph: _TestGraph,
    variable_pool: VariablePool | None = None,
) -> GraphEventFilterContext:
    state = GraphRuntimeState(variable_pool=variable_pool or VariablePool(), start_at=0)
    state.attach_graph(cast(Any, graph))
    return GraphEventFilterContext(
        graph=cast(Any, graph),
        runtime_state=ReadOnlyGraphRuntimeStateWrapper(state),
    )


def _variable_response_graph(
    *,
    source_id: str = "source",
    answer_id: str = "answer",
    selector: Sequence[str] | None = None,
    segments: Sequence[TemplateSegmentUnion] | None = None,
    edge_id: str = "edge-1",
) -> _TestGraph:
    source = _TestNode(source_id)
    response_segments: list[TemplateSegmentUnion]
    if segments is None:
        response_segments = [
            VariableSegment(selector=list(selector or [source_id, "answer"])),
        ]
    else:
        response_segments = list(segments)
    answer = _TestNode(
        answer_id,
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=response_segments),
    )
    edge = _TestEdge(edge_id, source_id, answer_id)
    return _TestGraph(
        nodes={source_id: source, answer_id: answer},
        edges={edge_id: edge},
        root_node_id=source_id,
    )


def _edge_taken(
    *,
    edge_id: str = "edge-1",
    source_id: str = "source",
    answer_id: str = "answer",
) -> GraphEdgeTakenEvent:
    return GraphEdgeTakenEvent(
        edge_id=edge_id,
        source_node_id=source_id,
        target_node_id=answer_id,
        source_handle="success",
    )


def _stream_chunk(
    chunk: str,
    *,
    run_id: str = "source-run",
    source_id: str = "source",
    selector: Sequence[str] | None = None,
    is_final: bool = True,
) -> NodeRunStreamChunkEvent:
    return NodeRunStreamChunkEvent(
        id=run_id,
        node_id=source_id,
        node_type=BuiltinNodeTypes.CODE,
        selector=list(selector or [source_id, "answer"]),
        chunk=chunk,
        is_final=is_final,
    )


def _reasoning_chunk(
    chunk: str,
    *,
    run_id: str = "source-run",
    source_id: str = "source",
    selector: Sequence[str] | None = None,
    is_final: bool = False,
) -> NodeRunReasoningChunkEvent:
    return NodeRunReasoningChunkEvent(
        id=run_id,
        node_id=source_id,
        node_type=BuiltinNodeTypes.CODE,
        selector=list(selector or [source_id, "reasoning_content"]),
        chunk=chunk,
        is_final=is_final,
    )


def test_response_stream_filter_passes_answer_visible_reasoning_chunk() -> None:
    graph = _variable_response_graph(selector=["source", "text"])
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk("thinking...")

    list(event_filter.on_event(GraphRunStartedEvent()))
    output = list(event_filter.on_event(reasoning))

    assert output == [reasoning]
    assert output[0] is reasoning
    assert not event_filter._stream_buffers.has_events(reasoning.selector)


def test_response_stream_filter_passes_reasoning_for_text_selector_prefix() -> None:
    graph = _variable_response_graph(selector=["source", "text", "summary"])
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk("thinking...")

    list(event_filter.on_event(GraphRunStartedEvent()))
    output = list(event_filter.on_event(reasoning))

    assert output == [reasoning]
    assert output[0] is reasoning
    assert not event_filter._stream_buffers.has_events(reasoning.selector)


def test_response_stream_filter_passes_explicit_reasoning_reference() -> None:
    graph = _variable_response_graph(selector=["source", "reasoning_content"])
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk("thinking...")

    list(event_filter.on_event(GraphRunStartedEvent()))
    output = list(event_filter.on_event(reasoning))

    assert output == [reasoning]
    assert output[0] is reasoning
    assert not event_filter._stream_buffers.has_events(reasoning.selector)


def test_response_stream_filter_filters_unreferenced_reasoning_chunk() -> None:
    graph = _variable_response_graph()
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))

    list(event_filter.on_event(GraphRunStartedEvent()))
    assert list(event_filter.on_event(_reasoning_chunk("thinking..."))) == []


def test_response_stream_filter_filters_unmatched_reasoning_when_enabled() -> None:
    graph = _variable_response_graph()
    event_filter = ResponseStreamFilter(pass_unmatched_chunks=True)
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk("thinking...")

    list(event_filter.on_event(GraphRunStartedEvent()))
    assert list(event_filter.on_event(reasoning)) == []


def test_response_stream_filter_passes_visible_final_reasoning_marker() -> None:
    graph = _variable_response_graph(selector=["source", "text"])
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    marker = _reasoning_chunk("", is_final=True)

    list(event_filter.on_event(GraphRunStartedEvent()))
    output = list(event_filter.on_event(marker))

    assert output == [marker]
    assert marker.is_final is True
    assert not event_filter._stream_buffers.has_events(marker.selector)


def test_response_stream_filter_filters_reasoning_before_branch_is_reached() -> None:
    branch = _TestNode("branch", execution_type=NodeExecutionType.BRANCH)
    source = _TestNode("source")
    answer = _TestNode(
        "answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[VariableSegment(selector=["source", "text"])]),
    )
    graph = _TestGraph(
        nodes={"branch": branch, "source": source, "answer": answer},
        edges={
            "branch-source": _TestEdge("branch-source", "branch", "source"),
            "source-answer": _TestEdge("source-answer", "source", "answer"),
        },
        root_node_id="branch",
    )
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk("thinking...")

    list(event_filter.on_event(GraphRunStartedEvent()))
    assert list(event_filter.on_event(reasoning)) == []
    edge_output = list(
        event_filter.on_event(
            GraphEdgeTakenEvent(
                edge_id="branch-source",
                source_node_id="branch",
                target_node_id="source",
                source_handle="success",
            )
        )
    )
    assert edge_output == []
    assert list(event_filter.on_event(reasoning)) == [reasoning]


def test_response_stream_filter_filters_reasoning_from_skipped_merge_branch() -> None:
    branch = _TestNode("branch", execution_type=NodeExecutionType.BRANCH)
    chosen = _TestNode("chosen")
    skipped = _TestNode("skipped")
    skipped.state = NodeState.SKIPPED
    answer = _TestNode(
        "answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(
            segments=[
                VariableSegment(selector=["chosen", "text"]),
                VariableSegment(selector=["skipped", "text"]),
            ],
        ),
    )
    graph = _TestGraph(
        nodes={
            "branch": branch,
            "chosen": chosen,
            "skipped": skipped,
            "answer": answer,
        },
        edges={
            "branch-chosen": _TestEdge("branch-chosen", "branch", "chosen"),
            "chosen-answer": _TestEdge("chosen-answer", "chosen", "answer"),
            "branch-skipped": _TestEdge("branch-skipped", "branch", "skipped"),
            "skipped-answer": _TestEdge("skipped-answer", "skipped", "answer"),
        },
        root_node_id="branch",
    )
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    chosen_reasoning = _reasoning_chunk("selected", source_id="chosen")
    skipped_reasoning = _reasoning_chunk("hidden", source_id="skipped")

    list(event_filter.on_event(GraphRunStartedEvent()))
    list(
        event_filter.on_event(
            GraphEdgeTakenEvent(
                edge_id="branch-chosen",
                source_node_id="branch",
                target_node_id="chosen",
                source_handle="success",
            )
        )
    )

    assert list(event_filter.on_event(chosen_reasoning)) == [chosen_reasoning]
    assert list(event_filter.on_event(skipped_reasoning)) == []


def test_response_stream_filter_passes_reasoning_for_waiting_session() -> None:
    source = _TestNode("source")
    active_answer = _TestNode(
        "active-answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[VariableSegment(selector=["missing", "value"])]),
    )
    waiting_answer = _TestNode(
        "waiting-answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[VariableSegment(selector=["source", "text"])]),
    )
    graph = _TestGraph(
        nodes={
            "source": source,
            "active-answer": active_answer,
            "waiting-answer": waiting_answer,
        },
        edges={
            "source-active": _TestEdge("source-active", "source", "active-answer"),
            "source-waiting": _TestEdge("source-waiting", "source", "waiting-answer"),
        },
        root_node_id="source",
    )
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk("waiting")

    list(event_filter.on_event(GraphRunStartedEvent()))

    assert list(event_filter.on_event(reasoning)) == [reasoning]


def test_response_stream_filter_filters_mismatched_reasoning_selector() -> None:
    graph = _variable_response_graph(
        source_id="visible",
        selector=["visible", "reasoning_content"],
    )
    event_filter = ResponseStreamFilter(pass_unmatched_chunks=True)
    event_filter.initialize(_context(graph))
    reasoning = _reasoning_chunk(
        "borrowed",
        source_id="hidden",
        selector=["visible", "reasoning_content"],
    )

    list(event_filter.on_event(GraphRunStartedEvent()))
    assert list(event_filter.on_event(reasoning)) == []


def test_response_stream_filter_restores_reasoning_visibility() -> None:
    graph = _variable_response_graph(selector=["source", "text"])
    context = _context(graph)
    first_filter = ResponseStreamFilter()
    first_filter.initialize(context)
    list(first_filter.on_event(GraphRunStartedEvent()))

    restored_filter = ResponseStreamFilter()
    restored_filter.initialize(context)
    restored_filter.loads(first_filter.dumps())
    reasoning = _reasoning_chunk("resumed")

    assert list(restored_filter.on_event(reasoning)) == [reasoning]


def test_response_stream_filter_emits_text_segments_when_session_starts() -> None:
    answer = _TestNode(
        "answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[TextSegment(text="Hello")]),
    )
    graph = _TestGraph(nodes={"answer": answer}, edges={}, root_node_id="answer")
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))

    output = list(event_filter.on_event(GraphRunStartedEvent()))

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [chunk.chunk for chunk in chunks] == ["Hello"]
    assert chunks[0].selector == ["answer", "answer"]
    assert chunks[0].is_final is True


def test_response_stream_filter_rejects_events_before_initialize() -> None:
    event_filter = ResponseStreamFilter()

    with pytest.raises(RuntimeError, match="initialized"):
        list(event_filter.on_event(GraphRunStartedEvent()))

    with pytest.raises(RuntimeError, match="initialized"):
        list(event_filter.flush())

    with pytest.raises(RuntimeError, match="initialized"):
        event_filter.dumps()


def test_response_stream_filter_resets_when_initialize_fails() -> None:
    graph = _TestGraph(
        nodes=cast(Any, {"answer": _BrokenResponseNode("answer")}),
        edges={},
        root_node_id="answer",
    )
    event_filter = ResponseStreamFilter()

    with pytest.raises(TypeError, match="get_streaming_template"):
        event_filter.initialize(_context(graph))

    with pytest.raises(RuntimeError, match="initialized"):
        list(event_filter.on_event(GraphRunStartedEvent()))


def test_response_stream_filter_reorders_buffered_stream_chunks_after_edge_taken() -> (
    None
):
    graph = _variable_response_graph(
        segments=[
            TextSegment(text="prefix "),
            VariableSegment(selector=["source", "answer"]),
        ],
    )
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))

    started = NodeRunStartedEvent(
        id="source-run",
        node_id="source",
        node_type=BuiltinNodeTypes.CODE,
        node_title="Source",
        start_at=datetime.now(UTC).replace(tzinfo=None),
    )
    chunk = _stream_chunk("value")
    taken = _edge_taken()

    assert list(event_filter.on_event(started)) == [started]
    assert list(event_filter.on_event(chunk)) == []
    output = list(event_filter.on_event(taken))

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["prefix ", "value"]


def test_response_stream_filter_reads_scalar_variable_values() -> None:
    graph = _variable_response_graph()
    variable_pool = VariablePool()
    variable_pool.add(["source", "answer"], StringSegment(value="saved"))
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph, variable_pool))

    output = list(event_filter.on_event(_edge_taken()))

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["saved"]


def test_response_stream_filter_does_not_mix_buffered_chunks_with_final_value() -> None:
    graph = _variable_response_graph()
    variable_pool = VariablePool()
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph, variable_pool))

    assert list(event_filter.on_event(_stream_chunk("Quiet", is_final=False))) == []
    variable_pool.add(["source", "answer"], StringSegment(value="Quiet Night Thought"))

    output = [
        *event_filter.on_event(_edge_taken()),
        *event_filter.on_event(_stream_chunk(" Night", is_final=False)),
        *event_filter.on_event(_stream_chunk(" Thought")),
    ]

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["Quiet", " Night", " Thought"]


def test_response_stream_filter_uses_retry_execution_id_for_scalar_value() -> None:
    graph = _variable_response_graph()
    variable_pool = VariablePool()
    variable_pool.add(["source", "answer"], StringSegment(value="saved"))
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph, variable_pool))
    retry = NodeRunRetryEvent(
        id="retry-run",
        node_id="source",
        node_type=BuiltinNodeTypes.CODE,
        node_title="Source",
        start_at=datetime.now(UTC).replace(tzinfo=None),
        error="temporary",
        retry_index=1,
    )

    assert list(event_filter.on_event(retry)) == [retry]
    output = list(event_filter.on_event(_edge_taken()))

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [(event.id, event.chunk) for event in chunks] == [("retry-run", "saved")]


def test_response_stream_filter_initialize_resets_run_state() -> None:
    graph = _variable_response_graph()
    context = _context(graph)
    event_filter = ResponseStreamFilter()
    event_filter.initialize(context)
    first_chunk = _stream_chunk("first", run_id="source-run-1")
    assert list(event_filter.on_event(first_chunk)) == []
    first_output = list(event_filter.on_event(_edge_taken()))
    first_chunks = [
        event for event in first_output if isinstance(event, NodeRunStreamChunkEvent)
    ]
    assert [event.chunk for event in first_chunks] == ["first"]

    event_filter.initialize(context)
    second_chunk = _stream_chunk("second", run_id="source-run-2")
    assert list(event_filter.on_event(second_chunk)) == []
    second_output = list(event_filter.on_event(_edge_taken()))

    second_chunks = [
        event for event in second_output if isinstance(event, NodeRunStreamChunkEvent)
    ]
    assert [event.chunk for event in second_chunks] == ["second"]


def test_response_stream_filter_round_trips_resume_state() -> None:
    graph = _variable_response_graph()
    context = _context(graph)
    first_filter = ResponseStreamFilter()
    first_filter.initialize(context)
    raw_chunk = _stream_chunk("resumed")
    assert list(first_filter.on_event(raw_chunk)) == []

    restored_filter = ResponseStreamFilter()
    restored_filter.initialize(context)
    restored_filter.loads(first_filter.dumps())
    output = list(restored_filter.on_event(_edge_taken()))

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["resumed"]


def test_response_stream_filter_can_load_before_filter_chain_initializes() -> None:
    graph = _variable_response_graph()
    context = _context(graph)
    first_filter = ResponseStreamFilter()
    first_filter.initialize(context)
    raw_chunk = _stream_chunk("chain-resumed")
    assert list(first_filter.on_event(raw_chunk)) == []

    restored_filter = ResponseStreamFilter()
    snapshot = first_filter.dumps()
    restored_filter.loads(snapshot)
    assert restored_filter.dumps() == snapshot
    output = list(
        filter_graph_events(
            [_edge_taken()],
            context=context,
            filters=[restored_filter],
        )
    )

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["chain-resumed"]


def test_response_stream_filter_restores_referenced_selectors() -> None:
    graph = _variable_response_graph()
    context = _context(graph)
    first_filter = ResponseStreamFilter()
    first_filter.initialize(context)

    restored_filter = ResponseStreamFilter()
    restored_filter.loads(first_filter.dumps())
    output = list(
        filter_graph_events(
            [
                _edge_taken(),
                _stream_chunk("late"),
            ],
            context=context,
            filters=[restored_filter],
        )
    )

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["late"]


def test_response_stream_filter_keeps_pending_state_when_initialize_fails() -> None:
    graph = _variable_response_graph()
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    snapshot = event_filter.dumps()

    incompatible_graph = _TestGraph(
        nodes={"source": _TestNode("source")},
        edges={},
        root_node_id="source",
    )
    restored_filter = ResponseStreamFilter()
    restored_filter.loads(snapshot)

    with pytest.raises(ValueError, match="Unknown response node 'answer'"):
        restored_filter.initialize(_context(incompatible_graph))

    assert restored_filter.dumps() == snapshot
    restored_filter.loads(snapshot)
    assert restored_filter.dumps() == snapshot
    with pytest.raises(RuntimeError, match="initialized"):
        list(restored_filter.on_event(GraphRunStartedEvent()))


class _BudgetedGraph(_TestGraph):
    def __init__(
        self,
        *,
        nodes: dict[str, _TestNode],
        edges: dict[str, _TestEdge],
        root_node_id: str,
        call_budget: int | None = None,
    ) -> None:
        super().__init__(nodes=nodes, edges=edges, root_node_id=root_node_id)
        self._outgoing: dict[str, list[_TestEdge]] = {node_id: [] for node_id in nodes}
        for edge in edges.values():
            self._outgoing[edge.tail].append(edge)
        self.adjacency_calls = 0
        self.call_budget = call_budget

    def get_outgoing_edges(self, node_id: str) -> Sequence[_TestEdge]:
        self.adjacency_calls += 1
        if self.call_budget is not None:
            assert self.adjacency_calls <= self.call_budget, (
                "Graph traversal exceeded its linear budget"
            )
        return self._outgoing[node_id]


def _enumerate_blocking_paths(
    graph: _BudgetedGraph,
    response: _TestNode,
) -> list[set[str]]:
    """Small-graph oracle matching complete-path enumeration semantics."""
    selectors = {
        tuple(segment.selector[:2])
        for segment in response.get_streaming_template().segments
        if isinstance(segment, VariableSegment)
    }
    paths: list[set[str]] = []

    def visit(
        node_id: str,
        visited: set[str],
        blocking_edges: set[str],
    ) -> None:
        if node_id == response.id:
            paths.append(blocking_edges)
            return
        node = graph.nodes[node_id]
        blocks = node.execution_type in {
            NodeExecutionType.BRANCH,
            NodeExecutionType.CONTAINER,
            NodeExecutionType.RESPONSE,
        } or node.blocks_variable_output(selectors)
        for edge in graph.get_outgoing_edges(node_id):
            if edge.head not in visited:
                visit(
                    edge.head,
                    visited | {edge.head},
                    blocking_edges | ({edge.id} if blocks else set()),
                )

    visit(graph.root_node.id, {graph.root_node.id}, set())
    return paths


def _build_diamond_graph(stages: int) -> _BudgetedGraph:
    nodes: dict[str, _TestNode] = {
        "start": _TestNode("start", execution_type=NodeExecutionType.ROOT),
        "answer": _TestNode(
            "answer",
            execution_type=NodeExecutionType.RESPONSE,
            template=Template(segments=[TextSegment(text="done")]),
        ),
    }
    edges: dict[str, _TestEdge] = {
        "start-gate-0": _TestEdge("start-gate-0", "start", "gate-0"),
    }
    for index in range(stages):
        node_id = f"gate-{index}"
        nodes[node_id] = _TestNode(node_id, execution_type=NodeExecutionType.BRANCH)
        target_id = f"gate-{index + 1}" if index + 1 < stages else "answer"
        for handle in ("true", "false"):
            edge_id = f"{node_id}-{handle}"
            edge = _TestEdge(edge_id, node_id, target_id)
            edge.source_handle = handle
            edges[edge_id] = edge

    return _BudgetedGraph(
        nodes=nodes,
        edges=edges,
        root_node_id="start",
        call_budget=2 * len(nodes),
    )


@pytest.mark.parametrize("stages", [12, 24, 41])
def test_response_stream_filter_reconverging_branches_stay_bounded(
    stages: int,
) -> None:
    """Reconverging branches create 2**stages paths; traversal and state stay O(V+E)."""
    graph = _build_diamond_graph(stages)
    snapshot_limit = 1024 * (len(graph.nodes) + len(graph.edges))
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    assert len(event_filter.dumps()) <= snapshot_limit

    graph.adjacency_calls = 0
    started = GraphRunStartedEvent()
    assert list(event_filter.on_event(started)) == [started]

    midpoint = stages // 2
    for index in range(midpoint):
        graph.adjacency_calls = 0
        edge = graph.edges[f"gate-{index}-true"]
        assert (
            list(
                event_filter.on_event(
                    _edge_taken(
                        edge_id=edge.id,
                        source_id=edge.tail,
                        answer_id=edge.head,
                    )
                )
            )
            == []
        )

    saved_state = event_filter.dumps()
    assert len(saved_state) <= snapshot_limit
    restored_filter = ResponseStreamFilter()
    restored_filter.loads(saved_state)
    restored_filter.initialize(_context(graph))

    for index in range(midpoint, stages):
        graph.adjacency_calls = 0
        edge = graph.edges[f"gate-{index}-true"]
        output = list(
            restored_filter.on_event(
                _edge_taken(
                    edge_id=edge.id,
                    source_id=edge.tail,
                    answer_id=edge.head,
                )
            )
        )
        chunks = [e for e in output if isinstance(e, NodeRunStreamChunkEvent)]
        expected = ["done"] if index == stages - 1 else []
        assert [event.chunk for event in chunks] == expected
        assert len(restored_filter.dumps()) <= snapshot_limit


def _build_random_graph(rng: random.Random) -> _BudgetedGraph:
    nodes = {
        str(i): _TestNode(
            str(i),
            execution_type=rng.choice(list(NodeExecutionType)),
            template=Template(segments=[TextSegment(text=f"answer-{i}")]),
        )
        for i in range(7)
    }
    nodes["6"].execution_type = NodeExecutionType.RESPONSE
    edges = {
        f"{tail_id}-{head_id}": _TestEdge(f"{tail_id}-{head_id}", tail_id, head_id)
        for tail_id in nodes
        for head_id in nodes
        if tail_id != head_id and rng.random() < 0.25
    }
    return _BudgetedGraph(nodes=nodes, edges=edges, root_node_id="0")


@pytest.mark.parametrize("seed", range(24))
def test_response_stream_filter_activation_matches_complete_path_oracle(
    seed: int,
) -> None:
    """Cover cycles, disconnected nodes, dead branches, and alternate routes."""
    rng = random.Random(seed)  # ruff:ignore[suspicious-non-cryptographic-random-usage]
    graph = _build_random_graph(rng)
    response_ids = sorted(
        node_id
        for node_id, node in graph.nodes.items()
        if node.execution_type == NodeExecutionType.RESPONSE
    )
    oracle_paths = {
        node_id: _enumerate_blocking_paths(graph, graph.nodes[node_id])
        for node_id in response_ids
    }

    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))

    edge_list = list(graph.edges.values())
    rng.shuffle(edge_list)
    emitted = {
        node_id
        for node_id in response_ids
        if any(not path for path in oracle_paths[node_id])
    }
    started_chunks = [
        e.chunk
        for e in event_filter.on_event(GraphRunStartedEvent())
        if isinstance(e, NodeRunStreamChunkEvent)
    ]
    assert started_chunks == [f"answer-{nid}" for nid in response_ids if nid in emitted]

    taken: set[str] = set()
    sequence: list[tuple[str, str, str]] = [
        ("unrelated", "0", "6"),
        *((e.id, e.tail, e.head) for e in edge_list),
        *((e.id, e.tail, e.head) for e in edge_list),
    ]
    for edge_id, tail_id, head_id in sequence:
        taken.add(edge_id)
        newly_ready = [
            nid
            for nid in response_ids
            if nid not in emitted and any(path <= taken for path in oracle_paths[nid])
        ]
        output = event_filter.on_event(
            _edge_taken(edge_id=edge_id, source_id=tail_id, answer_id=head_id)
        )
        chunks = [e.chunk for e in output if isinstance(e, NodeRunStreamChunkEvent)]
        assert chunks == [f"answer-{nid}" for nid in newly_ready]
        emitted.update(newly_ready)


@pytest.mark.parametrize("execution_type", list(NodeExecutionType))
@pytest.mark.parametrize("uses_assigned_variable", [False, True])
def test_response_stream_filter_blocking_depends_on_node_type_and_selectors(
    execution_type: NodeExecutionType,
    uses_assigned_variable: bool,
) -> None:
    gate = _TestNode(
        "gate",
        execution_type=execution_type,
        assigned_selector=("conversation", "value"),
    )
    answer_template = (
        Template(segments=[VariableSegment(selector=["conversation", "value"])])
        if uses_assigned_variable
        else Template(segments=[TextSegment(text="answer")])
    )
    answer = _TestNode(
        "answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=answer_template,
    )
    graph = _TestGraph(
        nodes={"start": _TestNode("start"), "gate": gate, "answer": answer},
        edges={
            "enter": _TestEdge("enter", "start", "gate"),
            "leave": _TestEdge("leave", "gate", "answer"),
        },
        root_node_id="start",
    )
    pool = VariablePool()
    pool.add(["conversation", "value"], StringSegment(value="answer"))
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph, pool))
    blocks = (
        execution_type
        in {
            NodeExecutionType.BRANCH,
            NodeExecutionType.CONTAINER,
            NodeExecutionType.RESPONSE,
        }
        or uses_assigned_variable
    )

    enter_output = list(
        event_filter.on_event(
            _edge_taken(edge_id="enter", source_id="start", answer_id="gate")
        )
    )
    leave_output = list(
        event_filter.on_event(
            _edge_taken(edge_id="leave", source_id="gate", answer_id="answer")
        )
    )
    assert [
        e.chunk for e in enter_output if isinstance(e, NodeRunStreamChunkEvent)
    ] == ([] if blocks else ["answer"])
    assert [
        e.chunk for e in leave_output if isinstance(e, NodeRunStreamChunkEvent)
    ] == (["answer"] if blocks else [])


@pytest.mark.parametrize("downstream_first", [False, True])
def test_response_stream_filter_waits_for_every_blocking_edge_in_any_order(
    downstream_first: bool,
) -> None:
    graph = _TestGraph(
        nodes={
            "start": _TestNode("start", execution_type=NodeExecutionType.BRANCH),
            "branch": _TestNode("branch", execution_type=NodeExecutionType.BRANCH),
            "answer": _TestNode(
                "answer",
                execution_type=NodeExecutionType.RESPONSE,
                template=Template(segments=[TextSegment(text="ready")]),
            ),
        },
        edges={
            "upstream": _TestEdge("upstream", "start", "branch"),
            "downstream": _TestEdge("downstream", "branch", "answer"),
        },
        root_node_id="start",
    )
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    list(event_filter.on_event(GraphRunStartedEvent()))

    edge_ids = (
        ["downstream", "upstream"] if downstream_first else ["upstream", "downstream"]
    )
    first, second = (graph.edges[edge_id] for edge_id in edge_ids)
    first_event = _edge_taken(
        edge_id=first.id, source_id=first.tail, answer_id=first.head
    )
    second_event = _edge_taken(
        edge_id=second.id, source_id=second.tail, answer_id=second.head
    )

    assert list(event_filter.on_event(first_event)) == []
    assert list(event_filter.on_event(first_event)) == []
    output = list(event_filter.on_event(second_event))
    chunks = [e for e in output if isinstance(e, NodeRunStreamChunkEvent)]
    assert [e.chunk for e in chunks] == ["ready"]
    assert list(event_filter.on_event(second_event)) == []


@pytest.mark.parametrize("edge_state", list(NodeState))
def test_response_stream_filter_ignores_live_edge_state_and_skips(
    edge_state: NodeState,
) -> None:
    graph = _variable_response_graph()
    graph.edges["edge-1"].state = edge_state
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))
    chunk = _stream_chunk("buffered")

    list(event_filter.on_event(GraphRunStartedEvent()))
    assert list(event_filter.on_event(chunk)) == []

    skipped = GraphEdgeSkippedEvent(
        edge_id="edge-1",
        source_node_id="source",
        target_node_id="answer",
    )
    assert list(event_filter.on_event(skipped)) == []
    assert list(event_filter.on_event(_edge_taken())) == [chunk]


def test_response_stream_filter_root_and_sequential_responses() -> None:
    first = _TestNode(
        "first",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[TextSegment(text="one")]),
    )
    second = _TestNode(
        "second",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[TextSegment(text="two")]),
    )
    graph = _TestGraph(
        nodes={"first": first, "second": second},
        edges={"next": _TestEdge("next", "first", "second")},
        root_node_id="first",
    )
    event_filter = ResponseStreamFilter()
    event_filter.initialize(_context(graph))

    started_output = list(event_filter.on_event(GraphRunStartedEvent()))
    started_chunks = [
        e for e in started_output if isinstance(e, NodeRunStreamChunkEvent)
    ]
    assert [(e.node_id, e.chunk) for e in started_chunks] == [("first", "one")]

    next_output = list(
        event_filter.on_event(
            _edge_taken(edge_id="next", source_id="first", answer_id="second")
        )
    )
    next_chunks = [e for e in next_output if isinstance(e, NodeRunStreamChunkEvent)]
    assert [(e.node_id, e.chunk) for e in next_chunks] == [("second", "two")]
    assert (
        list(
            event_filter.on_event(
                _edge_taken(edge_id="next", source_id="first", answer_id="second")
            )
        )
        == []
    )


@pytest.mark.parametrize("initialize_before_load", [False, True])
def test_response_stream_filter_writes_v2_snapshot_and_round_trips_taken_edges(
    initialize_before_load: bool,
) -> None:
    graph = _TestGraph(
        nodes={
            "first": _TestNode("first", execution_type=NodeExecutionType.BRANCH),
            "second": _TestNode("second", execution_type=NodeExecutionType.BRANCH),
            "source": _TestNode("source"),
            "answer": _TestNode(
                "answer",
                execution_type=NodeExecutionType.RESPONSE,
                template=Template(
                    segments=[
                        TextSegment(text="prefix:"),
                        VariableSegment(selector=["source", "text"]),
                    ]
                ),
            ),
        },
        edges={
            "e1": _TestEdge("e1", "first", "second"),
            "e2": _TestEdge("e2", "second", "answer"),
        },
        root_node_id="first",
    )
    context = _context(graph)
    first_filter = ResponseStreamFilter()
    first_filter.initialize(context)
    chunk = _stream_chunk("buffered", selector=["source", "text"])
    assert list(first_filter.on_event(chunk)) == []
    assert (
        list(
            first_filter.on_event(
                _edge_taken(edge_id="e1", source_id="first", answer_id="second")
            )
        )
        == []
    )
    # Unrelated edge IDs not in the graph must not bloat taken_edges.
    assert (
        list(
            first_filter.on_event(
                _edge_taken(edge_id="unrelated", source_id="first", answer_id="second")
            )
        )
        == []
    )

    snapshot = first_filter.dumps()
    payload = json.loads(snapshot)
    assert payload["version"] == "2.0"
    assert payload["paths_map"] == {}
    assert payload["taken_edges"] == ["e1"]

    restored_filter = ResponseStreamFilter()
    if initialize_before_load:
        restored_filter.initialize(context)
    restored_filter.loads(snapshot)
    if not initialize_before_load:
        restored_filter.initialize(context)

    assert (
        list(
            restored_filter.on_event(
                _edge_taken(edge_id="e1", source_id="first", answer_id="second")
            )
        )
        == []
    )
    output = list(
        restored_filter.on_event(
            _edge_taken(edge_id="e2", source_id="second", answer_id="answer")
        )
    )
    chunks = [e for e in output if isinstance(e, NodeRunStreamChunkEvent)]
    assert [e.chunk for e in chunks] == ["prefix:", "buffered"]
    assert (
        list(
            restored_filter.on_event(
                _edge_taken(edge_id="e2", source_id="second", answer_id="answer")
            )
        )
        == []
    )


def test_response_stream_filter_restores_v1_legacy_checkpoint_residual_paths() -> None:
    graph = _TestGraph(
        nodes={
            "first": _TestNode("first", execution_type=NodeExecutionType.BRANCH),
            "second": _TestNode("second", execution_type=NodeExecutionType.BRANCH),
            "answer": _TestNode(
                "answer",
                execution_type=NodeExecutionType.RESPONSE,
                template=Template(segments=[TextSegment(text="legacy-answer")]),
            ),
            "unreachable": _TestNode(
                "unreachable",
                execution_type=NodeExecutionType.RESPONSE,
                template=Template(segments=[TextSegment(text="never")]),
            ),
        },
        edges={
            "e1": _TestEdge("e1", "first", "second"),
            "e2": _TestEdge("e2", "second", "answer"),
        },
        root_node_id="first",
    )
    for edge in graph.edges.values():
        edge.state = NodeState.TAKEN

    legacy_snapshot = json.dumps({
        "type": "ResponseStreamFilter",
        "version": "1.0",
        "response_nodes": ["answer", "unreachable"],
        "active_session": None,
        "waiting_sessions": [],
        "pending_sessions": [
            {"node_id": "answer", "index": 0},
            {"node_id": "unreachable", "index": 0},
        ],
        "node_execution_ids": {},
        "paths_map": {"answer": [["e2"]], "unreachable": []},
        "stream_buffers": [],
        "stream_positions": [],
        "closed_streams": [],
    })
    context = _context(graph)
    first_restored = ResponseStreamFilter()
    first_restored.loads(legacy_snapshot)
    first_restored.initialize(context)

    started = GraphRunStartedEvent()
    assert list(first_restored.on_event(started)) == [started]
    assert (
        list(
            first_restored.on_event(
                _edge_taken(edge_id="e1", source_id="first", answer_id="second")
            )
        )
        == []
    )

    # Re-saving a restored v1.0 checkpoint must keep residual paths_map intact.
    re_dumped = first_restored.dumps()
    re_dumped_payload = json.loads(re_dumped)
    assert re_dumped_payload["version"] == "2.0"
    assert re_dumped_payload["paths_map"] == {"answer": [["e2"]], "unreachable": []}
    assert re_dumped_payload["taken_edges"] == []

    second_restored = ResponseStreamFilter()
    second_restored.loads(re_dumped)
    second_restored.initialize(context)

    output = list(
        second_restored.on_event(
            _edge_taken(edge_id="e2", source_id="second", answer_id="answer")
        )
    )
    chunks = [e for e in output if isinstance(e, NodeRunStreamChunkEvent)]
    assert [e.chunk for e in chunks] == ["legacy-answer"]
    assert (
        list(
            second_restored.on_event(
                _edge_taken(edge_id="e2", source_id="second", answer_id="answer")
            )
        )
        == []
    )


def test_response_stream_filter_rejects_unsupported_snapshot_version() -> None:
    event_filter = ResponseStreamFilter()
    unsupported = json.dumps({
        "type": "ResponseStreamFilter",
        "version": "3.0",
    })
    with pytest.raises(ValueError, match=r"Unsupported serialized version: 3\.0"):
        event_filter.loads(unsupported)


def test_response_stream_filter_keeps_current_state_when_load_fails() -> None:
    graph = _variable_response_graph()
    context = _context(graph)
    event_filter = ResponseStreamFilter()
    event_filter.initialize(context)
    raw_chunk = _stream_chunk("preserved")
    assert list(event_filter.on_event(raw_chunk)) == []

    other_graph = _variable_response_graph(
        source_id="other-source",
        answer_id="other-answer",
        edge_id="other-edge",
    )
    other_filter = ResponseStreamFilter()
    other_filter.initialize(_context(other_graph))

    with pytest.raises(ValueError, match="Unknown response node 'other-answer'"):
        event_filter.loads(other_filter.dumps())

    output = list(event_filter.on_event(_edge_taken()))

    chunks = [event for event in output if isinstance(event, NodeRunStreamChunkEvent)]
    assert [event.chunk for event in chunks] == ["preserved"]
