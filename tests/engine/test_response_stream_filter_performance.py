import random
from collections.abc import Sequence
from typing import Any

import pytest

from graphon.engine.filter import ResponseStreamFilter
from graphon.engine_events.base import EngineEvent
from graphon.engine_events.graph import GraphRunStartedEvent
from graphon.engine_events.node import NodeRunStreamChunkEvent
from graphon.engine_events.traversal import GraphEdgeTakenEvent
from graphon.enums import NodeExecutionType, NodeState
from graphon.nodes.base.template import Template, VariableSegment
from tests.helpers.filter_graph import (
    StubEdge,
    StubGraph,
    StubNode,
    edge_taken,
    filter_context,
    stream_chunk,
    variable_response_graph,
)


class CountingGraph(StubGraph):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.outgoing_calls: list[str] = []

    def get_outgoing_edges(self, node_id: str) -> Sequence[StubEdge]:
        self.outgoing_calls.append(node_id)
        return super().get_outgoing_edges(node_id)


def reference_paths(
    graph: StubGraph,
    current_node_id: str,
    target_node_id: str,
) -> list[list[str]]:
    """Enumerate paths with an independent DFS, without reverse pruning."""
    stack = [
        (
            current_node_id,
            [],
            set(),
        )
    ]
    paths: list[list[str]] = []
    while stack:
        node_id, path, seen = stack.pop()
        if node_id == target_node_id:
            paths.append(path)
            continue

        next_seen = {node_id, *seen}
        outgoing = list(graph.get_outgoing_edges(node_id))
        for edge in reversed(outgoing):
            if edge.head in next_seen:
                continue
            stack.append((edge.head, [*path, edge.id], next_seen.copy()))
    return paths


def diamond_with_dead_branch(*, layers: int = 8) -> CountingGraph:
    nodes = {node_id: StubNode(node_id) for node_id in ("root", "live", "dead")}
    nodes["answer"] = StubNode(
        "answer",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[VariableSegment(selector=["root", "answer"])]),
    )
    edges = {
        edge.id: edge
        for edge in (
            StubEdge("root-live", "root", "live"),
            StubEdge("root-dead", "root", "dead"),
            StubEdge("live-answer", "live", "answer"),
        )
    }
    current_node_id = "dead"
    for layer in range(layers):
        left_node_id = f"dead-{layer}-left"
        right_node_id = f"dead-{layer}-right"
        merge_node_id = f"dead-{layer}-merge"
        nodes.update({
            left_node_id: StubNode(left_node_id),
            right_node_id: StubNode(right_node_id),
            merge_node_id: StubNode(merge_node_id),
        })
        for edge in (
            StubEdge(
                f"{current_node_id}-left",
                current_node_id,
                left_node_id,
            ),
            StubEdge(
                f"{current_node_id}-right",
                current_node_id,
                right_node_id,
            ),
            StubEdge(
                f"{left_node_id}-merge",
                left_node_id,
                merge_node_id,
            ),
            StubEdge(
                f"{right_node_id}-merge",
                right_node_id,
                merge_node_id,
            ),
        ):
            edges[edge.id] = edge
        current_node_id = merge_node_id

    return CountingGraph(
        nodes=nodes,
        edges=edges,
        root_node_id="root",
    )


def reference_blocking_paths(
    graph: StubGraph, selector: Sequence[str]
) -> list[set[str]]:
    response = next(
        node
        for node in graph.nodes.values()
        if node.execution_type == NodeExecutionType.RESPONSE
    )
    reference_graph = StubGraph(
        nodes=graph.nodes, edges=graph.edges, root_node_id=graph.root_node.id
    )
    selectors = {tuple(selector[:2])}
    blocking_types = {
        NodeExecutionType.BRANCH,
        NodeExecutionType.CONTAINER,
        NodeExecutionType.RESPONSE,
    }
    blocking_edge_ids = {
        edge.id
        for edge in graph.edges.values()
        if graph.nodes[edge.tail].execution_type in blocking_types
        or graph.nodes[edge.tail].blocks_variable_output(selectors)
    }
    return [
        set(path) & blocking_edge_ids
        for path in reference_paths(reference_graph, graph.root_node.id, response.id)
    ]


def assert_activation_matches_paths(graph: StubGraph, *, seed: int = 0) -> None:
    response = next(
        node
        for node in graph.nodes.values()
        if node.execution_type == NodeExecutionType.RESPONSE
    )
    segment = response.get_streaming_template().segments[0]
    assert isinstance(segment, VariableSegment)
    selector = segment.selector
    blocking_paths = reference_blocking_paths(graph, selector)
    event_filter = ResponseStreamFilter()
    event_filter.initialize(filter_context(graph))
    chunk = stream_chunk("value", source_id=selector[0], selector=selector)
    assert list(event_filter.on_event(chunk)) == []
    edge_ids = list(graph.edges)
    random.Random(seed).shuffle(edge_ids)  # ruff: ignore[suspicious-non-cryptographic-random-usage] - deterministic traversal order
    events: list[EngineEvent] = [GraphRunStartedEvent()]
    for edge_id in [*edge_ids, *edge_ids[:2]]:
        edge = graph.edges[edge_id]
        events.append(
            edge_taken(edge_id=edge.id, source_id=edge.tail, target_id=edge.head)
        )
    taken_edge_ids: set[str] = set()
    emitted = False
    for event in events:
        if isinstance(event, GraphEdgeTakenEvent):
            taken_edge_ids.add(event.edge_id)
        ready = any(path <= taken_edge_ids for path in blocking_paths)
        output = [
            value.chunk
            for value in event_filter.on_event(event)
            if isinstance(value, NodeRunStreamChunkEvent)
        ]
        assert output == (["value"] if ready and not emitted else [])
        emitted = emitted or ready


@pytest.mark.parametrize("skipped_in_live_graph", [False, True])
@pytest.mark.parametrize("selected_edge_id", ["edge-1", "failure"])
def test_response_filter_keeps_parallel_handles_and_ignores_live_edge_state(
    skipped_in_live_graph: bool,
    selected_edge_id: str,
) -> None:
    graph = variable_response_graph()
    graph.nodes["source"].execution_type = NodeExecutionType.BRANCH
    success_edge = graph.edges["edge-1"]
    success_edge.source_handle = "success"
    failure_edge = StubEdge("failure", "source", "answer")
    failure_edge.source_handle = "failure"
    graph.edges[failure_edge.id] = failure_edge
    if skipped_in_live_graph:
        success_edge.state = NodeState.SKIPPED
    event_filter = ResponseStreamFilter()
    event_filter.initialize(filter_context(graph))
    list(event_filter.on_event(GraphRunStartedEvent()))
    chunk = stream_chunk("value")
    assert list(event_filter.on_event(chunk)) == []
    selected_edge = graph.edges[selected_edge_id]
    taken_event = edge_taken(edge_id=selected_edge.id)
    taken_event.source_handle = selected_edge.source_handle
    assert list(event_filter.on_event(taken_event)) == [chunk]


def test_response_filter_reinitialization_recomputes_selector_dependent_blocking() -> (
    None
):
    event_filter = ResponseStreamFilter()
    first_graph = variable_response_graph(selector=["source", "answer"])
    event_filter.initialize(filter_context(first_graph))
    list(event_filter.on_event(GraphRunStartedEvent()))
    assert list(event_filter.on_event(stream_chunk("blocked"))) == []
    second_graph = variable_response_graph(selector=["source", "text"])
    event_filter.initialize(filter_context(second_graph))
    list(event_filter.on_event(GraphRunStartedEvent()))
    chunk = stream_chunk("streaming", selector=["source", "text"])
    assert list(event_filter.on_event(chunk)) == [chunk]


def test_response_filter_activates_root_response_with_backedge() -> None:
    root = StubNode(
        "root",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[VariableSegment(selector=["root", "answer"])]),
    )
    graph = StubGraph(
        nodes={"root": root, "branch": StubNode("branch")},
        edges={
            "out": StubEdge("out", "root", "branch"),
            "back": StubEdge("back", "branch", "root"),
        },
        root_node_id="root",
    )
    assert_activation_matches_paths(graph)


def test_response_filter_bounds_work_with_a_dead_diamond_branch() -> None:
    graph = diamond_with_dead_branch()
    assert_activation_matches_paths(graph)
    assert len(graph.outgoing_calls) <= 8 * (len(graph.nodes) + len(graph.edges))


def random_cyclic_graph(seed: int) -> StubGraph:
    rng = random.Random(seed)  # ruff: ignore[suspicious-non-cryptographic-random-usage] - deterministic test graph generation
    node_ids = [f"n{index}" for index in range(6)]
    edge_pairs = [
        ("n0", "n1"),
        ("n1", "n2"),
        ("n2", "n1"),
        ("n2", "n5"),
    ]
    used_pairs = set(edge_pairs)
    for tail in node_ids:
        for head in node_ids:
            if (tail, head) not in used_pairs and rng.random() < 0.22:
                edge_pairs.append((tail, head))
                used_pairs.add((tail, head))

    nodes = {node_id: StubNode(node_id) for node_id in node_ids}
    nodes["n5"] = StubNode(
        "n5",
        execution_type=NodeExecutionType.RESPONSE,
        template=Template(segments=[VariableSegment(selector=["n0", "answer"])]),
    )
    for node_id in node_ids[1:-1]:
        if rng.random() < 0.5:
            nodes[node_id].execution_type = NodeExecutionType.BRANCH
    edges = {
        f"edge-{index}": StubEdge(f"edge-{index}", tail, head)
        for index, (tail, head) in enumerate(edge_pairs)
    }
    return StubGraph(nodes=nodes, edges=edges, root_node_id="n0")


@pytest.mark.parametrize("seed", range(24))
def test_response_filter_activation_matches_reference_paths(seed: int) -> None:
    assert_activation_matches_paths(random_cyclic_graph(seed), seed=seed)
