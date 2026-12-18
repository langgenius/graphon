from typing import Any

import pytest

from graphon import graph
from graphon.graph import Point


def test_edge_equality_uses_id_source_and_target() -> None:
    source = Point("route", "fast")
    target = Point("process", "in")
    edge = graph.structure.Edge(id="link", source=source, target=target)

    assert edge.id == "link"
    assert edge.source == source
    assert edge.target == target
    assert edge == graph.structure.Edge("link", Point("route", "fast"), target)
    assert edge != graph.structure.Edge("copy", source, target)
    assert edge != graph.structure.Edge("link", Point("route", "slow"), target)
    assert edge != graph.structure.Edge("link", source, Point("other", "in"))
    assert edge != graph.structure.Edge("link", target, source)


@pytest.mark.parametrize("field", ["id", "source", "target"])
def test_edge_is_immutable(field: str) -> None:
    edge = graph.structure.Edge("link", Point("route", "fast"), Point("process", "in"))

    with pytest.raises(AttributeError):
        setattr(edge, field, None)


@pytest.mark.parametrize("missing", ["id", "source", "target"])
def test_edge_requires_all_three_arguments(missing: str) -> None:
    fields: dict[str, Any] = {
        "id": "link",
        "source": Point("route", "fast"),
        "target": Point("process", "in"),
    }
    del fields[missing]
    with pytest.raises(TypeError, match=missing):
        graph.structure.Edge(**fields)


@pytest.mark.parametrize("invalid_id", ["", None, 1])
def test_edge_requires_a_non_empty_string_id(invalid_id: Any) -> None:
    with pytest.raises(ValueError, match=r"(?i)id"):
        graph.structure.Edge(invalid_id, Point("route", "fast"), Point("process", "in"))


@pytest.mark.parametrize("endpoint", [None, "route", ("route", "fast")])
def test_edge_requires_points_at_both_ends(endpoint: Any) -> None:
    with pytest.raises(TypeError, match="source"):
        graph.structure.Edge("link", endpoint, Point("process", "in"))
    with pytest.raises(TypeError, match="target"):
        graph.structure.Edge("link", Point("route", "fast"), endpoint)


def test_one_route_can_split_and_different_routes_can_share_an_input() -> None:
    fast = Point("route", "fast")
    graph.structure.validate_edges([
        graph.structure.Edge("to-process", fast, Point("process", "in")),
        graph.structure.Edge("to-audit", fast, Point("audit", "in")),
        graph.structure.Edge(
            "fallback", Point("route", "slow"), Point("process", "in")
        ),
        graph.structure.Edge("to-log", Point("process", "next"), Point("log", "write")),
    ])


def test_incoming_edges_must_share_one_target_point_per_node() -> None:
    fast = graph.structure.Edge("first", Point("route", "fast"), Point("process", "in"))
    slow = graph.structure.Edge(
        "second", Point("route", "slow"), Point("process", "other")
    )

    for edges in ([fast, slow], [slow, fast]):
        with pytest.raises(ValueError, match="process"):
            graph.structure.validate_edges(edges)


def test_different_edges_cannot_share_an_id() -> None:
    first = graph.structure.Edge("link", Point("route", "fast"), Point("process", "in"))
    second = graph.structure.Edge("link", Point("route", "slow"), Point("audit", "in"))

    with pytest.raises(ValueError, match="link"):
        graph.structure.validate_edges([first, second])


@pytest.mark.parametrize("edge_id", ["fast", "in"])
def test_edge_id_cannot_match_either_of_its_point_ids(edge_id: str) -> None:
    with pytest.raises(ValueError, match=edge_id):
        graph.structure.Edge(edge_id, Point("route", "fast"), Point("process", "in"))


@pytest.mark.parametrize("edge_id", ["fast", "in"])
def test_edge_id_cannot_match_a_point_id_on_another_edge(edge_id: str) -> None:
    first = graph.structure.Edge("link", Point("route", "fast"), Point("process", "in"))
    second = graph.structure.Edge(edge_id, Point("send", "out"), Point("log", "write"))

    for edges in ([first, second], [second, first]):
        with pytest.raises(ValueError, match=edge_id):
            graph.structure.validate_edges(edges)


def test_each_graph_can_reuse_ids_and_choose_its_own_input_point() -> None:
    fast = Point("route", "fast")
    graph.structure.validate_edges([
        graph.structure.Edge("link", fast, Point("process", "in")),
    ])
    graph.structure.validate_edges([
        graph.structure.Edge("link", fast, Point("process", "other")),
        graph.structure.Edge("in", Point("process", "next"), Point("log", "write")),
    ])
