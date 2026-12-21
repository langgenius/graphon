from collections.abc import Sequence
from typing import Any

import pytest

from graphon import graph
from graphon.graph import Point


def test_node_keeps_custom_type_and_configuration_separate() -> None:
    node = graph.structure.Node(
        node_id="review",
        type_key="acme/review",
        configuration={"version": "draft", "ref_graph_id": "archive"},
    )

    assert node.node_id == "review"
    assert node.type_key == "acme/review"
    assert node.configuration == {"version": "draft", "ref_graph_id": "archive"}
    assert node.version == ""
    assert node.ref_graph_id == ""
    assert not node.points


def test_node_preserves_explicit_version_and_ref_graph_id() -> None:
    node = graph.structure.Node(
        "loop", "acme/call", {}, version="v2", ref_graph_id="orders/each/loop"
    )

    assert node.version == "v2"
    assert node.ref_graph_id == "orders/each/loop"


def test_node_equality_uses_a_snapshot_of_nested_configuration() -> None:
    rules = [{"limit": 3}]
    node = graph.structure.Node("review", "acme/review", {"rules": rules})

    rules[0]["limit"] = 5
    node_with_limit_5 = graph.structure.Node("review", "acme/review", {"rules": rules})
    rules.clear()

    assert node == graph.structure.Node(
        "review", "acme/review", {"rules": [{"limit": 3}]}
    )
    assert node != node_with_limit_5
    saved_rules = node.configuration["rules"]
    assert isinstance(saved_rules, Sequence)
    with pytest.raises(TypeError):
        saved_rules[0]["limit"] = 10


def test_node_equality_distinguishes_false_and_numeric_zeros() -> None:
    false_filter = graph.structure.Node("filter", "acme/filter", {"matches": [False]})
    integer_filter = graph.structure.Node("filter", "acme/filter", {"matches": [0]})
    float_filter = graph.structure.Node("filter", "acme/filter", {"matches": [0.0]})

    assert false_filter != integer_filter
    assert false_filter != float_filter
    assert integer_filter != float_filter
    assert float_filter == graph.structure.Node(
        "filter", "acme/filter", {"matches": [0.0]}
    )


@pytest.mark.parametrize(
    "configuration",
    [{"threshold": float("nan")}, {"rules": [{"threshold": float("nan")}]}],
)
def test_node_rejects_nan_in_configuration(configuration: dict[str, object]) -> None:
    with pytest.raises(ValueError, match="NaN"):
        graph.structure.Node("check", "custom", configuration)


@pytest.mark.parametrize(
    "field",
    ["node_id", "type_key", "configuration", "version", "ref_graph_id", "points"],
)
def test_node_is_immutable(field: str) -> None:
    node = graph.structure.Node("review", "acme/review", {})

    with pytest.raises(AttributeError):
        setattr(node, field, None)


@pytest.mark.parametrize("node_id", ["", "orders/review", None, 1])
def test_node_requires_a_local_id(node_id: Any) -> None:
    with pytest.raises(ValueError, match="node_id"):
        graph.structure.Node(node_id, "review", {})


@pytest.mark.parametrize("type_key", ["", None, 1])
def test_node_requires_a_non_empty_type_key(type_key: Any) -> None:
    with pytest.raises(ValueError, match="type_key"):
        graph.structure.Node("review", type_key, {})


@pytest.mark.parametrize("value", [None, 1, {"id": "orders"}])
def test_node_requires_strings_for_version_and_ref_graph_id(value: Any) -> None:
    with pytest.raises(TypeError, match="version"):
        graph.structure.Node("review", "call", {}, version=value)
    with pytest.raises(TypeError, match=r"ref_graph_id.*string"):
        graph.structure.Node("review", "call", {}, ref_graph_id=value)


def test_node_points_can_be_reused_across_declarations() -> None:
    points = [Point("route", "fast"), Point("route", "slow")]
    route = graph.structure.Node("route", "acme/route", {}, points=points)
    fast_only_route = graph.structure.Node("route", "other", {}, points=points[:1])
    points.clear()

    assert set(route.points) == {Point("route", "fast"), Point("route", "slow")}
    assert set(fast_only_route.points) == {Point("route", "fast")}


def test_node_rejects_duplicate_or_foreign_points() -> None:
    with pytest.raises(ValueError, match="fast"):
        graph.structure.Node(
            "route",
            "custom",
            {},
            points=[Point("route", "fast"), Point("route", "fast")],
        )
    with pytest.raises(ValueError, match="other"):
        graph.structure.Node("route", "custom", {}, points=[Point("other", "fast")])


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
