from typing import Any
from uuid import UUID

import pytest

from graphon import graph
from graphon.graph import Point

NODE_ID = "4a351eaf-45af-477a-b5f5-13b8fe2dc33e"
OTHER_NODE_ID = "7fcf80d7-61c1-40d6-89fe-1dcbb6cdaf2c"


def test_node_preserves_an_existing_id_and_custom_type() -> None:
    node = graph.structure.Node(
        id=NODE_ID,
        type="acme/review",
        configuration={"version": "draft", "ref_graph_id": "archive"},
    )

    assert node.id == NODE_ID
    assert node.type == "acme/review"
    assert node.configuration == {"version": "draft", "ref_graph_id": "archive"}
    assert node.version == ""
    assert node.ref_graph_id == ""


def test_new_nodes_have_distinct_identities_and_independent_defaults() -> None:
    first = graph.structure.Node.create("acme/review")
    second = graph.structure.Node.create("acme/review")

    for node in (first, second):
        assert UUID(node.id).version == 4
        assert str(UUID(node.id)) == node.id
        assert node.type == "acme/review"
    assert first.id != second.id
    assert first != second

    first.configuration["limit"] = 5
    assert second.configuration == {}


def test_edits_preserve_node_identity_and_point_ownership() -> None:
    original = graph.structure.Node(id=NODE_ID, type="acme/review")
    node = graph.structure.Node(
        id=NODE_ID,
        type="acme/review",
        configuration={"rule": {"limit": 3}},
        version="v1",
        ref_graph_id="orders/review",
    )
    point = Point(node.id, "approve")
    assert node.version == "v1"
    assert node.ref_graph_id == "orders/review"

    rule = node.configuration["rule"]
    assert isinstance(rule, dict)
    rule["limit"] = 5
    node.type = "acme/approve"
    node.version = "v2"
    node.ref_graph_id = "orders/each/loop"

    assert node.configuration == {"rule": {"limit": 5}}
    assert node.type == "acme/approve"
    assert node.version == "v2"
    assert node.ref_graph_id == "orders/each/loop"
    assert node.id == point.node_id == NODE_ID
    assert node == original
    assert node != point
    assert node != NODE_ID


def test_node_id_cannot_be_reassigned() -> None:
    node = graph.structure.Node(id=NODE_ID, type="review")

    with pytest.raises((AttributeError, ValueError)):
        node.id = OTHER_NODE_ID  # ty: ignore[invalid-assignment]

    assert node.id == NODE_ID


def test_reconstructing_a_node_requires_an_id() -> None:
    fields: dict[str, Any] = {"type": "review"}
    with pytest.raises((TypeError, ValueError), match="id"):
        graph.structure.Node(**fields)


@pytest.mark.parametrize(
    "node_id",
    [
        "",
        "review",
        "4a351eaf-45af-477a-b5f5-13b8fe2dc33z",
        "4a351eaf-45af-177a-b5f5-13b8fe2dc33e",
        "4a351eaf-45af-477a-75f5-13b8fe2dc33e",
        NODE_ID.upper(),
        NODE_ID.replace("-", ""),
        f"{{{NODE_ID}}}",
        UUID(NODE_ID),
        None,
        1,
    ],
)
def test_node_rejects_invalid_or_noncanonical_ids(node_id: Any) -> None:
    with pytest.raises(ValueError, match="id"):
        graph.structure.Node(id=node_id, type="review")


@pytest.mark.parametrize(
    ("field", "value"),
    [("type", ""), ("type", 1), ("version", None), ("ref_graph_id", 1)],
)
def test_node_rejects_invalid_fields_at_creation_and_during_edits(
    field: str, value: Any
) -> None:
    fields: dict[str, Any] = {"id": NODE_ID, "type": "review"}
    with pytest.raises(ValueError, match=field):
        graph.structure.Node(**{**fields, field: value})

    node = graph.structure.Node(**fields)
    with pytest.raises(ValueError, match=field):
        setattr(node, field, value)


def test_nodes_can_declare_the_same_point_ids_without_edges() -> None:
    for node_id in (NODE_ID, OTHER_NODE_ID):
        entry = Point(node_id, "in")
        approve = Point(node_id, "approve")
        reject = Point(node_id, "reject")
        outputs = [approve, reject]
        node = graph.structure.Node(
            id=node_id, type="review", input=entry, outputs=outputs
        )

        outputs.append(entry)
        assert node.input == entry
        assert node.outputs == (approve, reject)
        assert node == graph.structure.Node(id=node_id, type="review")


def test_author_can_add_replace_and_clear_points() -> None:
    node = graph.structure.Node.create("review")
    assert node.input is None
    assert not node.outputs

    entry = Point(node.id, "in")
    approve = Point(node.id, "approve")
    outputs = [approve]
    node.input = entry
    node.outputs = outputs
    outputs[0] = entry
    assert node.input == entry
    assert node.outputs == (approve,)

    node.input = None
    node.outputs = (entry,)
    assert node.input is None
    assert node.outputs == (entry,)

    node.outputs = ()
    assert not node.outputs


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("input", (Point(NODE_ID, "first"), Point(NODE_ID, "second"))),
        ("input", Point(OTHER_NODE_ID, "in")),
        ("outputs", [Point(NODE_ID, "next"), Point(OTHER_NODE_ID, "stop")]),
        ("outputs", [Point(NODE_ID, "next"), Point(NODE_ID, "next")]),
        ("input", Point(NODE_ID, "approve")),
        ("outputs", [Point(NODE_ID, "in")]),
        ("outputs", ["approve"]),
    ],
)
def test_node_rejects_invalid_points_at_creation_and_during_edits(
    field: str, value: Any
) -> None:
    entry = Point(NODE_ID, "in")
    approve = Point(NODE_ID, "approve")
    fields: dict[str, Any] = {
        "id": NODE_ID,
        "type": "review",
        "input": entry,
        "outputs": (approve,),
    }
    node = graph.structure.Node(**fields)

    with pytest.raises(ValueError, match=r"\b(input|outputs)\b"):
        graph.structure.Node(**{**fields, field: value})
    with pytest.raises(ValueError, match=field):
        setattr(node, field, value)

    assert node.input == entry
    assert node.outputs == (approve,)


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
