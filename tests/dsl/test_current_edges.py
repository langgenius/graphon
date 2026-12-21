from copy import deepcopy

import pytest

from graphon import dsl
from graphon.graph import Point
from graphon.graph.structure import Edge


def test_current_edges_preserve_shared_points_and_opaque_ids() -> None:
    edges = [
        {"id": "a", "source": ["route", "false"], "target": ["process", "in"]},
        {"id": "b", "source": ["route", "true"], "target": ["process", "in"]},
        {"id": "c", "source": ["route", "false"], "target": ["audit", " IN/1 "]},
        {"id": " d ", "source": ["route", "fail-branch"], "target": ["log", "in"]},
    ]
    original = deepcopy(edges)
    shared_exit = Point("route", "false")
    shared_input = Point("process", "in")

    assert list(dsl.read_current_edges(edges)) == [
        Edge("a", shared_exit, shared_input),
        Edge("b", Point("route", "true"), shared_input),
        Edge("c", shared_exit, Point("audit", " IN/1 ")),
        Edge(" d ", Point("route", "fail-branch"), Point("log", "in")),
    ]
    assert edges == original


def test_empty_edge_list_is_valid() -> None:
    assert not dsl.read_current_edges([])


def test_generated_ids_avoid_later_edge_and_point_ids() -> None:
    edges = [
        {"source": ["start", "out"], "target": [node_id, "in"]}
        for node_id in ("process", "audit", "log")
    ]
    first, second, third = dsl.read_current_edges(edges)
    later = {"id": first.id, "source": ["a", second.id], "target": ["b", third.id]}
    combined = [*edges, later]
    original = deepcopy(combined)

    *generated, supplied = dsl.read_current_edges(combined)

    assert supplied == Edge(first.id, Point("a", second.id), Point("b", third.id))
    assert len({edge.id for edge in generated}) == 3
    assert {edge.id for edge in generated}.isdisjoint({
        first.id,
        second.id,
        third.id,
        "out",
        "in",
    })
    assert [(edge.source, edge.target) for edge in generated] == [
        (Point("start", "out"), Point(node_id, "in"))
        for node_id in ("process", "audit", "log")
    ]
    assert combined == original


@pytest.mark.parametrize(
    ("field", "handle"),
    [
        ("sourceHandle", "out"),
        ("targetHandle", "in"),
        ("sourceHandle", None),
        ("targetHandle", "other"),
    ],
)
def test_current_edges_reject_even_matching_handles(field: str, handle: object) -> None:
    edge = {"source": ["start", "out"], "target": ["end", "in"], field: handle}

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges([edge], path="/graph/edges")

    assert error.value.path == f"/graph/edges/0/{field}"


def test_legacy_edge_with_both_handles_requires_separate_conversion() -> None:
    edge = {
        "source": "start",
        "sourceHandle": "out",
        "target": "end",
        "targetHandle": "in",
    }

    assert dsl.read_edge_points(edge) == (Point("start", "out"), Point("end", "in"))
    with pytest.raises(dsl.DslError):
        dsl.read_current_edges([edge])


@pytest.mark.parametrize("field", ["source", "target"])
@pytest.mark.parametrize(
    "invalid_endpoint",
    [
        "node",
        ("node", "id"),
        ["node"],
        ["node", ""],
        ["node", False],
        ["parent/node", "id"],
    ],
)
def test_current_endpoints_require_explicit_point_lists(
    field: str, invalid_endpoint: object
) -> None:
    edge = {
        "id": "link",
        "source": ["start", "out"],
        "target": ["end", "in"],
        field: invalid_endpoint,
    }

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges([edge], path="/edges")

    assert error.value.path == f"/edges/0/{field}"


@pytest.mark.parametrize("field", ["source", "target"])
def test_edge_id_cannot_supply_a_missing_point(field: str) -> None:
    edge = {"id": "link", "source": ["start", "out"], "target": ["end", "in"]}
    del edge[field]

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges([edge])

    assert error.value.path == f"/0/{field}"


@pytest.mark.parametrize("edge_id", ["", None, False, 1, "out", "in"])
def test_invalid_supplied_edge_ids_are_never_replaced(edge_id: object) -> None:
    edge = {"id": edge_id, "source": ["start", "out"], "target": ["end", "in"]}

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges([edge])

    assert error.value.path == "/0/id"


@pytest.mark.parametrize(
    ("first_id", "second_id", "index"),
    [("link", "link", 1), ("next", "link", 0), ("link", "in", 1)],
)
def test_edge_ids_must_be_unique_and_disjoint_from_all_points(
    first_id: str, second_id: str, index: int
) -> None:
    edges = [
        {"id": first_id, "source": ["start", "out"], "target": ["step", "in"]},
        {"id": second_id, "source": ["step", "next"], "target": ["end", "done"]},
    ]

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges(edges, path="/edges")

    assert error.value.path == f"/edges/{index}/id"


def test_one_node_cannot_have_two_different_input_points() -> None:
    first = {"source": ["a", "out"], "target": ["end", "in"]}
    second = {"source": ["b", "out"], "target": ["end", "other"]}

    for edges in ([first, second], [second, first]):
        with pytest.raises(dsl.DslError) as error:
            dsl.read_current_edges(edges, path="/edges")

        assert error.value.path == "/edges/1/target"


@pytest.mark.parametrize(("edges", "path"), [({}, "/edges"), ([None], "/edges/0")])
def test_invalid_edge_collections_report_the_offending_path(
    edges: object, path: str
) -> None:
    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges(edges, path="/edges")

    assert error.value.path == path
