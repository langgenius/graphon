from copy import deepcopy
from uuid import UUID

import pytest

from graphon import dsl
from graphon.graph import Point
from graphon.graph.structure import Edge

ROUTE_ID = "1e95b437-0a4f-4f03-8b87-4d064c6df770"
PROCESS_ID = "cbef9731-5d98-49f4-9e14-a664852416fb"
AUDIT_ID = "7135745a-829c-40ed-a736-da06a5979c39"
LOG_ID = "720a01dc-d558-4cb1-b755-83ca15de81d3"
END_ID = "1bed43a2-c3eb-4b3f-97ee-7385cf73f76b"


def test_current_edges_preserve_shared_points_and_opaque_ids() -> None:
    edges = [
        {"id": "a", "source": [ROUTE_ID, "false"], "target": [PROCESS_ID, "in"]},
        {"id": "b", "source": [ROUTE_ID, "true"], "target": [PROCESS_ID, "in"]},
        {"id": "c", "source": [ROUTE_ID, "false"], "target": [AUDIT_ID, " IN/1 "]},
        {"id": " d ", "source": [ROUTE_ID, "fail-branch"], "target": [LOG_ID, "in"]},
    ]
    original = deepcopy(edges)
    shared_exit = Point(ROUTE_ID, "false")
    shared_input = Point(PROCESS_ID, "in")

    assert list(dsl.read_current_edges(edges)) == [
        Edge("a", shared_exit, shared_input),
        Edge("b", Point(ROUTE_ID, "true"), shared_input),
        Edge("c", shared_exit, Point(AUDIT_ID, " IN/1 ")),
        Edge(" d ", Point(ROUTE_ID, "fail-branch"), Point(LOG_ID, "in")),
    ]
    assert edges == original


def test_empty_edge_list_is_valid() -> None:
    assert not dsl.read_current_edges([])


def test_generated_ids_avoid_later_edge_and_point_ids() -> None:
    edges = [
        {"source": [ROUTE_ID, "out"], "target": [node_id, "in"]}
        for node_id in (PROCESS_ID, AUDIT_ID, LOG_ID)
    ]
    first, second, third = dsl.read_current_edges(edges)
    later_edge = {
        "id": first.id,
        "source": [PROCESS_ID, second.id],
        "target": [END_ID, third.id],
    }
    combined = [*edges, later_edge]
    original = deepcopy(combined)

    *generated, supplied = dsl.read_current_edges(combined)

    assert supplied == Edge(
        first.id, Point(PROCESS_ID, second.id), Point(END_ID, third.id)
    )
    assert len({edge.id for edge in generated}) == 3
    assert {edge.id for edge in generated}.isdisjoint({
        first.id,
        second.id,
        third.id,
        "out",
        "in",
    })
    assert [(edge.source, edge.target) for edge in generated] == [
        (Point(ROUTE_ID, "out"), Point(node_id, "in"))
        for node_id in (PROCESS_ID, AUDIT_ID, LOG_ID)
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
    edge = {"source": [ROUTE_ID, "out"], "target": [END_ID, "in"], field: handle}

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
    "node_id",
    [
        None,
        123,
        UUID(ROUTE_ID),
        "",
        "123",
        "reactflow__node-123",
        "1e95b437-0a4f-4f03-8b87-4d064c6df77z",
        ROUTE_ID.upper(),
        ROUTE_ID.replace("-", ""),
        f"{{{ROUTE_ID}}}",
        "1e95b437-0a4f-1f03-8b87-4d064c6df770",
        "1e95b437-0a4f-4f03-cb87-4d064c6df770",
    ],
)
def test_current_node_ids_must_be_canonical_uuid4_strings(
    field: str, node_id: object
) -> None:
    valid_edge = {"source": [ROUTE_ID, "out"], "target": [PROCESS_ID, "in"]}
    invalid_edge = {"source": [PROCESS_ID, "next"], "target": [END_ID, "in"]}
    invalid_edge[field] = [node_id, "in" if field == "target" else "next"]
    edges = [valid_edge, invalid_edge]
    original = deepcopy(edges)

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges(edges, path="/edges")

    assert error.value.code == "graph.invalid_edge_endpoint"
    assert error.value.path == f"/edges/1/{field}"
    assert edges == original


@pytest.mark.parametrize("field", ["source", "target"])
@pytest.mark.parametrize(
    "invalid_endpoint",
    [
        AUDIT_ID,
        (AUDIT_ID, "id"),
        [AUDIT_ID],
        [AUDIT_ID, ""],
        [AUDIT_ID, False],
        ["parent/node", "id"],
    ],
)
def test_current_endpoints_require_explicit_point_lists(
    field: str, invalid_endpoint: object
) -> None:
    edge = {
        "id": "link",
        "source": [ROUTE_ID, "out"],
        "target": [END_ID, "in"],
        field: invalid_endpoint,
    }

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges([edge], path="/edges")

    assert error.value.path == f"/edges/0/{field}"


@pytest.mark.parametrize("field", ["source", "target"])
def test_edge_id_cannot_supply_a_missing_point(field: str) -> None:
    edge = {"id": "link", "source": [ROUTE_ID, "out"], "target": [END_ID, "in"]}
    del edge[field]

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges([edge])

    assert error.value.path == f"/0/{field}"


@pytest.mark.parametrize("edge_id", ["", None, False, 1, "out", "in"])
def test_invalid_supplied_edge_ids_are_never_replaced(edge_id: object) -> None:
    edge = {"id": edge_id, "source": [ROUTE_ID, "out"], "target": [END_ID, "in"]}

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
        {"id": first_id, "source": [ROUTE_ID, "out"], "target": [PROCESS_ID, "in"]},
        {"id": second_id, "source": [PROCESS_ID, "next"], "target": [END_ID, "done"]},
    ]

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges(edges, path="/edges")

    assert error.value.path == f"/edges/{index}/id"


def test_multiple_collisions_report_the_same_id_in_the_message_and_path() -> None:
    edges = [
        {
            "id": "step-output",
            "source": [ROUTE_ID, "route-output"],
            "target": [PROCESS_ID, "in"],
        },
        {
            "id": "route-output",
            "source": [PROCESS_ID, "step-output"],
            "target": [END_ID, "in"],
        },
    ]

    with pytest.raises(dsl.DslError) as error:
        dsl.read_current_edges(edges, path="/edges")

    edge_id_by_path = {"/edges/0/id": "step-output", "/edges/1/id": "route-output"}
    assert error.value.path in edge_id_by_path
    assert edge_id_by_path[error.value.path] in str(error.value)


def test_one_node_cannot_have_two_different_input_points() -> None:
    first = {"source": [PROCESS_ID, "out"], "target": [END_ID, "in"]}
    second = {"source": [AUDIT_ID, "out"], "target": [END_ID, "other"]}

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
