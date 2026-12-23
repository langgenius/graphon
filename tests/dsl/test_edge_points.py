from copy import deepcopy

import pytest

from graphon import dsl
from graphon.graph import Point


@pytest.mark.parametrize(
    "edge",
    [
        {"source": ["route", "fast"], "target": ["process", "in"]},
        {
            "id": "connection",
            "source": "route",
            "sourceHandle": "fast",
            "target": "process",
            "targetHandle": "in",
        },
    ],
)
def test_read_edge_points_preserves_both_forms(edge: dict[str, object]) -> None:
    original = deepcopy(edge)

    assert dsl.read_edge_points(edge) == (
        Point("route", "fast"),
        Point("process", "in"),
    )
    assert edge == original


def test_edges_can_share_a_point_with_its_exact_id() -> None:
    edges = [
        {
            "source": ["process", " Next/1 "],
            "sourceHandle": " Next/1 ",
            "target": ["notify", " Inbox/2 "],
        },
        {
            "source": "process",
            "sourceHandle": " Next/1 ",
            "target": " Log ",
            "targetHandle": " Inbox/2 ",
        },
    ]

    assert [dsl.read_edge_points(edge) for edge in edges] == [
        (Point("process", " Next/1 "), Point("notify", " Inbox/2 ")),
        (Point("process", " Next/1 "), Point(" Log ", " Inbox/2 ")),
    ]


@pytest.mark.parametrize("field", ["source", "target"])
@pytest.mark.parametrize(
    "invalid_pair",
    [
        None,
        1,
        {"node_id": "route", "point_id": "fast"},
        ["route"],
        ["route", "fast", "extra"],
        ["parent/route", "fast"],
        ["", "fast"],
        [None, "fast"],
        [1, "fast"],
        ["route", ""],
        ["route", None],
        ["route", False],
    ],
)
def test_invalid_pair_identifies_the_endpoint(field: str, invalid_pair: object) -> None:
    edge: dict[str, object] = {"source": ["route", "fast"], "target": ["process", "in"]}
    edge[field] = invalid_pair

    with pytest.raises(dsl.DslError) as error:
        dsl.read_edge_points(edge, path="/workflow/graph/edges/3")

    assert error.value.code == "graph.invalid_edge_endpoint"
    assert error.value.path == f"/workflow/graph/edges/3/{field}"


@pytest.mark.parametrize(
    ("edge", "field"),
    [
        ({"target": ["process", "in"]}, "source"),
        ({"id": "in", "source": ["route", "fast"]}, "target"),
        (
            {"source": "route", "target": "process", "targetHandle": "in"},
            "sourceHandle",
        ),
        (
            {
                "id": "in",
                "source": "route",
                "sourceHandle": "fast",
                "target": "process",
            },
            "targetHandle",
        ),
    ],
)
def test_missing_points_are_never_filled_in(
    edge: dict[str, object], field: str
) -> None:
    original = deepcopy(edge)

    with pytest.raises(dsl.DslError) as error:
        dsl.read_edge_points(edge)

    assert error.value.path == f"/{field}"
    assert edge == original


@pytest.mark.parametrize(
    ("field", "invalid_id"),
    [
        ("source", "parent/route"),
        ("target", "parent/process"),
        ("source", None),
        ("target", ""),
        ("source", 1),
        ("sourceHandle", None),
        ("sourceHandle", ""),
        ("sourceHandle", False),
        ("targetHandle", None),
        ("targetHandle", ""),
        ("targetHandle", 1),
    ],
)
def test_invalid_legacy_ids_identify_the_field(field: str, invalid_id: object) -> None:
    edge: dict[str, object] = {
        "source": "route",
        "sourceHandle": "fast",
        "target": "process",
        "targetHandle": "in",
    }
    edge[field] = invalid_id

    with pytest.raises(dsl.DslError) as error:
        dsl.read_edge_points(edge)

    assert error.value.path == f"/{field}"


@pytest.mark.parametrize(
    ("field", "handle"),
    [("sourceHandle", "Fast"), ("targetHandle", "in "), ("targetHandle", None)],
)
def test_handles_must_agree_with_explicit_points(field: str, handle: object) -> None:
    edge = {"source": ["route", "fast"], "target": ["process", "in"], field: handle}

    with pytest.raises(dsl.DslError) as error:
        dsl.read_edge_points(edge)

    assert error.value.path == f"/{field}"


def test_both_endpoints_must_use_the_same_form() -> None:
    edge = {"source": ["route", "fast"], "target": "process", "targetHandle": "in"}

    with pytest.raises(dsl.DslError):
        dsl.read_edge_points(edge)
