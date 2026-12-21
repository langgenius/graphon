from typing import Any

import pytest

from graphon import dsl
from graphon.graph.structure import Edge


def _edge(source: str, exit_id: str, target: str) -> Edge:
    points = dsl.read_edge_points({
        "source": [source, exit_id],
        "target": [target, "in"],
    })
    return Edge(f"{source}-{exit_id}-{target}", *points)


def test_one_case_can_start_two_calculations_that_join_at_the_same_input() -> None:
    edges = [
        _edge("route", "true", "price"),
        _edge("route", "true", "tax"),
        _edge("route", "false", "skip"),
        _edge("price", "out", "total"),
        _edge("tax", "out", "total"),
    ]

    dsl.validate_if_else_routes("route", {"cases": [{"case_id": "true"}]}, edges)


@pytest.mark.parametrize(
    "data",
    [{"cases": [{"case_id": "true"}]}, {"conditions": []}],
    ids=["explicit", "legacy"],
)
@pytest.mark.parametrize(
    "connected_exit_ids",
    [("true",), ("false",), ()],
    ids=["true-only", "false-only", "neither"],
)
def test_if_else_routes_can_end_without_successors(
    data: dict[str, object], connected_exit_ids: tuple[str, ...]
) -> None:
    edges = [_edge("route", exit_id, "next") for exit_id in connected_exit_ids]

    dsl.validate_if_else_routes("route", data, edges)


def test_other_nodes_can_reuse_an_unconnected_case_id() -> None:
    data = {"cases": [{"case_id": "fast"}, {"case_id": "review"}]}
    edges = [
        _edge("route", "review", "audit"),
        _edge("route", "false", "skip"),
        _edge("other", "fast", "ship"),
        _edge("other", "out", "route"),
    ]

    dsl.validate_if_else_routes("route", data, edges)


@pytest.mark.parametrize("exit_id", ["other", "fail-branch"])
def test_undeclared_route_identifies_the_edge(exit_id: str) -> None:
    edges = [
        _edge("route", "true", "price"),
        _edge("route", "false", "skip"),
        _edge("route", exit_id, "audit"),
    ]

    with pytest.raises(dsl.DslError, match=exit_id) as error:
        dsl.validate_if_else_routes("route", {"conditions": []}, edges, path="/nodes/2")

    assert error.value.code == "graph.undeclared_if_else_route"
    assert error.value.path == "/nodes/2"
    assert error.value.details["edge_id"] == edges[2].id


@pytest.mark.parametrize(
    "case",
    [
        {},
        {"case_id": ""},
        {"case_id": None},
        {"case_id": True},
        {"case_id": 1},
        {"case_id": "false"},
        {"case_id": "fast"},
        "fast",
    ],
)
def test_invalid_reserved_or_repeated_case_ids_identify_the_declaration(
    case: object,
) -> None:
    data = {"cases": [{"case_id": "fast"}, case]}

    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes("route", data, [], path="/nodes/2")

    assert error.value.code == "graph.invalid_if_else_case"
    assert error.value.path == "/nodes/2/data/cases/1/case_id"


def test_invalid_case_list_cannot_fall_back_to_legacy_conditions() -> None:
    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes("route", {"cases": {}, "conditions": []}, [])

    assert error.value.path == "/data/cases"


@pytest.mark.parametrize("node_id", ["", None, 1, "outer/route"])
def test_invalid_node_id_identifies_the_node(node_id: Any) -> None:
    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes(node_id, {"conditions": []}, [], path="/nodes/2")

    assert error.value.path == "/nodes/2/id"


@pytest.mark.parametrize("cases", [[], [{"case_id": "fast"}]])
def test_explicit_cases_replace_the_legacy_true_route(
    cases: list[dict[str, str]],
) -> None:
    data = {"cases": cases, "conditions": []}
    dsl.validate_if_else_routes("route", data, [_edge("route", "false", "skip")])

    with pytest.raises(dsl.DslError, match="true") as error:
        dsl.validate_if_else_routes("route", data, [_edge("route", "true", "ship")])

    assert error.value.code == "graph.undeclared_if_else_route"


def test_configured_failure_route_can_be_the_only_connected_exit() -> None:
    data = {"cases": [{"case_id": "fast"}], "error_strategy": "fail-branch"}
    failure_edge = _edge("route", "fail-branch", "recover")

    dsl.validate_if_else_routes("route", data, [failure_edge])

    with pytest.raises(dsl.DslError, match="unknown"):
        dsl.validate_if_else_routes(
            "route", data, [failure_edge, _edge("route", "unknown", "ship")]
        )


def test_a_case_cannot_claim_the_configured_failure_route() -> None:
    data = {"cases": [{"case_id": "fail-branch"}], "error_strategy": "fail-branch"}

    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes("route", data, [])

    assert error.value.code == "graph.invalid_if_else_case"
    assert error.value.path == "/data/cases/0/case_id"
