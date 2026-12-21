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


def test_explicit_cases_take_precedence_over_legacy_conditions() -> None:
    data = {"cases": [{"case_id": "fast"}, {"case_id": "review"}], "conditions": []}
    edges = [
        _edge("route", "fast", "ship"),
        _edge("route", "review", "audit"),
        _edge("route", "false", "skip"),
        _edge("other", "fast", "ship"),
    ]

    dsl.validate_if_else_routes("route", data, edges)


@pytest.mark.parametrize(
    ("used_exit_id", "missing_exit_id"), [("true", "false"), ("false", "true")]
)
def test_only_outgoing_edges_of_the_selected_node_can_cover_an_exit(
    used_exit_id: str, missing_exit_id: str
) -> None:
    incoming_points = dsl.read_edge_points({
        "source": ["other", missing_exit_id],
        "target": ["route", missing_exit_id],
    })
    edges = [
        _edge("route", used_exit_id, "price"),
        _edge("route", used_exit_id, "tax"),
        Edge("to-route", *incoming_points),
    ]

    with pytest.raises(dsl.DslError, match=missing_exit_id) as error:
        dsl.validate_if_else_routes("route", {"cases": [{"case_id": "true"}]}, edges)

    assert error.value.code == "graph.missing_if_else_route"


def test_every_named_case_needs_an_edge_even_with_the_right_edge_count() -> None:
    data = {"cases": [{"case_id": "fast"}, {"case_id": "review"}]}
    edges = [
        _edge("route", "fast", "price"),
        _edge("route", "fast", "tax"),
        _edge("route", "false", "skip"),
    ]

    with pytest.raises(dsl.DslError, match="review") as error:
        dsl.validate_if_else_routes("route", data, edges, path="/nodes/2")

    assert error.value.code == "graph.missing_if_else_route"
    assert error.value.path == "/nodes/2/data/cases/1/case_id"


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
    edges = [_edge("route", "fast", "ship"), _edge("route", "false", "skip")]

    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes("route", data, edges, path="/nodes/2")

    assert error.value.code == "graph.invalid_if_else_case"
    assert error.value.path == "/nodes/2/data/cases/1/case_id"


def test_invalid_case_list_cannot_fall_back_to_legacy_conditions() -> None:
    edges = [_edge("route", "true", "ship"), _edge("route", "false", "skip")]

    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes("route", {"cases": {}, "conditions": []}, edges)

    assert error.value.path == "/data/cases"


@pytest.mark.parametrize("node_id", ["", None, 1, "outer/route"])
def test_invalid_node_id_identifies_the_node(node_id: Any) -> None:
    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes(node_id, {"conditions": []}, [], path="/nodes/2")

    assert error.value.path == "/nodes/2/id"


def test_legacy_conditions_need_true_unless_cases_are_explicitly_empty() -> None:
    fallback = _edge("route", "false", "skip")
    dsl.validate_if_else_routes(
        "route", {"conditions": []}, [_edge("route", "true", "price"), fallback]
    )
    dsl.validate_if_else_routes("route", {"cases": [], "conditions": []}, [fallback])

    with pytest.raises(dsl.DslError, match="true"):
        dsl.validate_if_else_routes("route", {"conditions": []}, [fallback])


def test_configured_failure_route_cannot_replace_the_fallback() -> None:
    data = {"cases": [{"case_id": "fast"}], "error_strategy": "fail-branch"}
    edges = [_edge("route", "fast", "ship"), _edge("route", "fail-branch", "recover")]
    dsl.validate_if_else_routes(
        "route", data, [*edges, _edge("route", "false", "skip")]
    )

    with pytest.raises(dsl.DslError, match="false"):
        dsl.validate_if_else_routes("route", data, edges)


def test_a_case_cannot_claim_the_configured_failure_route() -> None:
    data = {"cases": [{"case_id": "fail-branch"}], "error_strategy": "fail-branch"}
    edges = [_edge("route", "fail-branch", "recover"), _edge("route", "false", "skip")]

    with pytest.raises(dsl.DslError) as error:
        dsl.validate_if_else_routes("route", data, edges)

    assert error.value.code == "graph.invalid_if_else_case"
    assert error.value.path == "/data/cases/0/case_id"
