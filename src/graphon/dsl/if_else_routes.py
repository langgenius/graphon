from collections.abc import Iterable, Mapping

from graphon.enums import ErrorStrategy, FailBranchSourceHandle
from graphon.graph import Point
from graphon.graph.structure import Edge

from .errors import DslError


def validate_if_else_routes(
    node_id: str,
    data: Mapping[str, object],
    edges: Iterable[Edge],
    *,
    path: str = "",
) -> None:
    """Check the case and fallback routes of one IF-ELSE node in a local graph."""
    failure_exit_id = (
        FailBranchSourceHandle.FAILED
        if data.get("error_strategy") == ErrorStrategy.FAIL_BRANCH
        else ""
    )
    route_paths = _read_declared_routes(
        node_id, data.get("cases"), failure_exit_id, path
    )
    covered_routes: set[Point] = set()
    for edge in edges:
        source = edge.source
        if source.node_id != node_id or source.exit_id == failure_exit_id:
            continue
        if source not in route_paths:
            msg = (
                f"Edge {edge.id!r} uses undeclared IF-ELSE route "
                f"{source.exit_id!r} on node {node_id!r}."
            )
            raise DslError(
                msg,
                code="graph.undeclared_if_else_route",
                path=path,
                details={"edge_id": edge.id},
            )
        covered_routes.add(source)

    for point, route_path in route_paths.items():
        if point not in covered_routes:
            msg = (
                f"IF-ELSE route {point.exit_id!r} on node {node_id!r} "
                "has no outgoing edge."
            )
            raise DslError(msg, code="graph.missing_if_else_route", path=route_path)


def _read_declared_routes(
    node_id: str, cases: object, failure_exit_id: str, path: str
) -> dict[Point, str]:
    try:
        fallback = Point(node_id, "false")
    except ValueError as error:
        raise DslError(
            str(error), code="graph.invalid_node_id", path=f"{path}/id"
        ) from error

    route_paths = {fallback: path}
    if cases is None:
        route_paths[Point(node_id, "true")] = f"{path}/data/conditions"
        return route_paths

    cases_path = f"{path}/data/cases"
    if not isinstance(cases, list):
        msg = "IF-ELSE cases must be a list."
        raise DslError(msg, code="graph.invalid_if_else_case", path=cases_path)

    for index, case in enumerate(cases):
        case_id_path = f"{cases_path}/{index}/case_id"
        case_id = case.get("case_id") if isinstance(case, Mapping) else None
        if not isinstance(case_id, str) or not case_id:
            msg = "IF-ELSE case_id must be a non-empty string."
            raise DslError(msg, code="graph.invalid_if_else_case", path=case_id_path)
        point = Point(node_id, case_id)
        if point in route_paths or case_id == failure_exit_id:
            msg = f"IF-ELSE exit {case_id!r} is already in use."
            raise DslError(msg, code="graph.invalid_if_else_case", path=case_id_path)
        route_paths[point] = case_id_path
    return route_paths
