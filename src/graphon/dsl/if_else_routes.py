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
    """Check one IF-ELSE node's declarations and the routes its outgoing edges use."""
    failure_exit_id = (
        FailBranchSourceHandle.FAILED
        if data.get("error_strategy") == ErrorStrategy.FAIL_BRANCH
        else ""
    )
    declared_routes = _read_declared_routes(
        node_id, data.get("cases"), failure_exit_id, path
    )
    for edge in edges:
        source = edge.source
        if source.node_id != node_id or source.exit_id == failure_exit_id:
            continue
        if source not in declared_routes:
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


def _read_declared_routes(
    node_id: str, cases: object, failure_exit_id: str, path: str
) -> set[Point]:
    try:
        fallback = Point(node_id, "false")
    except ValueError as error:
        raise DslError(
            str(error), code="graph.invalid_node_id", path=f"{path}/id"
        ) from error

    if cases is None:
        return {fallback, Point(node_id, "true")}

    cases_path = f"{path}/data/cases"
    if not isinstance(cases, list):
        msg = "IF-ELSE cases must be a list."
        raise DslError(msg, code="graph.invalid_if_else_case", path=cases_path)

    declared_routes = {fallback}
    for index, case in enumerate(cases):
        case_id_path = f"{cases_path}/{index}/case_id"
        case_id = case.get("case_id") if isinstance(case, Mapping) else None
        if not isinstance(case_id, str) or not case_id:
            msg = "IF-ELSE case_id must be a non-empty string."
            raise DslError(msg, code="graph.invalid_if_else_case", path=case_id_path)
        point = Point(node_id, case_id)
        if point in declared_routes or case_id == failure_exit_id:
            msg = f"IF-ELSE exit {case_id!r} is already in use."
            raise DslError(msg, code="graph.invalid_if_else_case", path=case_id_path)
        declared_routes.add(point)
    return declared_routes
