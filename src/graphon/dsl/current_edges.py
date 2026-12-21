from collections.abc import Iterator, Mapping
from itertools import count

from graphon.graph import Point
from graphon.graph.structure import Edge, validate_edges

from .edge_points import read_edge_points
from .errors import DslError


def read_current_edges(edges: object, *, path: str = "") -> tuple[Edge, ...]:
    """Read one graph's current-format edges without converting legacy handles."""
    if not isinstance(edges, list):
        msg = "Graph edges must be a list."
        raise DslError(msg, code="graph.invalid_edges", path=path)

    edge_fields = [
        _read_edge_fields(edge, f"{path}/{index}") for index, edge in enumerate(edges)
    ]
    point_ids = {
        point.exit_id for _, source, target in edge_fields for point in (source, target)
    }
    free_ids = _generate_edge_ids(
        point_ids | {edge_id for edge_id, _, _ in edge_fields}
    )
    parsed_edges: list[Edge] = []
    for index, (edge_id, source, target) in enumerate(edge_fields):
        try:
            parsed_edges.append(Edge(edge_id or next(free_ids), source, target))
        except ValueError as error:
            raise DslError(
                str(error), code="graph.invalid_edge_id", path=f"{path}/{index}/id"
            ) from error

    try:
        validate_edges(parsed_edges)
    except ValueError as error:
        raise _locate_edge_error(str(error), parsed_edges, point_ids, path) from error
    return tuple(parsed_edges)


def _read_edge_fields(edge: object, path: str) -> tuple[str, Point, Point]:
    if not isinstance(edge, Mapping):
        msg = "Graph edge must be a mapping."
        raise DslError(msg, code="graph.invalid_edge", path=path)

    for field in ("source", "target"):
        handle_field = f"{field}Handle"
        if handle_field in edge:
            msg = f"Current edges cannot include {handle_field}."
            raise DslError(
                msg, code="graph.invalid_edge_endpoint", path=f"{path}/{handle_field}"
            )
        match edge.get(field):
            case list([_, _]):
                continue
        msg = f"Edge {field} must be a [node_id, exit_id] pair."
        raise DslError(msg, code="graph.invalid_edge_endpoint", path=f"{path}/{field}")

    source, target = read_edge_points(edge, path=path)
    if "id" not in edge:
        return "", source, target
    edge_id = edge["id"]
    if not isinstance(edge_id, str) or not edge_id:
        msg = "Edge ID must be a non-empty string."
        raise DslError(msg, code="graph.invalid_edge_id", path=f"{path}/id")
    return edge_id, source, target


def _generate_edge_ids(reserved_ids: set[str]) -> Iterator[str]:
    for number in count(1):
        edge_id = f"edge-{number}"
        if edge_id not in reserved_ids:
            yield edge_id


def _locate_edge_error(
    message: str, edges: list[Edge], point_ids: set[str], path: str
) -> DslError:
    # Graph errors identify values, so locate the offending DSL field only on failure.
    index_by_edge_id: dict[str, int] = {}
    targets: dict[str, Point] = {}
    for index, edge in enumerate(edges):
        if edge.id in index_by_edge_id:
            return DslError(
                message, code="graph.duplicate_edge_id", path=f"{path}/{index}/id"
            )
        index_by_edge_id[edge.id] = index
        target = edge.target
        if targets.setdefault(target.node_id, target) != target:
            return DslError(
                message,
                code="graph.invalid_edge_endpoint",
                path=f"{path}/{index}/target",
            )

    if conflicts := index_by_edge_id.keys() & point_ids:
        index = index_by_edge_id[min(conflicts)]
        return DslError(
            message, code="graph.invalid_edge_id", path=f"{path}/{index}/id"
        )
    return DslError(message, code="graph.invalid_edges", path=path)
