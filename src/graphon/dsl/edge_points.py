from collections.abc import Mapping

from graphon.graph import Point

from .errors import DslError


def read_edge_points(
    edge: Mapping[str, object], *, path: str = ""
) -> tuple[Point, Point]:
    """Read the source and target of one DSL edge before path selection."""
    source = _read_point(edge, "source", path)
    target = _read_point(edge, "target", path)
    if isinstance(edge["source"], str) != isinstance(edge["target"], str):
        msg = "Use pairs at both ends of the edge or two node IDs with handles."
        raise _endpoint_error(msg, path=path)
    return source, target


def _read_point(edge: Mapping[str, object], field: str, path: str) -> Point:
    handle_field = f"{field}Handle"
    match edge.get(field):
        case list([node_id, point_id]):
            if handle_field in edge and edge[handle_field] != point_id:
                msg = f"Edge {handle_field} conflicts with the {field} point ID."
                raise _endpoint_error(msg, path=f"{path}/{handle_field}")
        case str() as node_id:
            point_id = edge.get(handle_field)
            if not isinstance(point_id, str) or not point_id:
                msg = f"Edge {handle_field} must be a non-empty string."
                raise _endpoint_error(msg, path=f"{path}/{handle_field}")
        case _:
            msg = f"Edge {field} must be a [node_id, point_id] pair or a node ID."
            raise _endpoint_error(msg, path=f"{path}/{field}")

    try:
        return Point(node_id, point_id)
    except ValueError as error:
        msg = f"Edge {field} {error}."
        raise _endpoint_error(msg, path=f"{path}/{field}") from error


def _endpoint_error(message: str, *, path: str) -> DslError:
    return DslError(message, code="graph.invalid_edge_endpoint", path=path)
