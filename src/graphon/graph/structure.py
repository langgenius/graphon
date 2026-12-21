import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from .ids import validate_local_node_id
from .point import Point


@dataclass(frozen=True, slots=True, eq=False)
class Node:
    """A local node declaration independent of its implementation."""

    node_id: str
    type_key: str
    configuration: Mapping[str, object]
    version: str = ""
    ref_graph_id: str = ""
    points: Sequence[Point] = ()
    __hash__ = None

    def __post_init__(self) -> None:
        validate_local_node_id(self.node_id)
        if not isinstance(self.type_key, str) or not self.type_key:
            msg = "type_key must be a non-empty string"
            raise ValueError(msg)
        if not isinstance(self.version, str):
            msg = "version must be a string"
            raise TypeError(msg)
        if not isinstance(self.ref_graph_id, str):
            msg = "ref_graph_id must be a string"
            raise TypeError(msg)
        if not isinstance(self.configuration, Mapping):
            msg = "configuration must be a mapping"
            raise TypeError(msg)
        object.__setattr__(
            self, "configuration", _freeze_configuration(self.configuration)
        )

        points = tuple(self.points)
        point_ids: set[str] = set()
        for point in points:
            if not isinstance(point, Point):
                msg = "Node points must be Point values"
                raise TypeError(msg)
            if point.node_id != self.node_id:
                msg = f"Expected a point on node {self.node_id!r}, got {point!r}"
                raise ValueError(msg)
            if point.exit_id in point_ids:
                msg = f"Duplicate point ID {point.exit_id!r} on node {self.node_id!r}"
                raise ValueError(msg)
            point_ids.add(point.exit_id)
        object.__setattr__(self, "points", points)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Node):
            return NotImplemented
        return (
            self.node_id == other.node_id
            and self.type_key == other.type_key
            and self.version == other.version
            and self.ref_graph_id == other.ref_graph_id
            and self.points == other.points
            and _same_configuration(self.configuration, other.configuration)
        )


def _freeze_configuration(value: object) -> object:
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            msg = "Configuration keys must be strings"
            raise TypeError(msg)
        return MappingProxyType({
            key: _freeze_configuration(item) for key, item in value.items()
        })
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_configuration(item) for item in value)
    if isinstance(value, float) and math.isnan(value):
        msg = "Node configuration cannot contain NaN"
        raise ValueError(msg)
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    msg = f"Unsupported configuration value of type {type(value).__name__}"
    raise TypeError(msg)


def _same_configuration(left: object, right: object) -> bool:
    """Compare settings without treating a boolean as an equal number."""
    if isinstance(left, Mapping) and isinstance(right, Mapping):
        return left.keys() == right.keys() and all(
            _same_configuration(left[key], right[key]) for key in left
        )
    if isinstance(left, tuple) and isinstance(right, tuple):
        return len(left) == len(right) and all(map(_same_configuration, left, right))
    return type(left) is type(right) and left == right


@dataclass(frozen=True, slots=True)
class Edge:
    """A directed connection between two points in one graph."""

    id: str
    source: Point
    target: Point

    def __post_init__(self) -> None:
        if not isinstance(self.id, str) or not self.id:
            msg = "Edge ID must be a non-empty string"
            raise ValueError(msg)
        for name, point in (("source", self.source), ("target", self.target)):
            if not isinstance(point, Point):
                msg = f"Edge {name} must be a Point"
                raise TypeError(msg)
            if self.id == point.exit_id:
                msg = f"Edge ID {self.id!r} matches its {name} point ID"
                raise ValueError(msg)


def validate_edges(edges: Iterable[Edge]) -> None:
    """Check edge IDs and incoming points across all edges of one graph."""
    edge_ids: set[str] = set()
    point_ids: set[str] = set()
    targets: dict[str, Point] = {}

    for edge in edges:
        if edge.id in edge_ids:
            msg = f"Duplicate edge ID {edge.id!r}"
            raise ValueError(msg)
        edge_ids.add(edge.id)
        point_ids.update((edge.source.exit_id, edge.target.exit_id))

        target = edge.target
        if targets.setdefault(target.node_id, target) != target:
            msg = f"Node {target.node_id!r} has multiple target points"
            raise ValueError(msg)

    if conflicts := edge_ids & point_ids:
        msg = f"Edge ID {min(conflicts)!r} matches a point ID on another edge"
        raise ValueError(msg)
