from collections.abc import Iterable
from dataclasses import dataclass
from typing import Self
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .point import Point

_NODE_UUID_VERSION = 4


class Node(BaseModel):
    """An editable node whose identity survives changes to its definition."""

    model_config = ConfigDict(extra="forbid", strict=True, validate_assignment=True)
    __hash__ = None

    id: str = Field(frozen=True)
    type: str = Field(min_length=1)
    configuration: dict[str, object] = Field(default_factory=dict)
    version: str = ""
    ref_graph_id: str = ""

    @classmethod
    def create(cls, node_type: str) -> Self:
        """Allocate a new identity only when authoring a node."""
        return cls(id=str(uuid4()), type=node_type)

    @field_validator("id")
    @classmethod
    def validate_id(cls, value: str) -> str:
        node_id = UUID(value)
        if node_id.version != _NODE_UUID_VERSION or str(node_id) != value:
            msg = "Node ID must be a canonical UUIDv4"
            raise ValueError(msg)
        return value

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Node):
            return NotImplemented
        return self.id == other.id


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
