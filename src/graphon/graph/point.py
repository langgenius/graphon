from dataclasses import dataclass

from .ids import validate_local_node_id


@dataclass(frozen=True, slots=True)
class Point:
    """A connection point on a node within one graph."""

    node_id: str
    exit_id: str

    def __post_init__(self) -> None:
        validate_local_node_id(self.node_id)
        if not isinstance(self.exit_id, str) or not self.exit_id:
            msg = "exit_id must be a non-empty string"
            raise ValueError(msg)
