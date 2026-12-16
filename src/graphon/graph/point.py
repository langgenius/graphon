from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Point:
    """A connection point on a node within one graph."""

    node_id: str
    exit_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.node_id, str) or not self.node_id or "/" in self.node_id:
            msg = "node_id must be a non-empty string without '/'"
            raise ValueError(msg)
        if not isinstance(self.exit_id, str) or not self.exit_id:
            msg = "exit_id must be a non-empty string"
            raise ValueError(msg)
