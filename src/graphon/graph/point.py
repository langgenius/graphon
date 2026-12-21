from dataclasses import dataclass


def _validate_node_id(node_id: str) -> None:
    if not isinstance(node_id, str) or not node_id or "/" in node_id:
        msg = "node_id must be a non-empty string without '/'"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Point:
    """A connection point on a node within one graph."""

    node_id: str
    exit_id: str

    def __post_init__(self) -> None:
        _validate_node_id(self.node_id)
        if not isinstance(self.exit_id, str) or not self.exit_id:
            msg = "exit_id must be a non-empty string"
            raise ValueError(msg)
