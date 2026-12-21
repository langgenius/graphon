def validate_local_node_id(node_id: str) -> None:
    if not isinstance(node_id, str) or not node_id or "/" in node_id:
        msg = "node_id must be a non-empty string without '/'"
        raise ValueError(msg)
