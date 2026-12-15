from __future__ import annotations

import json
from collections.abc import Sequence
from itertools import starmap
from typing import Any

import yaml


def node_config(node_id: str, node_type: str, **data: Any) -> dict[str, Any]:
    return {"id": node_id, "data": {"type": node_type, **data}}


def dsl_with_start(nodes: list[dict[str, Any]], edges: list[tuple[str, str]]) -> str:
    return json.dumps({
        "kind": "graph",
        "graph": {
            "nodes": [start_node(), *nodes],
            "edges": list(starmap(edge_config, edges)),
        },
    })


def start_node() -> dict[str, Any]:
    return node_config("start", "start", variables=[])


def end_node(outputs: list[dict[str, Any]]) -> dict[str, Any]:
    return node_config("end", "end", outputs=outputs)


def edge_config(
    source: str, target: str, *, edge_id: str | None = None
) -> dict[str, str]:
    edge = {"source": source, "target": target}
    if edge_id is not None:
        edge["id"] = edge_id
    return edge


def graph_dsl(
    *,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    dependencies: Sequence[dict[str, Any]] = (),
) -> str:
    return yaml.safe_dump({
        "kind": "graph",
        "dependencies": list(dependencies),
        "graph": {
            "nodes": nodes,
            "edges": edges,
        },
    })
