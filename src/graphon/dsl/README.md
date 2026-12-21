<!-- knowledge
last_checked: "2026-12-21T05:27:27Z"
-->
# DSL

## Edge points

[`read_edge_points`](edge_points.py) reads one edge mapping and returns its
source and target [points](../graph/README.md#connection-points) in order.
Use either two `[node_id, exit_id]` lists or two node IDs with both handles.
Any handle supplied alongside a list must match that list's `exit_id` exactly.

```python
from graphon.dsl import read_edge_points
from graphon.graph import Point

edge = {"source": ["route", "fast"], "target": ["process", "in"]}
legacy = {
    "source": "route",
    "sourceHandle": "fast",
    "target": "process",
    "targetHandle": "in",
}
assert read_edge_points(edge) == read_edge_points(legacy)
assert read_edge_points(edge) == (Point("route", "fast"), Point("process", "in"))
```

When migrating legacy edges, editors must use the saved connections to fill
in missing handles and resolve conflicts. Reuse the same ID for edges sharing
a point and keep distinct routes separate. Persist both points before calling
the reader. An edge ID alone cannot identify either point.

Read every edge before selecting paths, including edges that may later be
excluded. Pass `path="/workflow/graph/edges/3"` to locate an invalid field
in [`DslError.path`](errors.py). The reader
[preserves IDs and the input mapping](../../../tests/dsl/test_edge_points.py).
The existing
[`inspect()` and `loads()`](importer.py) do not call it.

## IF-ELSE routes

Call [`validate_if_else_routes`](if_else_routes.py) with one IF-ELSE node's ID,
its `data` mapping and the [structural edges](../graph/README.md#edges-between-points)
of its graph. Each `cases[].case_id` must be a distinct non-empty string.
The fallback reserves `"false"`. Every case and the fallback need at least one
outgoing edge from this node. Counting edges alone can miss a gap because
several edges can share a source point.

```python
from graphon.dsl import read_edge_points, validate_if_else_routes
from graphon.graph.structure import Edge, validate_edges

connections = [
    ("price-order", ["route", "true"], ["price", "in"]),
    ("compute-tax", ["route", "true"], ["tax", "in"]),
    ("skip-order", ["route", "false"], ["skip", "in"]),
    ("add-price", ["price", "out"], ["total", "in"]),
    ("add-tax", ["tax", "out"], ["total", "in"]),
]
edges = [
    Edge(edge_id, *read_edge_points({"source": source, "target": target}))
    for edge_id, source, target in connections
]
validate_edges(edges)
validate_if_else_routes("route", {"cases": [{"case_id": "true"}]}, edges)
```

Moving `skip-order` to `route.true` leaves `route.false` uncovered even if
another node has a `"false"` exit. Pass `path="/workflow/graph/nodes/2"` to
locate a [route error](../../../tests/dsl/test_if_else_routes.py) at the
node or case. For an undeclared route, `DslError.details["edge_id"]`
identifies the offending edge.

Absent or null `cases` imply the [legacy `"true"` case](../nodes/if_else/entities.py)
even when `conditions` is empty. An explicit empty list of cases leaves only
the fallback. When `error_strategy` is `"fail-branch"`, that exit belongs to
error handling and cannot cover a case or the fallback. The check does
not evaluate conditions. Neither `inspect()` nor `loads()` calls it.
