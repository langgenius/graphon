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

A [declared exit](if_else_routes.py) stays valid with no
[outgoing edges](../graph/README.md#edges-between-points). Selecting an
unconnected exit [ends only that path](../engine/scheduler.py) successfully,
without a redirect or a placeholder node. Several edges can share an exit so
one decision can [start both price and tax calculations](../../../tests/dsl/test_if_else_routes.py).

The `false` fallback means no [case](../nodes/if_else/entities.py) matched.
A configured `fail-branch` handles evaluation errors separately.
