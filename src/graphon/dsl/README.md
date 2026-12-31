<!-- knowledge
last_checked: "2026-12-31T01:08:23Z"
-->
# DSL

## Edge points

[`read_edge_points`](edge_points.py) reads one edge mapping and returns its
source and target [points](../graph/README.md#connection-points) in order.
Use either two `[node_id, point_id]` lists or two node IDs with both handles.
Any handle supplied alongside a list must match that list's point ID exactly.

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

When migrating legacy edges, resolve missing or conflicting handles from
saved connections and preserve shared point identities. An edge ID alone
cannot identify either point.

Read endpoints of every edge before selecting paths so excluded edges receive
endpoint validation too. For cross-edge validation, use the
[structural edge contract](../graph/README.md#edges-between-points).
Pass `path="/workflow/graph/edges/3"` to locate an invalid field in
[`DslError.path`](errors.py). The [reader tests](../../../tests/dsl/test_edge_points.py)
cover validation and exact ID preservation.

For executable DSL import, [`inspect()` and `loads()`](importer.py) use
node-ID endpoints and their own edge normalization.
