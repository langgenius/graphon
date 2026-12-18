<!-- knowledge
last_checked: "2026-12-18T13:05:21Z"
-->
# Graph

## Connection points

[`Point(node_id, exit_id)`](point.py) is an immutable connection point on a node.
`node_id` is local to the graph, and `exit_id` is local to the node, so different
nodes can use the same point ID.

```python
from graphon.graph import Point

approval_point = Point("review", "approve")
assert approval_point == Point("review", "approve")
assert approval_point != Point("audit", "approve")
```

The [Point tests](../../../tests/graph/test_point.py) cover ID validation and
comparison. To connect existing nodes, pass the source node ID as `tail` and
the target node ID as `head` to [`GraphBuilder.connect`](graph.py). Use
`source_handle` to label an outgoing branch. The builder creates a mutable
[`graphon.graph.Edge`](edge.py) that tracks execution state. See the
[builder tests](../../../tests/graph/test_graph.py).

## Edges between points

[`structure.Edge(id, source, target)`](structure.py) connects two points
without creating nodes or tracking execution state. Give each immutable edge
a non-empty string ID. A `Point` can serve at either end of an edge.
Its position as `source` or `target` determines the direction.

```python
from graphon.graph import Point, structure

fast = Point("route", "fast")
process_input = Point("process", "in")
structure.validate_edges([
    structure.Edge("run", fast, process_input),
    structure.Edge("record", fast, Point("audit", "in")),
    structure.Edge("fallback", Point("route", "slow"), process_input),
])
```

The fast route reaches both `process` and `audit` from one source point.
All edges entering a node must share its target point. Changing the slow
route's target to `Point("process", "other")` makes `validate_edges` raise
`ValueError` because the fast route still targets `Point("process", "in")`.

Pass [all edges of one graph](../../../tests/graph/test_structure.py) to
`structure.validate_edges` in one call so it can detect conflicts across
edges. Each edge ID must be unique and distinct from every source and target
`exit_id` in that graph. Other graphs can reuse the same IDs.
