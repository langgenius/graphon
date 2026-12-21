<!-- knowledge
last_checked: "2026-12-21T05:26:17Z"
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

## Local nodes

[`structure.Node`](structure.py) accepts any non-empty string as `type_key`,
so an editor can describe custom nodes without looking up an implementation.
[`GraphBuilder`](graph.py) still takes [runtime nodes](../nodes/base/node.py).

```python
from graphon.graph import Point, structure

tags = ["paid"]
review = structure.Node(
    node_id="review",
    type_key="acme/review",
    configuration={"tags": tags},
    points=[Point("review", "approve")],
)
tags.append("urgent")
assert review.configuration["tags"] == ("paid",)
assert review.version == review.ref_graph_id == ""
```

Use a non-empty local `node_id` without `/`. Other graphs can reuse it.
Declare each [point](#connection-points) once on its own node. Unconnected
sides need no points.

Use `version` to request a specific implementation version and `ref_graph_id`
to name a graph to call, such as `"orders/each/loop"`. The empty defaults
mean no version preference and no graph call.

Pass `configuration` as a mapping with string keys, separate from the
structural fields. The node takes a read-only snapshot at every level,
storing lists as tuples. [Node equality](../../../tests/graph/test_structure.py)
compares configuration values and their scalar types, so `False`, `0` and `0.0`
differ. Construction rejects `NaN` at any depth because it compares unequal
to itself.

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
