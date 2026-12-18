<!-- knowledge
last_checked: "2026-12-17T01:17:18Z"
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
`source_handle` to label an outgoing branch. See the
[builder tests](../../../tests/graph/test_graph.py).
