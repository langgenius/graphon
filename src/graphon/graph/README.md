<!-- knowledge
last_checked: "2026-12-16T20:46:14Z"
-->
# Graph

## Connection points

[`Point(node_id, exit_id)`](point.py) identifies a connection on a node within
one graph. The node ID is local to that graph. The point ID (`exit_id`) is
local to the node, so two nodes can use the same name for different points.

```python
from graphon.graph import Point

approval_point = Point("review", "approve")
assert approval_point == Point("review", "approve")
assert approval_point != Point("audit", "approve")
```

Supply both IDs as non-empty strings. A `node_id` cannot contain `/` because
it names a single node within the graph. This restriction does not apply to
`exit_id`.

The pair is immutable, so several edges can refer to the same point. A point
can serve as either end of a connection. Its position on the edge determines
the direction, even though the field is named `exit_id` at both ends.

You can [construct and compare points](../../../tests/graph/test_point.py)
without a graph. To connect nodes, [`Edge`](edge.py) and
[`GraphBuilder.connect`](graph.py) still take `tail`, `head`, and `source_handle`
as strings.
