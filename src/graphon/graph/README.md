<!-- knowledge
last_checked: "2026-12-21T05:26:17Z"
-->
# Graph

## Connection points

Scoping node IDs to a graph and [point IDs](point.py) to a node lets
authors [reuse names](../../../tests/graph/test_point.py) without coordinating
IDs across independent graphs.

## Local nodes

[`structure.Node`](structure.py) treats type keys as opaque so editors can
preserve custom nodes without loading their implementations. Referencing a
graph by `ref_graph_id` lets callers share one definition without copying it.

A configuration snapshot protects the declaration from later edits to the
source. [Node equality](../../../tests/graph/test_structure.py) compares
scalar types because Python treats `False`, `0` and `0.0` as equal.
Rejecting `NaN` keeps a node equal to itself.

## Edges between points

Direction belongs to [`structure.Edge`](structure.py), so a point can serve
at either end. Because [several connections can share a source point](../../../tests/graph/test_structure.py),
each edge needs its own ID, distinct from any point ID in the graph.
Incoming edges share one input so adding a predecessor leaves the receiving
node's points unchanged.

## GraphBuilder

Whether an edge is [taken or skipped](../../../tests/engine/test_scheduler.py)
depends on the run. [`GraphBuilder`](graph.py) pairs [runtime nodes](../nodes/base/node.py)
with [mutable edges](edge.py) to keep that state out of reusable declarations.
