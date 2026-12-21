<!-- knowledge
last_checked: "2026-12-21T05:26:17Z"
-->
# Graph

In the [target design](https://github.com/langgenius/graphon/blob/22e83f20c56c869ccbe469e0f73f69ab88205b85/docs/README.md#separate-graph-structure-from-execution),
the immutable Graph describes the structure shared across runs.
Each Graph Execution owns the progress of one run.

## Connection points

Scoping node IDs to a graph and [point IDs](point.py) to a node lets
authors [reuse names](../../../tests/graph/test_point.py) without coordinating
IDs across independent graphs.

## Local nodes

[`structure.Node`](structure.py) treats type keys as opaque so editors can
preserve custom nodes without loading their implementations. Calls use
`ref_graph_id` so several nodes can share one graph definition.

Configuration is part of the [immutable Node](../../../tests/graph/test_structure.py).
Editing the source leaves earlier declarations intact. In the
[target design](https://github.com/langgenius/graphon/blob/22e83f20c56c869ccbe469e0f73f69ab88205b85/docs/acceptance.md#downstream-node-registration),
reimporting a changed configuration yields different Node and Graph values
even if the node ID stays the same.

## Edges between points

Direction belongs to [`structure.Edge`](structure.py), so a point can serve
at either end. Because [several connections can share a source point](../../../tests/graph/test_structure.py),
each edge needs its own ID, distinct from any point ID in the graph.
Incoming edges share one input so adding a predecessor leaves the receiving
node's points unchanged.
