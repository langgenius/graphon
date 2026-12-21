<!-- knowledge
last_checked: "2026-12-21T05:26:17Z"
-->
# Graph

In the [target design](https://github.com/langgenius/graphon/blob/22e83f20c56c869ccbe469e0f73f69ab88205b85/docs/README.md#separate-graph-structure-from-execution),
Graph Execution owns each run's progress so multiple runs can share one
immutable Graph.

## Connection points

```mermaid
classDiagram
    direction LR
    accTitle: Nodes declare points and edges assign their roles
    accDescr: A node can declare any number of points. Each edge has one source point and one target point. Several edges can share either point.
    Node "1" *-- "0..*" Point : declares
    Point "1" <-- "0..*" Edge : source
    Point "1" <-- "0..*" Edge : target
```

Authors can reuse node IDs across graphs and point IDs across nodes
without coordinating names globally.

## Local nodes

Opaque type keys let editors preserve custom nodes without loading their
implementations. With `ref_graph_id`, several nodes can call the same graph
without embedding its definition in each caller.

Configuration can change what a node does even when its ID stays the same.
The [target design](https://github.com/langgenius/graphon/blob/22e83f20c56c869ccbe469e0f73f69ab88205b85/docs/acceptance.md#downstream-node-registration)
therefore includes configuration in both Node and Graph equality. Editing
the source leaves earlier declarations intact.

## Edges between points

Direction belongs to the edge so a point keeps its identity in either role.

- At a join, incoming edges share one input point. Adding a predecessor
  leaves the receiving node unchanged.
- For fan-out, edges on the same route share a source point. One output
  can reach several nodes without a separate point for each.

Each edge has its own ID, distinct from any point ID in the graph, so an
editor can remove one connection without disturbing others that share a point.
