<!-- knowledge
last_checked: "2026-12-21T05:26:17Z"
-->
# Graph

## Connection points

```mermaid
classDiagram
    direction LR
    accTitle: Points identify their owners and edges assign direction
    accDescr: Each point identifies its node by ID. Each edge has one source point and one target point. Several edges can share either point.
    class Node {
        <<Entity>>
    }
    Node <.. Point : node_id
    Point "1" <-- "0..*" Edge : source
    Point "1" <-- "0..*" Edge : target
```

The pair `(Point.node_id, Point.id)` identifies a point, so different nodes
can reuse a point ID without ambiguity.

## Node identity

While building a graph, an author can change a node's behavior without
rewiring its edges. The node keeps its UUIDv4, so its points still refer
to the same owner. Equality compares only that ID, even when the node's
configuration changes.

A duplicate step needs a fresh ID even if every setting matches.
Reconstructing a saved node requires its original ID in canonical form.

An open node type lets editors preserve custom nodes without loading their
implementations. With `ref_graph_id`, several nodes can call the same graph
without embedding its definition in each caller.

## Edges between points

Direction belongs to the edge so a point keeps its identity in either role.

- At a join, incoming edges share one input point. Adding a predecessor
  leaves the receiving node unchanged.
- For fan-out, edges on the same route share a source point. One output
  can reach several nodes without a separate point for each.

Each edge has its own ID, distinct from any point ID in the graph, so an
editor can remove one connection without disturbing others that share a point.
