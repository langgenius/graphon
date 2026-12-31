<!-- knowledge
last_checked: "2026-12-31T01:02:31Z"
-->
# Graph

[`graphon.graph.structure`](structure.py) defines editable nodes and edges.
For workflow execution, [Graph](graph.py) assembles executable nodes and
[`graphon.graph.Edge`](edge.py) instances.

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

Within one graph, the [point model](point.py) identifies a point by
`(Point.node_id, Point.id)`, so different nodes can reuse a point ID without
ambiguity.

## Node identity

While building a graph, an author can change a node's behavior without
rewiring its edges. The node keeps its UUIDv4, so its points still refer
to the same owner. Equality compares only that ID, even when the node's
configuration changes.

Use `structure.Node.create(node_type)` to give a new or duplicated step its
own ID. Reconstruct a saved node with its original canonical ID.

Editors can retain custom node types and a reference to a shared graph
(`ref_graph_id`) without loading the corresponding implementations.

## Edges between points

Direction belongs to the edge so a point keeps its identity in either role.

- At a join, incoming edges share one input point. Adding a predecessor
  leaves the receiving node unchanged.
- For fan-out, edges on the same route share a source point. One output
  can reach several nodes without a separate point for each.

Each edge has its own ID so an editor can remove one connection without
disturbing others that share a point. Use `structure.validate_edges()` on
the whole collection to check relationships between edges.
See the [structure tests](../../../tests/graph/test_structure.py) for node
identity, joins, fan-out, and ID collisions.
