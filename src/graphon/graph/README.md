<!-- knowledge
last_checked: "2026-12-21T05:26:17Z"
-->
# Graph

## Connection points

```mermaid
classDiagram
    direction LR
    accTitle: Nodes declare points independently of the edges that connect them
    accDescr: A node has at most one input and any number of outputs. Each edge connects an output to an input. Several edges can share either point.
    class Node {
        <<Entity>>
    }
    class Point {
        <<Value Object>>
        node_id
        id
    }
    Node *-- "0..1" Point : input
    Node *-- "0..*" Point : outputs
    Point "1" <-- "0..*" Edge : source (output)
    Point "1" <-- "0..*" Edge : target (input)
```

A [node](structure.py) declares each of its [points](point.py) as an
input or an output.
The pair `(Point.node_id, Point.id)` identifies the point, so IDs are
[unique across both roles](../../../tests/graph/test_structure.py) on
one node and reusable on others.

The node validates each edit before replacing the input or outputs.
Keeping the outputs in an immutable sequence prevents later changes to
the author's list from altering the declaration.

An author can leave an output unconnected to end a path. Inferring
outputs from edges would erase that choice as soon as the author
removed its last connection.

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

- At a join, incoming edges share one input point. Adding a predecessor
  leaves the receiving node unchanged.
- For fan-out, edges on the same route share a source point. One output
  can reach several nodes without a separate point for each.

Each edge has its own ID, so an editor can remove one connection without
disturbing others that share a point. The [edge checks](structure.py)
compare edge IDs with endpoint IDs. Declared roles and unconnected
points are outside their scope.
