<!-- knowledge
last_checked: "2026-12-23T17:48:14Z"
-->
# DSL

## Edge points

The [edge format](edges.py) records each endpoint once as
`[node_id, point_id]`. It [excludes legacy handles](../../../tests/dsl/test_edges.py)
because even a matching handle can drift out of sync with the pair after an edit.

A node keeps its lowercase, hyphenated UUIDv4 across edits and loads.
Translating a legacy ID requires a separate document conversion so every
reference to the same node gets the same ID.

[Point IDs](../graph/README.md#connection-points) are opaque and local to a
node. One choice can start several steps, and several paths can share a
node's single input. Point IDs must be explicit because they determine
which edges share a connection point. Generating them could change the
graph's execution semantics. Edge IDs may be generated when omitted
because they identify individual connections without affecting routing.
Supplied edge IDs and referenced point IDs take precedence even when they
appear later in the collection.
