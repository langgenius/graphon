<!-- knowledge
last_checked: "2026-12-21T05:27:27Z"
-->
# DSL

## Edge points

Explicit, stable [point IDs](../graph/README.md#connection-points) at both
ends of an edge keep the route shown in the editor consistent with the
route the executor follows. A shared source point lets one choice start
several steps. Paths that converge on a node share its target point.

The [current edge format](current_edges.py) records each endpoint once as
`[node_id, exit_id]`. Even a matching legacy handle can drift out of sync
with that pair after an edit. Keeping conversion separate lets the reader
[reject handles](../../../tests/dsl/test_current_edges.py) without guessing
which value to trust.

Generating a point ID could change which paths share a connection, so
only a missing edge ID may default.
