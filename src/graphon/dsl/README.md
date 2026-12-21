<!-- knowledge
last_checked: "2026-12-21T05:27:27Z"
-->
# DSL

## Edge points

Explicit, stable [point IDs](../graph/README.md#connection-points) at both
ends of an edge keep the route shown in the editor consistent with the
route the executor follows. A shared source point lets one choice start
several steps. Paths that converge on a node share its target point.

## IF-ELSE routes

Authors can leave a declared exit unconnected to avoid adding a placeholder
node. Selecting that exit completes the path successfully without redirecting
execution or interrupting other active paths.
