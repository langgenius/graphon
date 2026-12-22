<!-- knowledge
last_checked: "2026-12-22T02:14:08Z"
-->
# Nodes

## Exception routing

The [opt-in wrapper](invocation.py) surrounds one [`Node._run`](base/node.py)
call and its stream because `Node.run` converts exceptions to failures.
The wrapper can [select a recovery exit](../node_events/README.md#branch-selection)
for a configured exception even after the node has yielded output.
Validation and consumer errors propagate.

A node can choose once, through a `BranchSelectedEvent` or an explicit
`edge_source_handle` on its result. The wrapper rejects a second choice
in either order. After the first choice, even a matching exception propagates.

A stream can end on a pause or failure, so the wrapper
[selects an explicitly bound success exit](../../../tests/nodes/test_invocation.py)
only after successful completion with no choice from the node.
