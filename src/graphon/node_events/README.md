<!-- knowledge
last_checked: "2026-12-24T01:10:27Z"
-->
# Node Events

## Branch selection

The [`BranchSelectedEvent`](node.py) payload carries only `exit_id`, a non-empty
string local to the invoking node. Keeping destinations in the
[graph](../graph/README.md#edges-between-points) lets graph authors connect
that exit to zero, one or many successors without changing the node.

The event leaves the reason for the choice with its producer. Treat the
selected ID as opaque, including familiar names such as `"false"` and
`"fail-branch"`. See the
[payload tests](../../../tests/node_events/test_branch_selected_event.py).

This event is a standalone payload definition. For executable branches, use
[`NodeRunResult.edge_source_handle`](base.py) in the run result. See the
[current node payload dispatch](../nodes/base/node.py) and the
[event processor](../engine/event/processor.py).
