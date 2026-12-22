<!-- knowledge
last_checked: "2026-12-21T19:47:32Z"
-->
# Node Events

## Branch selection

The [`BranchSelectedEvent`](node.py) payload carries only `exit_id`, a non-empty
string local to the invoking node. Keeping destinations in the
[graph](../graph/README.md#edges-between-points) lets graph authors connect
that exit to zero, one or many successors without changing the node.

A node and an injected exception handler can share this contract because
the event leaves the reason for the choice with its producer. The payload
[preserves the ID exactly](../../../tests/node_events/test_branch_selected_event.py).
In this event, even `"false"` and `"fail-branch"` are ordinary IDs with no
implied fallback or failure.
