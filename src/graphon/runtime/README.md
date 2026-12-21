<!-- knowledge
last_checked: "2026-12-21T19:50:28Z"
-->
# Graph Execution

## Branch decisions

[Graph Execution](execution.py) commits the resolved [source point](../graph/README.md#connection-points)
and all the work it enables in the attempt's frame as one immutable outcome
in memory. The runtime treats the exit ID as opaque.

A single edge cannot capture multiple destinations. A selected exit with
no outgoing edges ends that path successfully. Keeping its ID distinguishes
that decision from a successful step that made no choice (`exit_id = ""`).

```mermaid
classDiagram
    direction LR
    accTitle: One attempt owns the choice and every start it enables
    class Run["Graph Execution"] {
        <<Aggregate Root>>
    }
    class Attempt["Completed attempt"] {
        frame_id
        node_id
        execution_id
        retry_index
        status
        exit_id
    }
    class Task["Pending start"]
    Run "1" *-- "0..*" Attempt : records
    Attempt "1" *-- "0..*" Task : enables
```

Each call to a shared Graph uses the same Node UUIDs. Separate frames
let those calls choose different exits without overwriting each other's
work. Retries of the same Node in one frame share an execution ID.
Graph Execution accepts an outcome only once per attempt and only while
its retry index is current. A [failed attempt](../../../tests/runtime/test_execution.py)
records no choice and enables no work, even when a later attempt succeeds.
