<!-- knowledge
last_checked: "2026-12-21T19:50:28Z"
-->
# Graph Execution

## Branch decisions

[Graph Execution](execution.py) commits the resolved [source point](../graph/README.md#connection-points)
and all the work it enables in the attempt's frame as one immutable outcome
in memory. The runtime treats the exit ID as opaque.

A single edge cannot capture multiple destinations. A selected exit with
no outgoing edges ends that path successfully. Recording only the work
would make that decision indistinguishable from a step that made no choice.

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
        retry_index
        exit_id
    }
    class Task["Pending start"]
    Run "1" *-- "0..*" Attempt : records
    Attempt "1" *-- "0..*" Task : enables
```

Frames distinguish calls that reuse a local node ID. Retries share an
execution ID, so each retry index identifies a separate attempt. A
[failed attempt](../../../tests/runtime/test_execution.py) records no
choice and enables no work, even when a later attempt succeeds.
