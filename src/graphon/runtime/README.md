<!-- knowledge
last_checked: "2026-12-12T19:00:32Z"
-->
# State and recovery

Execution bounded context · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Execution Frame

```mermaid
classDiagram
    direction TB
    accTitle: Execution Frame
    accDescr: Graph Execution owns a frame and private pool for the root and for every Container call. A frame tracks work until its outcomes are committed.
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
        frameId
        graphId
        parentFrameId [0..1]
        callerNodeId [0..1]
        callerWorkId [0..1]
        pendingWork
        bindInputs()
        declareInputs(nodeId, declarations)
        read(selector)
        applyWrites(changes)
        returnOutputs()
    }
    class VariablePool["Variable Pool"] {
        <<Value Object>>
    }
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    GraphExecution "1" *-- "1..*" ExecutionFrame : tracks work
    GraphExecution "1" *-- "1..*" VariablePool : one per frame
    VariablePool "1" <-- "1" ExecutionFrame : uses
    note for ExecutionFrame "A child records its parent frame ID and the caller’s local node ID<br/>and work ID. These links survive completion and recovery.<br/>The caller tracks loop state, item positions and outstanding calls."
    note for GraphExecution "The root commits changes to each frame’s private pool<br/>with its progress. A child result and the caller’s next work<br/>also commit together."
```

[Variable Pool](../variables/README.md#variable-pool) · [Input variables](../variables/README.md#input-variables)

### Node paths

> **User story** · As an operator, I want to tell which call reached a shared node so that I can trace a failure after the run resumes.

```mermaid
sequenceDiagram
    accTitle: Identify a node by its callers and an invocation by its frame
    accDescr: A node path starts with the entry graph ID, then follows the calling nodes to the local node. Repeated calls at the same path have different frames.
    participant E as Engine
    participant R as Graph Execution
    participant F as Execution Frames
    E->>R: Locate a node by frame ID and local node ID
    R->>F: Follow parent frames back to the root
    F-->>R: Entry graph ID and calling node IDs in root-to-child order
    R->>R: Join the entry ID, callers and local node ID with /
    Note over R,F: The target ID selects a Graph. The path follows the calling<br/>nodes, even when several nodes call that same Graph.
    alt Nested calls in orders
        R-->>E: orders/iteration/loop/check
        Note over E,F: Every pass has this path and a distinct frame ID.
    else home and work both call the greeting graph
        R-->>E: orders/home/render or orders/work/render
        Note over E,F: Both frames use the local selector [render, text].<br/>Each reads its own pool, including after recovery.
    end
```

[Graph targets](../protocols/README.md#graph-targets) · [Node Execution](../engine/README.md#node-execution) · [Node path acceptance](../../../docs/acceptance.md#node-paths-and-repeated-calls)

### Saving a Graph Execution

> **User story** · As an operator, I want to save a run with its pending work and history so that I can reopen it by execution ID.

```mermaid
sequenceDiagram
    accTitle: Saving a consistent Graph Execution
    accDescr: The host persists the aggregate in a versioned format. Its state and history describe the same commit. Live services remain with the host.
    actor Host
    participant Run as Graph Execution<br/>«Entity, Aggregate Root»
    participant Store as Host storage<br/>«Infrastructure»
    Run->>Run: Commit state changes, next work and the corresponding history together
    opt Work yields InputRequired
        Run->>Run: Commit the declarations, request and resume point together<br/>and leave the interrupted work pending
        Note over Host,Run: Preserve completed effects and the local values at the interruption.<br/>Keep unfinished results private until that work completes.<br/>The saved position must be usable without the original call stack.
    end
    Host->>Store: Keep the original graphs and entry ID available by execution ID
    Note over Host,Store: Each frame identifies its graph by ID. The host retains the exact<br/>graph values, including custom call targets, outside the execution.
    Host->>Store: save(execution)
    Note over Host,Store: A stale save cannot overwrite a newer commit. On conflict, reload<br/>the execution and repeat submitInput with the same request ID and values.
    Note over Host,Store: Save the execution ID, status, inputs, outputs and usage.<br/>Keep the ordered Node Executions and each frame’s private pool.<br/>Include pending work, Container progress and input requests<br/>with their status, declarations, respondent context and resume points.<br/>Preserve pending replies and release positions.
    Note over Host,Store: The saved execution contains portable values and references.<br/>The host keeps live connections, credentials and service instances.
```

### Loading an execution

> **User story** · As an operator, I want to inspect a saved run while its services are offline so that I can decide whether to resume it.

```mermaid
sequenceDiagram
    accTitle: Loading a run and choosing whether to resume
    accDescr: Loading restores the aggregate independently of the Engine and its service bindings. Only a request to continue needs execution services.
    actor Host
    participant Store as Host storage
    participant Run as Graph Execution<br/>«Entity, Aggregate Root»
    participant E as Engine<br/>«Application Service»
    Host->>Store: Load by execution ID
    Store-->>Host: Graph Execution at the saved commit
    Host->>Run: Read state and history
    Note over Host,Run: Loading and inspection require no Engine, node registration<br/>or live services. Pending work stays pending.
    opt Resume on this host
        Host->>Store: Find the original graphs and entry ID by execution ID
        break Any original graph is unavailable
            Store-->>Host: Stop recovery and keep the saved state intact
        end
        Store-->>Host: Original Graph values and the entry ID
        Host->>E: Engine(graphs, entry, execution)
        Host->>E: Bind node factories and services
        Host->>E: Continue the run
    end
```

[Graph targets](../protocols/README.md#graph-targets) · [Host services](../protocols/README.md#host-service) · [Independent loading](../../../docs/acceptance.md#domain-and-entity-dependencies)

### Resuming an interrupted Graph Execution

> **User story** · As an editor, I want to submit revised text while the Engine is stopped so that delivery sends my wording after restart.

[![UML sequence. When all paths wait, run() returns. The caller loads the execution, submits the text once and saves the updated variables, request status and ready work together. The host restores the original graphs and entry ID. The replacement Engine continues the original step, which reads its text from the same frame.](../../../docs/diagrams/resume-execution.svg)](../../../docs/diagrams/resume-execution.svg)

[Input variables](../variables/README.md#input-variables) · [Engine startup](../engine/README.md#engine) · [Parallel input requests](../engine/README.md#parallel-input-requests) · [Human input](../protocols/README.md#human-input) · [Recovery acceptance](../../../docs/acceptance.md#execution-startup-and-recovery)

### Replay and retry

> **User story** · As an operator, I want to inspect a failed attempt before choosing a retry so that I can act on the recorded cause.

```mermaid
sequenceDiagram
    accTitle: Reading execution history and retrying a failed task
    accDescr: Replay reads committed records. A live retry adds a new Node Execution when it finishes. Retrying a terminal failure starts a new Graph Execution linked to its origin.
    actor Host
    participant R as Graph Execution<br/>«Entity, Aggregate Root»
    participant E as Engine
    participant Next as New Graph Execution<br/>«Entity, Aggregate Root»
    Note over Host,R: History includes inputs, each attempt’s outcome, writes, external<br/>results, branch decisions and input responses in causal order.
    alt Replay a recorded execution
        Host->>R: Read the recorded steps and outcomes in order
        R-->>Host: Reconstruct the recorded steps and outcomes
        Note over Host,R: Replay reads recorded values.<br/>It invokes no nodes, models or tools.
    else Retry a failed attempt while the run is active
        R->>R: Queue another attempt under the retry policy
        E->>R: Take ready work
        E->>E: Run the node again
        E->>R: Commit the new outcome
        R->>R: Append a Node Execution and retain the failed record
    else Explicit retry after terminal failure
        Host->>Host: Restore the original graphs and entry ID for the source execution
        Host->>Next: Start from the failed task’s recorded inputs and prerequisite state
        Note over R,Next: Link the new run to the source run and task. Keep the original history.<br/>Reuse committed prerequisites. Reconcile an uncertain external effect<br/>or establish that it is safe to repeat before retrying the task.
        Note over Host,Next: The host associates the same graphs and entry with the new execution ID<br/>and supplies the new execution to the ordinary Engine startup path.
    end
```

---

## Current gap

```mermaid
classDiagram
    direction LR
    accTitle: Current recovery state spans several objects
    accDescr: GraphExecution currently saves lifecycle state, reserved node execution IDs and retry counts. RuntimeState owns additional recovery data and the response filter has a separate checkpoint.
    class RuntimeState {
        variablePool
        readyAndDeferredWork
        outputsAndUsage
        containerProgress
    }
    class GraphExecution["Graph Execution"] {
        <<Aggregate Root>>
        lifecycleFlags
        errorAndExceptionCount
        frameLocalNodeIdsAndRetryCounts
        dumps()
    }
    class ResponseStreamFilter {
        dumps()
        loads(data)
    }
    RuntimeState --> GraphExecution : holds
    note for GraphExecution "With frame events enabled, frame startup reserves a Node Execution<br/>even for nodes that never run. Each retry increments the same<br/>frame-local counter. The dump omits individual attempt outcomes."
    note for RuntimeState "Retire this class once the importer, Engine, nodes and host-facing<br/>views use the aggregate or its frames, and supported legacy<br/>checkpoints can restore a Graph Execution. Migrated history starts<br/>with the facts the checkpoint actually contains."
    note for ResponseStreamFilter "A host restoring a paused reply currently loads the filter’s<br/>saved position separately from the RuntimeState snapshot."
```

[GraphExecution serialization](execution.py) · [Frame startup](../engine/frame.py) · [Retry handling](../engine/event/processor.py) · [Reserved IDs and attempts](../../../tests/engine/test_frame_observations.py) · [RuntimeState](runtime_state/state.py) · [Runtime snapshot formats](runtime_state/snapshot.py) · [Paired checkpoint restoration](../../../tests/engine/test_response_stream_pause.py)

> **User story** · As a graph author, I want each Container call to keep variable changes in its frame so that sibling calls can run independently.

```mermaid
sequenceDiagram
    accTitle: How child writes currently reach the parent
    accDescr: Built-in containers copy the parent pool and propagate selected writes. A custom container can share the parent pool directly.
    participant Parent as Parent frame
    participant Child as Child frame
    alt Iteration item or Loop pass
        Parent->>Child: Copy the parent pool
        Child->>Parent: Propagate an update to an inherited host variable
    else Custom handler using the parent pool
        Parent->>Child: Share the mutable pool
        Child->>Child: Update a binding
        Parent->>Parent: Read the changed value from the same pool
    end
```

[Iteration](../engine/container_handler/builtin/iteration.py) · [Loop](../engine/container_handler/builtin/loop.py) · [Nested writes](../../../tests/workflows/test_full_engine_events.py) · [Frame commits](../engine/frame.py) · [Shared-pool scenario](../../../tests/engine/test_frame_observations.py)
