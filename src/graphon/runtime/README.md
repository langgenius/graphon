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
    accDescr: The private variable scope of the root graph or a single Container call.
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
        parentFrameId [0..1]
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
        <<Aggregate Root>>
    }
    class NodeExecution["Node Execution"] {
        <<Entity>>
    }
    GraphExecution "1" *-- "1..*" ExecutionFrame : owns frames
    ExecutionFrame --> "1" VariablePool : holds current value
    ExecutionFrame "0..*" --> "0..1" NodeExecution : opened by caller
    note for ExecutionFrame "The root frame serves the graph entry. Each child frame has one<br/>calling Node Execution and private bindings.<br/>Graph Execution commits the next pool value along with progress.<br/>Child results and caller progress commit together."
```

[Variable Pool](../variables/README.md#variable-pool) · [Input variables](../variables/README.md#input-variables)

### Saving a Graph Execution

> **User story** · As an operator, I want to save a run with its pending work and history so that I can reopen it by execution ID.

```mermaid
sequenceDiagram
    accTitle: Saving a consistent Graph Execution
    accDescr: The host persists the aggregate in a versioned format. Its state and history describe the same commit. Live services remain with the host.
    actor Host
    participant Run as Graph Execution<br/>«Aggregate Root»
    participant Store as Host storage<br/>«Infrastructure»
    Run->>Run: Commit state changes, next work and the corresponding history together
    opt Work yields InputRequired
        Run->>Run: Commit the variable declarations, request and resume point together
        Note over Host,Run: Preserve completed effects and the local values at the interruption.<br/>Keep unfinished results private until that work completes.<br/>The saved position must be usable without the original call stack.
    end
    Host->>Store: Keep the original root and referenced graphs available by execution ID
    Note over Host,Store: The host maintains the version mapping separately.<br/>Include targets supplied by custom nodes before their calls begin.
    Host->>Store: save(execution)
    Note over Host,Store: A stale save cannot overwrite a newer commit. On conflict, reload<br/>the execution and repeat submitInput with the same request ID and values.
    Note over Host,Store: Save the execution ID, status, inputs, outputs and usage.<br/>Include attempts, pending work, Container progress and input requests<br/>with their status, declarations, respondent context and resume points.<br/>Each frame retains declared and assigned variables, pending replies<br/>and release positions.<br/>History covers the same commit.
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
    participant Run as Graph Execution<br/>«Aggregate Root»
    participant E as Engine<br/>«Application Service»
    Host->>Store: Load by execution ID
    Store-->>Host: Graph Execution at the saved commit
    Host->>Run: Read state and history
    Note over Host,Run: Loading and inspection require no Engine, node registration<br/>or live services. Pending work stays pending.
    opt Resume on this host
        Host->>Store: Find the original root graph and target mappings by execution ID
        break Any original graph is unavailable
            Store-->>Host: Stop recovery and keep the saved state intact
        end
        Store-->>Host: Original Graph values and their target mappings
        Host->>E: Engine(graph, execution)
        Host->>E: Bind the resolver, node factories and services
        Host->>E: Continue the run
    end
```

[Graph Resolver](../protocols/README.md#graph-resolver) · [Host services](../protocols/README.md#host-service) · [Independent loading](../../../docs/acceptance.md#domain-and-entity-dependencies)

### Resuming an interrupted Graph Execution

> **User story** · As an editor, I want to submit revised text while the Engine is stopped so that delivery sends my wording after restart.

[![UML sequence. When all paths wait, run() returns. The caller loads the execution, submits the text once and saves the updated variables, request status and ready work together. The host restores the original graphs. The replacement Engine continues the original step, which reads its text from the same frame.](../../../docs/diagrams/resume-execution.svg)](../../../docs/diagrams/resume-execution.svg)

[Input variables](../variables/README.md#input-variables) · [Engine startup](../engine/README.md#engine) · [Parallel input requests](../engine/README.md#parallel-input-requests) · [Human input](../protocols/README.md#human-input) · [Recovery acceptance](../../../docs/acceptance.md#execution-startup-and-recovery)

### Replay and retry

> **User story** · As an operator, I want to inspect a failed attempt before choosing a retry so that I can act on the recorded cause.

```mermaid
sequenceDiagram
    accTitle: Reading execution history and retrying a failed task
    accDescr: The run retains the facts needed for a future read-only replay or an explicit retry. Each attempt has its own outcome. A retry after the run ended belongs to a new execution linked to its origin.
    actor Host
    participant R as Graph Execution<br/>«Aggregate Root»
    participant N as Node Execution<br/>«Entity»
    participant Next as New Graph Execution<br/>«Aggregate Root»
    Note over R,N: Start with the recorded inputs.<br/>Keep each attempt’s outcome, variable writes, external results,<br/>branch choices and input request outcomes in causal order.
    alt Replay a recorded execution
        Host->>R: Read the recorded steps and outcomes in order
        R-->>Host: Reconstruct the recorded steps and outcomes
        Note over Host,R: Replay reads recorded values.<br/>It invokes no nodes, models or tools.
    else Retry a failed attempt while the run is active
        R->>N: Add an attempt to the same invocation under its retry policy
    else Explicit retry after terminal failure
        Host->>Host: Restore the original graphs for the source execution
        Host->>Next: Start from the failed task’s recorded inputs and prerequisite state
        Note over R,Next: Link the new run to the source run and task. Keep the original history.<br/>Reuse committed prerequisites. Reconcile an uncertain external effect<br/>or establish that it is safe to repeat before retrying the task.
        Note over Host,Next: The host associates the same graphs with the new execution ID<br/>and supplies the new execution to the ordinary Engine startup path.
    end
```

---

## Current gap

```mermaid
classDiagram
    direction LR
    accTitle: Current recovery state spans several objects
    accDescr: GraphExecution serialization currently contains lifecycle state and node invocation summaries. RuntimeState owns additional recovery data and the response filter has a separate checkpoint.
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
    note for GraphExecution "The current dump retains retry counts. Individual attempt outcomes<br/>and overwritten variable values are absent from it."
    note for RuntimeState "Retire this class once the importer, Engine, nodes and host-facing<br/>views use the aggregate or its frames, and supported legacy<br/>checkpoints can restore a Graph Execution. Migrated history starts<br/>with the facts the checkpoint actually contains."
    note for ResponseStreamFilter "A host restoring a paused reply currently loads the filter’s<br/>saved position separately from the RuntimeState snapshot."
```

[GraphExecution serialization](execution.py) · [RuntimeState](runtime_state/state.py) · [Runtime snapshot formats](runtime_state/snapshot.py) · [Paired checkpoint restoration](../../../tests/engine/test_response_stream_pause.py)

> **User story** · As a graph author, I want each Container call to keep variable changes in its frame so that sibling calls can run independently.

```mermaid
sequenceDiagram
    accTitle: Parent and child frames can currently share a mutable pool
    accDescr: Current frames can share a pool and observe the same committed writes. Target Container frames exchange declared inputs and results.
    participant Parent as Parent frame
    participant Pool as Shared Variable Pool
    participant Child as Child frame
    Child->>Pool: Commit a local value
    Parent->>Pool: Read the same binding
    Pool-->>Parent: Child’s updated value
    Note over Parent,Child: In the target, child locals stay private.<br/>The caller receives declared outputs.
```

[Frame commits](../engine/frame.py) · [Shared-pool scenario](../../../tests/engine/test_frame_observations.py)
