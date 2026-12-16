<!-- knowledge
last_checked: "2026-12-16T22:31:10Z"
-->
# State and recovery

Execution bounded context · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Execution Frame

```mermaid
classDiagram
    direction TB
    accTitle: Execution Frame
    accDescr: Graph Execution owns one pool and a tree of frames. The root and every Container call each have a scope. Parent links determine which declarations are visible.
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
    GraphExecution "1" *-- "1" VariablePool : owns
    ExecutionFrame --> ExecutionFrame : parent
    note for ExecutionFrame "Frame identity distinguishes scopes, even at the same call site.<br/>Inputs and node outputs bind locally. Reads and assignments<br/>follow the frame’s parent chain to the nearest declaration.<br/>Closing a scope never removes an ancestor’s bindings."
    note for GraphExecution "Commit each pool change with the initiating frame’s progress.<br/>An assignment updates its declaring scope immediately on commit.<br/>Returning a result never copies bindings back to the caller."
```

[Assignment across scopes](#assignment-across-scopes) · [Input variables](../engine/README.md#input-request)

### Variable Pool

Graph Execution supplies the active scope and its ancestors. The pool needs
no knowledge of graphs or node types. Each successful write returns a new
pool that Graph Execution commits for all frames.

```mermaid
classDiagram
    direction TB
    accTitle: Variable Pool
    accDescr: Graph Execution owns one current pool. Each frame supplies a scope. A selector can have a separate declaration in each scope.
    class VariablePool["Variable Pool"] {
        <<Value Object>>
        declare(selector, type) VariablePool
        assign(selector, value) VariablePool
        resolve(selector) Variable
        remove(selector) VariablePool
    }
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class VariableBinding {
        <<Value Object>>
        VariableSelector selector
        Variable variable
    }
    GraphExecution "1" *-- "1" VariablePool : owns
    VariablePool --> "0..*" VariableBinding : one per scope and selector
    note for VariablePool "Declare locally at None. Reject a duplicate in that scope.<br/>Read and assign the nearest declaration of the exact selector.<br/>Assignment preserves the name and type. A type assertion can<br/>specify a previously unknown type. Remove only a local declaration."
    note for GraphExecution "Commit the replacement pool with progress. Keep no log of writes.<br/>Earlier pool values held by readers stay unchanged."
```

[Execution Frame](#execution-frame) · [Graph inputs and results](../protocols/README.md#graph-inputs-and-results) · [Frame variable updates](../engine_events/README.md#frame-variable-updates) · [Saving a Graph Execution](#saving-a-graph-execution)

#### Assignment across scopes

> **User story** · As a graph author, I want to declare a local counter so that nested calls can count independently of the shared total.

```mermaid
sequenceDiagram
    accTitle: Reads and assignments stop at the same declaration
    accDescr: A child first updates the root counter. A local declaration then shadows that exact selector for the child and its descendants, even when cleared. Removing it reveals the root counter.
    participant Root as Root frame
    participant Child as Child frame
    participant Nested as Nested frame
    participant Pool as Variable Pool
    Root->>Pool: Declare [start, counter] as Integer and set it to 0
    Child->>Pool: assign([start, counter], Some(1))
    Root->>Pool: resolve([start, counter])
    Pool-->>Root: Root variable with Some(1) before the child returns
    Child->>Pool: declare([start, counter], Integer)
    Nested->>Pool: resolve([start, counter])
    Pool-->>Nested: Child variable with None
    Nested->>Pool: assign([start, counter], Some(2))
    Child->>Pool: resolve([start, counter])
    Pool-->>Child: Child variable with Some(2)
    Child->>Pool: assign([start, counter], None)
    Note over Root,Pool: The cleared declaration still hides the root counter.<br/>Other names under start remain visible.
    Child->>Pool: remove([start, counter])
    Child->>Pool: resolve([start, counter])
    Pool-->>Child: Root variable with Some(1)
    Note over Root,Pool: Search the current scope, then its parents, never siblings.<br/>A missing declaration or incompatible assignment fails.<br/>Never skip a nearer declaration to find a compatible type.
    Note over Root,Pool: Authors control sharing. Order writes to a shared variable<br/>or combine local results when order matters.<br/>Concurrent calls have no guaranteed write order.
```

[Frame scopes](#execution-frame) · [Scope acceptance](../../../docs/acceptance.md#variable-scopes)

#### Assigning and clearing a value

> **User story** · As a graph author, I want to clear a previous result while keeping its declared type so that a later step can safely assign a new value.

```mermaid
sequenceDiagram
    accTitle: A selector locates the current variable in one frame
    accDescr: A declaration starts with None. Assigning Some replaces the variable. Assigning None clears its value. Removing the variable releases the selector.
    participant F as Execution Frame
    participant P as Variable Pool
    F->>P: resolve([score, total])
    P-->>F: Lookup fails: no visible declaration
    F->>P: declare([score, total], Integer)
    P-->>F: New pool with Variable("total", Integer, None)
    F->>P: assign([score, total], Some(0))
    P-->>F: New pool with Variable("total", Integer, Some(0))
    F->>P: assign([score, total], None)
    P-->>F: New pool with the value cleared
    F->>P: resolve([score, total])
    P-->>F: Variable("total", Integer, None)
    F->>P: remove([score, total])
    P-->>F: New pool without that local declaration
```

[Frame variable updates](../engine_events/README.md#frame-variable-updates) · [Pool acceptance](../../../docs/acceptance.md#variable-replacement)

### Variable Selector

```mermaid
classDiagram
    direction TB
    accTitle: A selector finds a variable and a path reads part of its value
    accDescr: The pool resolves exactly two identifiers. A separate path traverses a typed value without changing the binding.
    class Pool["Variable Pool"] {
        <<Value Object>>
        resolve(selector) Variable
    }
    class Selector["Variable Selector"] {
        <<Value Object>>
        namespace
        name
    }
    class Path["Value Path"] {
        <<Value Object>>
        read(value) TypedValue
    }
    class Value["Typed Value"] {
        <<Value Object>>
    }
    Pool ..> Selector : looks up a variable
    Path ..> Value : reads fields or indices
    note for Selector "A selector pairs a namespace with the variable’s name.<br/>A node uses its local ID as the namespace. The pool treats<br/>it as an opaque key. Authors and nodes never supply a frame ID."
    note for Path "Read fields and array indices in order.<br/>A missing field, invalid index or incompatible step fails.<br/>A path can never select a variable for removal."
```

#### Reading values for a template

> **User story** · As a graph author, I want to show the first item and the order total in one message without declaring a separate variable for every field.

```mermaid
sequenceDiagram
    accTitle: Resolve two variables and read a nested field from one of them
    accDescr: The pool resolves order and total in the current frame. The template follows a path inside order and uses the numeric total directly.
    participant P as Variable Pool
    participant F as Execution Frame
    participant E as Engine
    participant N as Node
    participant T as Template
    participant V as Value Path
    E->>F: Read node inputs
    F->>P: resolve([lookup, order])
    P-->>F: Order variable with Some(order)
    F->>P: resolve([lookup, total])
    P-->>F: Total variable with Some(12)
    F-->>E: Order object<br/>and total of 12
    E->>N: Read-only inputs
    N->>T: render(inputs)
    T->>V: Read items[0].name<br/>from order
    V-->>T: "Coffee"
    T->>T: Use total directly
    T-->>N: "First item is Coffee.<br/>Order total is 12."
    Note over P,V: Resolve each selector before reading fields.<br/>A missing field never changes which variable was selected.
```

[Template structure](../nodes/README.md#templates) · [Execution Frame](#execution-frame)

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
        Note over E,F: Both frames declare [render, text] locally.<br/>Each reads its own binding, including after recovery.
    end
```

[Graph targets](../protocols/README.md#graph-targets) · [Node Execution](../engine/README.md#node-execution) · [Node path acceptance](../../../docs/acceptance.md#node-paths-and-repeated-calls)

### Saving a Graph Execution

> **User story** · As an operator, I want to save a run with its pending work and completed attempts so that I can reopen it by execution ID.

```mermaid
sequenceDiagram
    accTitle: Saving a consistent Graph Execution
    accDescr: The host saves the aggregate in a versioned format. The current pool, frame tree, pending work and completed attempts describe the same commit. Live services remain with the host.
    actor Host
    participant Run as Graph Execution<br/>«Entity, Aggregate Root»
    participant Store as Host storage<br/>«Infrastructure»
    Run->>Run: Commit the outcome, current pool and next work together
    opt Work yields InputRequired
        Run->>Run: Commit the declarations, request and resume point together<br/>and leave the interrupted work pending
        Note over Host,Store: Preserve completed effects and local values. Keep unfinished results private.<br/>Resume without the original call stack.
    end
    Host->>Store: Keep the original graphs and entry ID available by execution ID
    Note over Host,Store: Each frame identifies its graph by ID. The host retains the exact<br/>graph values, including custom call targets, outside the execution.
    Host->>Store: save(execution)
    Note over Host,Store: A stale save cannot overwrite a newer commit. On conflict, reload<br/>the execution and repeat submitInput with the same request ID and values.
    Note over Host,Store: Save the execution ID, status, inputs, outputs and usage.<br/>Keep the ordered Node Executions, frame links and current pool<br/>with each binding in its declaring scope. Include pending work,<br/>Container progress and input requests with their status, declarations,<br/>respondent context, responses and resume points.<br/>Preserve pending replies and release positions.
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
    Host->>Run: Inspect scoped bindings, pending work and completed attempts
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

[Input variables](../engine/README.md#input-request) · [Engine startup](../engine/README.md#engine) · [Parallel input requests](../engine/README.md#parallel-input-requests) · [Human input](../protocols/README.md#human-input) · [Recovery acceptance](../../../docs/acceptance.md#execution-startup-and-recovery)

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
    Note over Host,R: Recorded steps include inputs, attempt outcomes,<br/>external results, branch decisions and<br/>accepted responses in causal order.
    alt Replay a recorded execution
        Host->>R: Inspect the completed attempts
        R-->>Host: Recorded steps and outcomes in order
        Note over Host,R: Replay invokes no nodes, models or tools.<br/>It leaves the current pool intact without rebuilding<br/>earlier values or emitting variable updates.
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

The [current pool](variable_pool.py) mutates bindings in place. Adding
`None` stores a [NoneVariable](../variables/factory.py), while the
[v2 assigner](../nodes/variable_assigner/v2/node.py) clears a file array
to [an empty array](../../../tests/nodes/variable_assigner/test_v2_node.py).
Neither operation is the [typed clear](#assigning-and-clearing-a-value).
Today `get` can [read nested fields](../../../tests/runtime/test_variable_pool.py),
but `remove` on that same path deletes the entire binding.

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
    note for RuntimeState "A RuntimeState snapshot currently includes Graph Execution.<br/>In the target design, Graph Execution replaces RuntimeState<br/>and its snapshots."
    note for ResponseStreamFilter "The filter currently saves reply progress separately.<br/>In the target design, Graph Execution keeps pending replies<br/>and release positions in each frame."
```

[GraphExecution serialization](execution.py) · [Frame startup](../engine/frame.py) · [Retry handling](../engine/event/processor.py) · [Reserved IDs and attempts](../../../tests/engine/test_frame_observations.py) · [RuntimeState](runtime_state/state.py) · [Runtime snapshot formats](runtime_state/snapshot.py) · [Paired checkpoint restoration](../../../tests/engine/test_response_stream_pause.py)

> **User story** · As a graph author, I want the declaration to determine which variable a call updates, whichever Container I use.

```mermaid
sequenceDiagram
    accTitle: How child writes currently reach the parent
    accDescr: Iteration and Loop copy the parent pool but treat the same assignment differently. A custom handler can share the mutable pool directly.
    participant Parent as Parent frame
    participant Child as Child frame
    Parent->>Child: Copy the pool with [start, counter] at 0
    Child->>Child: Assign 1 to [start, counter]
    alt Iteration item
        Parent->>Parent: Read 0 from [start, counter]
    else Loop pass
        Child->>Parent: Write 1 back to the matching selector
    end
    Note over Parent,Child: Both handlers propagate writes to inherited host variables.<br/>A custom handler can share the pool instead of copying it.
```

[Iteration](../engine/container_handler/builtin/iteration.py) · [Loop](../engine/container_handler/builtin/loop.py) · [Inherited node outputs](../../../tests/engine/test_iteration_variable_scopes.py) · [Nested writes](../../../tests/workflows/test_full_engine_events.py) · [Frame commits](../engine/frame.py) · [Shared-pool scenario](../../../tests/engine/test_frame_observations.py)
