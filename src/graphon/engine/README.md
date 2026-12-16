<!-- knowledge
last_checked: "2026-12-15T21:23:01Z"
-->
# Execution and routing

Execution bounded context · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Breaking change in edge import

> **User story** · As an editor developer, I want the server to use the connection points I saved so that opening a graph again shows every edge in the same place.

```mermaid
sequenceDiagram
    accTitle: Migrate stored graphs before importing them
    accDescr: The downstream application saves both points on every edge. Graphon preserves shared point IDs without generating or renaming them. Only the edge ID may default.
    actor H as Downstream application
    participant S as Graph storage
    participant I as DSL Importer
    H->>S: Read existing graphs and their editor connections
    H->>H: Use one target point ID for all edges entering a node<br/>and one source point ID per outgoing route
    Note over H,S: Repair missing or conflicting point IDs in the editor.<br/>Keep distinct branch IDs. Only connected points need IDs.
    H->>S: Persist both points on every edge<br/>including nested and shared graphs
    H->>I: Import the saved DSL
    loop Every edge, before path selection
        alt Explicit points
            I->>I: Read source and target<br/>as [node_id, exit_id]
        else Legacy node IDs with two valid handles
            I->>I: Pair source with sourceHandle<br/>and target with targetHandle
        end
        break Either point is missing, incomplete, empty or invalid
            I-->>H: Reject the document
        end
    end
    break Incoming edges name different target points on the same local node
        I-->>H: Reject the graph without merging the IDs
    end
    Note over H,I: A shared point is defined once. Graphon never generates<br/>or renames a point ID. Only the edge ID may default.
    I->>I: Continue structural import with the stored points
```

[Edges and points](../nodes/README.md#edges-and-points) · [Migration example](../../../examples/graphs/README.md#edge-migration) · [Edge acceptance](../../../docs/acceptance.md#edge-endpoints)

### Entry selection

> **User story** · As a graph author, I want a manual start and several triggers to share downstream work so that each launch runs only the paths reachable from its entry.

```mermaid
sequenceDiagram
    accTitle: Select a starting node during DSL import
    accDescr: The importer partitions nested DSL by direct ownership and keeps the paths reachable from one local start per graph. An Engine later chooses the entry graph by ID.
    actor Host
    participant I as DSL Importer
    participant G as Graph<br/>«Value Object»
    Host->>I: Import with a root graph ID and an optional starting node
    I->>I: Group nodes by direct owner, then resolve<br/>each edge’s points within its graph
    Note over I,G: Iteration and Loop can nest in either order.<br/>Reject ambiguous or cyclic ownership and cross-graph edges.<br/>Node IDs cannot contain / and must be unique per graph.
    loop Root, then each retained nested scope
        I->>I: Find nodes with no incoming edge in this scope
        Note over I,G: Node type plays no part. At the root, prefer the caller’s choice.<br/>Otherwise use the local DSL default or the sole candidate.<br/>Reject an invalid choice, no candidate or unresolved ambiguity.
        I->>I: Follow all local edges from the chosen node
        Note over I,G: Keep shared successors and all reachable branches without<br/>evaluating their conditions. Drop unreachable nodes, their<br/>incident edges and any nested scopes they own.<br/>Reject retained bindings that still depend on a removed node.
        I->>I: For each retained node, copy data.version (default "")<br/>and set target_graph_id
        Note over I,G: Nested scope: use parentGraph.id + "/" + containerNode.node_id<br/>for both the child Graph ID and the caller’s target_graph_id.<br/>Explicit target: copy the string data.target_graph_id unchanged.<br/>No call: use "".
        I->>G: Supply id, local nodes and edges, with inputs and outputs<br/>as lists of Variable(name, type, None)
        G-->>I: One Graph
    end
    Note over Host,I: Only the host interprets legacy required flags on graph inputs.
    Note over I,G: Both ends of an edge use Point(node_id, exit_id).<br/>Each graph has exactly one node with no incoming edge.<br/>Every other node is reachable from it.
    I-->>Host: Root and one Graph per retained nested scope
    Note over Host,G: Graph has no start field. Selection leaves no skipped work.<br/>Import needs no node factories or running Engine.
```

[Container boundaries](../nodes/README.md#container) · [Graph inputs and results](../protocols/README.md#graph-inputs-and-results) · [Entry selection scenarios](../../../docs/acceptance.md#graph-entries-and-nested-graphs)

### Engine

> **User story** · As a host developer, I want to start a replacement Engine with a saved execution so that my service can continue processing the same request.

```mermaid
sequenceDiagram
    accTitle: Select one entry graph and bind every target up front
    accDescr: The host supplies a complete set of graphs and the entry graph ID. The Engine binds every target at construction. The selected graph’s local edges determine its first node.
    actor Host
    participant E as Engine
    participant Registry as Node Type Registry
    participant Run as Graph Execution
    opt Resume a saved execution
        Host->>Host: Restore the original graphs and entry ID<br/>by execution ID or stop recovery
    end
    alt New run
        Host->>E: Engine(graphs=graphs, entry=root.id)
    else Resume
        Host->>E: Engine(graphs=graphs, entry=root.id, execution=execution)
    end
    E->>E: Index graphs by ID and select the entry graph<br/>Bind every nonempty target_graph_id in the set
    break No graphs, invalid or duplicate ID, unknown entry or missing target
        E-->>Host: Reject construction and identify the invalid graph set or target
    end
    Note over Host,E: The graph set is fixed at construction.<br/>Container calls use only the bound graphs.
    opt Register a custom node
        Host->>E: registerNodeType(typeKey, factory)
        E->>Registry: Bind the factory
    end
    Host->>E: run(initialInputs?) or run()
    opt An execution was supplied
        E->>Run: Read state and pending work
        break Replacement inputs or wrong entry graph
            E-->>Host: Reject the request
        end
        break Terminal execution
            E-->>Host: Return the recorded outcome
        end
    end
    E->>Registry: Check node types and requested implementation<br/>versions in every supplied graph
    E->>E: Check each node’s source points against the routes<br/>declared by its registered type and configuration
    Note over Host,E: All edges leaving a nonbranching node share one source point.<br/>Each declared alternative has its own source point<br/>with one or more outgoing edges.
    E->>E: Check that each Container Node has a bound target<br/>and validate call inputs and saved frame positions
    Note over Host,Registry: Engine owns the runtime checks for inspect(), loads() and run().<br/>DSL import handles structure only.
    alt Missing types, incompatible routes, bindings or saved work
        E-->>Host: Report graph and node IDs with the cause,<br/>including any missing type keys
        Note over E,Run: No factory builds a node implementation. Saved state stays unchanged.
    else New execution
        E->>Run: Open the root frame for the entry graph and bind inputs
        E->>Run: Enqueue its only node with no incoming edges
    else All remaining paths still wait for input
        E-->>Host: Waiting with the same requests
    else Existing execution with work to continue
        E->>Run: Continue saved work in the original frames
        Note over E,Run: Preserve variables and open requests. Reconcile uncertain external<br/>effects or establish that repeating them is safe before retrying.
    end
```

[Graph targets](../protocols/README.md#graph-targets) · [Resuming an interrupted Graph Execution](../runtime/README.md#resuming-an-interrupted-graph-execution)

### Node Type Registry

```mermaid
classDiagram
    direction LR
    accTitle: The Engine owns its node registrations
    accDescr: Built-in and downstream factories participate in the same lookup. Each Engine binds its own set of implementations.
    class Engine {
        <<Application Service>>
        Engine(graphs, entry, execution?)
        registerNodeType(typeKey, factory)
        run(initialInputs?)
    }
    class NodeTypeRegistry["Node Type Registry"] {
        <<Registry>>
        resolve(typeKey) NodeFactory
    }
    Engine "1" *-- "1" NodeTypeRegistry : owns
    note for NodeTypeRegistry "A key identifies the node type and its version when declared.<br/>The default Engine installs built-in factories. Downstream hosts add<br/>their own to that Engine. A run uses the same registrations for<br/>preflight and dispatch, including later Container calls."
```

### Graph Execution

```mermaid
classDiagram
    direction TB
    accTitle: Graph Execution
    accDescr: One entity represents the entire run across Engine instances. As aggregate root it owns the ordered Node Executions, input requests, frames and one Variable Pool for the run.
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
        executionId
        status
        commitOutcome(work, outcome)
        pause(reasons)
        openInputRequest(resumePoint, declarations, respondentContext) InputRequestId
        submitInput(inputRequestId, values)
        abort(reason)
        finish()
    }
    class NodeExecution["Node Execution"] {
        <<Value Object>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    class InputRequest["Input Request"] {
        <<Entity>>
    }
    class VariablePool["Variable Pool"] {
        <<Value Object>>
    }
    GraphExecution "1" *-- "0..*" NodeExecution : appends in order
    GraphExecution "1" *-- "1" VariablePool : owns
    GraphExecution "1" *-- "0..*" InputRequest : tracks
    GraphExecution "1" *-- "1..*" ExecutionFrame : owns
    note for GraphExecution "One execution spans all calls, waits and restarts.<br/>Commit each outcome, the current pool and next work together.<br/>A terminal outcome seals the run."
    note for VariablePool "Each frame supplies a scope. Reads and assignments use<br/>the nearest declaration, regardless of node type."
```

[Node Execution](#node-execution) · [Execution Frame](../runtime/README.md#execution-frame) · [Variable Pool](../runtime/README.md#variable-pool) · [Frame variable updates](../engine_events/README.md#frame-variable-updates) · [Input Request](#input-request) · [Graph Execution lifecycle](#graph-execution-lifecycle)

### Graph Execution lifecycle

> **User story** · As an operator, I want to see whether a request is running, waiting or finished so that I know when it needs attention.

```mermaid
stateDiagram-v2
    accTitle: One Graph Execution from start to terminal outcome
    accDescr: A run call returns Waiting when all remaining paths are blocked on input. Submitting a valid answer enables work. Using the same graphs and entry ID with the updated execution continues that work. Success, failure and abort are terminal.
    [*] --> Active : start a new execution
    state "In progress" as Active {
        [*] --> Running
        Running --> Waiting : only waits remain / run() returns
        Waiting --> Ready : an input outcome enables work
        Ready --> Running : Engine(graphs, entry, execution).run()
        Running --> Running : handle ready paths while others wait
        Running --> Paused : pause the whole execution
        Waiting --> Paused : pause the whole execution
        Ready --> Paused : pause the whole execution
        Paused --> Paused : record answers without dispatch
        Paused --> Running : continue with ready work
        Paused --> Waiting : continue with only open waits
    }
    Active --> Succeeded : root completes, retaining handled failures
    Active --> Failed : unhandled failure
    Active --> Aborted : abort
    Succeeded --> [*]
    Failed --> [*]
    Aborted --> [*]
```

[Saving a Graph Execution](../runtime/README.md#saving-a-graph-execution) · [Human input](../protocols/README.md#human-input) · [Replay and retry](../runtime/README.md#replay-and-retry)

### Node Execution

```mermaid
classDiagram
    direction TB
    accTitle: One Node Execution per completed attempt
    accDescr: Graph Execution appends a record when a node succeeds or fails. Equal results occupy separate positions in history. Unfinished work stays in its frame.
    class NodeExecution["Node Execution"] {
        <<Value Object>>
        frameId
        nodeId
        outcome
    }
    class Node["Node"] {
        <<Value Object>>
        node_id
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
        frameId
        pendingWork
    }
    class BranchDecision["Branch Decision"] {
        <<Value Object>>
    }
    NodeExecution "0..*" --> "1" Node : by local ID in the frame’s graph
    NodeExecution "0..*" --> "1" ExecutionFrame : by frame ID
    NodeExecution "1" *-- "0..1" BranchDecision : records
    note for NodeExecution "Repeated calls at the same path run in distinct frames.<br/>Retries within a frame append separate records in commit order,<br/>even for equal outcomes. A bypassed node adds no record."
    note for ExecutionFrame "An input wait keeps the work pending in its frame.<br/>Graph Execution appends the outcome once the work finishes."
```

[Node declaration](../nodes/README.md#node) · [Node paths](../runtime/README.md#node-paths) · [Replay and retry](../runtime/README.md#replay-and-retry) · [Repeated execution](../../../docs/acceptance.md#repeated-node-execution)

### Input Request

Declare each requested field as `[node_id, field_name]` in the requesting
frame, even if an ancestor declares the same selector. Reject a collision
with a local output or another active request. Release the input after the
node consumes it, before a later request reuses the name.

```mermaid
classDiagram
    direction TB
    accTitle: Each input request binds new variables to one resume point
    accDescr: Graph Execution records the node's declarations and the exact work to resume. The pool holds values in the requesting frame’s scope. The request status determines whether the interruption has been resolved.
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
        submitInput(inputRequestId, values)
    }
    class InputRequest["Input Request"] {
        <<Entity>>
        inputRequestId
        respondentContext
        status
        validate(values)
    }
    class ResumePoint["Resume Point"] {
        <<Value Object>>
        frameId
        workId
        nodeId
        resumePosition
        localState
    }
    class InputDeclaration["Input Declaration"] {
        <<Value Object>>
        required
        allowedChoices
    }
    class Variable {
        <<Value Object>>
    }
    GraphExecution "1" *-- "0..*" InputRequest : tracks
    InputRequest "1" *-- "1" ResumePoint : resumes here
    InputRequest "1" *-- "1..*" InputDeclaration : captures
    InputDeclaration --> "1" Variable : declares
    note for InputRequest "Each interruption gets a fresh ID that survives restart and redelivery.<br/>Keep the accepted response with the request. Compare retries with<br/>that response, not the current value at a possibly reused selector."
    note for InputDeclaration "The request keeps the original Variable declaration at None<br/>alongside its field rules. A submission replaces only the supplied<br/>variables in the requesting scope."
    note for ResumePoint "The frame and work ID locate unfinished work.<br/>Save local state inside a node or the next step at a transition.<br/>The frame resolves each input by node ID and variable name."
```

> **User story** · As a respondent, I want to submit my edits and decision together so that the graph uses them only when the entire response is valid.

```mermaid
stateDiagram-v2
    accTitle: One accepted submission settles the request
    accDescr: A valid reply commits the supplied values, the Submitted status and the ready continuation together. A business decision such as approval or rejection is a value in the pool.
    [*] --> Open : declare variables and save the resume point
    Open --> Open : invalid reply leaves all variables unchanged
    Open --> Submitted : submitInput commits the answer
    Open --> Expired : deadline reached
    Open --> Cancelled : authorized cancellation
    Submitted --> [*]
    Expired --> [*]
    Cancelled --> [*]
    note right of Submitted
        Only a request outcome releases the wait.
        A duplicate reply cannot schedule work twice.
    end note
```

[Variable](../../../docs/README.md#variable-types-and-selectors) · [Human input events](../engine_events/README.md#human-input-events) · [Submitting input](../protocols/README.md#human-input)

### Parallel input requests

> **User story** · As an editor, I want to answer the second of two open questions first so that its work can finish while I investigate the first.

```mermaid
sequenceDiagram
    accTitle: A call to run returns when every unfinished path is waiting
    accDescr: Parallel requests share one Graph Execution across multiple calls to run. An answer makes only its own path ready. A join waits for all required results.
    participant A as Path A
    participant B as Path B
    participant E as Engine
    participant R as Graph Execution
    actor H as Caller
    par A needs input inside a step
        A-)E: InputRequired with A's declarations
        E->>R: Declare A's variables and open request A
        E-)H: InputRequested for A
    and B needs input at a transition
        B-)E: InputRequired with B's declarations
        E->>R: Declare B's variables and open request B
        E-)H: InputRequested for B
    and C can finish independently
        E->>R: Commit C's result
    end
    E-->>H: run() returns Waiting with A and B open
    H->>R: submitInput(B, values)
    R-->>H: B submitted and ready, A still open
    H->>E: Engine(graphs, entry, execution).run()
    E->>B: Continue at B's saved position
    B->>B: Read B's variables from its frame
    B-->>E: Result B
    E->>R: Commit B's result
    E-->>H: run() returns Waiting with A open
    H->>R: submitInput(A, values)
    H->>E: Engine(graphs, entry, execution).run()
    E->>A: Continue at A's saved position
    A->>A: Read A's variables from its frame
    A-->>E: Result A
    E->>R: Commit A's result and enable the join
    E->>E: Run the join once with A, B and C
    E->>R: Commit the joined result and finish the run
    E-->>H: Return the completed result
    Note over E,H: If both answers arrive before restart, one run can resume both paths.<br/>If a run is still active, its scheduler picks up ready work directly.
```

[Parallel example](../../../examples/graphs/README.md#human-in-the-loop) · [Resuming after restart](../runtime/README.md#resuming-an-interrupted-graph-execution)

### Container Runner

```mermaid
classDiagram
    direction TB
    accTitle: Container Runner
    accDescr: Execution supplies a caller-bound implementation of the Container port. Each start runs one Graph in a fresh child frame.
    class ContainerRunner["Container Runner"] {
        <<Domain Service>>
        start(graph, inputs) ContainerCall
    }
    class Container["Container"] {
        <<Port>>
    }
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    ContainerRunner ..|> Container
    ContainerRunner ..> GraphExecution : opens calls through
    GraphExecution "1" *-- "1..*" ExecutionFrame : owns
    note for ContainerRunner "Each start opens a child frame for the caller’s bound Graph.<br/>Success returns published results. Failure returns its cause.<br/>The Engine neither selects a write policy by node type<br/>nor copies changes back when a call returns."
```

### Branch Decision

```mermaid
classDiagram
    direction TB
    accTitle: Branch Decision
    accDescr: A successful Branch attempt records one accepted exit in its Node Execution.
    class BranchDecision["Branch Decision"] {
        <<Value Object>>
        Point selectedSource
    }
    class NodeExecution["Node Execution"] {
        <<Value Object>>
    }
    NodeExecution "1" *-- "0..1" BranchDecision : records
    note for BranchDecision "Branch chooses one declared source point. Graph Execution commits<br/>the choice with pending work for every edge from that point.<br/>Resume continues the remaining work without deciding again.<br/>A failed attempt records the failure and enables no successor."
```

### Scheduler

```mermaid
classDiagram
    direction TB
    accTitle: Scheduler
    accDescr: Determines ready work from the supplied Graph, frame progress and committed outcomes.
    class Scheduler["Scheduler"] {
        <<Domain Service>>
        findReadyWork(graph, frame)
    }
    class Node["Node"] {
        <<Value Object>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    Scheduler ..> Node : determines readiness
    Scheduler ..> ExecutionFrame : reads progress
    note for Scheduler "A Branch enables every edge leaving its selected point and no others.<br/>Incoming edges share one target point, but the Scheduler checks<br/>each edge’s progress separately in the frame. A join waits for each<br/>edge to arrive or be ruled out, then runs once if any arrived."
    note for ExecutionFrame "A suspended path holds no worker. When all remaining paths depend<br/>on open requests and no work is ready or in flight, run() returns Waiting."
```

---

## Current gap

> **User story** · As a host developer, I want execution history to cover the chosen entry so that I can distinguish a runtime branch decision from a different launch.

```mermaid
sequenceDiagram
    accTitle: The executable graph still marks inactive roots as skipped
    accDescr: The DSL loader constructs an executable graph and an Engine. Graph construction keeps the other roots in scope, marks their exclusive paths skipped and preserves shared successors.
    participant Loader as DSL loader
    participant Graph as Graph.init
    participant Scope as Executable graph
    participant E as Engine
    Loader->>Loader: loads() calls inspect() to check default factory support
    Note over Loader,Graph: The loader currently requires unique node IDs across the<br/>entire flat document, before separating container scopes.
    Loader->>Loader: Use the supplied root ID or find the sole node of type start
    Loader->>Graph: Supply the root ID, graph configuration and node factory
    Graph->>Scope: Construct the nodes and edges in scope
    Note over Graph,Scope: A missing sourceHandle currently defaults to "source".<br/>The edge keeps the target node ID without a target point.
    Graph->>Scope: Mark other roots and their exclusive paths skipped
    Graph-->>Loader: Executable graph
    Loader->>E: Construct with the graph and RuntimeState
    Note over Scope,E: During execution the Scheduler changes node and edge states<br/>on the graph itself to track readiness at joins.
```

[DSL loader](../dsl/importer.py) · [Importer cases](../../../tests/dsl/test_importer.py) · [Current root and edge handling](../graph/graph.py) · [Current edge](../graph/edge.py) · [Readiness and routing](scheduler.py) · [Multiple roots and shared successors](../../../tests/graph/test_graph.py)

> **User story** · As a host developer, I want to register a custom node on one Engine so that other Engines keep their own registrations.

```mermaid
sequenceDiagram
    accTitle: Subclasses currently register outside the Engine
    accDescr: Defining a concrete Node subclass records its type and version in a class-level mapping. Engine takes an already constructed graph.
    participant Host as Downstream host
    participant Node as Node base class
    participant E as Engine
    Host->>Node: Define a concrete node subclass
    Node->>Node: Record the class in the shared type and version mapping
    Host->>E: Supply a constructed graph
    Note over Node,E: The target gives each Engine an explicit registration API<br/>and an execution preflight against its own bindings.
```

[Subclass registration](../nodes/base/node.py) · [Engine construction](engine.py)

> **User story** · As an operator, I want restarting a finished run to return its recorded outcome so that completed work stays closed.

```mermaid
sequenceDiagram
    accTitle: Engine startup currently checks the started flag
    accDescr: Engine takes a constructed graph and a required RuntimeState. On run it clears pause reasons for any previously started execution, including a terminal one.
    actor Host
    participant Engine
    participant State as RuntimeState
    participant Run as Graph Execution<br/>«Aggregate Root»
    Host->>Engine: Engine(graph, runtime_state)
    Engine->>State: Read graph_execution
    Engine->>Run: Has this run already started?
    Run-->>Engine: Yes, even for a finished run
    Engine->>Run: Clear pause state and reasons
    Engine->>Engine: Announce resumption
    Note over Engine,Run: In the target, existing work continues according to its recorded state.<br/>Unresolved waits stay open. A terminal execution returns its outcome.
```

[Graph Execution](../runtime/execution.py) · [Engine](engine.py) · [Runtime state ownership](../runtime/README.md#current-gap) · [Current human input pause](../protocols/README.md#current-gap)

> **User story** · As a graph author, I want an unrecognized category reported so that I can correct the decision before the request is routed.

```mermaid
sequenceDiagram
    accTitle: An unknown category ID can currently take the first exit
    accDescr: When a model returns an unknown category ID, the classifier uses the first configured class as the successful exit. The target Branch validates the exit ID returned by its decision function.
    participant Model as Model adapter
    participant Classifier as Question classifier
    participant Engine as Graphon engine
    Model-->>Classifier: Proposal with an unknown category ID
    Classifier-->>Engine: Successful result with the first configured class ID as its handle
    Engine->>Engine: Take the edges matching that handle
    Note over Classifier,Engine: If a branch node returns a nonempty, unmatched handle, the scheduler<br/>marks all its outgoing edges skipped. The target Branch rejects<br/>an unknown exit before scheduling.
```

[Category resolution and selected exit](../nodes/question_classifier/question_classifier_node.py) · [Branch scheduling](scheduler.py)
