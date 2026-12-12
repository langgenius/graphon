<!-- knowledge
last_checked: "2026-12-12T19:00:32Z"
-->
# Execution and routing

Execution bounded context · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Entry selection

> **User story** · As a graph author, I want a manual start and several triggers to share downstream work so that each launch runs only the paths reachable from its entry.

```mermaid
sequenceDiagram
    accTitle: Select one graph entry during DSL import
    accDescr: The importer separates nested bodies before selecting entries. It preserves shared successors and every possible runtime branch. The Engine receives a published revision with one entry per body.
    actor Host
    participant I as DSL Importer<br/>«DSL»
    participant D as Graph Definition<br/>«Graph Language»
    participant E as Engine<br/>«Execution»
    Host->>I: Import a DSL document with an optional root entry ID
    I->>I: Group nodes by direct owner before selecting entries
    Note over I,D: Iteration and Loop can nest in either order.<br/>Each nested node belongs to its nearest enclosing container.<br/>A local entry must be a direct child of its container.<br/>Reject ambiguous or cyclic ownership and cross-body edges.
    I->>I: Use the caller’s choice or, if absent, the declared default
    Note over I,D: Only root entries compete, including User Input and Triggers.<br/>With no caller choice or default, require exactly one candidate.<br/>Reject an invalid choice without falling back.
    loop Root body, then each retained inline body
        I->>I: Start at the selected root or the body’s own declared entry
        I->>I: Follow all local edges, including every Branch exit
        Note over I,D: Keep shared successors and their remaining incoming edges.<br/>Remove other entries, their exclusive paths and any bodies they own.
    end
    I->>D: Supply the retained nodes, local edges and declared bindings
    alt Invalid entry or topology, or a required binding lost its source
        D-->>I: Structural error
        I-->>Host: Reject the import
    else All retained bodies are valid
        D-->>I: Published revision with one entry per body
        I-->>Host: Graph Definition
        Host->>E: Bind that revision
        Note over I,E: Excluded paths create no work or skip records.<br/>Each Branch selects its exit at runtime.
    end
```

[Container boundaries](../nodes/README.md#container) · [Entry selection scenarios](../../../docs/acceptance.md#graph-entries-and-nested-bodies)

### Engine

> **User story** · As a host developer, I want to start a replacement Engine with a saved execution so that my service can continue processing the same request.

```mermaid
sequenceDiagram
    accTitle: One startup path for a new or an existing Graph Execution
    accDescr: The Engine binds one published graph and an optional execution at construction. Its run operation selects the next work from that execution after checking the graph revision and registered node types.
    actor Host as Caller
    participant Graph as Graph Definition
    participant E as Engine
    participant Resolver as Graph Resolver
    participant Registry as Node Type Registry
    participant Run as Graph Execution
    Host->>E: Engine(graph, execution = None or an existing Graph Execution)
    Note over Host,Graph: The Engine binds one published<br/>root revision for its lifetime.
    Note over E,Registry: Built-ins include Graph Call and one output type, Output.
    opt Caller installs a custom node
        Host->>E: registerNodeType(typeKey, factory)
        E->>Registry: Bind the factory to the key
    end
    Host->>E: run(initialInputs?) for a new run, run() for an existing run
    opt An execution was supplied
        E->>Run: Read pinned graph ID, revision and lifecycle status
        break Different graph, different revision or replacement inputs
            E-->>Host: Reject before changing the execution
        end
        break Terminal execution
            E-->>Host: Return the recorded outcome
        end
    end
    E->>Graph: Read the bound root and its inline bodies
    opt Resuming active child frames
        E->>Run: Read pinned targets, including those supplied by custom nodes
    end
    loop For each referenced graph, including nested and active targets
        E->>Resolver: Resolve the target, using its recorded revision on resume
        Resolver-->>E: Published graph with its entry body or a resolution error
    end
    break A target is missing or the declared inputs and outputs do not match
        E-->>Host: Report the affected call before starting any node
    end
    E->>Registry: Resolve types on every retained path in all inline and referenced bodies
    alt One or more keys are missing
        E-->>Host: Report all missing keys and their graph, body and node IDs
        Note over E,Run: Preflight finishes before constructing or scheduling any executable node.<br/>A rejected startup preserves the supplied execution.
    else New execution
        E->>Run: Pin the resolved revisions and open the root frame
        E->>Run: Bind inputs and enqueue the entry invocation once
    else Existing execution
        break All remaining paths still wait for input
            E-->>Host: Return Waiting with the same open requests
        end
        E->>Run: Continue ready work from the last committed state
        Note over E,Run: Run and invocation IDs, frame variables and open requests survive<br/>Engine replacement. Each ready path continues at its saved position.
        Note over E,Run: If an attempt was already in flight, reconcile any uncertain external effect<br/>or establish that repeating it is safe before authorizing a retry under its policy.
    end
```

[Graph resolution](../protocols/README.md#graph-resolver) · [Resuming an interrupted Graph Execution](../runtime/README.md#resuming-an-interrupted-graph-execution)

### Node Type Registry

```mermaid
classDiagram
    direction LR
    accTitle: The Engine owns its node registrations
    accDescr: Built-in and downstream factories participate in the same lookup. Each Engine binds its own set of implementations.
    class Engine {
        <<Application Service>>
        Engine(graph, execution = None)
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
    accDescr: The aggregate begins with one graph execution, owns every piece of run state and seals its history at a terminal outcome. Its lifetime can span several Engine instances.
    class GraphExecution["Graph Execution"] {
        <<Aggregate Root>>
        executionId
        rootRevision
        referencedRevisions
        status
        pendingWork
        committedHistory
        commitOutcome(invocation, outcome)
        pause(reasons)
        openInputRequest(resumePoint, declarations, respondentContext) InputRequestId
        submitInput(inputRequestId, values)
        abort(reason)
        finish()
    }
    class GraphDefinition["Graph Definition"] {
        <<Aggregate Root>>
    }
    class NodeExecution["Node Execution"] {
        <<Entity>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    class InputRequest["Input Request"] {
        <<Entity>>
    }
    GraphExecution "0..*" --> "1" GraphDefinition : pins root revision
    GraphExecution "1" *-- "1..*" NodeExecution : contains
    GraphExecution "1" *-- "0..*" InputRequest : tracks
    GraphExecution "1" *-- "1..*" ExecutionFrame : owns
    note for GraphExecution "All mutable run state belongs to this aggregate or its children.<br/>Each step commits its outcome, writes, next work and history together.<br/>Each frame pins its body revision and holds its pool by value.<br/>One Graph Execution can span many calls to run(). Only a terminal<br/>outcome seals the execution and its history."
```

[Input Request](#input-request) · [Parallel input requests](#parallel-input-requests) · [Graph Execution lifecycle](#graph-execution-lifecycle)

### Graph Execution lifecycle

> **User story** · As an operator, I want to see whether a request is running, waiting or finished so that I know when it needs attention.

```mermaid
stateDiagram-v2
    accTitle: One Graph Execution from start to terminal outcome
    accDescr: A run call returns Waiting when all remaining paths are blocked on input. Submitting a valid answer enables work. Running the same graph with the updated execution continues that work. Success, failure and abort are terminal.
    [*] --> Active : start a new execution
    state "In progress" as Active {
        [*] --> Running
        Running --> Waiting : only waits remain / run() returns
        Waiting --> Ready : an input outcome enables work
        Ready --> Running : Engine(graph, execution).run()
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
    accTitle: Node Execution
    accDescr: Identifies one invocation of one declared Node in a frame. Attempts belong to that invocation.
    class NodeExecution["Node Execution"] {
        <<Entity>>
        beginAttempt()
        recordOutcome(outcome)
    }
    class Node["Node"] {
        <<Entity>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    class BranchDecision["Branch Decision"] {
        <<Value Object>>
    }
    NodeExecution "0..*" --> "1" Node : executes
    NodeExecution "0..*" --> "1" ExecutionFrame : runs in
    NodeExecution "1" *-- "0..1" BranchDecision : records
    note for NodeExecution "A calling Node Execution owns its outstanding calls and progress.<br/>A Loop retains its loop variables. An Iteration retains each call’s<br/>input position. A retry keeps the Node Execution identity.<br/>Each fresh body call starts fresh invocations of its own Nodes."
```

### Input Request

```mermaid
classDiagram
    direction TB
    accTitle: Each input request binds new variables to one resume point
    accDescr: Graph Execution records the node's declarations and the exact work to resume. Values live in the Variable Pool of that work's frame. The request status determines whether the interruption has been resolved.
    class GraphExecution["Graph Execution"] {
        <<Aggregate Root>>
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
        nodeExecutionId [0..1]
        resumePosition
        localState
    }
    class InputDeclaration["Input Declaration"] {
        <<Value Object>>
        variableName
        declaredType
        required
        allowedChoices
    }
    class Variable {
        <<Entity>>
        selector
    }
    GraphExecution "1" *-- "0..*" InputRequest : tracks
    InputRequest "1" *-- "1" ResumePoint : resumes here
    InputRequest "1" *-- "1..*" InputDeclaration : captures
    InputRequest --> "1..*" Variable : binds in the recorded frame
    note for InputRequest "Each interruption gets a fresh ID that survives restart and redelivery.<br/>Compare retries with the submission recorded in history for that ID,<br/>even if the node has reused the variable name."
    note for InputDeclaration "The node names each input. An action is a choice<br/>for a named variable, such as decision. Text and<br/>structured values use the same submission."
    note for ResumePoint "Inside a node, preserve the invocation and its local state.<br/>At a transition, preserve the pending work and the node<br/>that declared the inputs. Paths can share a frame."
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

[Input variables](../variables/README.md#input-variables) · [Human input events](../engine_events/README.md#human-input-events) · [Submitting input](../protocols/README.md#human-input)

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
    H->>E: Engine(graph, execution).run()
    E->>B: Continue at B's saved position
    B->>B: Read B's variables from its frame
    B-->>E: Result B
    E->>R: Commit B's result
    E-->>H: run() returns Waiting with A open
    H->>R: submitInput(A, values)
    H->>E: Engine(graph, execution).run()
    E->>A: Continue at A's saved position
    A->>A: Read A's variables from its frame
    A-->>E: Result A
    E->>R: Commit A's result and enable the join
    E-->>H: Return the completed result
    Note over E,H: If both answers arrive before restart, one run can resume both paths.<br/>If a run is still active, its scheduler picks up ready work directly.
```

[Parallel example](../../../examples/graphs/README.md#human-in-the-loop) · [Resuming after restart](../runtime/README.md#resuming-an-interrupted-graph-execution)

### Container Runner

```mermaid
classDiagram
    direction TB
    accTitle: Container Runner
    accDescr: Execution supplies a caller-bound implementation of the Container port. Each start runs one pinned body in a fresh child frame.
    class ContainerRunner["Container Runner"] {
        <<Domain Service>>
        start(body, inputs) ContainerCall
    }
    class Container["Container"] {
        <<Port>>
    }
    class GraphExecution["Graph Execution"] {
        <<Aggregate Root>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    ContainerRunner ..|> Container
    ContainerRunner ..> GraphExecution : opens calls through
    GraphExecution "1" *-- "1..*" ExecutionFrame : owns
    note for ContainerRunner "Graph Call, Iteration and Loop share this port. Each start binds the<br/>caller’s inputs to a private frame in the same Graph Execution.<br/>A custom node that supplies a body at runtime triggers the same<br/>preflight before child entry. Binding errors and unhandled failures<br/>settle the call with their cause. Success returns declared outputs."
```

### Branch Decision

```mermaid
classDiagram
    direction TB
    accTitle: Branch Decision
    accDescr: The immutable accepted exit for one Branch invocation.
    class BranchDecision["Branch Decision"] {
        <<Value Object>>
        selectedExit
    }
    class NodeExecution["Node Execution"] {
        <<Entity>>
    }
    NodeExecution "1" *-- "0..1" BranchDecision : records
    note for BranchDecision "Branch returns one validated exit. Graph Execution records it on<br/>the Node Execution and commits the pending successor with it.<br/>Resume uses the recorded choice. A failed decision attempt<br/>enables no branch successor."
```

### Scheduler

```mermaid
classDiagram
    direction TB
    accTitle: Scheduler
    accDescr: Determines ready work from the pinned definition and the outcomes of Node Executions in a frame.
    class Scheduler["Scheduler"] {
        <<Domain Service>>
        findReadyWork(frame)
    }
    class Node["Node"] {
        <<Entity>>
    }
    class ExecutionFrame["Execution Frame"] {
        <<Entity>>
    }
    Scheduler ..> Node : determines readiness
    Scheduler ..> ExecutionFrame : reads progress
    note for Scheduler "A Branch enables only its selected exit. A join waits for its required<br/>results. The caller awaits the child’s declared outputs or failure.<br/>A suspended path holds no worker. When all remaining paths depend<br/>on open requests and no work is ready or in flight, run() returns Waiting."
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
    Loader->>Loader: Check default factory support and select a root
    Loader->>Graph: Supply the root ID, graph configuration and node factory
    Graph->>Scope: Construct the nodes and edges in scope
    Graph->>Scope: Mark other roots and their exclusive paths skipped
    Graph-->>Loader: Executable graph
    Loader->>E: Construct with the graph and RuntimeState
    Note over Loader,E: The target importer removes excluded paths and returns a Graph Definition.<br/>The caller binds that definition to an Engine.
```

[DSL loader](../dsl/importer.py) · [Current root handling](../graph/graph.py) · [Multiple roots and shared successors](../../../tests/graph/test_graph.py)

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
    accDescr: When a model returns an unknown category ID, the classifier uses the first configured class as the successful exit. The target Branch validates the ID returned by its decision function.
    participant Model as Model adapter
    participant Classifier as Question classifier
    participant Engine as Graphon engine
    Model-->>Classifier: Proposal with an unknown category ID
    Classifier-->>Engine: Successful result with the first configured class ID as its handle
    Engine->>Engine: Take the edges matching that handle
    Note over Classifier,Engine: If a branch node returns a nonempty, unmatched handle, the scheduler<br/>marks all its outgoing edges skipped. The target Branch rejects<br/>an unknown exit before scheduling.
```

[Category resolution and selected exit](../nodes/question_classifier/question_classifier_node.py) · [Branch scheduling](scheduler.py)
