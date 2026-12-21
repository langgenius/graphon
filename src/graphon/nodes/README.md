<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Nodes and Containers

Graph Language bounded context · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Node

```mermaid
classDiagram
    direction TB
    accTitle: A Node declaration in a Graph
    accDescr: Node IDs are unique within a graph. Edges and selectors use local IDs. The Engine binds the node implementation and any graph it calls.
    class Node["Node"] {
        <<Value Object>>
        node_id
        typeKey
        version: str = ""
        ref_graph_id: str = ""
        configuration
        points
    }
    class NodeImplementation["Node implementation"] {
        <<Domain Service>>
    }
    NodeImplementation ..> Node : reads
    note for Node "Node IDs must be unique in this graph and cannot contain “/”.<br/>Other graphs may reuse them. Points and selectors use local IDs.<br/>Configuration is part of the Node and Graph values.<br/>Its keys do not set version or ref_graph_id.<br/>An empty ref_graph_id means the node calls no graph."
    note for NodeImplementation "The Engine resolves the node type and its implementation version.<br/>An empty version requests no specific version."
```

[Edges and points](#edges-and-points) · [Node roles](#node-roles) · [Node paths](../runtime/README.md#node-paths) · [Node Execution](../engine/README.md#node-execution) · [Declaring and reading input variables](../engine/README.md#input-request) · [Human input events](../engine_events/README.md#human-input-events)

### Edges and points

```mermaid
classDiagram
    direction TB
    accTitle: One input point per node and one output point per outgoing route
    accDescr: All incoming edges share a target point. Parallel successors on the same route share a source point. A choice between routes needs a distinct source point for each alternative.
    class Graph {
        <<Value Object>>
        id
    }
    class Edge {
        <<Value Object>>
        id
    }
    class Point {
        <<Value Object>>
        node_id
        exit_id
    }
    class Node {
        <<Value Object>>
        node_id
    }
    Graph "1" *-- "1..*" Node : declares
    Graph "1" *-- "*" Edge : connects local nodes
    Node "1" *-- "*" Point : defines
    Edge "*" --> "1" Point : source
    Edge "*" --> "1" Point : target
    note for Node "All incoming edges share one target point.<br/>Parallel successors on one route share a source point.<br/>Each declared alternative has its own source point."
    note for Point "A node defines each exit_id once. Many edges can reuse it.<br/>Only connected points need IDs. A starting node needs no<br/>target point ID and a terminal node needs no source point ID."
    note for Edge "Both ends name their points explicitly. Only the edge sets direction.<br/>An edge ID is unique in its graph and distinct from every exit_id there."
```

[Importing existing graphs](../engine/README.md#breaking-change-in-edge-import) · [Edge acceptance](../../../docs/acceptance.md#edge-endpoints)

### Node roles

```mermaid
classDiagram
    direction TB
    accTitle: Three roles for built-in and custom nodes
    accDescr: An ordinary node performs a step and may choose an exit. A container node controls calls to other graphs. An output node publishes results or replies. The Engine resolves each concrete type key.
    class Node {
        <<Value Object>>
        typeKey
    }
    class OrdinaryNode["Ordinary Node"] {
        <<Value Object>>
    }
    class ContainerNode["Container Node"] {
        <<Value Object>>
    }
    class OutputNode["Output Node"] {
        <<Value Object>>
        bindings
    }
    class Branch {
        <<Value Object>>
        selectExit(decide)
    }
    class GraphCall["Graph Call"] {
        <<Value Object>>
    }
    class Iteration {
        <<Value Object>>
        items
        mode
    }
    class Loop {
        <<Value Object>>
        guard
        initialState
    }
    Node <|-- OrdinaryNode
    Node <|-- ContainerNode
    Node <|-- OutputNode
    OrdinaryNode <|-- Branch
    ContainerNode <|-- GraphCall
    ContainerNode <|-- Iteration
    ContainerNode <|-- Loop
    note for ContainerNode "Every Container Node names its target Graph directly<br/>in the inherited ref_graph_id field."
    note for Node "A role describes the behavior requested by the declaration.<br/>Any role can start a graph. Loop progress and outstanding calls<br/>belong to the current execution."
```

[Branch](#branch) · [Model capabilities](../model_runtime/README.md#model-capabilities) · [Variable selectors](../runtime/README.md#variable-selector) · [Container](#container) · [Graph Call](#graph-call) · [Iteration](#iteration) · [Loop](#loop) · [Output](#output)

### Templates

```mermaid
classDiagram
    direction TB
    accTitle: A text template is part of a node declaration
    accDescr: The template keeps literal text and placeholders in order. A placeholder uses a variable selector and an optional path. Rendering consumes only the current invocation's read-only inputs.
    class Template {
        <<Value Object>>
        render(inputs) String
    }
    class Part["Template Part"] {
        <<Value Object>>
    }
    class Literal["Literal Text"] {
        <<Value Object>>
        text
    }
    class Placeholder {
        <<Value Object>>
    }
    class Selector["Variable Selector"] {
        <<Value Object>>
    }
    class Path["Value Path"] {
        <<Value Object>>
    }
    Template *-- "0..*" Part : in order
    Part <|-- Literal
    Part <|-- Placeholder
    Placeholder --> "1" Selector : binding
    Placeholder --> "0..1" Path : within value
    note for Template "Render against the invocation’s read-only inputs.<br/>Keep literal text and repeated placeholders in order.<br/>A missing selector, a value of None or an invalid path fails rendering."
    note for Placeholder "Interpolate text and scalar values once.<br/>Bind structured values and file attachments directly<br/>to preserve their types."
```

[Reading values for a template](../runtime/README.md#reading-values-for-a-template) · [Output](#output) · [File access](../protocols/README.md#file-access)

### Output

```mermaid
classDiagram
    direction TB
    accTitle: One Output node type for named results and replies
    accDescr: Output publishes bound values. A reply uses a template and optional attachments. The execution can continue along the node’s outgoing edges.
    class Node {
        <<Value Object>>
    }
    class Output["Output Node"] {
        <<Value Object>>
        bindings
        replyTemplate [0..1]
    }
    Node <|-- Output
    note for Output "Output maps visible values to result names using selectors<br/>and optional value paths. A reply binds rendered text and<br/>optional attachments. Any Output can have successors."
    note for Node "The execution follows the declared edges after each step.<br/>At completion the caller receives only the results published<br/>on the executed paths."
```

#### Migrating legacy end and answer nodes

> **User story** · As a graph author, I want my imported graph to emit a reply and keep running so that users can follow its progress.

```mermaid
sequenceDiagram
    accTitle: Translate legacy outputs at the DSL boundary
    accDescr: The DSL Importer preserves local node IDs, output bindings and edges. The Engine sees the same output type for legacy and native graphs.
    participant I as DSL Importer
    participant G as Graph
    participant E as Engine
    alt Legacy end
        I->>G: Map the original result names to selectors<br/>and optional paths on the Output node
    else Legacy answer
        I->>G: Keep the reply template and file bindings on the Output node
    end
    Note over I,G: Keep the node ID, downstream bindings and retained edges.<br/>Only the importer handles legacy type keys.
    E->>G: Read the node
    G-->>E: output with its bindings and edges
    E->>E: Publish and follow<br/>outgoing edges
```

[Reply stream](../engine/filter/builtin/response_stream/README.md#reply-stream) · [Current legacy formats](../engine/filter/builtin/response_stream/README.md#current-gap) · [Output scenarios](../../../docs/acceptance.md#output-compatibility)

### Container

[![UML class diagram. Each Container Node names a supplied Graph by ref_graph_id. Graph Call runs it once. Iteration starts one call per item, serially or concurrently. Loop awaits each pass before starting another. They can nest in either order. Each call takes a Graph and typed inputs and returns a handle to its published results or failure.](../../../docs/diagrams/container.svg)](../../../docs/diagrams/container.svg)

[Entry selection](../engine/README.md#entry-selection) · [Execution Frame](../runtime/README.md#execution-frame)

### Graph Call

> **User story** · As a graph author, I want to call a shared graph from a nested step so that several graphs can reuse the same logic.

```mermaid
sequenceDiagram
    accTitle: One call to a graph bound at Engine construction
    accDescr: The Engine binds ref_graph_id to a supplied graph. Each invocation starts that graph once in the same Graph Execution and receives its published results or a failure.
    participant N as Graph Call invocation
    participant C as Container<br/>«Port»
    participant Call as Container Call
    participant R as Graph Execution<br/>«Entity, Aggregate Root»
    participant F as Child frame
    Note over N,C: The Engine has already bound ref_graph_id to a Graph.<br/>A call can only start this target.
    N->>N: Map caller values to input names<br/>using selectors and optional paths
    N->>C: start(graph, bound inputs)
    C->>R: Open one child frame for this invocation
    R->>F: Declare inputs in the child scope<br/>and assign only supplied values
    C-->>N: Container Call
    N->>Call: awaitResult()
    Note over N,F: Node outputs bind locally, even if a parent uses the same selector.<br/>Explicit assignments update the nearest declaration.<br/>A wait preserves the child frame and its caller’s outstanding call.
    F-->>R: Return published results or an unhandled failure
    R->>R: Record the result and the caller's pending work together
    Call-->>N: Return the recorded result
```

[Graph targets](../protocols/README.md#graph-targets) · [Container Runner](../engine/README.md#container-runner) · [Assignment across scopes](../runtime/README.md#assignment-across-scopes) · [Nested call example](../../../examples/graphs/README.md#graph-call)

### Branch

[![UML class diagram. IF-ELSE defines each branch once, including false. Each branch has at least one outgoing edge. Branch validates one exit returned by the decision function. Graph Execution records that source point and the work for every matching edge together.](../../../docs/diagrams/branch.svg)](../../../docs/diagrams/branch.svg)

[Decision Function](../protocols/README.md#decision-function) · [Branch Decision](../engine/README.md#branch-decision) · [IF-ELSE example](../../../examples/graphs/README.md#if-else) · [Branch coverage](../../../docs/acceptance.md#if-else-branch-coverage)

### Iteration

> **User story** · As a batch operator, I want to process items concurrently and receive their results in input order so that I can pair each result with its request.

```mermaid
sequenceDiagram
    accTitle: One Container call per item
    accDescr: Iteration supplies the same Graph with different inputs to each call. It collects successful results by input position in both execution modes.
    participant I as Iteration invocation
    participant C as Container<br/>«Port»
    participant Call as Container Call
    alt Serial
        loop For each input item in order
            I->>C: start(graph, item bindings)
            C-->>I: Distinct call
            I->>Call: awaitResult() on that call
            Call-->>I: Container Result
        end
    else Concurrent
        loop For each item as capacity permits
            I->>C: start(graph, item bindings)
            C-->>I: Distinct call for this input position
        end
        Note over I,Call: Result order does not order writes to shared variables.<br/>Use local results or order dependent writes in the graph.
        I->>Call: Collect the result of each call by input position
    end
    Note over I,Call: An empty collection starts zero calls and returns an empty list.<br/>Successful items keep their input order. The caller applies its<br/>declared failure policy to a failed item.
    Note over I,Call: When flattening, use the common element type of nonempty arrays<br/>and typed empty arrays. Ignore empty arrays with no known type.<br/>If no common type exists, leave the element type unresolved.
```

[Iteration and downstream List Operator cases](../../../tests/workflows/test_full_engine_events.py)

### Loop

> **User story** · As a graph author, I want another pass while the review is incomplete so that I can refine the result until the exit condition holds.

```mermaid
sequenceDiagram
    accTitle: One fresh Container call per passing guard
    accDescr: Each pass sees the Loop node’s variables unless it declares the same selector locally. The Loop checks the guard between calls.
    participant L as Loop invocation
    participant C as Container<br/>«Port»
    participant Call as Container Call
    L->>L: Declare and initialize the loop variables in this node’s frame
    loop While the guard holds
        L->>C: start(graph, call inputs)
        C-->>L: Fresh call for this pass
        L->>Call: awaitResult()
        Call-->>L: Container Result
        alt Success
            L->>L: Read the current loop variables and test the guard again
        else Unhandled failure
            break Fail this Loop invocation
                L->>L: Record the cause
            end
        end
    end
    Note over L,Call: A false initial guard starts zero calls. On normal exit,<br/>the Loop returns its declared outputs from the final state.
```

### Routing a batch of requests

> **User story** · As a support lead, I want each request routed independently so that I get one disposition per request in the original order.

[![UML activities. Intake delegates to a Loop. Each pass starts Route Request through Container. Graph Execution records one exit and all matching work. The review branch flags the request and alerts the team before the two paths join. The false branch marks it routine. An empty batch returns an empty list.](../../../docs/diagrams/control-flow.svg)](../../../docs/diagrams/control-flow.svg)

[Batch routing acceptance](../../../docs/acceptance.md#routing-and-recovery-in-a-batch)

---

## Current gap

```mermaid
classDiagram
    direction TB
    accTitle: Two representations currently handle mixed text and references
    accDescr: Response nodes can keep a template with unbound selectors. Other consumers resolve strings into a SegmentGroup that mixes formatting with the variable type system.
    class Template["nodes.base.template.Template"] {
        <<Implementation>>
    }
    class Convert["convert_template"] {
        <<Function>>
    }
    class Group["SegmentGroup"] {
        <<Implementation>>
        text
        log
        markdown
    }
    Convert ..> Group : returns resolved segments
    note for Template "Answer resolves references at render time.<br/>A missing value produces empty text."
    note for Group "HTTP uses text for requests and log for masked diagnostics.<br/>LLM prompts extract files from the resolved segments.<br/>Preserve masking and bind attachments separately during migration."
```

[Response template](base/template.py) · [Answer rendering](answer/answer_node.py) · [Current resolution](../variables/template_resolution.py) · [Segment Group](../variables/segment_group.py) · [HTTP rendering](http_request/executor.py) · [Prompt attachments](llm/llm_utils.py) · [Template examples](../../../tests/variables/test_template_resolution.py)

```mermaid
classDiagram
    direction LR
    accTitle: The runtime still classifies entry and branching separately
    accDescr: Current node implementations declare execution categories. The target derives the starting node from local edges and lets an ordinary node choose an exit.
    class Node {
        <<Entity>>
    }
    class NodeExecutionType {
        <<enumeration>>
        EXECUTABLE
        ROOT
        BRANCH
        CONTAINER
        RESPONSE
    }
    Node --> NodeExecutionType : execution type
    note for NodeExecutionType "Valid entries include ROOT nodes and the iteration-start<br/>and loop-start types. The Scheduler routes BRANCH nodes<br/>by the selected exit. Legacy end and answer use RESPONSE."
```

[Execution categories](../enums.py) · [Entry validation](../graph/validation.py) · [Branch scheduling](../engine/scheduler.py) · [Legacy output handling](../engine/filter/builtin/response_stream/README.md#current-gap)

> **User story** · As a node developer, I want to return a step outcome so that the execution layer can identify its invocation when it publishes events.

```mermaid
sequenceDiagram
    accTitle: A step currently publishes attributed execution events
    accDescr: Even direct execution of a node requires a bound execution identity. The target node reports a step outcome to the execution layer.
    actor Caller
    participant Node as Node<br/>«Entity»
    Caller->>Node: Invoke a step with a bound execution identity
    Node->>Node: Turn the step outcome into public events
    Node-->>Caller: Attributed execution events
    Note over Caller,Node: The target node reports its outcome.<br/>The execution layer identifies the invocation<br/>and publishes its events.
```

[Base node](base/node.py) · [Direct invocation test](../../../tests/nodes/base/test_node_execution_binding.py)

> **User story** · As a node developer, I want custom steps to use the same execution contracts as built-in steps so that they compose inside a larger graph.

```mermaid
sequenceDiagram
    accTitle: Container requests and branch evaluation in the current nodes
    accDescr: The engine accepts separate request shapes for Loop, Iteration and custom containers. IF-ELSE evaluates its conditions inside its own run method.
    participant N as Node
    participant E as Engine
    Note over N,E: The default DSL factory has no graph-call binding.<br/>Human input currently depends on a dedicated node and host callback.
    alt Loop, Iteration or custom container
        N->>E: Submit the handler’s request
        Note over N,E: Built-in handlers use a root node ID to open a subgraph from<br/>the parent’s scoped configuration. A custom handler interprets<br/>its own payload. The target uses the prebound Graph.
    else IF-ELSE
        N->>N: Evaluate the configured cases in order
        N-->>E: Return the selected exit as edge_source_handle
        Note over N,E: The target supplies the evaluation as a decision function.<br/>Branch validates the exit ID.
    end
```

[Default DSL factory](../dsl/node_factory.py) · [Human Input callback](../protocols/README.md#current-gap) · [Container requests](container_effects.py) · [Child frame construction](../engine/frame.py) · [Container handler](../engine/container_handler/protocol.py) · [IF-ELSE](if_else/if_else_node.py)
