<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Graph Language scenarios

[Historical fixtures](https://github.com/langgenius/graphon/tree/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs) · [Inputs and expected results](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/cases.json) · [Target acceptance criteria](../../docs/acceptance.md#executor-feature-tests)

These scenarios describe the target, not runnable copies of the historical
fixtures. The host explicitly calls [`load(dsl)`](../../docs/README.md#load-only-the-current-dsl)
on a current document to obtain a [Graph Package](../../docs/README.md#graph-package).
Short Node names in endpoints, selectors and paths stand for UUIDv4 IDs.
Graph and Point IDs are independent of those labels.

## Sequence

[Original Sequence DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/sequence.yml)

> **User story** · As a graph author, I want to turn a name into a greeting so that other graphs can reuse the result.

```mermaid
sequenceDiagram
    accTitle: A greeting from a sequence of three nodes
    accDescr: The only node without an incoming edge starts the graph. The greeting template reads a named input. Output returns the rendered string.
    actor Host
    participant Loader as DSL Loader
    participant E as Engine
    Host->>Loader: Load the greeting graph
    Loader-->>Host: Package with entry graph sequence<br/>[start, next] → [greet, in]<br/>[greet, next] → [end, in]
    Note over Host,E: Inputs contain Variable("name", String, None).<br/>Outputs contain Variable("greeting", String, None).<br/>Only start has no incoming edge. The node end is an Output.
    Host->>Host: Apply the form’s required rule for name
    Host->>E: Engine(package)<br/>Run with name = Ada
    E->>E: Declare [start, name] in the frame,<br/>assign Some("Ada") and render the greeting
    E->>E: Output maps [greet, output] to greeting
    E-->>Host: greeting = "Hello, Ada!"
```

## Branch selection

[Original IF-ELSE DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/if_else.yml) · [Edge endpoints](../../docs/acceptance.md#edge-endpoints) · [Zero or more successors](../../docs/acceptance.md#branch-selection)

> **User story** · As a dispatcher, I want a high-priority request expedited so that routine work can stay in the standard queue.

```mermaid
sequenceDiagram
    accTitle: A downstream IF-ELSE node chooses a declared exit
    accDescr: The downstream node binds the high-priority case to p7 and the fallback to q2. The Engine follows the selected exit without evaluating priority.
    actor Host
    participant Loader as DSL Loader
    participant E as Engine
    participant N as Downstream IF-ELSE
    Host->>Loader: Load the routing graph
    Loader-->>Host: Package with [start, next] → [priority, in]<br/>[priority, p7] → [expedite, in]<br/>[priority, q2] → [queue, in]
    Host->>E: Register the priority node and run the package
    E->>N: Run with [start, priority]
    alt High priority
        N-->>E: BranchSelectedEvent("p7")
        E->>E: Follow the edge to expedite
        E-->>Host: route = "expedited"
    else Downstream fallback
        N-->>E: BranchSelectedEvent("q2")
        E->>E: Follow the edge to queue
        E-->>Host: route = "standard"
    end
    Note over Host,E: If only high priorities need action, omit the queue path but keep q2.<br/>Selecting q2 then finishes this path without publishing a route.
```

## Containers

[Original Containers DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/containers.yml) · [Container contract](../../src/graphon/nodes/README.md#container)

> **User story** · As a batch operator, I want a separate count for each item so that concurrent work produces the same labels as serial work.

```mermaid
sequenceDiagram
    accTitle: A Loop nested in a parallel Iteration
    accDescr: The loader groups each node by direct ownership. Every item gets a separate Loop and each pass opens a fresh frame. Results preserve input order.
    actor Host
    participant Loader as DSL Loader
    participant E as Engine
    Host->>Loader: Load batch with an Iteration containing a Loop
    Loader-->>Host: Three Graphs in one flat package: batch, itemGraph and passGraph.<br/>entry_graph_id = batch.id
    Note over Host,Loader: iteration.ref_graph_id = itemGraph.id<br/>loop.ref_graph_id = passGraph.id
    Note over Host,Loader: increment calls no graph: increment.ref_graph_id = "".<br/>Its implementation version is "2". The loop node’s version is "".
    Note over Loader,E: In each graph, only the node on the left has no incoming edge.<br/>[start, next] → [iteration, in]<br/>[iteration-start, next] → [loop, in]<br/>[loop-start, next] → [increment, in]
    Host->>E: Engine(package)<br/>Run with batch.items = ["A", "B"]
    par Item A
        E->>E: Count two passes for A
    and Item B
        E->>E: Count two passes for B
    end
    Note over Host,E: All four passes reach batch/iteration/loop/increment.<br/>Each pass runs in a different frame.
    E-->>Host: labels = ["A x 2", "B x 2"]
    Host->>E: Run with batch.items = []
    E-->>Host: labels = [] with no child calls
```

## Graph Call

[Original Graph Call DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/graph_call.yml) · [Sequence](#sequence) · [Graph targets](../../src/graphon/protocols/README.md#graph-targets) · [Node paths](../../src/graphon/runtime/README.md#node-paths) · [Call lifecycle](../../src/graphon/nodes/README.md#graph-call)

> **User story** · As a graph author, I want a nested call to reuse my greeting graph so that the caller can supply a recipient and receive a finished message.

```mermaid
sequenceDiagram
    accTitle: Resolve every call in the same package before running
    accDescr: The host supplies the caller, its nested composition and the greeting definition together. The package chooses the entry graph. Each graph derives its own start from its edges.
    actor Host
    participant Loader as DSL Loader
    participant E as Engine
    participant N as Graph Call nodes
    participant C as Container
    Host->>Loader: Load root with its nested composition<br/>and the shared sequence definition
    Loader-->>Host: One package with root, composition and sequence.<br/>entry_graph_id = root.id
    Note over Host,Loader: compose.ref_graph_id = composition.id<br/>getGreeting.ref_graph_id = sequence.id<br/>[request, next] → [compose, in]<br/>[compose-start, next] → [getGreeting, in]<br/>[getGreeting, next] → [compose-end, in]
    Host->>E: Engine(package)
    E->>E: Bind implementations for all three Graphs
    Host->>E: Run with recipient = Ada
    E->>N: Invoke compose in root
    N->>C: start(composition, name from [request, recipient])
    C-->>N: composeCall
    E->>N: Invoke getGreeting in composition
    N->>C: start(sequence, name from [compose-start, name])
    C-->>N: greetCall
    Note over E,C: The entry and greeting starts have distinct UUIDs.<br/>Their paths are root/request and root/compose/getGreeting/start.<br/>The greeting frame reads [start, name] locally.
    Note over N,C: greetCall.awaitResult() returns greeting = "Hello, Ada!"<br/>composeCall.awaitResult() returns message = "Hello, Ada!"
    E-->>Host: message = "Hello, Ada!"
```

## Human in the loop

[Original meeting DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/human_input.yml)

> **User story** · As a meeting organizer, I want to confirm the time while I wait for a room so that the schedule can be prepared immediately.

```mermaid
sequenceDiagram
    accTitle: The meeting nodes declare their own variables when they need confirmation
    accDescr: The caller supplies the proposed meeting details. Two nodes request confirmation before rendering. Each answer fills a new variable in the original frame. The subject needs no confirmation.
    participant E as Engine
    participant R as Graph Execution
    actor H as Caller
    Note over E,H: The start node has one route to three parallel steps.<br/>[start, next] → [location, in]<br/>[start, next] → [schedule, in]<br/>[start, next] → [subject, in]
    H->>E: Engine(package)<br/>Run with Room 1, 09:00 and Planning
    Note over E,H: The templates use the proposals by default. Here Location and<br/>Schedule each emit InputRequired before rendering and use<br/>the confirmed value in their own namespace on resume.
    par Location declares place
        E->>R: Open A and declare [location, place]
        E-)H: Ask for the place with request ID A
    and Schedule declares time
        E->>R: Open B and declare [schedule, time]
        E-)H: Ask for the time with request ID B
    and Subject finishes
        E->>R: Commit What: Planning
    end
    E-->>H: run() returns Waiting
    H->>R: submitInput(B, {time: "10:00"})
    H->>E: Engine(package, execution=execution).run()
    E->>E: Schedule reads [schedule, time] and renders When: 10:00
    E-->>H: run() returns Waiting with A open
    H->>R: submitInput(A, {place: "Room 4"})
    H->>E: Engine(package, execution=execution).run()
    E->>E: Location reads [location, place] and renders Where: Room 4
    Note over E,H: All three edges enter the end node’s single input point.<br/>[location, next] → [end, in]<br/>[schedule, next] → [end, in]<br/>[subject, next] → [end, in]
    E-->>H: Output publishes where, when and what
    Note over E,H: The original [start, place] and [start, time] stay unchanged.<br/>The node end is an Output.
```

[Output](../../src/graphon/nodes/README.md#output) · [Input variables](../../src/graphon/engine/README.md#input-request) · [Human input events](../../src/graphon/engine_events/README.md#human-input-events) · [Parallel input requests](../../src/graphon/engine/README.md#parallel-input-requests) · [Resuming an execution](../../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution)
