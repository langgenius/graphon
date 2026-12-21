<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Graph Language scenarios

[Source files before migration](https://github.com/langgenius/graphon/tree/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs) · [Inputs and expected results](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/cases.json) · [Target acceptance criteria](../../docs/acceptance.md#executor-feature-tests)

## Edge migration

> **User story** · As a graph editor developer, I want to save both ends of each connection before import so that the server preserves the layout users see.

```mermaid
sequenceDiagram
    accTitle: Breaking change for all five legacy DSL examples
    accDescr: The source files lack some connection point IDs. Each scenario below uses the version saved by the downstream application after migration.
    actor H as Downstream application
    participant I as DSL Importer
    H->>I: Import the original edge from start to greet
    I-->>H: Reject missing point IDs
    H->>H: Choose "next" and "in" as point IDs<br/>and persist them with the connection
    H->>I: source = [start, next], target = [greet, in]
    I-->>H: [start, next] → [greet, in]
    H->>I: source = start, sourceHandle = next<br/>target = greet, targetHandle = in
    I-->>H: Same two points
    Note over H,I: Graphon never supplies a missing exit_id.<br/>Only the edge ID can default.
```

[Migration steps](../../src/graphon/engine/README.md#breaking-change-in-edge-import) · [Edges and points](../../src/graphon/nodes/README.md#edges-and-points)

## Sequence

[Original Sequence DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/sequence.yml)

> **User story** · As a graph author, I want to turn a name into a greeting so that other graphs can reuse the result.

```mermaid
sequenceDiagram
    accTitle: A greeting from a sequence of three nodes
    accDescr: The only node without an incoming edge starts the graph. The greeting template reads a named input. Output returns the rendered string.
    actor Host
    participant I as DSL Importer
    participant E as Engine
    Host->>I: Import sequence.yml
    I-->>Host: [start, next] → [greet, in]<br/>[greet, next] → [end, in]
    Note over Host,E: Inputs contain Variable("name", String, None).<br/>Outputs contain Variable("greeting", String, None).<br/>Only start has no incoming edge. The node end is an Output.
    Host->>Host: Apply the form’s required rule for name
    Host->>E: Engine(graphs=[sequence], entry=sequence.id)<br/>Run with name = Ada
    E->>E: Declare [start, name] in the frame,<br/>assign Some("Ada") and render the greeting
    E->>E: Output maps [greet, output] to greeting
    E-->>Host: greeting = "Hello, Ada!"
```

## IF-ELSE

[Original IF-ELSE DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/if_else.yml) · [Edge endpoints](../../docs/acceptance.md#edge-endpoints) · [Zero or more successors](../../docs/acceptance.md#if-else-routes)

> **User story** · As a dispatcher, I want a high-priority request expedited so that routine work can stay in the standard queue.

```mermaid
sequenceDiagram
    accTitle: Import both branches and decide at execution time
    accDescr: The importer preserves both explicit points on each branch edge. The decision function chooses a source point by exit ID. All edges leaving that point are enabled.
    actor Host
    participant I as DSL Importer
    participant E as Engine
    participant B as Branch
    Host->>Host: Keep both stored sourceHandle values and save<br/>all missing source and target points on the five edges
    Host->>I: Import the migrated if_else.yml
    I-->>Host: [priority, "true"] → [expedite, in]<br/>[priority, "false"] → [queue, in]
    Host->>E: Engine(graphs=[routing], entry=routing.id)<br/>Run with a priority
    E->>B: Evaluate [start, priority]
    alt high
        B-->>E: "true"
        E->>E: Follow the edge to expedite
        E-->>Host: route = "expedited"
    else low
        B-->>E: "false"
        E->>E: Follow the edge to queue
        E-->>Host: route = "standard"
    end
    Note over Host,E: If only high priorities need action, omit the queue path.<br/>Selecting "false" then ends this path without publishing a route.
```

## Containers

[Original Containers DSL](https://github.com/langgenius/graphon/blob/3da2652794229add19dc92687e29019fd2fd5807/examples/graphs/containers.yml) · [Container contract](../../src/graphon/nodes/README.md#container)

> **User story** · As a batch operator, I want a separate count for each item so that concurrent work produces the same labels as serial work.

```mermaid
sequenceDiagram
    accTitle: A Loop nested in a parallel Iteration
    accDescr: The importer groups each node by direct ownership. Every item gets a separate Loop and each pass opens a fresh frame. Results preserve input order.
    actor Host
    participant I as DSL Importer
    participant E as Engine
    Host->>I: Import containers.yml with root ID "batch"
    I-->>Host: batchGraph.id = "batch"<br/>iterationGraph.id = "batch/iteration"<br/>loopGraph.id = "batch/iteration/loop"
    Note over Host,I: iteration.ref_graph_id = iterationGraph.id<br/>loop.ref_graph_id = loopGraph.id
    Note over Host,I: increment calls no graph: increment.ref_graph_id = "".<br/>Its implementation version is "2". The loop node’s version is "".
    Note over I,E: In each graph, only the node on the left has no incoming edge.<br/>[start, next] → [iteration, in]<br/>[iteration-start, next] → [loop, in]<br/>[loop-start, next] → [increment, in]
    Host->>E: Engine(graphs=[batchGraph, iterationGraph, loopGraph], entry=batchGraph.id)<br/>Run with batch.items = ["A", "B"]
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
    accTitle: Extract a nested graph and supply all three graphs before running
    accDescr: The DSL Importer separates the nested composition from its caller. The host supplies the greeting graph alongside both extracted graphs. Engine entry selects the caller and each graph starts at its own source node.
    actor Host
    participant I as DSL Importer
    participant E as Engine
    participant N as Graph Call nodes
    participant C as Container
    Host->>I: Import the migrated sequence.yml with root ID "sequence"
    I-->>Host: sequence.id = "sequence"
    Host->>Host: In graph_call.yml, replace greet’s reference to sequence.yml<br/>with data.ref_graph_id = "sequence"
    Host->>I: Import the migrated graph_call.yml with root ID "root"
    I-->>Host: root.id = "root" and composeGraph.id = "root/compose"
    Note over Host,I: compose.ref_graph_id = composeGraph.id<br/>greet.ref_graph_id = sequence.id<br/>[compose-start, next] → [greet, in]<br/>[greet, next] → [compose-end, in]
    Host->>E: Engine(graphs=[root, composeGraph, sequence], entry=root.id)
    E->>E: Bind both calls by ref_graph_id
    Host->>E: Run with recipient = Ada
    E->>N: Invoke compose in root
    N->>C: start(composeGraph, name from [start, recipient])
    C-->>N: composeCall
    E->>N: Invoke greet in composeGraph
    N->>C: start(sequence, name from [compose-start, name])
    C-->>N: greetCall
    Note over E,C: Both root and sequence have a node named start.<br/>Their paths are root/start and root/compose/greet/start.<br/>The greeting frame reads [start, name] locally.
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
    H->>E: Engine(graphs=[meeting], entry=meeting.id)<br/>Run with Room 1, 09:00 and Planning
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
    H->>E: Engine(graphs=[meeting], entry=meeting.id,<br/>execution=execution).run()
    E->>E: Schedule reads [schedule, time] and renders When: 10:00
    E-->>H: run() returns Waiting with A open
    H->>R: submitInput(A, {place: "Room 4"})
    H->>E: Engine(graphs=[meeting], entry=meeting.id,<br/>execution=execution).run()
    E->>E: Location reads [location, place] and renders Where: Room 4
    Note over E,H: All three edges enter the end node’s single input point.<br/>[location, next] → [end, in]<br/>[schedule, next] → [end, in]<br/>[subject, next] → [end, in]
    E-->>H: Output publishes where, when and what
    Note over E,H: The original [start, place] and [start, time] stay unchanged.<br/>The target importer maps the legacy end node to Output.
```

[Output](../../src/graphon/nodes/README.md#output) · [Input variables](../../src/graphon/engine/README.md#input-request) · [Human input events](../../src/graphon/engine_events/README.md#human-input-events) · [Parallel input requests](../../src/graphon/engine/README.md#parallel-input-requests) · [Resuming an execution](../../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution)
