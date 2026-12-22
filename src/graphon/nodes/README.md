<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Nodes

## Target design

### Node

A Node keeps its UUIDv4 `id` when an author edits its `type`,
configuration, implementation version or graph target. The ID names the
work across edits. A [Node Execution](../engine/README.md#node-execution)
records one attempt, so retries never change the Node. The
[Graph Package](../../../docs/README.md#graph-package) fixes the
configuration used by a run.

### Edges and points

Both roles use the same value type, `Point(node_id, id)`. The first ID
identifies the Node. The second is unique across its input and outputs.
Declare the roles on the Node so an output with no successors remains a
valid choice.

```mermaid
classDiagram
    direction LR
    accTitle: A Graph owns Nodes and Edges. Every edge connects an output to an input.
    class Graph {
        <<Entity, Aggregate Root>>
        id : string
    }
    class Node {
        <<Entity>>
        id : UUIDv4
        type : string
        version : string
        ref_graph_id : string
    }
    class Edge {
        <<Value Object>>
        id : string
    }
    class Point {
        <<Value Object>>
        node_id : UUIDv4
        id : string
    }
    Graph *-- "1..*" Node
    Graph *-- "0..*" Edge
    Node *-- "0..1" Point : input
    Node *-- "0..*" Point : outputs
    Edge "*" --> "1" Point : source (output)
    Edge "*" --> "1" Point : target (input)
```

Incoming edges share a single input. Edges on one route share an output.
Neither fan-in nor fan-out requires extra Point declarations. The
[Point in this checkout](../graph/README.md#connection-points) still
calls the second field `exit_id`.

### Node roles

A graph declares a node. It does not execute one. At runtime the host
can supply a step, a caller or a publisher. Treat these as implementation
roles so the same graph can be edited without installing them. The node
with no incoming edges runs first, regardless of role. Any role can
select a declared exit.

```mermaid
classDiagram
    direction TB
    accTitle: Three responsibilities, independent of the catalogue of node types
    class Role["Node implementation"] {
        <<Domain Service>>
    }
    class Ordinary["Ordinary Node"]
    class Container["Container Node"]
    class Output["Output Node"]
    Role <|-- Ordinary
    Role <|-- Container
    Role <|-- Output
    Container ..> Call : starts
    Output ..> Result : publishes
```

### Templates

Separate literal text from placeholders so an inserted value cannot become
another instruction. Resolve each [variable before its fields](../runtime/README.md#reading-values-for-a-template).
A missing value must not silently disappear from a message. Pass structured
values and attachments as typed data to avoid losing their meaning in text.

```mermaid
classDiagram
    direction LR
    accTitle: A placeholder identifies a binding before it selects part of the value
    Template *-- "0..*" Part : in order
    Part <|-- Literal
    Part <|-- Placeholder
    Placeholder --> "1" Selector : binding
    Placeholder --> "0..1" Path : inside the value
```

### Output

Publishing a result and ending a run are independent. An Output can reply
early and still have successors. A caller receives only the named results
published on executed paths. Attachments stay separate from rendered text
so that [reply delivery](../protocols/README.md#reply-delivery) can preserve
the original content.

### Container

Keep each call's graph, inputs and published results independent of its
caller's repetition policy. A nested graph can then be reused once, for a
collection or until a condition changes.

[![UML class diagram of Graph Call, Iteration and Loop sharing a Container call contract.](../../../docs/diagrams/container.svg)](../../../docs/diagrams/container.svg)

### Graph Call

Call the [bound target](../protocols/README.md#graph-targets) once. A
fresh frame keeps local outputs private even when two callers use the
same graph. Suspending the child preserves its outstanding call, so
resumption cannot accidentally start a second invocation.

### Branch

Branching is an outcome of a node invocation, not a fourth node role.
Any implementation can return `BranchSelectedEvent(exit_id)`. It names one
declared output by its `Point.id`, never an edge or a successor. This lets graph
authors connect, fan out or leave an exit open without changing the node.

Exit IDs are opaque. A downstream IF-ELSE node binds conditions and any
fallback to IDs. Even `"false"` can identify an ordinary case. A fallback
is a choice made by that node, never a response to an unconnected exit.

[![UML class diagram. A downstream condition or an injected exception handler produces the same BranchSelectedEvent. The Engine validates a local exit and commits a Branch Decision with its work.](../../../docs/diagrams/branch.svg)](../../../docs/diagrams/branch.svg)

[Exception routing](../protocols/README.md#exception-routing) · [Branch Decision](../engine/README.md#branch-decision) · [Downstream example](../../../examples/graphs/README.md#branch-selection) · [Branch scenarios](../../../docs/acceptance.md#branch-selection)

### Iteration

A collection can be processed concurrently without changing the order of
its results. Bind each item in its own call and collect by input position.
An empty collection requires no call. Failure policy belongs to the caller,
not to a shared scheduler.

### Loop

Test the guard before each fresh call so an initially satisfied stop
condition does no work. Finish one call before starting the next. Keep
loop-carried state in the caller's scope so local outputs from one pass
cannot leak into the next.

### Routing a batch of requests

> **User story** · As a support lead, I want each request routed independently so that the batch returns one disposition per request in the original order.

[![UML activities. Intake delegates to a Loop. Each pass starts Route Request through Container. Graph Execution records one exit and all matching work. The review branch flags the request and alerts the team before the two paths join. The other exit marks it routine. An empty batch returns an empty list.](../../../docs/diagrams/control-flow.svg)](../../../docs/diagrams/control-flow.svg)
