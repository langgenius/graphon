<!-- knowledge
last_checked: "2026-12-12T19:00:32Z"
-->
# Execution events

Published language · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Execution event

```mermaid
classDiagram
    direction TB
    accTitle: Execution event
    accDescr: An event locates work or a committed outcome within its Graph Execution.
    class ExecutionEvent["Execution event"] {
        <<Domain Event>>
        executionId
        eventType
    }
    class VariableChange["Variable Change"] {
        <<Domain Event>>
        frameId
        selector
        operation
        Variable variable [0..1]
    }
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class Observer["Execution observer"] {
        <<Host Adapter>>
        observe(event)
    }
    ExecutionEvent "0..*" --> "1" GraphExecution : reports on
    ExecutionEvent <|-- VariableChange
    Observer ..> ExecutionEvent : reads
    note for ExecutionEvent "Identify node work by its full node path and frame ID.<br/>Use the work ID for pending work and history position for a committed attempt.<br/>A decision follows its cause. Independent frames can finish in either order."
    note for VariableChange "Report only committed operations, scoped by execution ID, frame ID<br/>and selector. Declarations and assignments carry the resulting Variable,<br/>even when its value is None. A removal carries no Variable.<br/>Earlier events retain their values."
    note for Observer "Adding or removing an observer leaves the execution outcome unchanged.<br/>Observers have read-only access. To change the run, an observer<br/>must submit an explicit command through the execution interface."
```

[Node paths](../runtime/README.md#node-paths) · [Execution controls](../engine/command/README.md) · [Graph inputs and results](../protocols/README.md#graph-inputs-and-results) · [Variable](../variables/README.md#variable)

### Human input events

```mermaid
classDiagram
    direction LR
    accTitle: The Engine turns a request from running work into a question for a person
    accDescr: InputRequired can occur anywhere in a graph, including within a node, at a transition or in a nested call. The Engine records the resume point and new variables before publishing InputRequested.
    class InputRequired {
        <<Domain Event>>
        declarations
        respondentContext
        resumePosition
        localState
    }
    class Engine {
        <<Application Service>>
    }
    class InputRequested {
        <<Domain Event>>
        executionId
        inputRequestId
        fields
        respondentContext
    }
    Engine ..> InputRequired : receives
    Engine ..> InputRequested : publishes
    note for InputRequired "The node declares names, types and any allowed choices.<br/>The Engine supplies the frame and node ID. At a boundary,<br/>the event identifies the node that owns the declarations."
    note for InputRequested "Publish each committed request independently of other questions<br/>and ordered replies. Show the fields and respondent context.<br/>Keep pool selectors and the resume point private."
```

[Input variables](../variables/README.md#input-variables) · [Input Request](../engine/README.md#input-request) · [Parallel input requests](../engine/README.md#parallel-input-requests) · [Human input delivery](../protocols/README.md#human-input)

---

## Current gap

> **User story** · As a host developer, I want a forwarded start event to carry its run identity so that I can distinguish two simultaneous runs.

```mermaid
sequenceDiagram
    accTitle: Identifying the Graph Execution behind a raw start event
    accDescr: Two Graph Executions produce identical raw start events. A consumer forwarding an individual event can retain its origin by carrying the run ID from its stream context.
    participant ExecutionA as Graph Execution A
    actor Reader as Event consumer
    participant ExecutionB as Graph Execution B
    ExecutionA-->>Reader: Started (initial)
    ExecutionB-->>Reader: Started (initial)
    Note over ExecutionA,ExecutionB: Both raw starts match. FrameVariablesUpdatedEvent carries<br/>a frame ID and copies of committed variables. Both event types<br/>rely on the stream context for the run ID.
```

[Current pause event and callback](../protocols/README.md#current-gap) · [Start event payload](graph.py) · [Frame events](frame.py) · [Frame commits](../engine/frame.py) · [Run context](../engine/filter/protocol.py) · [Frame observations and run identity](../../../tests/engine/test_frame_observations.py)
