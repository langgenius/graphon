<!-- knowledge
last_checked: "2026-12-08T09:35:35Z"
-->
# Execution events

Published language · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Execution event

```mermaid
classDiagram
    direction TB
    accTitle: Execution event
    accDescr: Reports a fact about a Graph Execution and identifies the frame, Node Execution or edge when relevant.
    class ExecutionEvent["Execution event"] {
        <<Domain Event>>
        executionId
        eventType
    }
    class GraphExecution["Graph Execution"] {
        <<Aggregate Root>>
    }
    class Observer["Execution observer"] {
        <<Host Adapter>>
        observe(event)
    }
    ExecutionEvent "0..*" --> "1" GraphExecution : reports on
    Observer ..> ExecutionEvent : reads
    note for ExecutionEvent "Each event carries enough context to interpret it after its frame closes.<br/>It identifies the relevant frame, Node Execution or edge.<br/>A variable change reports only committed writes. A dependent<br/>decision follows its cause. Independent frames can progress in either order."
    note for Observer "Adding or removing an observer leaves the execution outcome unchanged.<br/>Observers have read-only access. To change the run, an observer<br/>must submit an explicit command through the execution interface."
```

[Execution controls](../engine/command/README.md) · [Frame observations](../../../tests/engine/test_frame_observations.py)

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
    Note over ExecutionA,ExecutionB: Both raw payloads match.<br/>To preserve their origins, forward each<br/>with the run ID from its stream context.
```

[Current pause event and callback](../protocols/README.md#current-gap) · [Start event payload](graph.py) · [Run context](../engine/filter/protocol.py) · [Run identity across streams and restoration](../../../tests/engine/test_frame_observations.py)
