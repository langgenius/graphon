<!-- knowledge
last_checked: "2026-12-15T21:23:01Z"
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
    class GraphExecution["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class Observer["Execution observer"] {
        <<Host Adapter>>
        observe(event)
    }
    ExecutionEvent "0..*" --> "1" GraphExecution : reports on
    Observer ..> ExecutionEvent : reads
    note for ExecutionEvent "Identify node work by its full node path and frame ID.<br/>Use the work ID for pending work and history position for a committed attempt.<br/>A decision follows its cause. Independent frames can finish in either order."
    note for Observer "Subscribe to the raw event stream or Layer.on_event.<br/>The host decides what to retain and redact. Observation is read-only.<br/>To change the run, submit a command through the execution interface."
```

[Node paths](../runtime/README.md#node-paths) · [Execution controls](../engine/command/README.md) · [Frame variable updates](#frame-variable-updates)

### Frame variable updates

```mermaid
classDiagram
    direction TB
    accTitle: Live updates by declaring frame
    accDescr: With frame events enabled, the Engine reports committed declarations, assignments, type changes and removals to live subscribers. Loading or resuming a run never replays earlier updates.
    class FrameVariablesUpdatedEvent {
        <<Domain Event>>
        execution_id
        frame_id
        VariableBinding[] declarations
        VariableBinding[] variables
        VariableBinding[] type_assertions
        VariableSelector[] removed_selectors
    }
    class VariableBinding {
        <<Value Object>>
    }
    FrameVariablesUpdatedEvent --> "0..*" VariableBinding : reuses pool bindings
    note for FrameVariablesUpdatedEvent "After commit, group changes by the declaring frame’s ID,<br/>even when a child assigns an ancestor’s variable. Report each<br/>change once, in commit order for that scope. Rejected writes<br/>and unchanged type assertions produce no update.<br/>Disabling frame events leaves pool updates intact."
    note for VariableBinding "Each binding pairs a selector with the resulting Variable.<br/>Clearing appears in variables with value None. Removal reports<br/>only the selector. Later writes cannot change an earlier event."
```

[Variable Pool](../variables/README.md#variable-pool) · [Graph inputs and results](../protocols/README.md#graph-inputs-and-results) · [Host labels and disclosure](../variables/README.md#secret-handling-by-the-host) · [Acceptance](../../../docs/acceptance.md#variable-replacement)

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

> **User story** · As a host developer, I want to identify the run behind a forwarded event so that I can distinguish two simultaneous runs.

```mermaid
sequenceDiagram
    accTitle: Raw starts and frame updates currently rely on stream context
    accDescr: A consumer forwarding an individual event needs the run ID from the stream. The current frame update reports replacements without distinguishing the different operations.
    participant ExecutionA as Graph Execution A
    actor Reader as Event consumer
    participant ExecutionB as Graph Execution B
    ExecutionA-->>Reader: Started (initial)
    ExecutionB-->>Reader: Started (initial)
    ExecutionA-->>Reader: Frame update with frame ID and copies of committed variables
    Note over ExecutionA,ExecutionB: Neither event type carries the run ID. A write to a shared pool<br/>produces an update for every frame using it. Updates do not<br/>distinguish declarations, type assertions or removals.
```

[Current pause event and callback](../protocols/README.md#current-gap) · [Start event payload](graph.py) · [Frame events](frame.py) · [Frame commits](../engine/frame.py) · [Run context](../engine/filter/protocol.py) · [Frame observations and run identity](../../../tests/engine/test_frame_observations.py)
