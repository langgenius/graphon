<!-- knowledge
last_checked: "2026-12-21T19:29:43Z"
-->
# Execution events

## Target design

### Execution event

[`BranchSelectedEvent`](../nodes/README.md#branch) is a node event consumed by
the Engine. Only an accepted decision can become an observation. This
distinction prevents an invalid choice from looking like committed work.

Publishing after commit lets the host replay an observation without
running a step twice.

```mermaid
classDiagram
    direction LR
    accTitle: A committed outcome can be observed without controlling the run
    class Run["Graph Execution"] {
        <<Aggregate Root>>
    }
    class Event["Execution event"] {
        <<Domain Event>>
    }
    class Observer {
        <<Host Adapter>>
    }
    Engine --> Run : commits progress
    Engine ..> Event : publishes
    Observer ..> Event : observes
```

Preserve cause before effect, not a global order across independent frames.
A [node path](../runtime/README.md#node-paths) tells the host where work
happened. A frame and an attempt distinguish repeated work at that site.

### Frame variable updates

Report changes in commit order for the **declaring scope**. A child can
[assign a parent's variable](../runtime/README.md#assignment-across-scopes),
so identifying only the writer would point to the wrong binding. Report
a type assertion only when it resolves missing type information. Rejected
writes produce no update.

```mermaid
classDiagram
    direction LR
    accTitle: Variable updates identify their owner without retaining a write history
    class Update["Frame variable update"] {
        <<Domain Event>>
    }
    class Binding["Variable binding"] {
        <<Value Object>>
    }
    class Selector {
        <<Value Object>>
    }
    class Scope["Frame ID"]
    Update --> "1" Scope : identifies the declaring scope
    Update --> "0..*" Binding : declares, assigns, clears or refines
    Update --> "0..*" Selector : removes
    Binding --> "1" Selector : named by
```

Clearing preserves a declaration. Removal reports just the selector so
the host can retire any [labels](../protocols/README.md#secret-handling-by-the-host)
before that name is reused. Later writes cannot change an earlier event.
Only live observers receive updates. Loading or resuming a run does not
reissue them, so the host decides what to retain. Disabling notifications
must not disable pool updates or affect recovery.

### Human input events

Publish each question as soon as the execution has recorded where to
continue. A respondent can answer it without seeing internal selectors
or waiting for another branch's reply.

> **User story** · As a respondent, I want to answer my own question even while someone else is deciding.

```mermaid
sequenceDiagram
    accTitle: Independent questions can be answered in any order
    participant Work as Running work
    participant Run as Graph Execution
    actor Host
    par First interruption
        Work->>Run: Request input for one path
        Run-->>Host: Publish the first committed request
    and Second interruption
        Work->>Run: Request input for another path
        Run-->>Host: Publish the second committed request
    end
    Host->>Run: Answer the second request
    Note over Run,Host: The first request remains open
```
