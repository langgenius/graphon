<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Execution and routing

## Target design

[Loading and conversion](../../../docs/README.md#load-only-the-current-dsl) · [Edges and points](../nodes/README.md#edges-and-points)

### Entry selection

Choose a starting node before execution. This lets a manual start and
several triggers share work without representing an unchosen entry as a
branch the run skipped. A candidate is any node with no incoming edge
in its own scope, regardless of node type.

> **User story** · As a graph author, I want several triggers to share the same processing steps without activating one another.

```mermaid
sequenceDiagram
    accTitle: Select one start and preserve every reachable alternative
    actor Host
    participant Loader as DSL Loader
    participant Graph
    Host->>Loader: Supply DSL with the chosen starts, if any
    loop Once per retained graph, not per caller
        Loader->>Loader: Use the local default unless the host chose this graph's start
        opt No choice and exactly one candidate
            Loader->>Loader: Use the sole candidate
        end
        break No start selected or selection is not a candidate
            Loader-->>Host: Reject the document
        end
        Loader->>Graph: Keep reachable paths and shared successors
    end
    Loader-->>Host: One Graph Package, one start per graph
```

Partition nested scopes by direct ownership and validate edge endpoints
before pruning. Reject cross-scope edges and retained bindings that
require a discarded producer. Dropping a caller must not drop a target
still referenced by another retained Node.

### Engine

The host supplies one finalized [Graph Package](../../../docs/README.md#graph-package)
and, on resume, the original [Graph Execution](#graph-execution).
The package fixes the entry graph and all targets before dispatch. No
call can substitute a newer graph for a running or suspended one.

### Node Type Registry

The Graph declares `Node.input` and `Node.outputs`. The Engine checks
that each registered implementation and its injected handlers bind only
declared outputs. It cannot infer exits from edges: a selected output
with no successors must still be available.

The Engine owns registration so editors can load packages without
installing custom nodes. Check types, requested versions and bindings
across the entire package before starting work. Keep those bindings
fixed for the run.

```mermaid
classDiagram
    direction LR
    accTitle: One Engine reads a package and starts or resumes a separate execution
    class Package["Graph Package"] {
        <<Value Object>>
        entry_graph_id
    }
    class Engine {
        <<Application Service>>
    }
    class Registry["Node Type Registry"] {
        <<Registry>>
    }
    class Run["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    Engine --> "1" Package : reads
    Engine "1" *-- "1" Registry : owns
    Engine --> Run : starts or resumes
```

### Graph Execution

One aggregate owns everything needed to continue a run. Commit each
outcome, variable change and resulting work together. Otherwise a restart
could repeat a completed step or lose its successor.

```mermaid
classDiagram
    direction TB
    accTitle: One execution owns its progress and history
    class Run["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class Frame["Execution Frame"] {
        <<Entity>>
    }
    class Attempt["Node Execution"] {
        <<Value Object>>
    }
    class Pool["Variable Pool"] {
        <<Value Object>>
    }
    class Request["Input Request"] {
        <<Entity>>
    }
    Run "1" *-- "1..*" Frame : scopes work
    Run "1" *-- "1" Pool : owns
    Run "1" *-- "0..*" Attempt : records in order
    Run "1" *-- "0..*" Request : tracks
    Attempt --> "1" Frame : occurred in
    Request --> "1" Frame : resumes in
```

### Graph Execution lifecycle

Waiting for input releases workers. An explicit pause instead stops the
whole run, even if a response makes work ready. Neither state ends the
execution. Terminal outcomes are final, so loading a finished run never
starts it again.

> **User story** · As an operator, I want to pause a run for maintenance without losing answers submitted during the pause.

```mermaid
stateDiagram-v2
    accTitle: A run ends only on completion, unhandled failure or abort
    [*] --> Active
    state Active {
        [*] --> Running
        Running --> Waiting : only unanswered work remains
        Waiting --> Ready : an answer enables work
        Ready --> Running : resume
    }
    Active --> Paused : pause
    Paused --> Paused : accept input
    Paused --> Active : resume from saved progress
    Active --> Succeeded : root completes
    Active --> Failed : unhandled failure
    Active --> Aborted : abort
    Paused --> Aborted : abort
    Succeeded --> [*]
    Failed --> [*]
    Aborted --> [*]
```

### Node Execution

Record a new outcome for every finished attempt. Three invocations of the
same node are three facts, even when their results match. Retrying must not
rewrite a failure. Bypassed nodes have no attempt, and suspended work stays
in its [frame](../runtime/README.md#execution-frame).

### Input Request

Identify each interruption independently of its field names. A respondent
can safely retry a delivery even if a selector is later reused. Compare
repeat submissions with the accepted answer, not with the pool's current
contents. An identical answer is harmless. A conflict cannot change the run.

### Parallel input requests

Suspend only the requesting work, whether interruption occurs inside a node,
at a transition or in a nested call. A request binds new, locally named
variables to its continuation. Accept the supplied values, settle the request
and release that continuation as one change.

> **User story** · As a reviewer, I want my answer to unblock my branch without waiting for another reviewer.

```mermaid
sequenceDiagram
    accTitle: Resume one path while another is still waiting
    participant Engine
    participant Run as Graph Execution
    actor Host
    par First path
        Engine->>Run: Record request A and its continuation
    and Second path
        Engine->>Run: Record request B and its continuation
    end
    Engine-->>Host: Return control when no work can proceed
    Host->>Run: Answer B in one submission
    Host->>Engine: Resume the same execution
    Engine->>Run: Continue B once, leave A open
```

If work is still running, a valid answer can release its path without a
restart. When all paths wait, returning control does not imply completion.

### Container Runner

Each call gets a fresh frame, even when the same graph is called again.
The caller decides how often to invoke it. One runner can therefore support
single calls, ordered or concurrent collections and repetition without
knowing the caller's policy. Returning results never copies variables back
to the parent. [Scope](../runtime/README.md#assignment-across-scopes)
determines where an assignment belongs.

### Branch Decision

The Engine resolves [`BranchSelectedEvent(exit_id)`](../nodes/README.md#branch)
against the invoking Node’s outputs in its frame, whether the node or an
[injected handler](../protocols/README.md#exception-routing) returned it.
The event supplies only the output's `Point.id`. It cannot name a
different source or schedule a target.

A successful step with at most one exit needs no selection. With several
declared exits it must select exactly one, even if only one has edges.
A missing required selection, duplicate selection or undeclared ID fails
the attempt. A failed attempt commits no choice and enables no successor.

Record the [selected exit](../nodes/README.md#branch) with all the work
it enables. Recording a single edge would lose other destinations and
could not represent a deliberate stop. Recovery must not repeat the
decision, especially when a model could choose differently.

### Scheduler

A join waits until each incoming path has arrived or been ruled out, then
runs once if any arrived. This avoids both premature work on parallel paths
and indefinite waiting for paths the run never took.
