<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Execution state and recovery

## Target design

### Execution Frame

A call site can run more than once, even concurrently. Give each invocation
a frame so it can wait, complete or resume independently. Closing a frame
must never delete its parent's bindings.

```mermaid
classDiagram
    direction TB
    accTitle: One execution owns one pool and a hierarchy of scopes
    class Run["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class Frame["Execution Frame"] {
        <<Entity>>
    }
    class Pool["Variable Pool"] {
        <<Value Object>>
    }
    class Binding["Variable binding"] {
        <<Value Object>>
    }
    Run "1" *-- "1" Pool
    Run "1" *-- "1..*" Frame
    Frame --> "0..1" Frame : parent
    Pool *-- "0..*" Binding
    Frame ..> Pool : supplies lookup scope
```

### Variable Pool

One pool per execution lets nested calls share deliberately without
copying values back or giving each kind of container its own rules.
A frame supplies the scope, not a second pool. Committing a replacement
preserves values already seen by readers and [observers](../engine_events/README.md#frame-variable-updates).

#### Assignment across scopes

A declaration creates a local binding. An assignment changes the nearest
declaration that a read would find for the exact selector. Never search
siblings or skip an incompatible local declaration to find a convenient
outer type. This keeps the variable an author reads and the one they
change identical.

> **User story** · As a graph author, I want nested work to update a shared counter unless I deliberately give it a local counter.

```mermaid
sequenceDiagram
    accTitle: Shadowing applies to one binding, not an entire namespace
    participant Root as Parent scope
    participant Pool as Variable Pool
    participant Child as Child scope
    Root->>Pool: Declare a counter and a label
    Child->>Pool: Assign the counter
    Pool-->>Root: The shared counter changes
    Child->>Pool: Declare a local counter
    Child->>Pool: Assign the counter again
    Pool-->>Child: Only the local counter changes
    Child->>Pool: Read the label
    Pool-->>Child: The parent label remains visible
```

Inputs and node outputs declare locally. Authors decide whether to share
other state. Concurrent writes have no guaranteed order, so order the
writers or combine local results when that order matters.

#### Assigning and clearing a value

Clearing keeps the name, declared type and shadowing in place. Removing
a local declaration exposes the current outer value. Reusing the name
then creates a new binding. This distinction keeps an empty input from
accidentally reading a caller's value.

### Variable Selector

Keep the two-part selector independent of nesting. Authors identify the
producer and variable, not the frame. In examples, names such as
`lookup` stand for producer UUIDs. A value path selects fields or indices
**after** lookup. A missing field never redirects a read to another binding.

#### Reading values for a template

> **User story** · As a message author, I want to include one order item and its total without declaring a variable for every field.

```mermaid
sequenceDiagram
    accTitle: Select the order before reading a field
    participant Template
    participant Scope as Current scope
    participant Order as Selected value
    Template->>Scope: Select [lookup, order]
    Scope-->>Template: The nearest order
    Template->>Order: Read items[0].name
    Order-->>Template: Coffee
    Template->>Scope: Select [lookup, total]
    Scope-->>Template: 12
    Template->>Template: Render “Coffee, total 12”
```

### Node paths

A Node's UUIDv4 identifies the entity within a package. A path explains
how execution reached it: the entry graph ID, the calling Node IDs in
order and the current Node ID. Repeating a call at one path creates a
fresh frame. The paths below use readable labels for Node UUIDs.

> **User story** · As an operator, I want to tell which caller produced a reply when two steps share one graph.

```mermaid
sequenceDiagram
    accTitle: Different call sites and repeated invocations
    participant Orders
    participant Shared as Shared greeting graph
    actor Operator
    Orders->>Shared: Call from home
    Shared-->>Operator: Reply from orders/home/render
    Orders->>Shared: Call from work
    Shared-->>Operator: Reply from orders/work/render
    Orders->>Shared: Call from home again
    Shared-->>Operator: Reply from orders/home/render in a new frame
```

### Saving a Graph Execution

Save one consistent execution at a commit boundary. Keep the current
pool, frame hierarchy, attempts and pending work together, including open
requests and partially released replies. Otherwise a restart could pair
a new value with an old decision or release the same text twice.

Reject stale saves so one respondent cannot overwrite another's answer.
After a conflict, reload and [retry the same submission](../engine/README.md#input-request).

The host retains the exact [Graph Package](../../../docs/README.md#graph-package)
for each execution. Graph and Node IDs survive edits, so matching IDs
alone do not establish that resuming is safe. Connections and credentials
belong to the environment that resumes it.

### Loading an execution

Inspection needs no running Engine or live adapters. To continue, supply
the saved execution and its original package. If the package is no longer
available, stop recovery rather than run a new definition.

### Resuming an interrupted Graph Execution

> **User story** · As an editor, I want to submit revised text while the Engine is stopped so that delivery uses my wording after restart.

[![UML sequence. The host submits input to the saved execution before restarting it with the same package.](../../../docs/diagrams/resume-execution.svg)](../../../docs/diagrams/resume-execution.svg)

### Replay and retry

Replay explains what happened. It reads committed attempts and accepted
decisions without calling a node, reconstructing past pools or publishing
variable updates. Retry does real work. Reconcile uncertain external
effects before repeating them.

```mermaid
classDiagram
    direction LR
    accTitle: Inspection preserves history while a retry adds a new fact
    class Run["Graph Execution"] {
        <<Entity, Aggregate Root>>
    }
    class Attempt["Node Execution"] {
        <<Value Object>>
    }
    class Replay["Read-only replay"]
    Run *-- "0..*" Attempt : records
    Replay ..> Attempt : reads
    Run --> "0..1" Run : retries a terminal failure of
```

A retry during a live run adds an attempt to that execution. Retrying
after a terminal failure starts a linked execution with the recorded
prerequisites, preserving the original failure as a final outcome.
