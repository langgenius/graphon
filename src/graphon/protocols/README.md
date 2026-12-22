<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Graph calls and host integrations

## Target design

### Exception routing

Exception policies can vary between hosts without changing the graph
language or the scheduler. The host wraps one node invocation before generic failure handling can
turn exceptions into failed results. The wrapper catches only the configured
exception type, not failures in validation, scheduling or other nodes.
Bind the recovery path to a declared output. Only the wrapper knows
which exception selects it.

Preserve normal results, including any selection. If adding a recovery
exit gives a plain step multiple exits, bind its success exit explicitly.
Only then does the wrapper supply a selection on ordinary success.

> **User story** · As a graph author, I want a lookup timeout to send a request to manual review while unexpected failures remain visible.

```mermaid
sequenceDiagram
    accTitle: A handled exception selects an exit like any other node result
    accDescr: The wrapper passes through normal results and converts only a configured exception into a single branch selection. The Engine sees no exception policy.
    participant Engine
    participant Handler as Injected handler
    participant Implementation as Node implementation
    participant Run as Graph Execution
    Engine->>Handler: Invoke one attempt
    Handler->>Implementation: Run the node
    alt Node selects its own exit
        Implementation-->>Handler: Result including BranchSelectedEvent("p7")
        Handler-->>Engine: Forward the result unchanged
    else Ordinary step with a bound success exit
        Implementation-->>Handler: Normal result
        Handler-->>Engine: Preserve the result and return BranchSelectedEvent("p7")
    else Configured timeout
        Implementation-->>Handler: Raise Timeout
        Handler-->>Engine: Return BranchSelectedEvent("q2") instead of a failure
    else Any other exception
        Implementation-->>Handler: Raise an unmatched exception
        Handler-->>Engine: Propagate the exception
        break Unhandled failure
            Engine->>Run: Record the failed attempt without selecting an exit
        end
    end
    Engine->>Engine: Validate the selection on the invoking node
    Engine->>Run: Commit one decision and the matching work together
```

[Node outcome](../nodes/README.md#branch) · [Branch Decision](../engine/README.md#branch-decision) · [Exception scenarios](../../../docs/acceptance.md#exception-routing)

### Graph targets

The [Graph Package](../../../docs/README.md#graph-package) holds a
single definition for each Graph. Each dashed arrow below represents a
caller's `Node.ref_graph_id`, not an embedded Graph. A Graph can be
the entry in one package and a shared dependency in another.

```mermaid
classDiagram
    direction LR
    accTitle: A calls B and C, both of which use the same definition of D
    class Package["Graph Package"] {
        <<Value Object>>
        entry_graph_id = A
    }
    class A["A : Graph"]
    class B["B : Graph"]
    class C["C : Graph"]
    class D["D : Graph"]
    Package o-- A : entry
    Package o-- B
    Package o-- C
    Package o-- D
    A ..> B : references
    A ..> C : references
    B ..> D : references
    C ..> D : references
```

Resolve both references to the same D before dispatch. Each invocation
gets a [separate frame](../runtime/README.md#execution-frame). A call
can neither fetch a definition nor substitute a different Graph with
the same ID.

### WorkflowTool

A downstream tool can expose an existing graph without starting a second
execution or resolving a different version at call time. The adapter owns
its application's argument names and permissions. It uses the same
[Graph Call](../nodes/README.md#graph-call) as other callers.

### Host service

Keep credentials, connections and deployment policy in host adapters.
A graph can then be inspected without contacting a service. Adapters
return a result or a failure, leaving the execution in control of retries
and changes to its state.

```mermaid
classDiagram
    direction LR
    accTitle: The host supplies services without transferring ownership of the run
    class Service["Host service"] {
        <<Port>>
    }
    class Adapter["Host adapter"] {
        <<Adapter>>
    }
    class Node["Node implementation"]
    Node ..> Service : requests
    Adapter ..|> Service
    Adapter ..> Provider : connects to
```

### Graph inputs and results

The Engine checks the names and types of supplied inputs and published
results against the graph's [declarations](../../../docs/README.md#variable-types-and-selectors).
The host decides which inputs to require so two applications can ask for
different fields without changing the graph.

An omitted input stays declared locally. Falling through to a same-named
ancestor would turn omission into an accidental argument. Publish results
by name instead of exposing a child's private bindings.

### File access

Separate permission to read or write content from permission to pass a
reference. A node can forward an attachment or inspect its metadata
without receiving storage credentials or downloading the bytes.

```mermaid
classDiagram
    direction LR
    accTitle: Content access is optional for holders of a reference
    class Reader["File reader"] {
        <<Port>>
    }
    class Writer["File writer"] {
        <<Port>>
    }
    class Reference["File Reference"] {
        <<Value Object>>
    }
    Reader ..> Reference : opens
    Writer ..> Reference : returns
    Reference *-- Metadata
```

### File reference

A reference identifies particular content, not a location or a transfer
method. Replacing the bytes requires a new identity even if the display
name is unchanged. Metadata such as a known MIME type lets hosts classify
content without imposing one file taxonomy on every application.

### Secret handling by the host

Sensitivity is a use policy, not a value type. A number, a file and a
piece of text can all be confidential. The host can label a binding by
execution, declaring frame and selector without changing how nodes use
its value. Treat derived results independently.

> **User story** · As an application owner, I want to redact a confidential attachment from logs without changing the file a node receives.

```mermaid
sequenceDiagram
    accTitle: A host label follows a declaration rather than its current value
    participant Run as Execution events
    participant Host
    participant Log as Diagnostics
    Run-->>Host: A binding is declared
    Host->>Host: Apply the disclosure policy
    Run-->>Host: A value is assigned
    Host->>Log: Release only permitted information
    Run-->>Host: The value is cleared
    Host->>Host: Keep the label on the declaration
    Run-->>Host: The binding is removed
    Host->>Host: Retire the label before the selector is reused
```

Keep labels with the host across restarts. A value must not become public
merely because a label is missing or its representation has changed.
This keeps the execution independent of retention and disclosure rules.

### Reply delivery

Releasing a reply and confirming receipt are different facts. Only the
host knows whether a recipient acknowledged delivery. Keep that evidence
outside the execution so a reconnect can reconcile uncertain delivery
without rerunning the graph.

### Human input

An interruption asks for values, not necessarily approval. The host
controls presentation and access. The execution owns the request, its
bindings and the continuation. A respondent needs only one submission,
never direct access to a pool or scheduler.

> **User story** · As a reviewer, I want to submit edits and a decision together so that the graph never acts on a partial answer.

```mermaid
sequenceDiagram
    accTitle: Accept the whole answer before releasing the requesting path
    actor Person
    participant Host
    participant Run as Graph Execution
    participant Engine
    Host->>Person: Present an open request
    Person->>Host: Submit the requested fields
    Host->>Run: Submit the authorized response
    alt Invalid response
        Run-->>Host: Keep the request open and its variables unchanged
    else Accepted response
        Run->>Run: Commit values, status and ready work together
        Run-->>Host: Acknowledge this request
        opt The execution is stopped and ready to continue
            Host->>Engine: Resume the updated execution
        end
    end
```

For durable runs, save the request before exposing it and save the
accepted response before resuming. Redelivery then uses the same request
identity instead of asking a person to answer twice.
