<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Graph calls and host integrations

Graph Language ports and host integrations · [Domain map](../../../docs/architecture.md#domain-map)

## Target design

### Decision Function

> **User story** · As a graph author, I want the decision function to receive my inputs and permitted exits so that its answer can select a valid route.

```mermaid
sequenceDiagram
    accTitle: Binding the decision function for one attempt
    accDescr: IF-ELSE or a custom node binds a callable to read-only inputs. Branch checks the result against declared exits, including those without successors.
    participant E as Graph Execution
    participant Binder as IF-ELSE or custom node
    participant B as Branch
    participant F as Bound decision function
    Binder->>E: Bind decide() to read-only inputs<br/>and allowed exit IDs
    E->>B: selectExit(decide)
    B->>F: decide()
    alt IF-ELSE
        F->>F: Return the first matching case ID<br/>or the fallback "false"
    else Custom policy
        F->>F: Apply the policy to the inputs<br/>and allowed exit IDs
    end
    F-->>B: Candidate exit ID or failure
    alt The exit ID names a declared branch
        B-->>E: Validated exit ID
        E->>E: Commit the choice and all matching work together
        Note over E,B: With no matching edges the branch ends successfully.<br/>The fallback applies only if no case matched.
    else Invalid result or function failure
        B-->>E: Failed attempt
        E->>E: Record the failure without enabling a successor
    end
```

### Graph targets

```mermaid
classDiagram
    direction TB
    accTitle: Each call targets one graph in the supplied set
    accDescr: The host provides all graphs at construction, including those extracted from nested DSL. Entry selects the root. A node names its target directly by ID.
    class Engine {
        <<Application Service>>
        Engine(graphs, entry, execution?)
    }
    class Graph {
        <<Value Object>>
        id
    }
    class Node {
        <<Value Object>>
        ref_graph_id: str = ""
    }
    Engine --> "1..*" Graph : binds by unique ID
    Graph "1" *-- "1..*" Node : declares
    Node "0..*" --> "0..1" Graph : calls by ref_graph_id
    note for Node "Nodes store only the target ID, never a Graph.<br/>Each Container Node needs one target. Callers can share it."
    note for Engine "The host supplies the complete set and entry ID up front.<br/>Only the host tracks graph versions and restores the original<br/>set on resume. No call loads a graph during execution."
```

[Engine preflight](../engine/README.md#engine) · [Importing nested DSL](../engine/README.md#entry-selection) · [Node paths](../runtime/README.md#node-paths) · [Restoring the original graphs](../runtime/README.md#loading-an-execution)

### WorkflowTool

> **User story** · As an application developer, I want to expose an existing graph through Dify WorkflowTool so that I can call it with my application's tool parameters.

```mermaid
sequenceDiagram
    accTitle: A downstream tool uses the same bound graph as a native call
    accDescr: The host supplies every tool target when it constructs the Engine. A custom node maps tool arguments to the prebound graph’s inputs and invokes the ordinary Container contract.
    actor H as Host
    participant E as Engine
    participant T as Dify tool<br/>«Host Adapter»
    participant C as Container
    participant Call as Container Call
    H->>E: Engine(graphs=[root, toolGraph], entry=root.id)
    E->>E: Bind the tool node’s ref_graph_id to toolGraph
    H->>E: Run the entry graph
    E->>T: Invoke with the bound graph and arguments
    T->>T: Authorize access and map arguments to named inputs
    T->>C: start(toolGraph, inputs)
    C-->>T: One call handle
    T->>Call: awaitResult()
    Call-->>T: Published results or failure
    T-->>E: Return the mapped tool outcome
```

[Built-in Graph Call](../nodes/README.md#graph-call) · [Container Runner](../engine/README.md#container-runner)

### Host service

```mermaid
classDiagram
    direction TB
    accTitle: Host service
    accDescr: Node implementations depend on a service contract. The host binds an implementation for the current environment.
    class HostService["Host service"] {
        <<Port>>
        perform(operation, inputs)
    }
    class NodeImplementation["Node implementation"] {
        <<Domain Service>>
    }
    class Adapter["Service adapter"] {
        <<Host Adapter>>
    }
    NodeImplementation ..> HostService : requests an operation
    Adapter ..|> HostService : implements
    note for HostService "Importing a public contract leaves node registrations unchanged.<br/>Domain objects depend only on the contract."
    note for Adapter "The host binds connections and credentials for each environment.<br/>The adapter receives declared inputs and returns a result or failure.<br/>Graph Execution commits writes and decides whether to retry."
```

### Graph inputs and results

```mermaid
classDiagram
    direction LR
    accTitle: Graph inputs and outputs use Variable
    accDescr: Graph inputs and outputs declare the same Variable type used in the pool. Callers and Output nodes map values by name.
    class Graph {
        <<Value Object>>
        id
        Variable[] inputs
        Variable[] outputs
    }
    class Variable {
        <<Value Object>>
    }
    Graph ..> Variable : declares
    note for Graph "Each declaration is a Variable(name, type, None).<br/>Callers and Output nodes keep selectors and paths in their mappings."
```

[Variables and selectors](../../../docs/README.md#variable-types-and-selectors) · [Output](../nodes/README.md#output)

> **User story** · As a host developer, I want two applications to use the same graph even when only one requires a particular field.

```mermaid
sequenceDiagram
    accTitle: The host applies its own rules for required fields
    accDescr: The host decides which inputs to require and which results it needs. The Engine checks the names and types of supplied values. An omitted input causes no assignment. An explicit None clears the value while keeping its declaration.
    participant H as Host adapter
    participant E as Engine
    participant R as Graph Execution
    alt Start a new execution
        H->>H: Apply application rules and map<br/>supplied inputs by name
        H->>E: Engine(graphs, entry).run(initialInputs)
        E->>E: Check supplied names and types
        break Unknown name or incompatible value
            E-->>H: Reject before dispatch
        end
        E->>R: Bind inputs in the root frame
        R->>R: Declare each input and assign<br/>only the supplied values
        Note over H,R: Each frame declares its own inputs. An omitted input stays at None<br/>and hides any outer declaration of the same selector.<br/>A supplied None clears the local value. Some(value) sets it.
    else Continue a saved execution
        H->>E: Engine(graphs, entry, execution).run()
        E->>R: Use the saved bindings
    end
    loop For each new frame update while subscribed
        E-->>H: FrameVariablesUpdatedEvent after commit
        H->>H: Apply disclosure and retention policies
    end
    E->>E: At completion, check names and types<br/>of published results against graph outputs
    alt Valid results
        E-->>H: Return published names, including those explicitly set to None
        H->>H: Apply application rules to the results
    else Invalid result binding
        E-->>H: Report the binding failure
    end
```

[Startup](../engine/README.md#engine) · [Variable Pool](../runtime/README.md#variable-pool) · [Frame variable updates](../engine_events/README.md#frame-variable-updates) · [Host labels and disclosure](#secret-handling-by-the-host) · [Acceptance](../../../docs/acceptance.md#graph-inputs-and-outputs)

### File access

```mermaid
classDiagram
    direction TB
    accTitle: Nodes request only the file operations they use
    accDescr: The host supplies file references and binds byte access for nodes that need it. Only the host interprets content IDs, manages storage and publishes links.
    class NodeImplementation["Node implementation"] {
        <<Domain Service>>
    }
    class Reader["File Reader"] {
        <<Port>>
        open(reference: FileReference) ByteStream
    }
    class Writer["File Writer"] {
        <<Port>>
        store(content, metadata) FileReference
    }
    class FileStore["Host File Store"] {
        <<Host Adapter>>
    }
    NodeImplementation ..> Reader : reads content
    NodeImplementation ..> Writer : produces a file
    FileStore ..|> Reader
    FileStore ..|> Writer
    note for FileStore "The host supplies a FileReference to run or submitInput.<br/>It owns classification, access checks, storage and link generation.<br/>A write returns a reference to the exact content stored."
    note for Reader "Open returns the referenced bytes or fails if they are unavailable.<br/>Passing a reference, inspecting metadata and replaying history<br/>require no reader."
```

[File reference](#file-reference) · [Human input](#human-input) · [Model calls](../model_runtime/README.md#model-capabilities)

### File reference

```mermaid
classDiagram
    direction TB
    accTitle: A File Reference identifies one version of the content
    accDescr: The variable holds a File Reference with an opaque content ID and metadata. Reading metadata and restoring the reference require no file service.
    class FileReference["File Reference"] {
        <<Value Object>>
        contentId
    }
    class Metadata["File Metadata"] {
        <<Value Object>>
        mimeType [0..1]
        name [0..1]
        sizeInBytes [0..1]
    }
    FileReference *-- "1" Metadata
    note for FileReference "The host assigns the content ID. Changing the bytes<br/>requires a new ID even if the name stays the same."
    note for Metadata "Read metadata without opening the file.<br/>Leave an unknown MIME type unset."
```

[File access](#file-access) · [Acceptance](../../../docs/acceptance.md#typed-inputs-and-files)

### Secret handling by the host

> **User story** · As a host developer, I want a node to process a confidential document while keeping its name and contents out of execution logs, even after a restart.

```mermaid
sequenceDiagram
    accTitle: The host applies its disclosure policy to a variable of any type
    accDescr: The host subscribes to live updates and decides which values to label, redact or retain. The node receives the original value. The host keeps its labels across restarts.
    participant H as Host application
    participant E as Engine
    participant N as Processing node
    H->>H: Mark the document input as secret<br/>in the host policy
    H->>E: Subscribe to the raw event stream or Layer.on_event
    H->>E: Run with a FileReference
    E-->>H: FrameVariablesUpdatedEvent for the document input
    H->>H: Label (execution_id, frame_id, selector)<br/>using the declaring frame’s ID
    H->>H: Redact the assigned value before logging
    Note over H,N: The host decides which updates to retain and for how long.<br/>Graph Execution keeps no log of variable writes.
    E->>N: Supply the original FileReference
    opt Resume after a restart
        H->>H: Restore labels from host storage for this execution
        H->>E: Subscribe to new updates
        H->>E: Engine(graphs, entry, execution).run()
    end
    E-->>H: Cleared binding in variables with value None
    H->>H: Keep the label while the declaration exists
    E-->>H: Report the selector in removed_selectors
    H->>H: Retire the label and classify<br/>any new declaration independently
    Note over H,N: The host classifies derived outputs separately.<br/>Keep raw values out of diagnostics even when a label is unavailable.
```

[Graph inputs and results](#graph-inputs-and-results) · [Frame variable updates](../engine_events/README.md#frame-variable-updates)

### Reply delivery

> **User story** · As a host developer, I want to track delivery separately from execution so that I can retry a failed delivery without running a node again.

```mermaid
sequenceDiagram
    accTitle: Releasing a reply and confirming its delivery
    accDescr: Graphon records reply progress. The host handles persistence, transport and acknowledgements from the recipient.
    participant Replies as Reply stream<br/>«Projection»
    participant Host as Host application
    actor Reader
    Replies-->>Host: Release eligible content
    Note over Replies,Host: Graph Execution records how far the reply has progressed.<br/>The host persists the execution and tracks delivery separately.
    Host->>Reader: Deliver content
    alt Receipt confirmed
        Reader-->>Host: Acknowledge delivery
        Host->>Host: Record the acknowledgement
    else Receipt uncertain
        Host->>Host: Reconcile delivery using the host’s delivery policy
    end
```

[Reply lifecycle](../engine/filter/builtin/response_stream/README.md#reply-lifecycle) · [Loading an execution](../runtime/README.md#loading-an-execution)

### Human input

> **User story** · As a reviewer, I want to submit my edits and decision once so that the graph can continue without asking me to manage its state.

```mermaid
sequenceDiagram
    accTitle: One valid submission settles the request
    accDescr: The caller presents fields from InputRequested. Graph Execution derives the target frame and selectors from the request. The same command accepts input while the Engine is active or after run has returned.
    participant E as Engine
    participant R as Graph Execution
    participant H as Caller
    actor U as Reviewer
    E->>R: Record the declarations, open request and resume point
    Note over E,H: For durable runs, save before publishing.<br/>Redeliver an open request with the same IDs after restart.
    E-)H: InputRequested(executionId, inputRequestId, fields, respondentContext)
    H-)U: Present this question independently
    Note over H,U: Dify can customize forms, delivery and authorization.
    U->>H: Submit comment and decision in one action
    H->>H: Check access and select the execution by ID
    H->>R: submitInput(inputRequestId, values)
    alt Unknown request or invalid fields
        R-->>H: Return errors with no changes to variables or work
    else Already closed
        R-->>H: Acknowledge an identical answer or reject a conflict
    else Valid response to an open request
        R->>R: Assign only supplied fields, mark Submitted and enable this work once
        R-->>H: Accepted
        Note over R,H: Save the updated execution before dispatch in a durable run.<br/>The caller supplies field values only. Graph Execution owns<br/>the selector mapping, request status and scheduling state.
        alt A run is active
            E->>R: Pick up the ready work in the active run
        else The execution is paused
            Note over E,R: Keep the work ready until the caller resumes the execution.
        else The execution is ready after one or more answers
            H->>E: Engine(graphs, entry, execution).run()
            Note over E,R: Resume ready paths in their original frames.<br/>Other requests can remain open.
        end
    end
    Note over E,R: A decision such as approve or revise is a declared value.<br/>Expiry and cancellation close requests under their policy<br/>without supplying any field values.
```

[Human input events](../engine_events/README.md#human-input-events) · [Input variables and request lifecycle](../engine/README.md#input-request) · [Recovery](../runtime/README.md#resuming-an-interrupted-graph-execution) · [Acceptance](../../../docs/acceptance.md#human-input-submissions)

---

## Current gap

```mermaid
classDiagram
    direction TB
    accTitle: Moving application data and file sources behind the host boundary
    accDescr: Current integrations pass source-specific data to Graphon. Switching to named inputs and opaque file references breaks that contract. The host must migrate old declarations and data together.
    class Bootstrap["VariablePool.from_bootstrap"] {
        <<Implementation>>
    }
    class File["file.models.File"] {
        <<Implementation>>
    }
    class Runtime["WorkflowFileRuntimeProtocol"] {
        <<Port>>
    }
    File ..> Runtime : resolves links through helpers
    note for Bootstrap "Bootstrap recognizes system, environment, conversation and RAG data.<br/>The app DSL loader separately adds raw environment and conversation<br/>values. Host adapters must map legacy selectors to declared inputs<br/>and split any remaining fields into a Value Path."
    note for File "The current file records a category and transfer method.<br/>The host must convert legacy locators to stable references<br/>and handle source-specific attributes outside the graph."
```

[Bootstrap inputs](../runtime/variable_pool.py) · [Legacy import](../dsl/importer.py) · [App inputs](../../../tests/dsl/test_app_bootstrap.py) · [File model](../file/models.py) · [Current file service](../file/protocols.py) · [Generated files](../nodes/llm/file_saver.py)

The [current encoder](../workflow_type_encoder.py) masks
[secret segments](../variables/sensitivity.py), not plain strings.
Before converting a legacy Secret to a string, the host must map its
declaration to a [disclosure policy](#secret-handling-by-the-host) or reject
the conversion. See the [masking cases](../../../tests/variables/test_workflow_type_encoder_secret.py).

> **User story** · As a host developer, I want an external response applied to the requesting invocation so that unrelated work stays isolated.

```mermaid
sequenceDiagram
    accTitle: The built-in Human Input node currently pauses the whole run
    participant N as Human Input node
    participant E as Engine
    participant R as Graph Execution
    N->>E: Request a pause with HitlRequired.session_id
    E->>R: Pause the run
    E->>E: Defer a start task for the same node
    Note over N,R: On resume the node calls the host again. Completed supplies inputs,<br/>outputs and a required branch handle. Expired supplies outputs and a handle.<br/>ExternalWait is a separate pause reason with a host wait_id, frame ID<br/>and node execution ID.
```

[Human Input callback](../nodes/human_input/human_input_node.py) · [Callback result types](../nodes/human_input/entities.py) · [External wait identity](../entities/pause_reason.py) · [Pause handling](../engine/event/processor.py) · [Pause and restore tests](../../../tests/engine/test_runtime_state_serialization.py)

> **User story** · As a host developer, I want a tool to receive its declared inputs so that each call respects its frame’s variable scope.

```mermaid
sequenceDiagram
    accTitle: Tool resolution currently exposes frame state to an adapter
    accDescr: Some tool calls give the host a mutable Variable Pool. The target passes the invocation inputs and routes variable changes through the frame.
    participant Node as Tool node<br/>«Entity»
    participant Service as Host service<br/>«Port»
    Node->>Service: Resolve the tool with the frame’s Variable Pool
    Note over Node,Service: The adapter can change visible variables directly.<br/>The target gives it the inputs it needs and routes<br/>variable changes back through the frame.
```

[Tool port](../nodes/runtime.py) · [Caller and adapter contract](../../../tests/nodes/tool/test_tool_node.py)
