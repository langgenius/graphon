<!-- knowledge
last_checked: "2026-12-21T05:17:19Z"
-->
# Target architecture acceptance criteria

## Domain and entity dependencies

> **User story** · As a maintainer, I want CI to flag a node that marks its parent run complete so that the aggregate retains control of its lifecycle.

```mermaid
sequenceDiagram
    accTitle: Checking dependencies between domains and between individual entities
    accDescr: CI checks production symbols against versioned ownership and dependency rules. Real code examples must demonstrate that forbidden relationships are detected even inside a single module.
    participant CI
    participant Check as Dependency checker
    CI->>Check: Load the revision's code and versioned dependency rules
    Note over CI,Check: Map every production module and domain type to its owner.<br/>Declare allowed dependencies between contexts and permitted<br/>reads, calls and writes between named domain types.<br/>A dependency outside these permissions fails.
    Check->>Check: Resolve each reference to its defining symbol
    Note over CI,Check: Check imports for forbidden paths and context cycles.<br/>Resolve aliases, re-exports, type references, calls and writes<br/>within a file and across helpers. Check dynamic bindings on<br/>real components when static analysis cannot resolve them.
    Check->>Check: Run allowed and forbidden code examples against the same rules
    Note over CI,Check: Allow domain code to depend on a host service port.<br/>Reject imports of its concrete adapter.
    Note over CI,Check: Allow the DSL Loader to build a Graph Package and Execution to read it.<br/>Reject dependencies from Graph Language to DSL or Execution,<br/>from the DSL Loader to Engine and from Graphon to Dify.
    Note over CI,Check: Only the package groups definitions and chooses the entry graph.<br/>Node.ref_graph_id is a string. Reject embedded Graphs, target wrappers,<br/>a second executable graph model or a loader in the Engine.
    Note over CI,Check: Graph inputs, outputs and pool entries use the same Variable value object.<br/>Reject a second Graph variable type or a variable ID.<br/>Keep application rules for required fields outside Graph Language.
    Note over CI,Check: Allow node declarations to use selectors and node implementations<br/>to invoke a model capability. Reject dependencies in either direction<br/>between Variables and Model Runtime, or from either to DSL,<br/>Graph Language or Execution. Include paths through file types and helpers.
    Note over CI,Check: Allow node implementations to use file reader and writer ports.<br/>Reject file access from a typed value or a pool lookup.<br/>Reject dependencies from Variables to templates,<br/>application input sources or host classification policies.
    Note over CI,Check: Allow edits to Graphs and Nodes during construction only.<br/>Allow Graph Execution to record attempts and replace its pool.<br/>Reject writes to finalized definitions or committed attempts and<br/>calls from a record to its aggregate root, even within a file.
    Note over CI,Check: Allow the Engine to publish committed frame updates.<br/>Reject dependencies from Graph Execution on stored variable updates<br/>or host retention and disclosure policies.
    Note over CI,Check: Allow Engine to resolve node factories through its registry.<br/>Reject registry or factory lookup and node-type allowlists<br/>in Graph or the DSL Loader, including through helpers.
    Note over CI,Check: Reject Engine dependencies on concrete nodes for variable access.<br/>Frames supply scopes. Reject per-frame pools, copying changes back<br/>and special permissions for assigning to an ancestor.
    Note over CI,Check: Resolve every nonempty ref_graph_id in the package before dispatch.<br/>Reject graph loading during a call and process-wide identity stores.<br/>Only the host tracks graph revisions. Node.version selects an implementation.
    Note over CI,Check: The loader, Graph Language and Engine must not depend on conversion.<br/>The converter handles documents only. Reject construction of Graphs,<br/>packages or executions, persistence and loader calls even through helpers.<br/>Neither Engine nor reply filters interpret End or Answer.
    Note over CI,Check: Allow the Engine to consume BranchSelectedEvent.<br/>Reject dependencies on IF-ELSE, condition evaluators, catch policies<br/>and reserved handles in the loader, Graph, Engine and Scheduler.
    Note over CI,Check: Permit Graph Execution to assign declared inputs through the requesting<br/>frame. Reject direct pool writes or request status changes by a host<br/>adapter, even if the adapter also calls submitInput.
    Note over CI,Check: Graph Execution owns all run state. Allow dispatch queues derived<br/>from its pending work. Reject independent progress in Engine, Scheduler,<br/>Graph or reply filters. Node and host contracts must not require<br/>a separate record of run state.
    Check->>Check: Import public contracts in a fresh process
    Note over CI,Check: Node registrations must remain unchanged.
    Check->>Check: Load a saved Graph Execution in another fresh process
    Note over CI,Check: Read the current pool and recorded attempts without importing the Engine,<br/>registering nodes or binding live services. No work runs and saved progress stays unchanged.
    alt Every dependency is allowed and regression and isolation checks pass
        Check-->>CI: Pass
    else Missing owner, forbidden or unresolved dependency, incorrect verdict or failed isolation check
        Check-->>CI: Fail with the rule, source location and dependency path
    end
    Note over CI,Check: Each allowed example must pass. Each forbidden example<br/>must trigger the specific rule it is designed to break.
```

[Domain map](architecture.md#domain-map) · [Graph Execution](../src/graphon/engine/README.md#graph-execution) · [Execution Frame](../src/graphon/runtime/README.md#execution-frame) · [Independent loading](../src/graphon/runtime/README.md#loading-an-execution) · [Host services](../src/graphon/protocols/README.md#host-service)

## DSL boundary

Exercise [loading and conversion](README.md#load-only-the-current-dsl)
as separate public operations, without a registry, Engine or storage.

- Load a current document without the converter installed. Expect one
  finalized Graph Package. Reject older formats, missing, malformed or
  non-v4 Node IDs, and legacy handles even when they match explicit
  Point pairs. Never rewrite supplied IDs.
- Convert without the loader installed. A current document, including one
  with `"false"` as an ordinary exit, returns unchanged with `false`.
  No Graph is constructed. No document is persisted.
- Convert a legacy document in which a parent and child both use `123`.
  Expect `true` and distinct UUIDv4s. Two callers of the same child see
  one translated definition. Check Point owners, edge endpoints, start
  choices, container ownership, selectors and template placeholders in
  their original scopes, including an ancestor reference. Preserve literal
  `123` text, Graph IDs, explicit Point IDs and the source document.
- Convert complete handle pairs without splitting shared Points. Check
  explicit route bindings and the names, templates, attachments and
  successors of End and Answer after conversion to Output. Reject missing
  or conflicting endpoint IDs, ambiguous references and unsupported documents
  without returning a partial conversion.
- Reconvert the result. Expect the same document and `false`. In a separate
  check, have the caller load it and verify the translated identities.

## Executor feature tests

In the diagrams, readable Node names in endpoints, paths and selectors
stand for UUIDv4s. A repeated label alone never establishes identity.

> **User story** · As a release maintainer, I want every supported feature exercised through the real Engine so that a passing suite reflects what hosts can use.

```mermaid
sequenceDiagram
    accTitle: Checking every supported feature against observed test results
    accDescr: CI matches an independent catalogue of supported behavior to tests that actually ran. All executor tests must execute Graphon code. Only calls to third-party services may be doubled.
    participant CI
    participant Suite as Executor tests
    CI->>Suite: Match the versioned feature catalogue to executable scenarios
    Note over CI,Suite: Derive the catalogue from public contracts and registrations,<br/>independently of test discovery. Fail if a feature is missing<br/>or has no cases. Map each case, its inputs and its expected<br/>outcome to an executable test ID.
    CI->>Suite: Run the scenarios through production entry points
    Note over CI,Suite: Cover construction, validation, sequence, exit selection and injected catches.<br/>Exercise built-in Graph Call and event-driven human input.<br/>Run downstream extensions separately against the same contracts.
    Note over CI,Suite: Check serial and concurrent Iteration, including out-of-order completion.<br/>Assert distinct local bindings and results in input order. For Loops with zero,<br/>one and many passes, assert a fresh call per pass with no overlap.
    Note over CI,Suite: Include pause, restore, resume, retry, abort, events and outputs.<br/>Cover each supported node and integration.
    Suite->>Suite: Verify the implementations used by every executor test
    Note over CI,Suite: Permit doubles only at a named third-party service's I/O boundary.<br/>Run the real Graphon adapter and in-process libraries. Check tests,<br/>fixtures, helpers and runtime bindings for internal mocks, stubs,<br/>fakes, patches and injected outcomes. Real fixture data is valid.
    Note over CI,Suite: As a regression test of the check itself, supply a fixture that<br/>replaces the Scheduler. The check must reject it even when<br/>the graph returns the expected output.
    Suite->>Suite: Compare observed outcomes with the required cases
    Note over CI,Suite: Assert normal, boundary and failure outcomes where applicable.<br/>Run every case in its declared supported configurations.<br/>Missing, deselected, skipped or xfail-marked cases fail acceptance.
    Suite-->>CI: Report each feature, case, executed test ID and verdict
    Note over CI,Suite: Accept this revision only if both checks pass, every required case<br/>passed and the executor suite used zero internal substitutes.
```

### Graph Package and identity

> **User story** · As a graph author, I want to edit one shared graph for future runs without changing a run that already uses it.

```mermaid
sequenceDiagram
    accTitle: A shared definition has one identity and separate invocations
    actor Author
    participant Graph
    participant Package as Graph Package
    participant Engine
    Author->>Graph: Create A, B, C and D. A references B and C. Both reference D.
    Author->>Graph: Edit the type and a nested rule of a Node in D
    Graph-->>Author: Graph and Node each compare equal to their earlier versions by ID.<br/>Identical content with a different ID compares unequal.
    Author->>Package: Finalize with entry_graph_id A and one definition per ID
    Package-->>Author: Four Graphs. D and each of its Nodes occur once.
    Author->>Graph: Edit the source rule and rewire an output for a later package
    Author->>Engine: Run the first package via both callers with no source available
    Engine-->>Author: Original rule and edges. The same Node in D runs once in each<br/>of two frames, leaving two distinct attempt records.
    Note over Author,Package: Reject edits to finalized Nodes, nested configuration, points and graph collections.<br/>Building a later package with the same entity IDs must not alter the first.
    Author->>Package: Try an empty collection, missing or unknown entry, or missing target
    Package-->>Author: Reject before registration, even on a bypassed path
    Author->>Package: Supply two definitions for D, or duplicate a Node UUID across B and C
    Package-->>Author: Reject either collision before indexing can discard it
    Author->>Package: Build an independent package with D as its entry
    Package-->>Author: No global registry or conflict with the first package
```

[Identity and structure](README.md#separate-graph-structure-from-execution) · [Shared targets](../src/graphon/protocols/README.md#graph-targets)

### Graph entries and nested graphs

> **User story** · As a graph author, I want manual and triggered launches to share one processing path so that either can run it without waiting for the other.

```mermaid
sequenceDiagram
    accTitle: Select one starting node per graph at import
    accDescr: The loader uses local incoming edges only. Manual and triggered launches can share work. Import preserves all branches reachable from the chosen start.
    actor Test as Feature test
    participant Loader as DSL Loader
    participant E as Engine
    Test->>Loader: Import User Input and two Triggers with no choice or default
    Loader-->>Test: Ambiguous start, even after reordering nodes
    Test->>Loader: Set a default, then override it on a second import
    Loader-->>Test: Separate packages with the corresponding paths
    Note over Test,Loader: A sole node with no incoming edge qualifies even with a custom type.<br/>Reject zero candidates and any choice outside the local candidates.<br/>A start-like type with an incoming edge is ineligible.
    Test->>Loader: Select a Trigger whose path joins the manual path before a multi-exit node
    Loader-->>Test: Only the selected path enters the join.<br/>Both reachable alternatives remain.
    Note over Test,Loader: Remove other starts and their exclusive paths and child scopes.<br/>Keep a target shared with a retained caller exactly once.<br/>Reject a retained binding that requires a removed producer.
    loop Iteration inside Loop, then Loop inside Iteration
        Test->>Loader: Import flat DSL with local starting nodes
        Loader-->>Test: One package with one Graph per retained scope
        Note over Test,Loader: Every Graph derives its start from incoming edges.<br/>Nested definitions have distinct graph IDs. Each caller names its<br/>immediate target by ref_graph_id. No Graph stores a starting Node ID.
        Test->>E: Select each exit on separate executions
        E-->>Test: Run shared work once per launch and start each child at its own first node
        Note over Test,E: Removed paths need no registrations and emit no events or skips.
    end
    Test->>Loader: Try unclear or cyclic ownership, ambiguous child starts,<br/>cycles in local edges and cross-graph edges
    Loader-->>Test: Reject each invalid structure
    Test->>Loader: Reuse a point ID on distinct Nodes in parent, child and sibling graphs
    Loader-->>Test: Resolve each pair against the owning Node
    Test->>Loader: Repeat a Node UUID in one Graph or across nested definitions
    Loader-->>Test: Reject both. Never assign a replacement identity.
    Test->>Loader: Omit the target and implementation version on an ordinary node
    Loader-->>Test: Both ref_graph_id and version are empty strings
    Test->>Loader: Supply data.ref_graph_id and data.version on a call
    Loader-->>Test: Preserve both strings as ref_graph_id and version
    Test->>Loader: Supply an object in place of the target ID
    Loader-->>Test: Reject the malformed target without fetching a graph
```

[Entry selection](../src/graphon/engine/README.md#entry-selection) · [Container](../src/graphon/nodes/README.md#container)

### Edge endpoints

> **User story** · As a graph author, I want two routes to reach the same processing step so that I can reuse it without adding a second input point.

```mermaid
sequenceDiagram
    accTitle: Incoming edges share one target point and outgoing edges share a source point per route
    accDescr: The graph accepts multiple edges at one input point and multiple successors on one output point. Distinct alternatives use distinct output points. Every point ID is explicit.
    actor Test as Feature test
    participant Loader as DSL Loader
    Test->>Loader: Load two explicit source points connected to one input
    Loader-->>Test: [route, fast] → [process, in]<br/>[route, slow] → [process, in]
    Note over Test,Loader: Each source names a declared output. Each target names the Node's input.<br/>Reject reversed roles, undeclared points and foreign node IDs.
    Test->>Loader: Add [process, next] → [notify, in]<br/>and [process, next] → [log, in]
    Loader-->>Test: Four edges. The process node has one input point and one output point.<br/>The route node has two output points, one per alternative.
    Test->>Loader: Omit only the edge ID
    Loader-->>Test: Reserve all explicit edge and Point IDs in this Graph first,<br/>then assign an unused edge ID. Leave both Points unchanged.
    Test->>Loader: Change only the slow target to [process, other]
    Loader-->>Test: Reject two target point IDs on process in either edge order
    Note over Test,Loader: Check direct Graph construction and nested graphs too.<br/>A node with no incoming edge needs no target point ID.<br/>A node without selectable exits or successors needs no source ID.
    loop Each end of an edge, including nested and excluded paths
        Test->>Loader: Omit a point, a node ID or a point ID
        Loader-->>Test: Reject even when the edge has an ID<br/>and only one route is possible
        Test->>Loader: Try empty IDs, invalid types, malformed pairs,<br/>mixed endpoint forms and unknown nodes
        Loader-->>Test: Reject without generating or renaming a point ID
    end
    Test->>Loader: Declare two inputs, duplicate an output ID or reuse the input ID<br/>as an output on one Node
    Loader-->>Test: Reject each invalid declaration even without incident edges
    Note over Test,Loader: Distinct Nodes may reuse a Point ID. Different Graphs may reuse an edge ID.<br/>Within one Graph reject duplicate edge IDs and collisions with any<br/>Point ID, including unconnected outputs.
```

[Current DSL](#dsl-boundary) · [Point definitions on nodes](../src/graphon/nodes/README.md#edges-and-points) · [Structural edges in this checkout](../src/graphon/graph/README.md#edges-between-points)

### Branch selection

> **User story** · As a graph author, I want one choice to start several tasks or none so that I can leave unused exits unconnected.

```mermaid
sequenceDiagram
    accTitle: One opaque exit selects zero or more edges
    accDescr: The Engine matches the current node and selected exit. The ID false is an ordinary case. No fallback is inferred.
    actor Test as Feature test
    participant E as Engine
    participant N as Registered node
    Note over Test,N: Repeat for ordinary, Container and Output nodes.<br/>Keep the node's normal result alongside the selection.
    Test->>E: Run route with declared exits "false" and "q2"
    Note over Test,N: Connect "false" to price and tax, both feeding total.<br/>Connect "q2" to skip. Keep an independent path running.
    E->>N: Run the current attempt
    N-->>E: BranchSelectedEvent("false")
    E-->>Test: Price and tax run once. In either order, total waits for both<br/>and runs once. Skip stays inactive.
    Test->>E: Run again with a result selecting "q2"
    E-->>Test: Only skip runs on this path
    Test->>E: Rename "q2" to "fail-branch" in the declaration, edges and result
    E-->>Test: Same normal routing, no failure handling
    loop Omit each successor path in turn, then both, keeping the exits
        Test->>E: Select an unconnected exit
        E-->>Test: Commit the choice and start no successor.<br/>Independent work continues.
    end
    Test->>E: Select an unconnected exit as the last active path
    E-->>Test: Complete successfully when no work or waits remain
    Test->>E: Return no selection, two selections or an unknown ID<br/>for a node with two exits
    E-->>Test: Fail the attempt without committing a choice or enabling work
```

[Branch](../src/graphon/nodes/README.md#branch) · [Downstream example](../examples/graphs/README.md#branch-selection) · [Routing and recovery in a batch](#routing-and-recovery-in-a-batch)

### Exception routing

> **User story** · As an operator, I want a known lookup failure to take a recovery path exactly once, even if the run restarts.

```mermaid
sequenceDiagram
    accTitle: A caught failure follows the ordinary exit contract
    accDescr: Exercise a real injected handler, including normal completion, matching and unmatched exceptions, and resume after a committed choice.
    actor Test as Feature test
    participant E as Engine
    participant R as Graph Execution
    Test->>E: Wrap a real node with a handler for one exception type
    Test->>E: Run the normal case
    E-->>Test: Keep the node’s selection or use the explicitly bound success<br/>exit for a plain step. Never produce two selections.
    Test->>E: Trigger the configured exception
    E->>R: Commit the handler’s selection and matching work together
    Note over Test,R: One successful selection, no failed attempt or retry.<br/>Repeat with no successor and with several successors.<br/>Publish the decision only after the commit.
    Test->>E: Resume from the saved execution after that commit
    E-->>Test: Finish pending work without rerunning the node or handler
    Test->>E: Raise an unmatched exception, then the original one without a handler
    E-->>Test: Record each failed attempt without selecting an exit.<br/>Ordinary retry rules still apply.
    Test->>E: Return an undeclared ID from a handler
    E-->>Test: Reject the selection just as for a normal result
```

[Injected handler](../src/graphon/protocols/README.md#exception-routing) · [Branch Decision](../src/graphon/engine/README.md#branch-decision)

### Output compatibility

> **User story** · As a graph author, I want to send a reply before a graph finishes so that readers get an early answer and callers still receive the final values.

```mermaid
sequenceDiagram
    accTitle: A reply does not end a graph
    accDescr: The same Output contract publishes a reply and a named result. Both steps can have successors.
    actor Test as Feature test
    participant E as Engine
    Test->>E: Run two Output nodes with successors, one publishing a reply<br/>and one publishing a named result
    E-->>Test: One reply with the expected rendered text and file
    E-->>Test: Both successors run once and the caller receives the named result
    Note over Test,E: Observe one completion after the final step.<br/>On a path bypassing the reply, observe no reply or file.
```

[Output](../src/graphon/nodes/README.md#output) · [Reply lifecycle](../src/graphon/engine/filter/builtin/response_stream/README.md#reply-lifecycle)

### Graph inputs and outputs

> **User story** · As an application developer, I want to distinguish an omitted field from an explicit request to clear it so that I can apply my own rules when a form is submitted.

```mermaid
sequenceDiagram
    accTitle: A typed declaration is independent of application policy
    accDescr: Verify the same declarations across root and nested calls. Compare omission and explicit clearing through live frame updates and published names.
    actor Test as Feature test
    participant Loader as DSL Loader
    participant E as Engine
    Test->>Loader: Load a graph with typed inputs and outputs
    Loader-->>Test: Each declaration is a Variable(name, type, None)<br/>without application requirements
    Note over Test,Loader: Change a call or Output mapping to read another field of the same type.<br/>Only the mapping’s selector or path changes.
    Test->>E: Subscribe to frame updates
    loop Root graph and nested calls
        Test->>E: Omit an input on a path that never reads it
        E-->>Test: The path succeeds. The input appears in declarations only.
        Test->>E: Supply None for that input and publish it by name
        E-->>Test: The input appears in declarations and in variables with None.<br/>The result includes the name with None.
        Test->>E: Take a path that publishes no value for that output
        E-->>Test: The result omits the name without a missing-field error
        Test->>E: Supply an unknown argument or an incompatible value
        E-->>Test: Reject the binding before entering the graph
        Test->>E: Publish an undeclared name or an incompatible output value
        E-->>Test: Report the binding failure to the caller
        Note over Test,E: In a child, omission and clearing both hide a matching parent<br/>binding without changing it. Each graph keeps its imported declarations.
    end
```

[Graph inputs and results](../src/graphon/protocols/README.md#graph-inputs-and-results) · [Variable bindings](../src/graphon/runtime/README.md#variable-pool) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates)

### Variable replacement

> **User story** · As a host developer, I want to follow one binding through live updates so that I can keep its label on clear and retire it on removal.

```mermaid
sequenceDiagram
    accTitle: Observe a selector from declaration to reuse
    accDescr: A host follows one selector through assignment, clear, removal and reuse. Earlier observations, a sibling frame and another execution stay unchanged.
    actor Host
    participant E as Engine
    participant R as Graph Execution
    Host->>E: Subscribe through the raw event stream or Layer.on_event
    Host->>E: Run two parallel items and a separate execution.<br/>Each declares [score, total] as Integer.
    E-->>Host: Integer binding at None in each frame’s declarations
    Host->>Host: Give each binding a distinct label keyed by<br/>(execution_id, frame_id, selector)
    E->>R: Commit Some(0) in the first item
    E-->>Host: Integer binding with Some(0) in variables
    Host->>R: Inspect the first item’s binding at a pause before clearing
    Host->>Host: Retain the pool and the assignment event
    Host->>E: Resume the execution
    E->>R: Clear the value by assigning None
    E-->>Host: Integer binding with None in variables
    Note over Host,R: The declaration and label remain. The retained pool<br/>and assignment event still hold Some(0).
    E->>R: Remove the binding
    E-->>Host: Selector in removed_selectors, no binding for it
    Host->>Host: Retire its label
    Note over Host,R: No ancestor declares this selector. Lookup and assignment both fail.
    E->>R: Declare a String at the same selector
    E-->>Host: New String binding at None in declarations
    Host->>Host: Classify the new declaration independently
    Note over Host,R: Verify commit order per frame with no repeats on resume.<br/>The sibling and the other execution keep their Integer bindings<br/>at None and their labels. Repeat with Some(false), Some("")<br/>and Some([]) under matching declarations.
```

[Variable Pool](../src/graphon/runtime/README.md#variable-pool) · [Assigning and clearing](../src/graphon/runtime/README.md#assigning-and-clearing-a-value) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates) · [Host labels](../src/graphon/protocols/README.md#secret-handling-by-the-host)

> **User story** · As a host developer, I want to turn off frame events without changing the values a graph computes.

```mermaid
sequenceDiagram
    accTitle: Frame updates report only committed changes
    accDescr: Compare the same operations with frame events enabled and disabled. Rejected writes and unchanged type assertions produce no update.
    actor Host
    participant E as Engine
    participant R as Graph Execution
    Host->>E: Observe the raw stream and Layer.on_event
    E->>R: Declare a variable and assign a valid value
    E-->>Host: Both observers see the committed bindings
    E->>R: Attempt a duplicate declaration<br/>and an incompatible assignment
    R-->>E: Reject each without replacing the pool
    E->>R: Assert the binding’s existing type
    Note over Host,R: Neither observer receives an update for the rejected writes<br/>or the unchanged type assertion.
    E->>R: Declare a second variable with an unresolved type
    E-->>Host: Both observers see the new binding in declarations
    E->>R: Resolve that type with an Integer assertion
    E-->>Host: Both observers see the binding in type_assertions
    Host->>E: Repeat the graph with emit_frame_events disabled
    E-->>Host: Same resulting bindings and outputs, no frame events
```

### Variable scopes

> **User story** · As a graph author, I want the same selector to reach the nearest declaration in any nested call so that I can choose which values to share.

```mermaid
sequenceDiagram
    accTitle: Assignment updates the declaring scope before the call returns
    accDescr: Exercise the same two-part selectors in built-in and custom calls. Check ownership, shadowing, recovery and failures against the current pool and live events.
    actor Test as Feature test
    participant Engine
    participant Host as Subscriber
    Test->>Engine: Start with [start, counter] = 0 and [start, name] = Ada
    Test->>Engine: Have a child assign 1 to [start, counter]
    Engine-->>Host: One committed counter update with the root frame ID
    Engine-->>Test: After commit, the root, child and an active sibling<br/>all read 1 before the child returns
    Test->>Engine: Declare a String at [start, counter] in the child
    Test->>Engine: Pause in a nested call, save, reload and resume
    Engine-->>Test: The nested call finds the child's unset counter<br/>and still reads Ada for name
    alt Assign an Integer in the nested call
        Engine-->>Test: Reject without changing either binding or publishing an update
    else Assign a String, then clear it in the nested call
        Engine-->>Host: Both updates identify the child frame
        Engine-->>Test: The child counter is unset. Root and sibling still read 1.
        Test->>Engine: After the nested call returns, remove the child declaration
        Engine-->>Test: The child reads 1 again. Returning causes no second write.
    end
    Note over Test,Host: Repeat through Graph Call, Iteration, Loop and a custom Container.<br/>A missing selector fails without creating a binding. Give two Nodes<br/>the same display name but distinct IDs. Child cleanup preserves<br/>the caller's counter.
    Note over Test,Host: Parallel items can declare the same selector independently.<br/>A sibling-only declaration is invisible. Verify shared writes in a graph<br/>that orders them. Do not assume a winner for concurrent assignments.
```

[Assignment across scopes](../src/graphon/runtime/README.md#assignment-across-scopes) · [Execution Frame](../src/graphon/runtime/README.md#execution-frame) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates)

> **User story** · As a reader, I want a streamed reply to match the executed Output even when an outer scope has a binding for the same selector.

```mermaid
sequenceDiagram
    accTitle: A pending local output cannot release an outer value early
    accDescr: Compare live and delayed delivery with the actual Output in each frame. A skipped producer or omitted field allows fallback only if the selector has no local declaration.
    actor Test as Feature test
    participant Engine
    participant Stream as Reply stream
    Test->>Engine: Prebind [produce, output] to OUTER in the parent frame
    Test->>Engine: Start two items calling the same producer in separate frames
    Note over Test,Stream: While the local output is pending, release neither OUTER<br/>nor a final marker for the reply.
    Engine-->>Stream: Local chunks for INNER and NEXT in their respective frames
    Stream-->>Test: Original chunks in reply order, one final marker per reply
    Note over Test,Stream: For live delivery, the first eligible chunk arrives<br/>before its producer finishes.
    Engine-->>Test: Executed replies and results agree with INNER and NEXT
    Test->>Engine: Repeat with the first item assigning EDIT<br/>to its local [produce, output] before replying
    Stream-->>Test: EDIT and NEXT, with no chunks from the replaced INNER
    Engine-->>Test: The parent still reads OUTER
    Test->>Engine: Repeat with a skipped producer or an omitted output field
    Engine-->>Test: Without a local declaration, use OUTER.<br/>With a cleared local declaration, rendering fails.
    Note over Test,Stream: Repeat with concurrent calls, across a pause and with delayed delivery<br/>from collected events. Compare each stream to the executed reply.
```

[Reply stream](../src/graphon/engine/filter/builtin/response_stream/README.md#reply-stream) · [Variable Selector](../src/graphon/runtime/README.md#variable-selector)

### Typed inputs and files

> **User story** · As a graph author, I want to resume a graph with the same numbers and attachments so that a reply still describes the files I supplied.

```mermaid
sequenceDiagram
    accTitle: Preserve types, bindings and file references across an interruption
    accDescr: Run a real graph with a local file adapter. Exercise typed inputs, rejected assignments, nested paths, rendering, attachment transfer and recovery without an external service.
    actor Test as Feature test
    participant H as Host
    participant E as Engine
    participant R as Graph Execution
    Test->>H: Store a document with a known MIME type
    H->>E: Supply an Integer for a Number input,<br/>nested arrays and an empty array of FileReference
    E-->>H: Publish frame updates and request a file
    Note over Test,H: Verify that the host redacts<br/>labeled values in diagnostics.
    Note over Test,R: Check Integer then Float at the same selector declared as Number.<br/>Reject Boolean as Number, Float as Integer and a wrong nested item.<br/>Each rejected assignment preserves the prior binding and pool.
    H->>R: Submit the FileReference and save the execution
    Test->>R: Reload and inspect without file access
    R-->>Test: Same selectors, declarations, values and concrete types,<br/>including the empty array type, file reference and MIME type
    H->>E: Resume with a reader<br/>and no replacement inputs
    E-->>H: Rendered reply with the<br/>original attachment reference
    Note over Test,E: Check literal text, repeated fields and an array index in order.<br/>Reject a missing path or None in a placeholder without changing its variable.<br/>Pass the reference through a child frame and compare the bytes read.<br/>An unavailable reference fails on access. Never substitute another file.
```

[Numeric and array types](../src/graphon/variables/README.md#value-types) · [Templates](../src/graphon/nodes/README.md#templates) · [Graph inputs and results](../src/graphon/protocols/README.md#graph-inputs-and-results) · [File access](../src/graphon/protocols/README.md#file-access)

### Model calls and variable bindings

> **User story** · As a graph author, I want two parallel calls to process separate inputs so that the same model step can produce different results without overwriting either call’s variables.

```mermaid
sequenceDiagram
    accTitle: A model result enters execution through the calling node
    accDescr: Run the real model adapter in two frames. Only a third-party provider call may be substituted. The node interprets each result and Graph Execution commits each new pool value.
    actor Test as Feature test
    participant E as Engine
    participant F as Execution Frame
    participant N as Node implementation
    participant M as Model Capability
    participant G as Graph Execution
    Test->>E: Run a parallel Iteration with two items
    loop Each call, in either completion order
        E->>F: Resolve the same selector in this item’s frame
        F-->>E: This item’s typed value
        E->>N: Supply the resolved input
        N->>M: Send the model request
        M-->>N: Model result and reported usage
        N-->>E: Return local outputs and usage
        E->>G: Commit the local output and frame progress together
    end
    E-->>Test: Two distinct results in input order
    Note over Test,G: Earlier pool values and sibling outputs stay unchanged.<br/>A failed assignment leaves all bindings intact. Restore the pool<br/>without repeating a completed model call.
    Note over Test,M: Compare streamed and complete responses for the same turn.<br/>Preserve content order, tool calls, provider state and usage. Exercise provider<br/>failure through the real adapter and assert that no success value is committed.
```

[Model capabilities](../src/graphon/model_runtime/README.md#model-capabilities) · [Variable Pool](../src/graphon/runtime/README.md#variable-pool) · [Execution Frame](../src/graphon/runtime/README.md#execution-frame)

### Downstream node registration

> **User story** · As a host developer, I want to test the same graph on two Engines so that I can verify my custom node is available only where registered.

```mermaid
sequenceDiagram
    accTitle: Engine registration controls which graphs can run
    accDescr: Structural import accepts unknown node types. Runtime checks use the registrations of the selected Engine, including all retained paths and child graphs.
    actor Test as Feature test
    participant Loader as DSL Loader
    participant A as Engine A
    participant B as Engine B
    Test->>Loader: Load a valid document with a custom Node type before registration
    Loader-->>Test: Package preserves Node.type, configuration and UUID
    Note over Test,Loader: Loading the same document twice preserves entity identity.<br/>Changing the configuration alone does not create a new identity.
    Test->>Loader: Import a dangling edge
    Loader-->>Test: Structural error without factory lookup
    Test->>A: Run the loaded package before registering the custom type
    A-->>Test: Report missing types with Graph IDs and Node UUIDs
    Note over Test,A: For an explicit node version, a registration for a different<br/>version of the same type does not satisfy the request.
    Note over Test,A: Include a retained branch the inputs would bypass, a graph extracted<br/>from nested DSL and another packaged graph. No factory may<br/>build a node implementation before these checks pass.
    Test->>A: Register the real factory and run the same package on the custom path
    A-->>Test: The custom node computes the expected value
    Test->>B: Run the same package with only Engine B’s registrations
    B-->>Test: Same missing type
    Note over Test,B: Include a target of a custom node with an unregistered type.<br/>Preflight fails before any node in the entry graph runs.
    Test->>Loader: Load two successors sharing an output, then using two declared outputs
    Loader-->>Test: Keep both structures without consulting an implementation
    Note over Test,A: Construct a fresh Engine A for each package and registration.
    Test->>A: Register an implementation bound to just the shared output
    A-->>Test: A single selected point enables both successors
    Test->>A: Bind both declared outputs and return BranchSelectedEvent for one
    A-->>Test: Follow only the selected output
    Test->>A: Bind an input or a point absent from Node.outputs as a selectable exit
    A-->>Test: Reject before dispatch even if no selection would reach it
```

[Engine preflight](../src/graphon/engine/README.md#engine) · [Structural import](../src/graphon/engine/README.md#entry-selection)

### Nested and shared graph calls

> **User story** · As a graph author, I want callers to reuse a greeting graph so that a change for new runs leaves existing conversations intact.

```mermaid
sequenceDiagram
    accTitle: Use one complete package for each execution
    accDescr: The loader assembles nested and shared definitions. The host retains the exact package for recovery. No call can fetch a Graph.
    actor Test as Feature test
    participant H as Host
    participant E as Engine
    participant R as Graph Execution
    Test->>H: Load a caller, its nested composition and shared greeting in one document
    H->>E: Engine(package)
    E->>E: Bind implementations across every packaged Graph
    Test->>H: Make the source document unavailable
    H->>E: Run with recipient Ada
    E->>R: Open a new frame and scope for each call
    E-->>Test: Return message "Hello, Ada!"
    Note over Test,R: Verify calls from root to composition and then to sequence.<br/>Only published names appear in a call’s result.<br/>Repeat with a different ordering of definitions.
    Test->>H: Build a package with sequence as the entry, then run with name Ada
    H-->>Test: Run only the greeting graph, beginning at its own start
    Note over Test,H: Reject missing targets on bypassed branches and custom calls<br/>even in a packaged Graph unreachable from the entry.
    Test->>E: Try a Container Node with an empty ref_graph_id,<br/>incompatible input bindings or an unregistered child type
    E-->>Test: Reject before root entry
    Test->>H: Save another run when a child requests input
    Test->>H: Build a revised package for future executions
    H->>R: Submit the child’s input
    H->>H: Restore the original package by execution ID
    H->>E: Engine(package, execution).run()
    E-->>Test: Original child continues once at its saved position
    Test->>H: Start a new run with the revised package
    H-->>Test: New behavior
    Test->>E: Run a valid graph whose child fails
    E-->>Test: Propagate the failure without success outputs
```

[Graph inputs and outputs](#graph-inputs-and-outputs) · [Graph Call example](../examples/graphs/README.md#graph-call) · [Graph Call](../src/graphon/nodes/README.md#graph-call) · [Graph targets](../src/graphon/protocols/README.md#graph-targets)

### Node paths and repeated calls

> **User story** · As an operator, I want to identify the caller and the exact waiting invocation so that a reply reaches only its intended item.

```mermaid
sequenceDiagram
    accTitle: Node paths distinguish callers and frames distinguish repeated calls
    accDescr: Verify paths from the entry graph through nested calls, including a shared target and repeated calls. Restoring the execution preserves frame identities and local bindings.
    actor Test as Feature test
    participant E as Engine
    participant R as Graph Execution
    Test->>E: Run orders with home and work both targeting greeting
    E-->>Test: Observe orders/home/render and orders/work/render
    Note over Test,E: Both calls use the same Node UUID and point [render, in].<br/>The selector [render, text] resolves separately in each frame.<br/>With greeting as entry the path is greeting/render.
    Test->>E: Run two items concurrently through Iteration and Loop
    E-->>Test: Both ask for input at orders/iteration/loop/check
    Note over Test,R: Expect distinct frame and request IDs. Both frames declare<br/>the same local selector [check, answer] in separate scopes.
    Test->>R: Save, reload and submit the second request
    R-->>Test: Only the second request’s local binding contains the answer
    Test->>E: Resume with the original package and execution
    E-->>Test: Same path and frame for the second item, first still waiting
    Note over Test,R: The next pass uses the same path with a fresh frame.<br/>Completed records still identify the original calls after reload.
```

[Node paths](../src/graphon/runtime/README.md#node-paths) · [Repeated node execution](#repeated-node-execution) · [Container example](../examples/graphs/README.md#containers)

### Human input submissions

> **User story** · As a graph author, I want a single reply to fill exactly the inputs my node requested so that it can continue without repeating earlier work.

```mermaid
sequenceDiagram
    accTitle: One request binds the node's declared inputs to its own frame
    accDescr: Real nodes yield InputRequired. Verify declaration, validation, an atomic submission and the observable effects of continuing from the saved position.
    actor Host as Caller
    participant E as Engine
    participant R as Graph Execution
    Host->>E: Run ordinary nodes with no dedicated input step
    Note over Host,E: Exercise a step boundary, an interruption inside a step after<br/>an observable effect and a nested call. Without an input event,<br/>the same graph finishes without a question.
    E->>R: Open a request and declare [nodeId, variableName] for each input
    E-->>Host: InputRequested with both IDs, fields and respondent context
    Note over Host,R: Each input starts at None even if an ancestor has a value at<br/>the same selector. Neither that value nor an ordinary pool write<br/>can settle a request.
    Host->>R: Omit a required field, send an incompatible or extra field,<br/>or supply an invalid choice or a foreign selector
    R-->>Host: Same open request, unchanged variables and no new ready work
    Host->>R: submitInput(inputRequestId, values) with an optional field omitted
    R-->>Host: Supplied variables assigned, request Submitted, one continuation ready
    Note over Host,R: The omitted field stays declared at None without an assignment.
    Note over Host,R: Exercise text, structured values, a choice alone and edits plus a decision.<br/>Check empty values and false where allowed. A failed commit changes<br/>neither the bindings nor the request and releases no work.
    Host->>E: Resume with the original package and updated execution
    E-->>Host: The node reads its typed values and returns its normal result
    Note over Host,R: Earlier effects occur once. Release the selector and reuse it at the<br/>next interruption with a new request ID. Replies to the old request<br/>leave the new variable unchanged. Expiry and cancellation reject<br/>late answers without assigning values.
    opt A downstream application adds respondent permissions
        Host->>Host: Reject an unauthorized answer and verify the request stays open
    end
```

[Input Request](../src/graphon/engine/README.md#input-request) · [Host interaction](../src/graphon/protocols/README.md#human-input)

### Parallel human input

> **User story** · As a reviewer, I want to see both questions as soon as they arise so that I can answer whichever one I know first.

```mermaid
sequenceDiagram
    accTitle: A waiting run returns and each submitted answer releases its own path
    accDescr: Verify independent notifications, early return, joins and competing submissions through the public execution API.
    actor Test as Feature test
    participant E as Engine
    participant R as Graph Execution
    Test->>E: Run the meeting graph with two confirmations
    par Location needs the place
        E-->>Test: Ask for place with request A
    and Schedule needs the time
        E-->>Test: Ask for time with request B
    end
    Note over Test,R: Both questions are visible before either reply, even with one worker.<br/>The subject finishes independently. The join is still pending.
    E-->>Test: run() returns Waiting once no work is ready or in flight
    Test->>R: Submit B twice with the same time
    Note over Test,R: Only [schedule, time] changes. B is Submitted and A stays Open.<br/>No node runs during submission. Both start values are unchanged.
    Test->>E: Engine(package, execution).run()
    E-->>Test: Schedule finishes once and run() returns Waiting again
    Test->>R: Submit A with the place
    Test->>E: Engine(package, execution).run()
    E-->>Test: Location finishes and the join returns all three results once
    Note over Test,R: Repeat with simultaneous answers and with one arriving during active work.<br/>Race conflicting answers to one request and verify only one wins.<br/>Repeat across parallel Iteration items with ordered replies. Each question<br/>must appear even when earlier replies are buffered.
    opt Concurrent submissions after run() returns
        Test->>R: Load two copies of an execution with A and B open
        Test->>R: Submit A on one copy and B on the other
        Note over Test,R: Save A. Reject the stale save of B. Reload, submit B again and save.
        Test->>E: Run the original package with the reloaded execution
        E-->>Test: Both paths continue once with their own values
    end
```

[Meeting scenario](../examples/graphs/README.md#human-in-the-loop) · [Parallel input requests](../src/graphon/engine/README.md#parallel-input-requests)

### Repeated node execution

> **User story** · As an operator, I want to see each pass through a loop so that I can count completed steps even when every pass returns the same value.

```mermaid
sequenceDiagram
    accTitle: Three completed passes leave three records for one node
    accDescr: A Loop runs the same child node three times. The second pass waits for input and resumes once. The same execution owns the root frame and all three child frames.
    actor Test as Feature test
    participant E as Engine
    participant R as Graph Execution
    Test->>E: Run a Loop with three passes and equal child results
    E->>R: Commit the first result
    E->>R: Save the second pass at an input wait inside the node
    E-->>Test: Waiting
    Test->>R: Save the execution and reload it by ID
    Note over Test,R: Check one record for this child node. The second pass is pending.<br/>Its input holds None. The Loop itself has no outcome yet.
    Test->>R: Submit the requested value
    Test->>E: Resume with the original package and restored execution
    E->>R: Commit the second result, then the third
    E-->>Test: Completed under the original execution ID
    Note over Test,R: Read three records for one Node UUID in three child frames.<br/>Their outcomes are equal. The first record is unchanged.<br/>Check one Loop record in the root frame and one pool for the run.
    Test->>E: Start a new execution with the same package
    E-->>Test: A new execution ID with its own history and pool
    Note over Test,R: Changes in the new run leave the first run and all graphs unchanged.
```

[Node Execution](../src/graphon/engine/README.md#node-execution) · [Loop](../src/graphon/nodes/README.md#loop) · [Execution Frame](../src/graphon/runtime/README.md#execution-frame)

### Execution startup and recovery

> **User story** · As an operator, I want to verify which step runs first after restart so that I can trust saved submissions and pending work.

```mermaid
sequenceDiagram
    accTitle: The same public entry point starts and continues an execution
    accDescr: Exercise new runs, saving and loading the aggregate, independent human waits, terminal outcomes and incompatible state with real nodes, factories and host commands.
    actor Test as Feature test
    participant First as First Engine
    participant Next as Replacement Engine
    Test->>First: Engine(package).run(inputs)
    First-->>Test: Two concurrent items request input at the same step with distinct request IDs
    First-->>Test: run() returns Waiting after the independent item finishes
    Note over Test,First: Both items declare the same selector in separate frames.<br/>Check that the stream has released only a prefix of the first reply<br/>and buffered the second reply. Save all run state in Graph Execution alone,<br/>including pending replies and release positions.<br/>Discard the Engine and all in-memory run state.
    Test->>Next: Subscribe to frame updates and run the saved execution<br/>with the original package
    Next-->>Test: Waiting with the same frames, pending work, declarations<br/>and request IDs. No variable updates.
    Note over Test,Next: Load the run with both requests still open. Use submitInput twice<br/>with the same text for the second request. Only its frame changes.<br/>Save the execution and discard the in-memory copy again.
    Test->>Next: Reload the execution and run with the original package
    Next-->>Test: Only the second item continues from its saved position with the submitted text
    Note over Test,Next: Assert one request and one continuation for that item. The first still waits.<br/>Conflicting data, unknown IDs and IDs from another run leave both intact.<br/>Submit the first answer and resume. Compare ordered outputs, variables, exits and replies<br/>with an uninterrupted run. Observe one root entry and one copy of each reply prefix.
    Test->>First: Interrupt before delivery and let the delivery node declare its text input
    Note over Test,First: Submit revised text on Graph Execution and save with delivery ready.<br/>Discard the Engine and in-memory execution before delivery starts.
    Test->>Next: Run the saved execution with the original package
    Next-->>Test: Delivery is the first node dispatched and returns its result under the original execution ID
    Note over Test,Next: Assert that delivery returns the submitted value under the saved ID.<br/>Across both Engines, observe one composition, one request and one delivery.
    Test->>Next: Bind a terminal execution and run()
    Next-->>Test: Same terminal outcome with zero node invocations
    Note over Test,Next: Preserve partial success with its exception count, and abort with its reason and outputs.
    Test->>Next: With the original package, try an invalid resume position,<br/>a missing factory or new inputs
    Next-->>Test: Reject before scheduling work or changing the saved execution
    Test->>Test: Leave only a package with a different entry or<br/>a changed definition under the same ID in host storage
    Note over Test,Next: The host stops recovery before constructing the replacement Engine.<br/>Matching entity IDs are insufficient. Saved progress remains readable.
```

[Engine startup](../src/graphon/engine/README.md#engine) · [Saving a Graph Execution](../src/graphon/runtime/README.md#saving-a-graph-execution) · [Resuming an interrupted Graph Execution](../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution) · [Human input](../src/graphon/protocols/README.md#human-input)

### Future replay and task retry

> **User story** · As an operator, I want to inspect a failure and retry the affected task so that I can recover the request and preserve the original evidence.

```mermaid
sequenceDiagram
    accTitle: Acceptance when replay and task retry are exposed
    accDescr: Verify historical replay, attempts within a live execution and an explicit retry from a terminal failure against recorded facts and real observable work.
    actor Test as Feature test
    participant E as Engine
    participant Run as Graph Execution
    participant Next as New Graph Execution
    Test->>E: Run a graph with a committed exit selection, a human response and a failed task
    E-->>Test: Terminal Graph Execution
    Note over Test,Next: Save the terminal Graph Execution and discard all in-memory run state.
    Test->>Run: Reload and replay the recorded steps twice
    Run-->>Test: Both reads show the same attempts, chosen exit, response and failure
    Note over Test,Next: The saved pool and terminal outcome stay unchanged.<br/>Neither read emits variable updates or invokes nodes or external services.
    Test->>Next: Retry with the original package, recorded inputs and committed prerequisites
    Next-->>Test: New run linked to the failure, committed predecessors reused
    Note over Test,Next: The original failure and prior attempts remain readable.<br/>The new run has its own execution ID, pool and history.
    Test->>E: Run a node that fails twice with the same error<br/>and succeeds on its second automatic retry
    E-->>Test: One Graph Execution with three Node Executions for that node
    Note over Test,E: Check three records in the same frame in commit order.<br/>Both failures remain intact. Only the success enables the successor.
```

[Replay and retry](../src/graphon/runtime/README.md#replay-and-retry)

### Routing and recovery in a batch

> **User story** · As a support lead, I want a routing decision to survive a restart so that the run neither skips nor repeats the alert step.

```mermaid
sequenceDiagram
    accTitle: Each request follows its committed exit once
    accDescr: A registered node returns one BranchSelectedEvent per item. A replacement Engine resumes only unfinished work from that exit without repeating the decision.
    actor Test as Feature test
    participant E as First Engine
    participant R as Graph Execution
    participant Next as Replacement Engine
    Test->>E: Run the batch with an empty list, then with two different priorities
    E-->>Test: Empty output, then two dispositions in input order
    Note over Test,R: Review flags the request and alerts the team before returning one<br/>disposition. The other exit only marks the request routine.<br/>Unselected paths contribute no Node Executions.
    Test->>E: Run one review item and stop after its decision commits
    E->>R: Commit the selected point and work for both edges together
    Test->>Test: Save and reload the Graph Execution
    Test->>Next: Engine(package, execution).run()
    Next-->>Test: Finish only the remaining work and return one disposition
    Note over Test,Next: Repeat with one path already complete at the stop.<br/>Across both Engines, observe one decision, one flag and one alert.
```

[Routing a batch of requests](../src/graphon/nodes/README.md#routing-a-batch-of-requests)

---

## Current gap

> **User story** · As a maintainer, I want to know which dependency violations and test substitutions can escape CI so that I can judge a passing build.

```mermaid
sequenceDiagram
    accTitle: Scope of the current automated checks
    accDescr: The import contract covers package layers. Execution tests exercise real graphs, but some tests substitute Graphon implementations and the suite has no complete feature-to-result check.
    participant CI
    participant Imports as just imports
    participant Tests as pytest
    CI->>Imports: Check package import layers, including type-only imports
    Note over CI,Imports: The variables, file and model_runtime packages share a layer.<br/>The current rules allow the file imports that link them.
    Note over CI,Imports: A direct state change between two entities in one module<br/>introduces no package import. It passes this check.
    CI->>Tests: Run the repository tests
    Note over CI,Tests: Some execution tests exercise real branches and loops.<br/>Other tests replace a node's execution method or the model adapter.<br/>CI does not yet reconcile all supported features with passing cases.
```

[Import contract](../pyproject.toml) · [File segments](../src/graphon/variables/segments.py) · [File model imports](../src/graphon/file/models.py) · [Import regression tests](../tests/test_import_layers.py) · [Runtime snapshot isolation](../tests/runtime/test_runtime_imports.py) · [Public protocol imports](../tests/test_protocols_exports.py) · [PR checks](../.github/workflows/pr.yml)

[Workflow tests](../tests/workflows/test_full_engine_events.py) · [Node method replacements](../tests/engine/test_frame_observations.py) · [Model adapter replacement](../tests/helpers/workflow_events.py) · [Test workflow](../.github/workflows/test.yml)
