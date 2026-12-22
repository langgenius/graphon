<!-- knowledge
last_checked: "2026-12-21T19:51:59Z"
-->
# Repository knowledge

Start with the [domain map](architecture.md), then read the
[key design decisions](#key-design-decisions) for the reasoning behind it.
The development guide, source, and tests describe behavior in this checkout.

See the [incremental rollout and dependency diagram](plans/module-rollout.md#review-and-merge-order)
for the changes that can be reviewed in parallel.

## Map

| Question | Start here |
| --- | --- |
| What is Graphon and how do I run it from DSL or Python? | [Project README](../README.md), [Slim example](../examples/slim_llm/README.md) |
| Which domains make up Graphon, and how do they interact? | [Domain map](architecture.md#domain-map) |
| What must pass before the target architecture is accepted? | [Domain and entity dependencies](acceptance.md#domain-and-entity-dependencies) · [DSL boundary](acceptance.md#dsl-boundary) · [Executor feature tests](acceptance.md#executor-feature-tests) |
| Where does execution happen, and who owns state? | [Graph Execution](../src/graphon/engine/README.md#graph-execution) · [Execution Frame](../src/graphon/runtime/README.md#execution-frame) |
| How should runtime dependencies and mutable state be owned? | [Explicit state ownership](../CONTRIBUTING.md#explicit-state-ownership) |
| Which imports are allowed? | [Import boundaries](../ARCHITECTURE.md#import-boundaries) |
| Which files and tests should I change? | [Development guide](development.md) |
| How do I set up, check, and contribute changes? | [Contributing](../CONTRIBUTING.md) |
| How do I keep knowledge current or record a longer task? | [Knowledge maintenance](maintenance.md) |
| What unresolved debt should improve next? | [Technical debt](technical-debt.md) |

## Key design decisions

These decisions explain the target architecture shown in the domain map.

### Load only the current DSL

The caller chooses between two independent operations. Neither calls
the other. This lets an editor upgrade a document without constructing
a Graph, and lets a host run current documents without shipping a converter.

- **Load** — `load(dsl)` builds one [Graph Package](#graph-package) from
  the current format. Require UUIDv4 Node IDs and two explicit
  `[node_id, point_id]` pairs per edge. Only an omitted edge ID may
  default. Never generate a Node or Point ID or accept legacy handles.
- **Convert** — `convert(dsl)` returns only `(current_dsl, changed)`.
  A current document returns unchanged with `false`. Return `true` for
  a complete conversion. Reject ambiguous or unsupported input without
  returning a partial document.

Legacy editors could reuse an ID in different scopes. Resolve each old
reference in its original scope before replacing IDs. Allocate one UUIDv4
per distinct Node declaration and reuse it for Point owners, edge
endpoints, container ownership, start choices, selectors and template
placeholders. Preserve Graph IDs, Point IDs and literal text. Translate
legacy roles only from known source formats, never from a current ID.

The host decides whether to store or load the result. It must retain
the converted IDs if later imports need the same identities. Converting
the original legacy source again can allocate different UUIDs. Missing
connection IDs require the host's saved editor data, not a guess.
See [DSL boundary](acceptance.md#dsl-boundary).

### Graph Package

A **Graph Package** is a value object with one `entry_graph_id` and a
flat collection of Graphs keyed by `Graph.id`. A Graph owns its Nodes
and Edges, never another Graph. Bind every nonempty
[`Node.ref_graph_id`](../src/graphon/protocols/README.md#graph-targets)
to a Graph in the package before execution. `""` means no target.

If A calls B and C and both call D, include four definitions, not five.
Extract nested graphs into the same collection. Reject missing targets,
duplicate Graph definitions and duplicate Node UUIDs across the package.
Calls to D share its definition but get separate frames. Independent
packages need no shared identity registry.

### Separate graph structure from execution

Graph and Node are entities. A Graph is the aggregate root for edits to
its structure. Compare each entity by its own `id` alone. Editing a rule
does not create a different Node. Duplicating the Node does: assign a
fresh UUIDv4 at creation and preserve it on subsequent loads.

Authors can edit Graphs and Nodes during construction. Finalizing a
package protects all included definitions, down to nested configuration,
from further edits. An author can prepare a later package while an earlier
run continues. Equal entity IDs alone cannot prove that two runs use the
same configuration. The host retains the exact package for
[resumption](../src/graphon/runtime/README.md#loading-an-execution).

The package selects a graph. Within each graph the
[DSL Loader](../src/graphon/engine/README.md#entry-selection) keeps the
paths reachable from one chosen start. The remaining node without an
incoming edge determines that start. The [Engine](../src/graphon/engine/README.md#engine)
binds implementations for all packaged nodes before execution. Graph
Language needs no registry, and the Engine never loads another graph
during a call.

### Keep control flow independent of node types

[Edges](../src/graphon/nodes/README.md#edges-and-points) express sequence.
Any node implementation can select a declared exit with
[`BranchSelectedEvent(exit_id)`](../src/graphon/nodes/README.md#branch).
The Engine follows **all** edges from that point. No edges means that path
finishes successfully. Other paths continue. An ID has no special meaning,
so adding a policy never requires a new Engine rule.

Downstream nodes implement IF-ELSE, including any fallback condition.
An [injected exception handler](../src/graphon/protocols/README.md#exception-routing)
can turn a matching exception into the same event. Unmatched exceptions
remain failures. Neither conditions nor exception types belong in routing.

Each [Container](../src/graphon/nodes/README.md#container) call opens one child frame.
The caller decides how often to call and whether calls may overlap. An
[Output](../src/graphon/nodes/README.md#output) can publish a reply midway
through a graph without ending the run.

### Resume the execution that asked for input

[Graph Execution](../src/graphon/engine/README.md#graph-execution) owns the
run's progress, completed attempts, requests and current values. A
[submission](../src/graphon/protocols/README.md#human-input) fills the
request's declared inputs and makes the waiting work ready in one commit.
Other branches can continue or wait independently. A replacement Engine can
therefore resume the same run without repeating completed work.

### Variable types and selectors

[Graph inputs and outputs](../src/graphon/protocols/README.md#graph-inputs-and-results)
and pool entries use the same `Variable(name, type, value)`. A new or
cleared declaration holds `None`. This says nothing about whether its type
is known. `Some(value)` holds a compatible typed value, including zero,
false or an empty array. Assignment never changes the declared type.

[`ValueType`](../src/graphon/variables/README.md#value-types) checks type
compatibility without inspecting values.
[`TypedValue`](../src/graphon/variables/README.md#typed-values) pairs a
resolved type with immutable contents. An integer accepted by a
number declaration stays an integer, and an empty array retains its element type.

For a node output, a selector pairs the producer's UUID with a variable
name. The frame supplies the scope, so the same template works in every
call. With `lookup` denoting the producer's UUID, a template resolves
`[lookup, order]` before reading `items[0].name`
inside that value. A missing field fails the read rather than exposing an
outer order.

### Variable scope

Graph Execution owns one [Variable Pool](../src/graphon/runtime/README.md#variable-pool).
Each frame declares its inputs and node outputs locally. Reads and assignments
stop at the nearest declaration of the exact selector, starting in the current
frame and following its parents. A cleared declaration still hides an outer
one. Only [removing the local declaration](../src/graphon/runtime/README.md#assignment-across-scopes)
reveals the outer binding again.

The same [scope rule](acceptance.md#variable-scopes) applies to every
Container. The Engine never grants write access based on node type. All frames
sharing a binding see the change at commit. Copying it back on return could
overwrite a later assignment. Graph authors who need a predictable order
must sequence shared writes or combine independent results.

### Keep host policy outside the execution

The host binds [model services](../src/graphon/model_runtime/README.md#model-capabilities)
and controls [file access](../src/graphon/protocols/README.md#file-access).
It can subscribe to [committed updates](../src/graphon/engine_events/README.md#frame-variable-updates)
and decide [what to label, redact or retain](../src/graphon/protocols/README.md#secret-handling-by-the-host).
Recovery needs the current bindings, not a history of every variable write.

## Domain modules

Select a class in the domain map for its design. See the
[component references](#component-references) for related decisions.

The [five DSL scenarios](../examples/graphs/README.md) illustrate the
target `load(dsl)` contract. In this checkout,
[`loads()`](../src/graphon/dsl/importer.py) builds an Engine, not a package.

- [Graph Package](#graph-package) · [DSL loading and entry selection](../src/graphon/engine/README.md#entry-selection) · [Graph, Node, Edge and Point](../src/graphon/nodes/README.md#edges-and-points) · [Loading and conversion](#load-only-the-current-dsl) · [Graph targets](../src/graphon/protocols/README.md#graph-targets)
- [Node roles](../src/graphon/nodes/README.md#node-roles) · [Graph Call](../src/graphon/nodes/README.md#graph-call) · [Branch](../src/graphon/nodes/README.md#branch) · [Output](../src/graphon/nodes/README.md#output) · [Exception routing](../src/graphon/protocols/README.md#exception-routing)
- [Execution and routing](../src/graphon/engine/README.md) · [Graph Execution lifecycle](../src/graphon/engine/README.md#graph-execution-lifecycle) · [Parallel input requests](../src/graphon/engine/README.md#parallel-input-requests)
- [State and recovery](../src/graphon/runtime/README.md) · [Node paths](../src/graphon/runtime/README.md#node-paths) · [Resuming an interrupted Graph Execution](../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution)
- [Variable Pool](../src/graphon/runtime/README.md#variable-pool) · [Assignment across scopes](../src/graphon/runtime/README.md#assignment-across-scopes) · [Selectors and paths](../src/graphon/runtime/README.md#variable-selector) · [Host labels](../src/graphon/protocols/README.md#secret-handling-by-the-host)
- [Graph inputs and results](../src/graphon/protocols/README.md#graph-inputs-and-results) · [Input variables](../src/graphon/engine/README.md#input-request) · [Templates](../src/graphon/nodes/README.md#templates) · [File access](../src/graphon/protocols/README.md#file-access)
- [Execution events](../src/graphon/engine_events/README.md) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates) · [Human input events](../src/graphon/engine_events/README.md#human-input-events)
- [Replies](../src/graphon/engine/filter/builtin/response_stream/README.md) · [Reply lifecycle](../src/graphon/engine/filter/builtin/response_stream/README.md#reply-lifecycle) · [Host delivery](../src/graphon/protocols/README.md#reply-delivery)
- [Model Runtime](../src/graphon/model_runtime/README.md) · [Model capabilities](../src/graphon/model_runtime/README.md#model-capabilities) · [Language model](../src/graphon/model_runtime/README.md#language-model)
- [Host integrations](../src/graphon/protocols/README.md)

## Component references

| Topic | Reference |
| --- | --- |
| Node and Point identity | [Nodes](../src/graphon/graph/README.md#node-identity) · [Points](../src/graphon/graph/README.md#connection-points) |
| Reading edge points in this checkout | [Standalone DSL helper](../src/graphon/dsl/README.md#edge-points) |
| Engine lifecycle extensions | [Layers](../src/graphon/engine/layer/README.md) |
| Branch selection | [Node Events](../src/graphon/node_events/README.md#branch-selection) |
| Variable declarations and compatibility | [Declarations](../src/graphon/variables/README.md#variable-declarations) · [Types](../src/graphon/variables/README.md#value-types) |
| Observing execution and variable commits | [Execution events](../src/graphon/engine_events/README.md#execution-event) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates) |
| Pause and resume with streamed replies | [Saving progress](../src/graphon/runtime/README.md#saving-a-graph-execution) · [Resuming an execution](../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution) |
| Pause, abort, variable updates | [Commands](../src/graphon/engine/command/README.md) |
| Host services and file rendering | [Integration guide](development.md#integrate-host-services) |
| Model adapter setup and message handling | [Model adapters](development.md#model-adapters) |
| DSL and direct Python construction | [Slim example setup](../examples/slim_llm/README.md) |

## Related work

See [decision-record work](technical-debt.md#td-10--decision-records) before
introducing decision conventions.

This layout applies the small entry point, linked repository knowledge, and
mechanical upkeep described in OpenAI's
[harness engineering article](https://openai.com/index/harness-engineering/).
