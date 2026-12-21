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
| What must pass before the target architecture is accepted? | [Domain and entity dependencies](acceptance.md#domain-and-entity-dependencies) · [Executor feature tests](acceptance.md#executor-feature-tests) |
| Where does execution happen, and who owns state? | [Graph Execution](../src/graphon/engine/README.md#graph-execution) · [Execution Frame](../src/graphon/runtime/README.md#execution-frame) |
| How should runtime dependencies and mutable state be owned? | [Explicit state ownership](../CONTRIBUTING.md#explicit-state-ownership) |
| Which imports are allowed? | [Import boundaries](../ARCHITECTURE.md#import-boundaries) |
| Which files and tests should I change? | [Development guide](development.md) |
| How do I set up, check, and contribute changes? | [Contributing](../CONTRIBUTING.md) |
| How do I keep knowledge current or record a longer task? | [Knowledge maintenance](maintenance.md) |
| What unresolved debt should improve next? | [Technical debt](technical-debt.md) |

## Key design decisions

These decisions explain the target architecture shown in the domain map.

### Separate graph structure from execution

An immutable Graph describes the work, not how far a run has progressed.
The host can reuse it across runs and restore the original set of graphs
on resume without putting version tracking in Graph Execution.

The [DSL importer](../src/graphon/engine/README.md#entry-selection) chooses
one node with no incoming edges in each graph and keeps only reachable
paths. The Engine can then start each graph without marking other entries
as skipped. A [connection point](../src/graphon/graph/README.md#connection-points)
pairs a graph-local node ID with a point ID local to that node. A
[call path](../src/graphon/runtime/README.md#node-paths) identifies the call
site, and a frame distinguishes repeated calls at that site.

`Node.ref_graph_id` holds the `Graph.id` of the graph to call, or `""` for no
call. The [Engine](../src/graphon/engine/README.md#engine) binds each nonempty
ID to a [supplied graph](../src/graphon/protocols/README.md#graph-targets) at
construction and checks registered node types before execution. An editor can
load a graph without installing its nodes, while a host can catch a missing
implementation before any side effects.

### Keep control flow independent of node types

[Edges](../src/graphon/graph/README.md#edges-between-points) express sequence.
A [branch](../src/graphon/nodes/README.md#branch) selects a declared exit
whether a condition or a model made the decision. The exit enables every
edge connected to it. With no connections, the path ends successfully
without a placeholder node. Other paths continue independently.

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

For a node output, a selector pairs the producer's local ID with a variable
name. The frame supplies the scope, so the same template works in every
call. A template resolves `[lookup, order]` before reading `items[0].name`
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
[component references](#component-references) for implementation guides.

The [five DSL scenarios](../examples/graphs/README.md) illustrate the target
design after edge migration and extraction of nested graphs. See [Current gap](../src/graphon/engine/README.md#current-gap)
for the loader in this checkout.

- [DSL import and entry selection](../src/graphon/engine/README.md#entry-selection) · [Graph, Node, Edge and Point](../src/graphon/nodes/README.md#edges-and-points) · [Breaking change in edge import](../src/graphon/engine/README.md#breaking-change-in-edge-import) · [Graph targets](../src/graphon/protocols/README.md#graph-targets)
- [Node roles](../src/graphon/nodes/README.md#node-roles) · [Graph Call](../src/graphon/nodes/README.md#graph-call) · [Branch](../src/graphon/nodes/README.md#branch) · [Output](../src/graphon/nodes/README.md#output) · [Legacy end and answer](../src/graphon/nodes/README.md#migrating-legacy-end-and-answer-nodes)
- [Execution and routing](../src/graphon/engine/README.md) · [Graph Execution lifecycle](../src/graphon/engine/README.md#graph-execution-lifecycle) · [Parallel input requests](../src/graphon/engine/README.md#parallel-input-requests)
- [State and recovery](../src/graphon/runtime/README.md) · [Node paths](../src/graphon/runtime/README.md#node-paths) · [Resuming an interrupted Graph Execution](../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution)
- [Variable Pool](../src/graphon/runtime/README.md#variable-pool) · [Assignment across scopes](../src/graphon/runtime/README.md#assignment-across-scopes) · [Selectors and paths](../src/graphon/runtime/README.md#variable-selector) · [Host labels](../src/graphon/protocols/README.md#secret-handling-by-the-host)
- [Graph inputs and results](../src/graphon/protocols/README.md#graph-inputs-and-results) · [Input variables](../src/graphon/engine/README.md#input-request) · [Templates](../src/graphon/nodes/README.md#templates) · [File access](../src/graphon/protocols/README.md#file-access)
- [Execution events](../src/graphon/engine_events/README.md) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates) · [Human input events](../src/graphon/engine_events/README.md#human-input-events)
- [Replies](../src/graphon/engine/filter/builtin/response_stream/README.md) · [Reply lifecycle](../src/graphon/engine/filter/builtin/response_stream/README.md#reply-lifecycle) · [Host delivery](../src/graphon/protocols/README.md#reply-delivery)
- [Model Runtime](../src/graphon/model_runtime/README.md) · [Model capabilities](../src/graphon/model_runtime/README.md#model-capabilities) · [Language model](../src/graphon/model_runtime/README.md#language-model)
- [Host integrations](../src/graphon/protocols/README.md)

## Component references

Keep detailed component knowledge next to its implementation and link it here.

| Topic | Reference |
| --- | --- |
| Connection points on nodes | [Graph](../src/graphon/graph/README.md#connection-points) |
| Reading edge points from DSL | [DSL](../src/graphon/dsl/README.md#edge-points) |
| Engine lifecycle extensions | [Layers](../src/graphon/engine/layer/README.md) |
| Branch selection | [Node Events](../src/graphon/node_events/README.md#branch-selection) |
| Variable type compatibility | [Variables](../src/graphon/variables/README.md#value-types) |
| Observing execution and variable commits | [Execution events](../src/graphon/engine_events/README.md#execution-event) · [Frame variable updates](../src/graphon/engine_events/README.md#frame-variable-updates) |
| Pause and resume with streamed replies | [Saving progress](../src/graphon/runtime/README.md#saving-a-graph-execution) · [Current recovery model](../src/graphon/runtime/README.md#current-gap) |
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
