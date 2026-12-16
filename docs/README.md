<!-- knowledge
last_checked: "2026-12-21T19:51:59Z"
-->
# Repository knowledge

Use the domain map and module guides for the target design. The development
guide, source, and tests describe behavior in this checkout.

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

## Domain modules

Select a class in the domain map to open the README for its module. Each module
owns its detailed UML. Sequences, activities and lifecycle diagrams open with
a short English user story naming the role, goal and benefit.

The [five DSL scenarios](../examples/graphs/README.md) illustrate the target
design after edge migration and extraction of nested graphs. See [Current gap](../src/graphon/engine/README.md#current-gap)
for the loader in this checkout.

- [DSL import and entry selection](../src/graphon/engine/README.md#entry-selection) · [Graph, Node, Edge and Point](../src/graphon/nodes/README.md#edges-and-points) · [Breaking change in edge import](../src/graphon/engine/README.md#breaking-change-in-edge-import) · [Graph targets](../src/graphon/protocols/README.md#graph-targets)
- [Node roles](../src/graphon/nodes/README.md#node-roles) · [Graph Call](../src/graphon/nodes/README.md#graph-call) · [Branch](../src/graphon/nodes/README.md#branch) · [Output](../src/graphon/nodes/README.md#output) · [Legacy end and answer](../src/graphon/nodes/README.md#migrating-legacy-end-and-answer-nodes)
- [Execution and routing](../src/graphon/engine/README.md) · [Graph Execution lifecycle](../src/graphon/engine/README.md#graph-execution-lifecycle) · [Parallel input requests](../src/graphon/engine/README.md#parallel-input-requests)
- [State and recovery](../src/graphon/runtime/README.md) · [Node paths](../src/graphon/runtime/README.md#node-paths) · [Resuming an interrupted Graph Execution](../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution)
- [Variable Pool](../src/graphon/variables/README.md#variable-pool) · [Assignment across scopes](../src/graphon/variables/README.md#assignment-across-scopes) · [Variable](../src/graphon/variables/README.md#variable) · [Selectors and paths](../src/graphon/variables/README.md#variable-selector) · [Typed values](../src/graphon/variables/README.md#typed-value) · [Generic arrays](../src/graphon/variables/README.md#generic-arrays) · [File references](../src/graphon/variables/README.md#file-reference)
- [Graph inputs and results](../src/graphon/protocols/README.md#graph-inputs-and-results) · [Input variables](../src/graphon/variables/README.md#input-variables) · [Templates](../src/graphon/nodes/README.md#templates) · [File access](../src/graphon/protocols/README.md#file-access)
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
