<!-- knowledge
last_checked: "2026-12-18T13:01:12Z"
-->
# Development navigation

Follow [CONTRIBUTING.md](../CONTRIBUTING.md) for setup, validation, and
contribution rules, starting with [Development Style](../CONTRIBUTING.md#development-style).
Use the source and tests below to find where to make a change.

## Find the change surface

Choose boundaries around state ownership and callers. Extract a responsibility
when it has independent ownership or repeated churn; file length alone does not
justify splitting a module.

For the target design, see [variable types and selectors](README.md#variable-types-and-selectors)
and [frame boundaries](../src/graphon/runtime/README.md#execution-frame).
The table below maps the implementation in this checkout.

| Task | Start in source | Relevant checks |
| --- | --- | --- |
| Update runtime, development, build, or CI dependencies | [Package metadata](../pyproject.toml), [lockfile](../uv.lock), [CI workflows](../.github/workflows/) | [Repository validation](../CONTRIBUTING.md#testing-and-validation), [package build](../justfile), [extractor tests](../tests/nodes/document_extractor/) |
| Change import boundaries or queue ownership | [Import Linter configuration](../pyproject.toml), [runtime queues](../src/graphon/runtime/ready_queue/) | `just imports`, [runtime isolation](../tests/runtime/test_runtime_imports.py), [public contract imports](../tests/test_protocols_exports.py) |
| Build or validate an executable graph | [Graph.init](../src/graphon/graph/graph.py), [graph config](../src/graphon/entities/graph_config.py) | [graph tests](../tests/graph/), especially validation and scoping |
| Work with node connection points | [Connection points](../src/graphon/graph/README.md#connection-points) | [Point tests](../tests/graph/test_point.py) |
| Import a workflow or load an Engine | [importer](../src/graphon/dsl/importer.py), [node factory](../src/graphon/dsl/node_factory.py) | [importer tests](../tests/dsl/test_importer.py), [DSL tests](../tests/dsl/) |
| Change a built-in node | [nodes](../src/graphon/nodes/), [base node](../src/graphon/nodes/base/node.py) | Matching [node tests](../tests/nodes/); [workflow events](../tests/workflows/test_full_engine_events.py) for graph-visible changes |
| Change dispatch, scheduling, or containers | [engine](../src/graphon/engine/), [container effects](../src/graphon/nodes/container_effects.py) | [engine tests](../tests/engine/), [container values](../tests/nodes/test_container_effects.py), [container dispatch](../tests/nodes/test_container_dispatch.py), [workflow events](../tests/workflows/test_full_engine_events.py) |
| Change event payloads | [execution events](../src/graphon/engine_events/README.md#execution-event), [node events](../src/graphon/node_events/), [engine events](../src/graphon/engine_events/) | [frame observation tests](../tests/engine/test_frame_observations.py), [node event tests](../tests/node_events/), [engine event tests](../tests/engine_events/) |
| Change response streaming | [reply ordering and lifecycle](../src/graphon/engine/filter/builtin/response_stream/README.md), [filters](../src/graphon/engine/filter/) | [response gating regressions](#response-gating-regressions), [response activation tests](../tests/engine/test_response_stream_filter_performance.py), [container response tests](../tests/engine/test_container_response_streaming.py) |
| Change variables or secrets | [variable pool](../src/graphon/runtime/variable_pool.py), [segment models](../src/graphon/variables/segments.py), [variable models](../src/graphon/variables/variables.py), [conversion](../src/graphon/variables/factory.py), [variable assignment](../src/graphon/nodes/variable_assigner/) | [variable pool tests](../tests/runtime/test_variable_pool.py), [Iteration variable ownership](../tests/engine/test_iteration_variable_scopes.py), [variable tests](../tests/variables/), [assignment tests](../tests/nodes/variable_assigner/), [HTTP secret masking](../tests/http/test_executor_secret_masking.py) |
| Compare variable type declarations | [Value types](../src/graphon/variables/README.md#value-types) | [type compatibility tests](../tests/variables/test_value_type.py) |
| Change persistence or resume | [recovery model](../src/graphon/runtime/README.md#current-gap), [reply progress](../src/graphon/engine/filter/builtin/response_stream/filter.py), [runtime state](../src/graphon/runtime/runtime_state/), [container state](../src/graphon/runtime/container_state.py), [nested file snapshots](../src/graphon/variables/file_snapshot.py) | [filter pause/resume](../tests/engine/test_response_stream_resume.py), [runtime tests](../tests/runtime/), [file snapshots](../tests/variables/test_file_snapshots.py), [engine serialization](../tests/engine/test_runtime_state_serialization.py), [frame failure restoration](../tests/engine/test_frame_failures.py), [version isolation](../tests/test_snapshot_version_isolation.py) |
| Change model invocation | [graph-facing LLM protocol](../src/graphon/nodes/llm/runtime_protocols.py), [Slim adapter](../src/graphon/dsl/slim/llm.py), [model runtime](../src/graphon/model_runtime/) | [LLM node tests](../tests/nodes/llm/), [Slim tests](../tests/dsl/test_slim_llm.py), [model dispatch](../tests/model_runtime/test_model_dispatch.py) |
| Change file or HTTP integration | [file](../src/graphon/file/), [engine adapter binding](../src/graphon/engine/engine.py), [HTTP](../src/graphon/http/), [node ports](../src/graphon/nodes/protocols.py) | [file tests](../tests/file/), [execution file isolation](../tests/engine/test_file_runtime.py), [HTTP tests](../tests/http/), [HTTP node tests](../tests/nodes/http_request/), [extractor tests](../tests/nodes/document_extractor/) |

## Add or extend a node

1. Follow [tests first](../CONTRIBUTING.md#tests-first), using the closest node's
   tests as a starting point. Exercise `inspect()` and `loads()` for DSL support
   and Engine construction. See the [current loader](../src/graphon/engine/README.md#current-gap)
   and [target Engine checks](../src/graphon/engine/README.md#engine). Use
   [workflow tests](../tests/workflows/test_full_engine_events.py) for branching,
   outputs, failure handling, or containers.
2. Use [BaseNodeData](../src/graphon/entities/base_node_data.py) and the
   [Node contract](../src/graphon/nodes/base/node.py). [StartNode](../src/graphon/nodes/start/start_node.py)
   shows a small implementation; streaming nodes use node event payloads.
3. Consult [node registration](../src/graphon/engine/README.md#current-gap) and [the DSL factory](../src/graphon/dsl/node_factory.py)
   when extending import support.
4. For a custom host factory, use the
   [graph scoping and factory checks](../tests/graph/test_graph_scoping.py).
   Bind scoped configuration before construction because `post_init()` runs in
   the constructor.
5. Complete [validation](#validate-the-behavior-you-changed).

## Integrate host services

Use the existing [public protocol exports](../src/graphon/protocols/__init__.py)
and the node's constructor instead of importing host infrastructure into the
engine. [Protocol export tests](../tests/test_protocols_exports.py) protect that
public surface.

- **Models:** inject a prepared `LLMProtocol` as `LLMNode.model_instance`.
  [SlimLLM](../src/graphon/dsl/slim/llm.py) is the provided graph-facing adapter;
  [code.py](../examples/slim_llm/code.py) shows direct wiring.
  For polling, subclass [`graphon.protocols.LLMPollingCapableProtocol`](../src/graphon/nodes/llm/runtime_protocols.py).
  See the [LLM node tests](../tests/nodes/llm/test_node.py) for polling
  completion and reasoning separation.
  See the [model adapter guide](#model-adapters) for provider integration.
- **Files and HTTP:** bind the [file runtime](../src/graphon/file/runtime.py)
  for host rendering. Use the [`EngineEventFilterContext.from_engine()`](../src/graphon/engine/filter/protocol.py)
  to carry the same adapter into reply filters. Node-specific ports live in
  [nodes/protocols.py](../src/graphon/nodes/protocols.py); generated LLM files use
  [LLMFileSaver](../src/graphon/nodes/llm/file_saver.py). Client injection behavior
  is covered by [HTTP client tests](../tests/http/test_client.py). Follow
  [state ownership](../CONTRIBUTING.md#explicit-state-ownership) for adapters and caches.
- **Tools and code:** implement [ToolNodeRuntimeProtocol](../src/graphon/nodes/runtime.py)
  or [CodeExecutorProtocol](../src/graphon/nodes/code/protocols.py). Default DSL
  adapters live in [tool_runtime.py](../src/graphon/dsl/tool_runtime.py) and
  [code_runtime.py](../src/graphon/dsl/code_runtime.py); the latter calls a Dify
  sandbox service. Follow the [tool tests](../tests/nodes/tool/) and
  [code runtime tests](../tests/dsl/test_code_runtime.py).
- **Human input:** inject the [HITLCallback](../src/graphon/nodes/human_input/entities.py)
  into [HumanInputNode](../src/graphon/nodes/human_input/human_input_node.py).
  The host returns a pause, completed, or expired decision. See the
  [human-input tests](../tests/nodes/human_input/) for pause events and outcomes.
- **External waits.** For new node integrations, yield
  [`PauseRequestedEvent`](../src/graphon/node_events/node.py) with
  the [external wait pause reason](../src/graphon/entities/pause_reason.py).
  The wait type tells the host how to interpret the wait identifier. The host
  uses execution identity to correlate parallel waits and decides when to
  resume. Reserve `dify.*` wait types for upstream Dify producers. See the
  [external wait tests](../tests/runtime/test_external_wait.py).

### Model adapters

The host selects providers and collects credentials. Use `ModelProviderFactory`
with `ModelProviderRuntime` for provider discovery and credential validation.
Implement the protocol for each capability the adapter supplies and invoke it
through the matching wrapper. The aggregate `ModelRuntime` protocol is for adapters
that supply every capability. [Provider factory](../src/graphon/model_runtime/model_providers/model_provider_factory.py) · [Capability protocols](../src/graphon/model_runtime/protocols/) · [Capability wrappers](../src/graphon/model_runtime/model_providers/)

When replaying assistant messages, preserve content order and the provider's
JSON-serializable `opaque_body` on messages and individual content items.
An assistant message carrying provider state can be meaningful even with no
visible text. As chunks arrive, each non-`None` message-level state
replaces the previous one. [Message contracts](../src/graphon/model_runtime/entities/message_entities.py) · [Prompt replay cases](../tests/nodes/llm/test_llm_utils.py)

Tool calls retain their first-seen order. A named update replaces the
arguments for its call, including with an empty string. A named update
without an ID starts a new call with a generated ID. An unnamed update
appends to the call identified by its ID. If it omits the ID, it needs
a preceding call and appends to the most recently created one. [Tool-call cases](../tests/model_runtime/test_large_language_model_tool_calls.py)

For streamed displays that also need a replayable message, call `consume(chunk)`
on one `LLMResultAccumulator` per invocation, then take the assembled message
from `to_result(model=..., prompt_messages=...).message` after consuming the stream.
With active callbacks, the wrapper calls
`on_after_invoke` with the assembled result on success, or
`on_invoke_error` once on an iteration failure. The wrapper skips
accumulation when no callbacks are active. Debug logging adds a logging
callback. [Accumulator and wrapper](../src/graphon/model_runtime/model_providers/base/large_language_model.py) · [Result round trip](../tests/model_runtime/test_llm_result_accumulator.py) · [Dispatch and callback tests](../tests/model_runtime/test_model_dispatch.py)

## Validate the behavior you changed

Start with the mapped test file, for example:

```bash
uv run pytest tests/dsl/test_node_factory.py -k http_request -n 0
```

See [pytest defaults](../pyproject.toml) when adjusting test execution. Reuse
[test builders](../tests/helpers/builders.py) for runtime inputs and variable pools;
[workflow helpers](../tests/helpers/workflow_events.py) provide mocked Slim responses,
event paths, and final output assertions. For live integration setup, use the
[Slim example guide](../examples/slim_llm/README.md).

Before handoff, follow [validation](../CONTRIBUTING.md#testing-and-validation)
and the [independent review sequence](../CONTRIBUTING.md#context-free-reviews).

### Response gating regressions

- Check bounded work and state on branching graphs with the
  [complexity tests](../tests/engine/test_response_stream_filter_complexity.py).
- Compare response activation with the reference implementation in the
  [differential tests](../tests/engine/test_response_stream_filter_differential.py).
- Check early reply delivery and independent frame progress with the
  [response gating tests](../tests/engine/test_response_stream_filter_gating.py).

## Runtime pitfalls

Save runtime state after consuming the run iterator or from an
`on_graph_end` hook once work has settled.

For streamed replies, keep `emit_frame_events` enabled. The
[response filter](../src/graphon/engine/filter/builtin/response_stream/filter.py)
uses the initial frame values and subsequent committed writes. At a pause,
drain the filtered iterator before saving `engine.runtime_state.dumps()` and
`response_filter.dumps()` together. Rebuild the engine with the restored
runtime and host adapters, then load the matching reply progress into the
new filter before resuming. See [nested reply recovery](../tests/engine/test_response_stream_resume.py)
and the [target recovery model](../src/graphon/runtime/README.md#saving-a-graph-execution).

For direct node execution, follow the
[execution binding test](../tests/nodes/base/test_node_execution_binding.py).
Use persisted runtime state or outputs for resumable data rather than transient
node attributes. Historical [runtime fixtures](../tests/runtime/fixtures/) and
[engine fixtures](../tests/engine/fixtures/) are compatibility evidence, not
expectations to regenerate when changing a writer; the
[PR file check](../.github/workflows/pr.yml) protects their existing bytes.

Consult [the DSL factory](../src/graphon/dsl/node_factory.py) before promising
import support; host file support also needs the corresponding node dependencies.
