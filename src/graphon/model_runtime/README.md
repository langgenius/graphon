<!-- knowledge
last_checked: "2026-12-10T01:14:51Z"
-->
# Model Runtime

This package defines provider schemas, credential validation, capability-specific
runtime contracts, and model wrappers. Host applications supply concrete runtime
adapters; any provider-selection or credential UI belongs to the host.

For graph-facing nodes, use the
[host integration guide](../../../docs/development.md#integrate-host-services).

## Choose a runtime surface

Use [ModelProviderFactory](model_providers/model_provider_factory.py) with an
adapter that implements [ModelProviderRuntime](protocols/provider_runtime.py)
to discover providers, validate credentials, and look up model schemas. To
invoke a model, use its [model wrapper](model_providers/) and implement its
[capability protocol](protocols/) in your adapter. Each capability protocol
extends `ModelProviderRuntime`. [ModelRuntime](protocols/runtime.py) combines
all model capability protocols.
[Entities](entities/) describe model parameters and credential forms for host UIs. The
[model dispatch tests](../../../tests/model_runtime/test_model_dispatch.py)
verify that provider discovery and individual capabilities remain independent.

## Preserve provider message state

Use `opaque_body` on [assistant messages and content items](entities/message_entities.py)
for JSON-serializable provider state, such as signatures or encrypted reasoning.
The adapter owns its meaning; `None` means no state, and any other value keeps
an assistant message nonempty. See the
[message tests](../../../tests/model_runtime/test_message_entities.py).

When assembling chunks into a complete result,
[LargeLanguageModel](model_providers/base/large_language_model.py) keeps the last
non-`None` assistant state for blocking calls and `on_after_invoke`. Emit complete
snapshots because each replaces the previous state. Mixed text and content blocks
retain their order and block state. See the
[dispatch tests](../../../tests/model_runtime/test_model_dispatch.py).
[SlimLLM](../dsl/slim/llm.py) shares this aggregation for blocking ordinary and
structured output calls, covered by the [Slim tests](../../../tests/dsl/test_slim_llm.py).

In [`LLMResultChunkDelta`](entities/llm_entities.py), `message.tool_calls` carries
argument snapshots and fragments. A nonempty function name marks a full snapshot
that replaces the arguments for its ID, including with an empty string. An
empty function name marks an argument fragment to append by ID. A fragment with
an empty ID appends to the most recently created call and requires one to exist.
Named calls with empty IDs receive generated IDs. Calls keep their first-seen
order. See the [tool call tests](../../../tests/model_runtime/test_large_language_model_tool_calls.py).

After a `LargeLanguageModel.invoke` stream is fully consumed without errors, `on_after_invoke` receives a result containing all tool calls, assembled with the same merging rules as blocking results.
Iteration failures, including before the first chunk, notify `on_invoke_error` once with the original exception before normal exception conversion and propagation, and skip `on_after_invoke`.
See the [callback regression tests](../../../tests/model_runtime/test_model_dispatch.py).
With no active callbacks, streaming invocation yields chunks without accumulating a complete result; enabling DEBUG on the wrapper's logger adds a `LoggingCallback` and enables accumulation.

Hosts can display chunks while calling `consume(chunk)` on one [LLMResultAccumulator](model_providers/base/large_language_model.py) per invocation.
After consuming the stream, call its `to_result(model=..., prompt_messages=...)` and use the returned `message` for replay or [JSON persistence](../../../tests/model_runtime/test_llm_result_accumulator.py).

[Prompt filtering](../nodes/llm/llm_utils.py) preserves state on supported blocks
and assistant messages with state but no content; see the
[prompt tests](../../../tests/nodes/llm/test_llm_utils.py).
