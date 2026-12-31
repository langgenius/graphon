<!-- knowledge
last_checked: "2026-12-31T01:08:23Z"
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

Emit the complete message-level `opaque_body` when it changes. The assembled
result uses the latest non-`None` value and preserves content block order.
See the [model dispatch tests](../../../tests/model_runtime/test_model_dispatch.py)
and [SlimLLM tests](../../../tests/dsl/test_slim_llm.py).

In [`LLMResultChunkDelta`](entities/llm_entities.py), `message.tool_calls` carries
argument snapshots and fragments. A named function replaces the arguments for
its call ID, or starts a new call with a generated ID when the ID is empty.
An unnamed function appends a fragment. Without an ID, a fragment requires an
earlier call and goes to the most recently created call.
Include the call ID on each fragment when calls are interleaved. See the
[tool call merging tests](../../../tests/model_runtime/test_large_language_model_tool_calls.py)
for normalization and ordering.

When using callbacks with `LargeLanguageModel.invoke()`, consume the stream to
completion so `on_after_invoke` receives the assembled result. If iteration
fails, `on_invoke_error` receives the original exception. See the
[callback tests](../../../tests/model_runtime/test_model_dispatch.py).

To display chunks and retain a result, create one
[`LLMResultAccumulator`](model_providers/base/large_language_model.py) per
invocation and call `consume(chunk)` as chunks arrive. After consuming the stream,
call `to_result(model=..., prompt_messages=...)` and use the returned `message`
for replay or persistence. See the
[assistant message JSON round-trip test](../../../tests/model_runtime/test_llm_result_accumulator.py).

[Prompt filtering](../nodes/llm/llm_utils.py) preserves state on supported blocks
and assistant messages with state but no content; see the
[prompt tests](../../../tests/nodes/llm/test_llm_utils.py).
