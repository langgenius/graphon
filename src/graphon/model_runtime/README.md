<!-- knowledge
last_checked: "2026-12-18T13:01:12Z"
-->
# Model Runtime

Model Runtime bounded context · [Domain map](../../../docs/architecture.md#domain-map) · [Model adapter guide](../../../docs/development.md#model-adapters)

## Target design

### Model capabilities

```mermaid
classDiagram
    direction TB
    accTitle: Nodes invoke the model capabilities they need
    accDescr: Model Runtime defines capability contracts and results. The host binds a provider adapter. The calling node maps inputs to a model request and interprets the result.
    class NodeImplementation["Node implementation"] {
        <<Domain Service>>
    }
    class Capability["Model Capability"] {
        <<Port>>
    }
    class Adapter["Provider Adapter"] {
        <<Host Adapter>>
    }
    class Result["Model Result"] {
        <<Value Object>>
        content
        usage [0..1]
    }
    NodeImplementation ..> Capability : invokes
    Adapter ..|> Capability : implements
    Capability ..> Result : returns
    note for Capability "Each capability defines its own request, result and failure.<br/>A caller can use language generation, embeddings, reranking,<br/>moderation or speech capabilities independently."
    note for NodeImplementation "The node implementation prepares inputs and interprets results.<br/>Model Runtime receives model requests only. Graph Execution<br/>commits the resulting writes and routing decisions."
```

[Capability contracts](protocols/) · [Model adapters](../../../docs/development.md#model-adapters) · [Dependency rules](../../../docs/acceptance.md#domain-and-entity-dependencies)

### Language model

```mermaid
classDiagram
    direction TB
    accTitle: Language model
    accDescr: Receives messages and returns a model turn in the form requested by a graph node.
    class LanguageModel["Language model"] {
        <<Port>>
        listCapabilities()
        respond(messages)
        streamResponse(messages)
    }
    class Capability["Model Capability"] {
        <<Port>>
    }
    Capability <|-- LanguageModel
    note for LanguageModel "The host supplies an authorized model with the required capabilities.<br/>Streamed and complete responses both represent one model turn.<br/>Content order, tool calls and provider state survive assembly<br/>and replay. The node decides what the response means."
```

---

## Current gap

```mermaid
classDiagram
    direction LR
    accTitle: The node and the provider wrapper currently use separate ports
    accDescr: The LLM node calls a protocol defined in the node package. The DSL factory supplies SlimLLM for that port. Model Runtime defines a separate provider protocol used by its language model wrapper.
    class LLMNode {
        <<Entity>>
    }
    class LLMProtocol {
        <<Port>>
    }
    class SlimLLM {
        <<Adapter>>
    }
    class LargeLanguageModel {
        <<Domain Service>>
    }
    class LLMModelRuntime {
        <<Port>>
    }
    LLMNode ..> LLMProtocol : invokes
    SlimLLM ..|> LLMProtocol : implements
    LargeLanguageModel ..> LLMModelRuntime : invokes
    note for LLMProtocol "The node package defines this port for a prepared model.<br/>The target places the capability port in Model Runtime."
    note for LLMModelRuntime "The wrapper supplies the provider, model and credentials."
```

[LLM node](../nodes/llm/node.py) · [Node port](../nodes/llm/runtime_protocols.py) · [DSL factory](../dsl/node_factory.py) · [Slim adapter](../dsl/slim/llm.py) · [Provider wrapper](model_providers/base/large_language_model.py) · [Provider port](protocols/llm_runtime.py)
