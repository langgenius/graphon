<!-- knowledge
last_checked: "2026-12-17T01:17:18Z"
-->
# Model capabilities

Supporting subdomain · [Domain map](../../../docs/architecture.md#domain-map) · [Model adapter guide](../../../docs/development.md#model-adapters)

## Target design

### Language model

```mermaid
classDiagram
    direction TB
    accTitle: Language model
    accDescr: Receives messages and returns a model turn in the form requested by a workflow step.
    class LanguageModel["Language model"] {
        <<Port>>
        listCapabilities()
        respond(messages)
        streamResponse(messages)
    }
    class Node["Node"] {
        <<Entity>>
    }
    Node ..> LanguageModel : invokes
    note for LanguageModel "The host supplies an authorized model with the required capabilities.<br/>Streamed and complete responses both represent one model turn.<br/>Content order, tool calls and provider state survive assembly<br/>and replay. The node decides what the response means."
```
