<!-- knowledge
last_checked: "2026-12-21T19:29:43Z"
-->
# Model Runtime

## Target design

### Model capabilities

A node depends on the capability it needs, not the provider that supplies
it. The host can change providers or credentials without changing a graph.
Model Runtime stays usable outside the executor because it neither resolves
graph variables nor decides what a model response means for the run.

```mermaid
classDiagram
    direction LR
    accTitle: A model capability separates the caller from the provider
    class Caller["Node implementation"] {
        <<Domain Service>>
    }
    class Capability["Model capability"] {
        <<Port>>
    }
    class Adapter["Provider adapter"] {
        <<Host Adapter>>
    }
    class Result["Model result"] {
        <<Value Object>>
    }
    Caller ..> Capability : requests
    Adapter ..|> Capability
    Capability ..> Result : returns
```

### Language model

Streaming changes when content becomes available, not the meaning of a
model turn. Preserve content order, tool calls, usage and [provider state](../../../docs/development.md#model-adapters)
in both modes. Even a turn with no visible text can carry state the
provider needs on the next turn.

```mermaid
classDiagram
    direction LR
    accTitle: Two delivery modes represent the same turn
    class Turn["Model turn"] {
        <<Value Object>>
    }
    class Complete["Complete response"]
    class Stream["Ordered chunks"]
    Complete ..> Turn : represents
    Stream ..> Turn : assembles into
```
