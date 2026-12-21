<!-- knowledge
last_checked: "2026-12-18T13:01:12Z"
-->
# Layers

Observing [execution events](../../engine_events/README.md#execution-event)
must not give a layer permission to change the run. A tracing failure
must not fail a node or silence other observers. Layers that need to
intervene use the same [commands](../command/README.md) as other callers.

```mermaid
classDiagram
    direction LR
    accTitle: Layers observe outcomes and request changes through separate ports
    class Layer {
        <<Observer>>
    }
    class Event["Execution event"] {
        <<Domain Event>>
    }
    class Control["Command channel"] {
        <<Port>>
    }
    Engine ..> Event : publishes
    Layer ..> Event : observes
    Layer ..> Control : requests a change
    Engine ..> Control : accepts commands
```

Trace the logical invocation rather than the worker running it. A suspended
call can continue on another worker, and the same node can run concurrently
in several frames. Separate attempts remain distinguishable without leaking
one call's context into another.
