<!-- knowledge
last_checked: "2026-12-18T13:01:12Z"
-->
# Commands

A control request expresses intent. The execution's response tells the host
what actually happened. Keeping those facts separate lets local and remote
callers use the same controls without assuming that delivery stopped work.

```mermaid
classDiagram
    direction LR
    accTitle: Control and observation are separate contracts
    class Host
    class Channel["Command channel"] {
        <<Port>>
    }
    class Engine {
        <<Application Service>>
    }
    class Run["Graph Execution"] {
        <<Aggregate Root>>
    }
    Host ..> Channel : requests a change
    Engine ..> Channel : receives commands
    Engine --> Run : applies to one run
    Engine ..> Host : reports the outcome
```

Address commands to one execution, not to a reusable graph. Two runs of
the same graph must never share a pause or abort. A pause preserves work
for later. An abort closes the run and cannot be undone by resuming it.

For a batch of variable edits, rely on [committed updates](../../engine_events/README.md#frame-variable-updates),
not a single success flag. Rejecting a later edit does not undo an
earlier commit.
