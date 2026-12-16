<!-- knowledge
last_checked: "2026-12-16T20:22:11Z"
-->
# Replies

Supporting subdomain · [Domain map](../../../../../../docs/architecture.md#domain-map)

## Target design

### Reply stream

```mermaid
classDiagram
    direction TB
    accTitle: Reply stream
    accDescr: Projects the reply bindings of Output nodes on selected paths into an ordered stream for a reader.
    class ReplyStream["Reply stream"] {
        <<Projection>>
        observe(event)
        releaseReadyReplies()
    }
    class ExecutionEvent["Execution event"] {
        <<Domain Event>>
    }
    ReplyStream ..> ExecutionEvent : derives replies from
    note for ReplyStream "Stream live chunks only for the value Output will read.<br/>Withhold an outer value while a local producer can supply the field.<br/>If it skips or omits the field, use ordinary lookup. Wait for any<br/>assignment ordered before Output that could replace the value."
    note for ExecutionEvent "Keep each reply contiguous and close it once. Ordered Iteration<br/>releases replies in input order. Waiting for a reply never blocks<br/>execution or input requests."
```

[Output](../../../../nodes/README.md#output) · [Assignment across scopes](../../../../variables/README.md#assignment-across-scopes) · [Scoped replies](../../../../../../docs/acceptance.md#variable-scopes) · [Output scenarios](../../../../../../docs/acceptance.md#output-compatibility)

### Reply lifecycle

> **User story** · As a reader, I want a paused reply to continue where it stopped and a terminal outcome to tell me when the last reply has ended.

```mermaid
sequenceDiagram
    accTitle: Continuing and closing replies
    accDescr: A pause preserves pending content and the release position in each frame. Success completes eligible replies. Failure or abort closes started replies and discards undisplayed content.
    participant Run as Graph Execution<br/>«Aggregate Root»
    participant Replies as Reply stream<br/>«Projection»
    participant Host as Host application
    Replies-->>Host: Release the start of a reply
    opt Pause and resume
        Run->>Run: Preserve pending content and release positions in every frame
        Run-->>Replies: Continue from the saved positions
        Replies-->>Host: Release only the remaining content in order
    end
    alt Success or partial success
        Run-->>Replies: Execution completed
        Replies-->>Host: Finish all eligible replies in order
    else Failure or abort
        Run-->>Replies: Execution stopped
        Replies->>Replies: Discard unreleased content
        Replies-->>Host: Close any reply already started
    end
    Replies-->>Host: Forward the terminal outcome
```

[Reply delivery](../../../../protocols/README.md#reply-delivery) · [Saving progress](../../../../runtime/README.md#saving-a-graph-execution) · [Ordering scenarios](../../../../../../tests/engine/test_response_reply_ordering.py) · [Nested reply recovery](../../../../../../tests/engine/test_response_stream_resume.py)

---

## Current gap

```mermaid
classDiagram
    direction LR
    accTitle: The reply stream still interprets two legacy formats
    accDescr: The current response filter reads distinct Answer and End configurations when preparing reply templates for child frames.
    class FrameGraph["Child frame graph"] {
        <<Projection>>
    }
    class AnswerNodeData {
        <<Node Configuration>>
    }
    class EndNodeData {
        <<Node Configuration>>
    }
    FrameGraph ..> AnswerNodeData : reads a reply template
    FrameGraph ..> EndNodeData : reads named outputs
```

[Current template selection](frame_graph.py) · [Legacy node construction](../../../../dsl/node_factory.py)
