<!-- knowledge
last_checked: "2026-12-08T09:35:35Z"
-->
# Replies

Supporting subdomain · [Domain map](../../../../../../docs/architecture.md#domain-map)

## Target design

### Reply stream

```mermaid
classDiagram
    direction TB
    accTitle: Reply stream
    accDescr: Projects one run’s selected branches, committed values and node output into an ordered reply for a reader.
    class ReplyStream["Reply stream"] {
        <<Projection>>
        observe(event)
        releaseReadyReplies()
    }
    class ExecutionEvent["Execution event"] {
        <<Domain Event>>
    }
    ReplyStream ..> ExecutionEvent : derives replies from
    note for ReplyStream "Only selected paths contribute replies. Parallel work can finish in any<br/>order while an ordered Iteration presents replies in input order.<br/>Each reply stays contiguous. Waiting to present a reply never blocks<br/>other work or the delivery of an input request."
```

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
