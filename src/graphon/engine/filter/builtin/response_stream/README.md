<!-- knowledge
last_checked: "2026-12-18T13:01:12Z"
-->
# Replies

## Target design

### Reply stream

Once displayed, a reply cannot be retracted. Stream only from a selected
path and only when the content matches what [Output](../../../../nodes/README.md#output)
will read. A pending local producer or an earlier
[assignment](../../../../runtime/README.md#assignment-across-scopes) can
still replace a value visible now.

> **User story** · As a reader, I want an early reply to agree with the final answer even when several items run in parallel.

```mermaid
sequenceDiagram
    accTitle: Preserve the value and order of each reply
    participant Work as Node invocation
    participant Stream as Reply stream
    actor Reader
    Work-->>Stream: A reply may read an inherited value
    Stream->>Stream: Hold that value while the local producer is pending
    alt The producer supplies the field
        Work-->>Stream: Supply live chunks or the completed value
    else The producer is skipped or omits the field
        Stream->>Stream: Resolve the nearest visible binding
    end
    Stream-->>Reader: Release the chosen content in order
    Stream-->>Reader: Close this reply once
```

Keep a reply contiguous. Ordered iterations publish in input order even
when later items finish first. Holding back text must never hold back
execution or a request for human input.

### Reply lifecycle

Progress belongs to the execution, not the network connection. Retain
unreleased content and the release position through suspension. The host
tracks [delivery acknowledgements](../../../../protocols/README.md#reply-delivery)
separately because releasing text cannot prove that a reader received it.

> **User story** · As a reader, I want a paused reply to continue without repeating its opening words.

```mermaid
stateDiagram-v2
    accTitle: A pause preserves a reply while a terminal outcome closes it
    [*] --> Pending
    Pending --> Open : first eligible content
    Open --> Suspended : pause
    Suspended --> Open : resume at saved position
    Open --> Closed : last content or stop
    Pending --> Discarded : stop before release
    Suspended --> Closed : stop while paused
    Closed --> [*]
    Discarded --> [*]
```

On success or partial success, release all eligible content. On failure
or abort, discard unreleased text and close any open reply. In either
case, the terminal outcome is the last thing the reader sees.
