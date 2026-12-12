<!-- knowledge
last_checked: "2026-12-10T01:14:51Z"
-->
# Commands

Command processing and channels for external workflow control.

Use the [command definitions](entities.py) for payloads and deserialization
literals, [CommandProcessor](processor.py) for dispatch, and the channel
implementations for [in-memory](builtin/in_memory.py) or
[Redis](builtin/redis.py) delivery. The
[dispatch tests](../../../../tests/engine/test_dispatch_patterns.py) cover
workflow control behavior. With frame observations enabled, successful variable
writes produce
[frame commit observations](../../../../ARCHITECTURE.md#raw-frame-observations),
including writes completed before a later command update fails.

## Usage

Pass a shared `command_channel` to [Engine](../engine.py) when an external caller
sends commands. Each engine creates its own in-memory channel by default.
`Engine.request_abort()` queues an abort through the configured channel.
For Redis, share a `channel_key` between the engine and its command producers
and use a distinct key for each execution. Watch for
[`GraphRunPausedEvent` or `GraphRunAbortedEvent`](../../engine_events/graph.py)
to see when a queued pause or abort takes effect.

```python
from graphon.engine import Engine
from graphon.engine.command import AbortCommand, InMemoryChannel, RedisChannel

# Local execution
channel = InMemoryChannel()
engine = Engine(graph=graph, runtime_state=runtime_state, command_channel=channel)
channel.send_command(AbortCommand(reason="stop"))

# Distributed execution
redis_channel = RedisChannel(
    redis_client=redis_client, channel_key="workflow:123:commands"
)
```
