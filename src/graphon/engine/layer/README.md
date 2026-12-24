<!-- knowledge
last_checked: "2026-12-24T01:10:27Z"
-->
# Layers

Pluggable middleware for engine extensions.

## Lifecycle integration

The [Layer API](base.py) defines hooks and runtime access. Use task context
managers to activate tracing context; keep logical spans alive across container
suspension without carrying context tokens between workers. The
[worker](../worker/worker.py) owns task execution, and
[context tests](../../../../tests/engine/test_layer_node_run_context.py) enforce
nested context binding and failure isolation.

See [raw frame observations](../../../../ARCHITECTURE.md#raw-frame-observations) for variable commits and frame lifecycle ordering shared by layers and the public event stream.

## Usage

Register a layer with [Engine.add_layer](../engine.py) before consuming
`engine.run()`. Registration binds read-only runtime access and a command channel
for execution controls. The engine calls [`Layer.on_graph_start`](base.py) on
initial execution and on resumption. Key node metrics by `NodeEvent.id` to
distinguish executions of the same `node_id`. Add `NodeEvent.retry_index` to
the key for per-attempt metrics.

```python
from graphon.engine.layer import Layer
from graphon.engine_events import EngineEvent, NodeRunSucceededEvent


class MetricsLayer(Layer):
    def __init__(self):
        """Create storage for elapsed time collected during one engine run."""
        super().__init__()
        self.metrics: dict[str, float] = {}

    def on_graph_start(self) -> None:
        """Reset collected metrics for this call to engine.run()."""
        self.metrics.clear()

    def on_event(self, event: EngineEvent) -> None:
        """Record elapsed time when a node run succeeds."""
        if isinstance(event, NodeRunSucceededEvent) and event.finished_at is not None:
            duration = event.finished_at - event.start_at
            self.metrics[event.id] = duration.total_seconds()
```

For snapshot persistence from hooks, follow the
[snapshot contract](../../../../ARCHITECTURE.md#state-and-execution-invariants).
