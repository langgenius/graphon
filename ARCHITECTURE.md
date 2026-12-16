<!-- knowledge
last_checked: "2026-12-15T14:15:50Z"
-->
# Architecture

This navigation map describes the current implementation, not historical design
decisions.
Contributor commands and contribution rules live in [CONTRIBUTING.md](CONTRIBUTING.md).

## Public entry points

Graphon is an embeddable Python workflow engine. The host application supplies
workflow configuration, inputs, integration adapters, and any persistence.
The top-level `graphon` package does not re-export its primary classes; import
them from the packages below.

| Surface | Entry point | Evidence |
| --- | --- | --- |
| YAML import and inspection | `graphon.dsl.inspect`, `graphon.dsl.loads` | [Importer](src/graphon/dsl/importer.py), [DSL tests](tests/dsl/) |
| Graph construction | `graphon.graph.Graph`, `GraphBuilder`, `NodeFactory` | [Graph implementation](src/graphon/graph/graph.py), [graph tests](tests/graph/test_graph.py) |
| Execution | `graphon.engine.Engine` | [Engine](src/graphon/engine/engine.py), [workflow tests](tests/workflows/test_full_engine_events.py) |
| Execution setup and state | `graphon.runtime.RuntimeState`, `VariablePool`, `InitParams` | [Runtime exports](src/graphon/runtime/__init__.py), [runtime tests](tests/runtime/) |
| Integration contracts | `graphon.protocols` | [Protocol exports](src/graphon/protocols/__init__.py), [export tests](tests/test_protocols_exports.py) |

The [Python example](examples/slim_llm/code.py) constructs nodes and an engine
directly. The [DSL example](examples/slim_llm/dsl.py) uses `loads()`, which builds
the variable pool, runtime state, node factory, graph, and engine. Built-in node
availability and default DSL support are separate concerns: inspect the
[DSL factory](src/graphon/dsl/node_factory.py) for its supported node types.

## Import boundaries

The [Import Linter configuration](pyproject.toml) is the source of truth for
allowed package dependencies. [Layer regression tests](tests/test_import_layers.py)
exercise enforcement in CI.

The public runtime package can restore snapshots without importing the engine.
Importing `graphon.protocols` does not register built-in nodes; importing a concrete
node implementation registers its type and version. These guarantees are enforced by
[runtime import tests](tests/runtime/test_runtime_imports.py) and
[public-contract import tests](tests/test_protocols_exports.py). Use the public
runtime paths for new integrations; engine queue aliases exist for compatibility.

## Execution flow

```mermaid
flowchart LR
    Config[Graph config and NodeFactory] --> Graph[Scoped Graph]
    Graph --> Engine[Engine and root frame]
    Engine --> Ready[Shared ready queue]
    Ready --> Workers[Worker pool]
    Workers --> Dispatch[Dispatch queue]
    Dispatch --> Dispatcher[Dispatcher]
    Dispatcher --> Processor[NodeEventProcessor]
    Processor --> Scheduler[Frame scheduler]
    Scheduler --> Ready
    Processor --> Stream[EventStream]
    Stream --> Consumer[Engine.run consumer]
```

1. [Graph.init](src/graphon/graph/graph.py) turns input configuration into a
   scoped executable graph. `Graph.new()` supplies the builder for directly
   instantiated nodes; see the [Python example](examples/slim_llm/code.py).
2. [Engine](src/graphon/engine/engine.py) binds a root frame, command processor,
   event stream, fixed worker pool, and dispatcher. Calling `run()` starts or
   resumes execution and yields graph and frame lifecycle events, committed
   variable observations, and processed node and traversal events.
3. [Scheduler](src/graphon/engine/scheduler.py) queues frame-qualified `StartTask`
   values. [Workers](src/graphon/engine/worker/worker.py) bind execution IDs,
   execute node generators inside [layer task contexts](src/graphon/engine/layer/README.md),
   and queue results.
4. [Node.run](src/graphon/nodes/base/node.py) wraps `_run()`, emits the start event,
   converts node payloads into engine events, and converts execution exceptions
   into failed-node events. Node implementations live in [nodes](src/graphon/nodes/).
5. [Dispatcher](src/graphon/engine/dispatcher.py) serializes result processing,
   external commands, and completion detection. Its
   [event processor](src/graphon/engine/event/processor.py) stores outputs,
   applies failure/retry policies, updates scheduling, and publishes events.
6. [EventStream](src/graphon/engine/event/stream.py) buffers events for the caller
   and notifies layers. `Engine.run()` emits terminal status and stops execution
   resources. A failed graph emits `GraphRunFailedEvent` and raises its error.

`Engine.run()` delivers raw producer chunks as they arrive, including across
parallel container items. Hosts apply [response presentation](#response-sessions)
at the event consumer. See the [raw-event tests](tests/engine/test_raw_engine_events.py)
and [filter-chain tests](tests/engine/test_event_filters.py).

## Raw frame observations

By default, [Engine](src/graphon/engine/engine.py) emits [frame events](src/graphon/engine_events/frame.py) that expose execution state for consumers that may read events after a child frame has been removed:

| Event | Meaning |
| --- | --- |
| `FrameStartedEvent` | A detached, typed variable baseline and reserved node execution IDs, published after setup and before body scheduling. Child frames also identify their parent and owning container invocation. |
| `FrameVariablesUpdatedEvent` | Detached replacements at the written selectors, published after successful commits. Empty and `None` values are retained; partial failures report only writes that succeeded. |
| `FrameFinishedEvent` | The frame has emitted its last node, traversal, and variable observations, with a succeeded, failed, or aborted outcome. Child completion is published before registry removal. |

Set `Engine(..., emit_frame_events=False)` to skip these events and their detached value copies for both event consumers and layers while execution and variable commits continue.
This engine option is not persisted; supply it again when rebuilding from a snapshot.

Build a detached variable view from the baseline and committed updates, even
when a container hides child node results. Each frame sharing the affected
pool receives its own update. Node output commits precede dependent traversal.
See [frame variable commits](src/graphon/engine/frame.py).

[NodeEvent](src/graphon/engine_events/base.py) carries `frame_id` and
`retry_index`; `id` remains the reserved execution ID across retries.
`NodeRunRetryEvent.retry_index` identifies the next attempt. The event is
published before the retry interval, which blocks neither other nodes nor
commands. A pause skips the rest of the interval: the node is saved as ready and
runs right after resume. See the [retry wait tests](tests/engine/test_retry_wait.py).

For a `run_id` that survives pause and restore and distinguishes separate runs
of the same workflow, use
[`EngineEventFilterContext.from_engine()`](src/graphon/engine/filter/protocol.py).

Pause leaves unfinished frames open. After active worker tasks settle,
[`GraphRunPausedEvent`](src/graphon/engine_events/graph.py) lists the accumulated
`reasons` unless failure or abort takes precedence. The host decides when to
resume a [node-initiated wait](docs/development.md#integrate-host-services).
On resume with frame events enabled, the engine re-emits each baseline before
running queued work. Alongside the existing execution IDs, `FrameStartedEvent`
includes an `edge_states` map of edges taken or skipped before the pause.
Terminal failure or abort closes open frames before the graph's terminal event.
See the [frame observation tests](tests/engine/test_frame_observations.py) and
[frame failure tests](tests/engine/test_frame_failures.py) for the lifecycle
and restore cases.

Baselines and commits contain full variable values. Apply host redaction when
exporting these raw events.

## Response sessions

Use [filter_engine_events](src/graphon/engine/filter/chain.py) with
[ResponseStreamFilter](src/graphon/engine/filter/builtin/response_stream/filter.py)
and [EngineEventFilterContext.from_engine](src/graphon/engine/filter/protocol.py).
Keep frame events enabled so the filter receives its initial root baseline. The
filter consumes baselines and committed replacements without forwarding them.
Its detached view stays usable after the engine removes the frame.

Child response sessions require retained graph definitions. The engine can be
ahead of the consumer, so the filter updates reply reachability as it consumes
each frame's traversal events. See the
[child graph definitions](src/graphon/engine/filter/builtin/response_stream/frame_graph.py)
and [response gating regressions](docs/development.md#response-gating-regressions).

Root replies can include original producer chunks and chunks the filter emits
under the response node's execution ID. Forwarded producer chunks retain their
execution ID, selector, and `is_final` value. See the
[response filter tests](tests/engine/test_response_stream_filter.py) for stream
references and template completion.

Answer renders missing references as empty text and preserves surrounding text.
See the [skipped branch workflow test](tests/workflows/test_full_engine_events.py).

When a child frame starts, its
[response session](src/graphon/engine/filter/builtin/response_stream/frame_session.py)
records which outer sources the filter already knows were skipped. The filter
saves this set with the frame's reply progress. A
[child Answer template](src/graphon/engine/filter/builtin/response_stream/template_stream.py)
uses an available value first. If a skipped source has no value, the next
segment can stream immediately. If another path can still reach the source,
the template waits for the value or the completed Answer.

The filter emits child Answer chunks under the node's reserved execution ID
and the `[answer_node_id, "answer"]` selector, with one final marker even for an
empty reply. It can use committed Answer output to finish a child reply while
preserving text and file links already shown.
See the [container response tests](tests/engine/test_container_response_streaming.py)
and [child Answer completion tests](tests/engine/test_child_answer_completion.py)
for missing values, live sources, retries, and file rendering.

The filter follows the container hierarchy and presents replies from indexed
child frames in item order while execution continues. Active replies stay
contiguous. On success the filter drains eligible replies before forwarding the
terminal event. On failure or abort it closes displayed child replies and
discards undisplayed text. See the
[reply ordering implementation](src/graphon/engine/filter/builtin/response_stream/reply_order.py)
and [reply ordering tests](tests/engine/test_response_reply_ordering.py).

### Resume a paused run with streamed replies

1. After `GraphRunPausedEvent`, drain the filtered event iterator to exhaustion.
   Save `engine.runtime_state.dumps()` and `response_filter.dumps()` together.
2. Restore the runtime with
   [`RuntimeState.from_snapshot()`](src/graphon/runtime/runtime_state/state.py).
   Rebuild the original graph with all its nodes bound to the restored state,
   then construct the engine with that graph, state, and host adapters.
3. Call `ResponseStreamFilter.loads()` on a fresh filter with the saved filter
   snapshot.
   Pass the filter to `filter_engine_events()` with
   `EngineEventFilterContext.from_engine()` for the rebuilt engine so file
   rendering uses its adapter.

With an engine-derived context, a fresh `ResponseStreamFilter()` requires saved
reply progress to resume. A live filter can continue the same run. Paired
snapshots from the drained pause boundary let the filter resume pending replies
without replaying emitted text. The host owns network acknowledgements and
crash recovery.

For a legacy runtime snapshot without a filter snapshot, use
`ResponseStreamFilter.for_legacy_resume()`. The filter uses the root frame's
saved edge decisions to identify reachable replies without rerunning branches.
Earlier root text may replay because the runtime has no record of what was
displayed. Save both snapshots at the next drained pause to preserve progress.

With v1–v3 filter snapshots or no saved reply progress, the filter streams
child replies only for containers it sees start after resume. A container
already in progress lacks display history, so the filter omits its child
replies even in later rounds. A subsequent v4 snapshot preserves this behavior.
Hosts can still use Answer outputs and lifecycle events. See the
[filter snapshot loader](src/graphon/engine/filter/builtin/response_stream/snapshot.py),
[response resume tests](tests/engine/test_response_stream_resume.py), and
[pause snapshot tests](tests/engine/test_response_stream_pause.py).

## State and execution invariants

Execution state is owned by frames; shared queues and workflow execution connect
those frames without requiring nested worker pools. File adapters are host
resources owned by the engine, while snapshots contain portable state. These
boundaries let the host rebuild an execution with its own integrations.

[Variable pools](src/graphon/runtime/variable_pool.py) preserve node ownership through copies and serialization for both configured graphs and `Graph.new()` graphs.
Iteration writes host variables already present in the parent pool back to that parent, while keeping inherited node variables private to each round.
Independent workflows with fresh pools have separate ownership even when ancestor or sibling graphs reuse the same node IDs.

The executable contracts below are authoritative for validation, lifecycle, and
compatibility details:

| Concern | Implementation | CI evidence |
| --- | --- | --- |
| Frame state and queue ownership | [Frame](src/graphon/engine/frame.py), [runtime state](src/graphon/runtime/runtime_state/state.py) | [Dispatch](tests/engine/test_dispatch_patterns.py) |
| File adapter binding and isolation | [File runtime](src/graphon/file/runtime.py), [engine](src/graphon/engine/engine.py) | [Execution file isolation](tests/engine/test_file_runtime.py), [file scopes](tests/file/test_runtime.py) |
| Container ownership and factory preflight | [Graph and NodeFactory](src/graphon/graph/graph.py), [scoping](src/graphon/graph/scoping.py), [validation](src/graphon/graph/validation.py) | [Graph scoping and validation](tests/graph/test_graph_scoping.py) |
| Branch joins and readiness | [Scheduler](src/graphon/engine/scheduler.py) | [Scheduling](tests/engine/test_scheduler.py) |
| Container suspension and variable propagation | [Container effects](src/graphon/nodes/container_effects.py), [handlers](src/graphon/engine/container_handler/builtin/) | [Container values](tests/nodes/test_container_effects.py), [cooperative execution](tests/engine/test_cooperative_container_execution.py), [container variable scoping](tests/workflows/test_full_engine_events.py), [Iteration variable ownership](tests/engine/test_iteration_variable_scopes.py) |
| Pause, resume, and snapshot quiescence | [Dispatcher](src/graphon/engine/dispatcher.py), [execution guard](src/graphon/runtime/execution.py) | [Serialization](tests/engine/test_runtime_state_serialization.py) |
| Snapshot versions and migrations | [Snapshot loading](src/graphon/runtime/runtime_state/snapshot.py) | [Runtime snapshots](tests/runtime/test_runtime_state.py), [version isolation](tests/test_snapshot_version_isolation.py) |

[Concrete segment models](src/graphon/variables/segments.py) own fixed
`value_type` tags and value validation. [Factories](src/graphon/variables/factory.py)
infer raw value types or validate explicit declarations; preserve declared types
when transferring values, especially empty arrays and secrets. Assignment uses
[copy_with_value](src/graphon/variables/variables.py) to validate replacements
while retaining variable identity and metadata. See [factory tests](tests/variables/test_factory.py)
and [assignment tests](tests/nodes/variable_assigner/).

Use complete snapshots to restore `File` objects embedded in `array[any]`
values. See the [file snapshot implementation](src/graphon/variables/file_snapshot.py)
and [file snapshot tests](tests/variables/test_file_snapshots.py) for
supported mapping keys and filtered exports.

Preserve declared segment types when transferring container outputs to the
parent pool. Binding an existing variable to a different selector gives the
copy a new identity.
See the [container value handling](src/graphon/nodes/container_effects.py) and [variable pool tests](tests/runtime/test_variable_pool.py).

When Iteration flattens arrays, it ignores empty `array[any]` outputs and keeps the type shared by the remaining arrays.
If their types differ or no arrays remain, the result is `array[any]`.
See the [workflow tests](tests/workflows/test_full_engine_events.py) for serial and parallel Iteration and for inputs to a downstream List Operator.

Node outputs stored in the variable pool retain their segment types.
Container node-result inputs and Loop/Iteration presentation events expose
plain values. The
[runtime JSON converter](src/graphon/workflow_type_encoder.py) masks typed
secrets using their log representation. Hosts must redact plain values separately,
including exports from [dumps_with_segments](src/graphon/variables/utils.py).
See [container secret tests](tests/nodes/test_container_effects.py) and
[plain value export tests](tests/utils/test_variable_utils.py).

For host rendering, bind the engine's adapter with
[use_workflow_file_runtime](src/graphon/file/runtime.py); use
[EngineEventFilterContext.from_engine](src/graphon/engine/filter/protocol.py) to
wire response filters. Supply host adapters again when rebuilding from snapshots.
See [host file conversion tests](tests/variables/test_workflow_type_encoder.py)
for rendering within that adapter scope.

Persist runtime state after fully consuming the run iterator or from a quiescent
`on_graph_end` hook. Hosts must also coordinate direct mutation of exposed runtime
objects: the snapshot guard tracks engine activity, so it cannot protect arbitrary
host writes.

## Extension seams

| Change | Start here | Existing check |
| --- | --- | --- |
| Add a node | [Node base class](src/graphon/nodes/base/node.py), [NodeFactory](src/graphon/graph/graph.py); import the subclass to register its type/version | [Node execution binding](tests/nodes/base/test_node_execution_binding.py), [factory tests](tests/dsl/test_node_factory.py) |
| Add lifecycle observation or limits | [Layer API and usage](src/graphon/engine/layer/README.md); runtime access is read-only, controls use commands | [Layer context tests](tests/engine/test_layer_node_run_context.py) |
| Pause, abort, or update variables externally | [Command API and channels](src/graphon/engine/command/README.md) | [Dispatch tests](tests/engine/test_dispatch_patterns.py) |
| Adapt the consumer event stream | [Filter protocol](src/graphon/engine/filter/protocol.py) | [Filter tests](tests/engine/test_event_filters.py) |
| Add a container kind | [ContainerHandler](src/graphon/engine/container_handler/protocol.py), `Engine(container_handler_factories=...)`, [persisted container state](src/graphon/runtime/container_state.py) | [Custom-container tests](tests/runtime/test_custom_container_state.py), [tool-workflow variable scoping](tests/engine/test_dispatch_patterns.py) |
| Replace model, code, HTTP, file, or tool integration | [Public protocols](src/graphon/protocols/__init__.py), concrete node constructors, [DSL adapters](src/graphon/dsl/) | [Protocol exports](tests/test_protocols_exports.py), matching node/adapter tests |

Use the [host integration guide](docs/development.md#integrate-host-services)
for adapter selection and [tracked LLM API debt](docs/technical-debt.md#td-06--ignored-llm-integration-arguments)
for compatibility arguments that have no effect.
