<!-- knowledge
last_checked: "2026-12-08T13:53:15Z"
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

[FrameRegistry](src/graphon/engine/frame.py) publishes commits for node outputs
and handled-failure defaults, variable requests, Loop initialization, Loop and
Iteration ancestor write-back, and external commands. Every frame sharing an
updated pool receives the observation; private Iteration writes do not produce
ancestor commits. Output commits precede dependent traversal; existing node
request/result events remain available and must not be applied again when
maintaining a view from commit events.
Only the frame where a node ran receives `completed_node` on a complete output write, with the node ID and its success or handled exception status.

[NodeEvent](src/graphon/engine_events/base.py) carries `frame_id` and
`retry_index`; `id` remains the reserved execution ID across retries.
`NodeRunRetryEvent.retry_index` identifies the next attempt.
[EngineEventFilterContext.from_engine](src/graphon/engine/filter/protocol.py)
sets `run_id` to the persisted root entry execution ID, so it survives
pause/restore and distinguishes separate runs with the same `workflow_id`.

Pause leaves unfinished frames open. After active worker tasks settle,
[`GraphRunPausedEvent`](src/graphon/engine_events/graph.py) lists the accumulated
`reasons` unless failure or abort takes precedence. The host decides when to
resume a [node-initiated wait](docs/development.md#integrate-host-services).
On resume with frame events enabled, the engine publishes `FrameStartedEvent`
baselines with `reason=WorkflowStartReason.RESUMPTION` and the existing
execution IDs before running queued work, including nodes that requested a pause.
[Persisted container state](src/graphon/runtime/container_state.py) preserves pending frame failures across pause and snapshot restore even when frame events are disabled.
Terminal failure or abort closes each remaining frame once, before the graph's terminal event.
An `Exception` thrown into `Engine.run()` during execution or at the paused event
follows the same failure ordering; continued consumption re-raises the exception.

Root has no owning invocation. Custom containers may omit optional item index
and root metadata. See the
[frame observation tests](tests/engine/test_frame_observations.py) for baselines,
commits, detached values, and raw chunk delivery, and the
[frame failure tests](tests/engine/test_frame_failures.py) for pause/restore and
consumer exceptions.

Baselines and commits contain full variable values. Apply host redaction when
exporting these raw events.

## Response sessions

Use [filter_engine_events](src/graphon/engine/filter/chain.py) with
[ResponseStreamFilter](src/graphon/engine/filter/builtin/response_stream/filter.py)
and [EngineEventFilterContext.from_engine](src/graphon/engine/filter/protocol.py).
Keep frame events enabled so the filter receives its initial root baseline. The
filter consumes baselines and committed replacements without forwarding them.
Its detached view stays usable after the engine removes the frame.

Root templates come from the graph's response nodes. Child Answer and End
templates come from [retained graph definitions](src/graphon/engine/filter/builtin/response_stream/frame_graph.py)
without reconstructing nodes. Frames without sufficient definitions have no
response session. Response eligibility follows [reachability](src/graphon/engine/filter/builtin/response_stream/reachability.py)
through nonblocking edges and consumed traversal events. A blocking edge opens
only if its first consumed decision is a take. The engine may be ahead of the
consumer, so activation uses the events already consumed in that frame. See
[response gating regressions](docs/development.md#response-gating-regressions).

Root replies forward unread node-output chunks with the producer's execution ID,
selector, and `is_final` value. Within the same reply, a repeated reference to
a consumed stream emits the buffered text with the reply node's execution ID
and streaming text selector. When a repeated reference or literal ends the
template, its chunk has `is_final=True`.
See the [response filter tests](tests/engine/test_response_stream_filter.py).

The [Answer node](src/graphon/nodes/answer/answer_node.py) renders absent
references as empty text in its output. If a branch skips the producer of a
reference, the filtered root reply also keeps the surrounding text. See the
[branch workflow test](tests/workflows/test_full_engine_events.py).

[Template assembly](src/graphon/engine/filter/builtin/response_stream/template_stream.py)
keeps child source streams distinct by frame, execution, attempt, and selector.
A child Answer emits under its reserved execution ID and the
`[answer_node_id, "answer"]` selector, with one final marker for the whole
template even if the reply is empty.

A successful Answer reports `output_segment_ends["answer"]` in its result and in `completed_node`.
These offsets give the end of each literal and variable occurrence in the rendered text, measured in Unicode code points.
A missing outer value contributes empty text.
The filter uses the offsets to emit the remaining occurrences in order, keeping any tokens and signed links already displayed.
It can render a file link early when a later reference can stream tokens from the same frame.
For recordings without offsets, the filter can recover an unread group of signed links from the surrounding text and omits links whose boundaries are ambiguous.
The Answer's own output commit confirms completion even when a container hides the node result.
A handled exception uses the configured default or finishes the reply after any text already shown.
See the [container response tests](tests/engine/test_container_response_streaming.py).

A child Answer can commit while a source in the same frame is still running or waiting to start.
An unresolved reference keeps its place until the source's stream closes or its committed value arrives.
If the source retries before the reply is displayed, the reply uses the replacement attempt's chunks or committed value.
An occurrence already on display keeps the text it has shown.
See the [child Answer completion tests](tests/engine/test_child_answer_completion.py).

[Reply order](src/graphon/engine/filter/builtin/response_stream/reply_order.py)
reserves a container's place when it starts and displays indexed child frames
in item order, including nested replies within each item. Once a reply starts,
it keeps its place until it finishes while the filter continues to process raw
events. Containers with no descendant responses leave independent root
replies free to proceed. On success, eligible replies drain before the filter
forwards the terminal event. On failure or abort, the filter closes displayed
child replies and discards undisplayed text. See the
[reply ordering tests](tests/engine/test_response_reply_ordering.py) for
buffering and continuation after item failure.

The filter's [v4 snapshot](src/graphon/engine/filter/builtin/response_stream/v4.py)
persists the run identity, detached values and templates, source attempts and
occurrence positions, traversal, pending replies, and numeric/nested display order.
A pending child Answer session stores its text once, along with any segment end offsets.
A flag records whether a default awaits confirmation, even when its text is empty.
Earlier v4 sessions may store the default as text or omit the Answer fields.
When offsets are present, restore requires the committed Answer text and checks the offsets against both the text and the saved template.
Each frame stores either consumed edge decisions or retained legacy residual paths;
native decisions and legacy paths cannot be mixed.
Queued replies survive removal of their execution frames. Repeated frame-start
observations and `initialize()` calls preserve progress for the same persisted
root execution identity; a new run of the same workflow starts fresh. Snapshot
validation completes before replacing live progress, and missing or mismatched
resumed frame progress raises an explicit error.

Fully consume `filter_engine_events(engine.run(), ...)` through a pause and iterator
exhaustion before saving both `engine.runtime_state.dumps()` and
`response_filter.dumps()`. Restore the engine from that runtime snapshot and call
`response_filter.loads()` with its paired filter snapshot before filtering the
resumed run. Use `EngineEventFilterContext.from_engine()` with the rebuilt engine
and rebind host file adapters there. The paired snapshots prevent replay across a
drained pause. The host handles delivery acknowledgements and crash recovery.

A fresh `ResponseStreamFilter()` raises `ValueError` when asked to resume without saved progress.
For a legacy runtime checkpoint saved without a filter snapshot, use `ResponseStreamFilter.for_legacy_resume()`.
Earlier root text may replay because the runtime snapshot has no record of what was displayed.
Save both snapshots at the next drained pause to preserve reply progress from that point.

The [v1](src/graphon/engine/filter/builtin/response_stream/v1.py),
[v2](src/graphon/engine/filter/builtin/response_stream/v2.py), and
[v3](src/graphon/engine/filter/builtin/response_stream/v3.py) readers retain root
response progress. Versions 1 and 2 retain their residual blocking paths; v1 also
maps full-graph IDs to root-scoped IDs. Version 3 preserves residual paths or
consumed edge decisions, with rejection winning when historical taken/rejected
lists overlap. Old snapshots without observed skipped edges retain the paired
graph's skip lookup.

When restoring v1–v3 filter progress or resuming without it, the filter streams child replies for container executions it sees start after the pause.
For a container already running at the pause, it omits child replies even from later rounds because the checkpoint lacks the container's display history and order.
The filter forwards ordinary Answer results and lifecycle events, including frame completion.
A subsequent v4 snapshot preserves this behavior and the progress of newly started containers.
See the [pause/resume tests](tests/engine/test_response_stream_resume.py) and the [historical checkpoint tests](tests/engine/test_response_stream_pause.py).
The [response filter tests](tests/engine/test_response_stream_filter.py) cover native and historical gating state.
The [version isolation test](tests/test_snapshot_version_isolation.py) keeps current snapshots independent of historical readers.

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

Complete `array[any]` snapshots use
[file paths](src/graphon/variables/file_snapshot.py) to distinguish actual
[File](src/graphon/file/models.py) objects from ordinary JSON dictionaries.
Nested models become plain data, while recorded files restore as `File` objects.
Dictionaries containing files require string keys. Exports using `include` or
`exclude` omit this restoration metadata; historical snapshots without it retain
dictionaries as data. See [file snapshot tests](tests/variables/test_file_snapshots.py)
and [container restoration tests](tests/nodes/test_container_effects.py).

[Container values](src/graphon/nodes/container_effects.py) preserve declared
segment types through snapshots and completion. Converting a variable with
`to_segment()` removes its source identity so the parent pool binds completed
outputs to the container's selectors. Storing an existing variable under a new
selector also assigns a new identity; see [variable pool tests](tests/runtime/test_variable_pool.py).
Iteration keeps matching array types when flattening outputs and uses
`array[any]` for mixed array types. See [workflow tests](tests/workflows/test_full_engine_events.py)
for empty, serial, and parallel container behavior.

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
