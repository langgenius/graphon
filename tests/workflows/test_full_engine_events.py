from __future__ import annotations

from collections.abc import Mapping, Sequence
from threading import Event, Thread
from typing import Any
from unittest.mock import MagicMock

import pytest
import yaml

from graphon.dsl import loads
from graphon.engine import Engine
from graphon.engine.command import UpdateVariablesCommand
from graphon.engine.container_handler import LoopContainerHandler
from graphon.engine.filter import (
    EngineEventFilterContext,
    ResponseStreamFilter,
    filter_engine_events,
)
from graphon.engine.frame import FrameRegistry
from graphon.engine.layer import Layer
from graphon.engine.ready_queue.entities import StartTask
from graphon.engine.ready_queue.in_memory import InMemoryReadyQueue
from graphon.engine_events.base import EngineEvent
from graphon.engine_events.frame import FrameVariablesUpdatedEvent
from graphon.engine_events.graph import (
    GraphRunFailedEvent,
    GraphRunPartialSucceededEvent,
    GraphRunSucceededEvent,
)
from graphon.engine_events.iteration import (
    NodeRunIterationFailedEvent,
    NodeRunIterationNextEvent,
    NodeRunIterationSucceededEvent,
)
from graphon.engine_events.loop import (
    NodeRunLoopFailedEvent,
    NodeRunLoopSucceededEvent,
)
from graphon.engine_events.node import (
    NodeRunStreamChunkEvent,
    NodeRunSucceededEvent,
    NodeRunVariableUpdatedEvent,
)
from graphon.file.enums import FileTransferMethod, FileType
from graphon.file.models import File
from graphon.file.protocols import WorkflowFileRuntimeProtocol
from graphon.file.runtime import use_workflow_file_runtime
from graphon.runtime import RuntimeState
from graphon.variables.factory import build_segment, segment_to_variable
from graphon.variables.segments import (
    ArrayAnySegment,
    ArrayFileSegment,
    ArrayNumberSegment,
    ArrayStringSegment,
    NoneSegment,
    Segment,
)
from graphon.variables.variables import (
    ArrayStringVariable,
    SecretVariable,
    StringVariable,
)
from graphon.workflow_type_encoder import WorkflowRuntimeTypeConverter
from tests.helpers.workflow_events import (
    event_path,
    fake_slim_llm,
    final_outputs,
    run_workflow,
)

_OPENAI_PLUGIN_ID = "langgenius/openai:0.3.8@test"
_ENGINE_TIMEOUT_SECONDS = 2


def _graph_dsl(
    *,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    dependencies: Sequence[dict[str, Any]] = (),
) -> str:
    return yaml.safe_dump({
        "kind": "graph",
        "dependencies": list(dependencies),
        "graph": {
            "nodes": nodes,
            "edges": edges,
        },
    })


def _start_node() -> dict[str, Any]:
    return {"id": "start", "data": {"type": "start", "variables": []}}


def _end_node(outputs: list[dict[str, Any]]) -> dict[str, Any]:
    return {"id": "end", "data": {"type": "end", "outputs": outputs}}


def _edge(source: str, target: str) -> dict[str, str]:
    return {"source": source, "target": target}


def _iteration_dsl(*, is_parallel: bool, parallel_nums: int) -> str:
    return _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "iteration",
                "data": {
                    "type": "iteration",
                    "title": "For each item",
                    "iterator_selector": ["start", "items"],
                    "output_selector": ["render", "output"],
                    "start_node_id": "iteration-start",
                    "is_parallel": is_parallel,
                    "parallel_nums": parallel_nums,
                    "error_handle_mode": "terminated",
                    "flatten_output": True,
                },
            },
            {
                "id": "iteration-start",
                "data": {"type": "iteration-start", "iteration_id": "iteration"},
            },
            {
                "id": "render",
                "data": {
                    "type": "template-transform",
                    "iteration_id": "iteration",
                    "variables": [
                        {
                            "variable": "item",
                            "value_selector": ["iteration", "item"],
                        }
                    ],
                    "template": "{{ item }}!",
                },
            },
            _end_node([
                {
                    "variable": "items",
                    "value_selector": ["iteration", "output"],
                },
            ]),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration-start", "render"),
            _edge("iteration", "end"),
        ],
    )


def _event(
    event_type: str,
    subject: str = "",
    container_id: str = "",
) -> tuple[str, str, str]:
    return event_type, subject, container_id


def _run_failed_workflow(
    dsl: str,
    *,
    start_inputs: Mapping[str, object],
) -> list[EngineEvent]:
    events: list[EngineEvent] = []
    engine = loads(dsl, start_inputs=start_inputs)
    with pytest.raises(RuntimeError, match="Variable"):
        events.extend(engine.run())
    return events


def _use_bounded_ready_queue(engine: Engine) -> InMemoryReadyQueue:
    ready_queue = InMemoryReadyQueue(maxsize=1)
    engine.runtime_state._ready_queue = ready_queue
    engine._worker_pool._ready_queue = ready_queue
    return ready_queue


def _run_with_timeout(engine: Engine) -> list[EngineEvent]:
    events: list[EngineEvent] = []
    errors: list[Exception] = []
    finished = Event()

    def run() -> None:
        try:
            events.extend(engine.run())
        except Exception as error:  # ruff: ignore[blind-except] - re-raised in the test thread.
            errors.append(error)
        finally:
            finished.set()

    thread = Thread(target=run, daemon=True)
    thread.start()
    completed_in_time = finished.wait(timeout=_ENGINE_TIMEOUT_SECONDS)
    if not completed_in_time:
        engine.runtime_state.ready_queue.take_all()
        engine.request_abort("bounded ready queue test timed out")
        finished.wait(timeout=_ENGINE_TIMEOUT_SECONDS)
    thread.join(timeout=_ENGINE_TIMEOUT_SECONDS)

    assert completed_in_time, "graph execution blocked on the bounded ready queue"
    assert not thread.is_alive()
    if errors:
        raise errors[0]
    return events


def _failing_assigner(*, container_field: str, container_id: str) -> dict[str, Any]:
    return {
        "id": "fail",
        "data": {
            "type": "assigner",
            "version": "2",
            container_field: container_id,
            "items": [
                {
                    "variable_selector": ["missing", "value"],
                    "input_type": "constant",
                    "operation": "over-write",
                    "value": "unused",
                }
            ],
        },
    }


def _iteration_nodes(
    node_id: str,
    *,
    container_id: str = "",
    is_parallel: bool = False,
    parallel_nums: int = 1,
) -> list[dict[str, Any]]:
    return [
        {
            "id": node_id,
            "data": {
                "type": "iteration",
                "container_id": container_id,
                "iterator_selector": ["start", "items"],
                "output_selector": [node_id, "item"],
                "start_node_id": f"{node_id}-start",
                "is_parallel": is_parallel,
                "parallel_nums": parallel_nums,
                "error_handle_mode": "terminated",
                "flatten_output": False,
            },
        },
        {
            "id": f"{node_id}-start",
            "data": {"type": "iteration-start", "container_id": node_id},
        },
    ]


def _loop_nodes(node_id: str, *, container_id: str = "") -> list[dict[str, Any]]:
    return [
        {
            "id": node_id,
            "data": {
                "type": "loop",
                "container_id": container_id,
                "loop_count": 1,
                "start_node_id": f"{node_id}-start",
                "break_conditions": [],
                "logical_operator": "and",
            },
        },
        {
            "id": f"{node_id}-start",
            "data": {"type": "loop-start", "container_id": node_id},
        },
    ]


def _append_item_node(
    *,
    container_id: str,
    namespace: str = "conversation",
) -> dict[str, Any]:
    """Append the item of the Iteration with ID ``iteration`` to ``history``."""
    return {
        "id": "append-item",
        "data": {
            "type": "assigner",
            "version": "2",
            "container_id": container_id,
            "items": [
                {
                    "variable_selector": [namespace, "history"],
                    "input_type": "variable",
                    "operation": "append",
                    "value": ["iteration", "item"],
                }
            ],
        },
    }


def _write_item_node(node_id: str, *, variable_name: str) -> dict[str, Any]:
    return {
        "id": node_id,
        "data": {
            "type": "assigner",
            "version": "2",
            "container_id": "iteration",
            "items": [
                {
                    "variable_selector": ["conversation", variable_name],
                    "input_type": "variable",
                    "operation": "over-write",
                    "value": ["iteration", "item"],
                }
            ],
        },
    }


def _openai_dependency() -> dict[str, Any]:
    return {
        "type": "marketplace",
        "value": {"marketplace_plugin_unique_identifier": _OPENAI_PLUGIN_ID},
    }


def _openai_credentials() -> Mapping[str, Any]:
    return {
        "model_credentials": [
            {
                "vendor": "openai",
                "values": {"api_key": "secret-key"},
            },
        ],
    }


def test_full_answer_graph_is_verified_from_events() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "answer",
                "data": {"type": "answer", "answer": "Hello {{#start.name#}}"},
            },
        ],
        edges=[_edge("start", "answer")],
    )

    events = run_workflow(dsl, start_inputs={"name": "Graphon"})

    assert event_path(events) == [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->answer"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "answer"),
        _event("NodeRunSucceededEvent", "answer"),
        _event("GraphRunSucceededEvent"),
    ]
    outputs = final_outputs(events)
    assert set(outputs) == {"answer", "files"}
    assert outputs["answer"] == "Hello Graphon"


@pytest.mark.parametrize(
    ("choice", "expected_answer"),
    [("take", "(ok)"), ("skip", "()")],
)
def test_saved_and_streamed_answers_omit_skipped_branch_output(
    choice: str, expected_answer: str
) -> None:
    start = _start_node()
    start["data"]["variables"] = [
        {"type": "text-input", "variable": "choice", "label": "Choice"}
    ]
    case = {
        "case_id": "true",
        "logical_operator": "and",
        "conditions": [
            {
                "variable_selector": ["start", "choice"],
                "comparison_operator": "is",
                "value": "take",
            }
        ],
    }
    dsl = _graph_dsl(
        nodes=[
            start,
            {"id": "branch", "data": {"type": "if-else", "cases": [case]}},
            {
                "id": "source",
                "data": {
                    "type": "template-transform",
                    "template": "ok",
                    "variables": [],
                },
            },
            {
                "id": "answer",
                "data": {"type": "answer", "answer": "({{#source.output#}})"},
            },
        ],
        edges=[
            _edge("start", "branch"),
            {"source": "branch", "target": "source", "sourceHandle": "true"},
            {"source": "branch", "target": "answer", "sourceHandle": "false"},
            _edge("source", "answer"),
        ],
    )
    engine = loads(dsl, start_inputs={"choice": choice})
    events = filter_engine_events(
        engine.run(),
        context=EngineEventFilterContext.from_engine(engine),
        filters=[ResponseStreamFilter()],
    )

    streamed_answer = "".join(
        event.chunk for event in events if isinstance(event, NodeRunStreamChunkEvent)
    )
    assert streamed_answer == expected_answer
    saved_answer = engine.runtime_state.variable_pool.get(("answer", "answer"))
    assert saved_answer is not None
    assert saved_answer.to_object() == expected_answer


def test_resume_replays_tasks_through_a_bounded_ready_queue() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {"id": "answer", "data": {"type": "answer", "answer": "done"}},
        ],
        edges=[_edge("start", "answer")],
    )
    engine = loads(
        dsl,
        workers=1,
    )
    ready_queue = _use_bounded_ready_queue(engine)
    engine.runtime_state.graph_execution.start()
    ready_queue.put(StartTask(frame_id="root", node_id="start"))
    engine.runtime_state.defer_ready_task(
        StartTask(frame_id="root", node_id="answer"),
    )
    errors: list[Exception] = []
    events: list[EngineEvent] = []
    finished = Event()

    def run_resumed_engine() -> None:
        """Resume through the public generator and record its terminal outcome.

        Running in a thread keeps the bounded-queue regression observable: if
        replay fills the queue before workers start, this function cannot finish.
        All yielded events and any raised exception are retained for assertions in
        the test thread.
        """
        try:
            events.extend(engine.run())
        except Exception as error:  # ruff: ignore[blind-except] - re-raised in the test thread.
            errors.append(error)
        finally:
            finished.set()

    thread = Thread(target=run_resumed_engine, daemon=True)
    thread.start()
    completed_in_time = finished.wait(timeout=_ENGINE_TIMEOUT_SECONDS)
    if not completed_in_time:
        ready_queue.take_all()
        engine.request_abort("bounded ready queue replay timed out")
        finished.wait(timeout=_ENGINE_TIMEOUT_SECONDS)
    thread.join(timeout=_ENGINE_TIMEOUT_SECONDS)

    assert completed_in_time, "resume blocked while replaying bounded queue tasks"
    assert not thread.is_alive()
    if errors:
        raise errors[0]
    assert isinstance(events[-1], GraphRunSucceededEvent)


def test_full_iteration_graph_records_process_and_final_outputs() -> None:
    dsl = _iteration_dsl(is_parallel=False, parallel_nums=1)

    events = run_workflow(dsl, start_inputs={"items": ["alpha", "beta"]})

    assert event_path(events) == [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->iteration"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "iteration"),
        _event("NodeRunIterationStartedEvent", "iteration"),
        _event("NodeRunIterationNextEvent", "iteration"),
        _event(
            "GraphEdgeTakenEvent",
            "iteration-start->render",
            container_id="iteration",
        ),
        _event("NodeRunStartedEvent", "render", container_id="iteration"),
        _event("NodeRunSucceededEvent", "render", container_id="iteration"),
        _event("NodeRunIterationNextEvent", "iteration"),
        _event(
            "GraphEdgeTakenEvent",
            "iteration-start->render",
            container_id="iteration",
        ),
        _event("NodeRunStartedEvent", "render", container_id="iteration"),
        _event("NodeRunSucceededEvent", "render", container_id="iteration"),
        _event("NodeRunIterationSucceededEvent", "iteration"),
        _event("GraphEdgeTakenEvent", "iteration->end"),
        _event("NodeRunSucceededEvent", "iteration"),
        _event("NodeRunStartedEvent", "end"),
        _event("NodeRunSucceededEvent", "end"),
        _event("GraphRunSucceededEvent"),
    ]
    progress = [
        event.index for event in events if isinstance(event, NodeRunIterationNextEvent)
    ]
    succeeded = next(
        event for event in events if isinstance(event, NodeRunIterationSucceededEvent)
    )
    assert progress == [0, 1]
    assert succeeded.steps == 2
    assert succeeded.outputs == {"output": ["alpha!", "beta!"]}
    assert final_outputs(events) == {"items": ["alpha!", "beta!"]}


def test_parallel_iteration_with_one_worker_and_a_bounded_ready_queue() -> None:
    dsl = _iteration_dsl(is_parallel=True, parallel_nums=2)
    engine = loads(
        dsl,
        start_inputs={"items": ["alpha", "beta"]},
        workers=1,
    )
    _use_bounded_ready_queue(engine)

    events = _run_with_timeout(engine)

    progress = [
        event.index for event in events if isinstance(event, NodeRunIterationNextEvent)
    ]
    assert progress == [0, 1]
    assert final_outputs(events) == {"items": ["alpha!", "beta!"]}


@pytest.mark.parametrize(
    ("break_value", "completed_rounds", "external_update", "expected_counter"),
    [
        ("0", 0, None, 0),
        ("2", 2, None, 2),
        ("1", 1, 10, 10),
        ("11", 2, 10, 11),
    ],
)
def test_full_loop_graph_breaks_at_the_configured_condition(
    break_value: str,
    completed_rounds: int,
    external_update: int | None,
    expected_counter: int,
) -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "title": "Break loop",
                    "loop_count": 5,
                    "start_node_id": "loop-start",
                    "break_conditions": [
                        {
                            "variable_selector": ["loop", "counter"],
                            "comparison_operator": "≥",
                            "value": break_value,
                        }
                    ],
                    "logical_operator": "and",
                    "loop_variables": [
                        {
                            "label": "counter",
                            "var_type": "number",
                            "value_type": "constant",
                            "value": 0,
                        },
                    ],
                },
            },
            {
                "id": "loop-start",
                "data": {
                    "type": "loop-start",
                    "loop_id": "loop",
                    "container_id": "loop",
                },
            },
            {
                "id": "increment",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "loop_id": "loop",
                    "items": [
                        {
                            "variable_selector": ["loop", "counter"],
                            "input_type": "constant",
                            "operation": "+=",
                            "value": 1,
                        }
                    ],
                },
            },
            _end_node([
                {
                    "variable": "counter",
                    "value_selector": ["loop", "counter"],
                },
            ]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "increment"),
            _edge("loop", "end"),
        ],
    )

    engine = loads(dsl)

    if external_update is not None:
        update_sent = False

        class UpdateAfterFirstRound(Layer):
            def on_event(self, event: EngineEvent) -> None:
                """Queue one external update as the first loop round completes.

                A node success is a command-poll boundary. Sending from this
                callback applies the update after the first round captures its
                output snapshot and before the next child frame is created.

                Args:
                    event: Engine event currently being published to this layer.

                """
                nonlocal update_sent
                if (
                    update_sent
                    or not isinstance(event, NodeRunSucceededEvent)
                    or event.node_id != "increment"
                ):
                    return
                command_channel = self.command_channel
                assert command_channel is not None
                command_channel.send_command(
                    UpdateVariablesCommand(
                        updates=[
                            segment_to_variable(
                                segment=build_segment(external_update),
                                selector=("loop", "counter"),
                            )
                        ],
                    )
                )
                update_sent = True

        engine.add_layer(UpdateAfterFirstRound())

    events = list(engine.run())
    if external_update is not None:
        assert update_sent

    expected_path = [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->loop"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "loop"),
        _event("NodeRunVariableUpdatedEvent", "loop"),
        _event("NodeRunLoopStartedEvent", "loop"),
    ]
    for index in range(completed_rounds):
        expected_path.extend([
            _event(
                "GraphEdgeTakenEvent",
                "loop-start->increment",
                container_id="loop",
            ),
            _event("NodeRunStartedEvent", "increment", container_id="loop"),
            _event("NodeRunVariableUpdatedEvent", "increment", container_id="loop"),
            _event("NodeRunSucceededEvent", "increment", container_id="loop"),
        ])
        if index + 1 < completed_rounds:
            expected_path.append(_event("NodeRunLoopNextEvent", "loop"))
    expected_path.extend([
        _event("NodeRunLoopSucceededEvent", "loop"),
        _event("GraphEdgeTakenEvent", "loop->end"),
        _event("NodeRunSucceededEvent", "loop"),
        _event("NodeRunStartedEvent", "end"),
        _event("NodeRunSucceededEvent", "end"),
        _event("GraphRunSucceededEvent"),
    ])

    succeeded = next(
        event for event in events if isinstance(event, NodeRunLoopSucceededEvent)
    )
    assert event_path(events) == expected_path
    assert succeeded.steps == (0 if completed_rounds == 0 else 5)
    assert succeeded.outputs == (
        {}
        if completed_rounds == 0
        else {"counter": expected_counter, "loop_round": completed_rounds}
    )
    assert succeeded.metadata["completed_reason"] == "loop_break"
    assert final_outputs(events) == {"counter": expected_counter}


def test_full_loop_graph_persists_variable_assignments_between_rounds() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "loop_count": 2,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "container_id": "loop"},
            },
            {
                "id": "local",
                "data": {
                    "type": "template-transform",
                    "container_id": "loop",
                    "variables": [],
                    "template": "before",
                },
            },
            {
                "id": "increment",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "container_id": "loop",
                    "items": [
                        {
                            "variable_selector": ["local", "output"],
                            "input_type": "constant",
                            "operation": "over-write",
                            "value": "after",
                        },
                        {
                            "variable_selector": ["start", "counter"],
                            "input_type": "constant",
                            "operation": "+=",
                            "value": 1,
                        },
                    ],
                },
            },
            _end_node([
                {
                    "variable": "counter",
                    "value_selector": ["start", "counter"],
                },
            ]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "local"),
            _edge("local", "increment"),
            _edge("loop", "end"),
        ],
    )

    engine = loads(dsl, start_inputs={"counter": 0})
    events = list(engine.run())

    assert [
        event.variable.value
        for event in events
        if isinstance(event, NodeRunVariableUpdatedEvent)
        and tuple(event.variable.selector) == ("start", "counter")
    ] == [1, 2]
    assert final_outputs(events) == {"counter": 2}
    assert engine.runtime_state.variable_pool.get(["local", "output"]) is None


def test_nested_containers_preserve_external_updates_and_iteration_isolation() -> None:
    """Keep external updates through nested Loops but isolate Iteration writes.

    The inner Loop first increments its counter from zero to one. An external
    command then changes it to ten; the second round must copy that value from the
    live outer frame and increment it to eleven. The following Iteration emits
    twelve inside its private pool, but must not write it back through the Loops.
    Its increment of the root Start node's counter must stay private as well,
    even though the Start node is outside the outer Loop.
    """
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "outer-loop",
                "data": {
                    "type": "loop",
                    "loop_count": 1,
                    "start_node_id": "outer-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                },
            },
            {
                "id": "outer-start",
                "data": {"type": "loop-start", "container_id": "outer-loop"},
            },
            {
                "id": "inner-loop",
                "data": {
                    "type": "loop",
                    "container_id": "outer-loop",
                    "loop_count": 2,
                    "start_node_id": "inner-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                    "loop_variables": [
                        {
                            "label": "counter",
                            "var_type": "number",
                            "value_type": "constant",
                            "value": 0,
                        }
                    ],
                },
            },
            {
                "id": "inner-start",
                "data": {"type": "loop-start", "container_id": "inner-loop"},
            },
            {
                "id": "loop-increment",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "container_id": "inner-loop",
                    "items": [
                        {
                            "variable_selector": ["inner-loop", "counter"],
                            "input_type": "constant",
                            "operation": "+=",
                            "value": 1,
                        }
                    ],
                },
            },
            {
                "id": "iteration",
                "data": {
                    "type": "iteration",
                    "container_id": "outer-loop",
                    "iterator_selector": ["start", "items"],
                    "output_selector": ["iteration", "item"],
                    "start_node_id": "iteration-start",
                    "is_parallel": False,
                    "parallel_nums": 1,
                    "error_handle_mode": "terminated",
                    "flatten_output": False,
                },
            },
            {
                "id": "iteration-start",
                "data": {
                    "type": "iteration-start",
                    "container_id": "iteration",
                },
            },
            {
                "id": "iteration-increment",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "container_id": "iteration",
                    "items": [
                        {
                            "variable_selector": ["inner-loop", "counter"],
                            "input_type": "constant",
                            "operation": "+=",
                            "value": 1,
                        },
                        {
                            "variable_selector": ["start", "counter"],
                            "input_type": "constant",
                            "operation": "+=",
                            "value": 1,
                        },
                    ],
                },
            },
            _end_node([
                {
                    "variable": "counter",
                    "value_selector": ["inner-loop", "counter"],
                },
                {
                    "variable": "start_counter",
                    "value_selector": ["start", "counter"],
                },
            ]),
        ],
        edges=[
            _edge("start", "outer-loop"),
            _edge("outer-start", "inner-loop"),
            _edge("inner-start", "loop-increment"),
            _edge("inner-loop", "iteration"),
            _edge("iteration-start", "iteration-increment"),
            _edge("outer-loop", "end"),
        ],
    )

    engine = loads(dsl, start_inputs={"items": ["only"], "counter": 0})
    update_sent = False

    class UpdateAfterFirstInnerRound(Layer):
        def on_event(self, event: EngineEvent) -> None:
            """Queue the external update after the first inner Loop assignment.

            A node success is a command-poll boundary, so sending here applies the
            update before the next inner child frame is copied from the outer one.

            Args:
                event: Engine event currently being published to this layer.

            """
            nonlocal update_sent
            if (
                update_sent
                or not isinstance(event, NodeRunSucceededEvent)
                or event.node_id != "loop-increment"
            ):
                return
            command_channel = self.command_channel
            assert command_channel is not None
            command_channel.send_command(
                UpdateVariablesCommand(
                    updates=[
                        segment_to_variable(
                            segment=build_segment(10),
                            selector=("inner-loop", "counter"),
                        )
                    ],
                ),
            )
            update_sent = True

    engine.add_layer(UpdateAfterFirstInnerRound())
    events = list(engine.run())

    assert update_sent
    assert [
        event.variable.value
        for event in events
        if isinstance(event, NodeRunVariableUpdatedEvent)
        and tuple(event.variable.selector) == ("inner-loop", "counter")
    ] == [0, 1, 11, 12]
    assert final_outputs(events) == {"counter": 11, "start_counter": 0}
    iteration_frame_id = next(
        event.frame_id
        for event in events
        if isinstance(event, NodeRunVariableUpdatedEvent)
        and event.node_id == "iteration-increment"
    )
    for selector, value in ((("inner-loop", "counter"), 12), (("start", "counter"), 1)):
        updated_frame_ids = [
            event.frame_id
            for event in events
            if isinstance(event, FrameVariablesUpdatedEvent)
            and any(
                tuple(variable.selector) == selector and variable.value == value
                for variable in event.variables
            )
        ]
        assert updated_frame_ids == [iteration_frame_id]


def _run_append_item_workflow(
    *,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, str]],
    namespace: str = "conversation",
) -> dict[str, object]:
    """Run a graph that appends Iteration items to the host variable ``history``.

    The host adds ``<namespace>.history`` to the root pool before the run, as it
    does for conversation variables, and the End node reads it after the graph's
    outer container. Every Iteration iterates over ``start.items``.

    Returns:
        The outputs of the successful run.

    """
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *nodes,
            _end_node([
                {
                    "variable": "history",
                    "value_selector": [namespace, "history"],
                },
            ]),
        ],
        edges=edges,
    )
    engine = loads(dsl, start_inputs={"items": ["a", "b", "c"]})
    engine.runtime_state.variable_pool.add(
        (namespace, "history"),
        ArrayStringVariable(name="history", value=[], selector=[namespace, "history"]),
    )
    return final_outputs(list(engine.run()))


@pytest.mark.parametrize("namespace", ["conversation", "session"])
def test_serial_iteration_rounds_share_host_variable_writes(namespace: str) -> None:
    """Pass host variable writes between Iteration rounds and to the parent.

    A host variable lives in a namespace that no workflow node owns. Each round
    appends its item, so the next round must start from the parent's updated
    value, and the End node after the Iteration must read every item.
    ``conversation`` is not special: another host namespace behaves the same.
    """
    outputs = _run_append_item_workflow(
        nodes=[
            *_iteration_nodes("iteration"),
            _append_item_node(container_id="iteration", namespace=namespace),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration-start", "append-item"),
            _edge("iteration", "end"),
        ],
        namespace=namespace,
    )

    assert outputs == {"history": ["a", "b", "c"]}


@pytest.mark.parametrize(
    ("nodes", "edges", "expected_history"),
    [
        pytest.param(
            [
                *_loop_nodes("loop"),
                *_iteration_nodes("iteration", container_id="loop"),
                _append_item_node(container_id="iteration"),
            ],
            [
                _edge("start", "loop"),
                _edge("loop-start", "iteration"),
                _edge("iteration-start", "append-item"),
                _edge("loop", "end"),
            ],
            ["a", "b", "c"],
            id="iteration-in-loop",
        ),
        pytest.param(
            [
                *_iteration_nodes("iteration"),
                *_loop_nodes("loop", container_id="iteration"),
                _append_item_node(container_id="loop"),
            ],
            [
                _edge("start", "iteration"),
                _edge("iteration-start", "loop"),
                _edge("loop-start", "append-item"),
                _edge("iteration", "end"),
            ],
            ["a", "b", "c"],
            id="loop-in-iteration",
        ),
        pytest.param(
            [
                *_iteration_nodes("outer-iteration"),
                *_iteration_nodes("iteration", container_id="outer-iteration"),
                _append_item_node(container_id="iteration"),
            ],
            [
                _edge("start", "outer-iteration"),
                _edge("outer-iteration-start", "iteration"),
                _edge("iteration-start", "append-item"),
                _edge("outer-iteration", "end"),
            ],
            ["a", "b", "c"] * 3,
            id="iteration-in-iteration",
        ),
    ],
)
def test_nested_containers_pass_host_variable_writes_to_root(
    nodes: list[dict[str, Any]],
    edges: list[dict[str, str]],
    expected_history: list[str],
) -> None:
    """Pass host variable writes from nested containers up to the root.

    The innermost container's round appends the Iteration item. Each round's
    parent frame must keep the write so the next round starts from it, and every
    enclosing container must pass the write on until the End node after the
    outer container reads every append.
    """
    outputs = _run_append_item_workflow(nodes=nodes, edges=edges)

    assert outputs == {"history": expected_history}


def test_parallel_iteration_rounds_keep_each_host_variable_write() -> None:
    """Keep the host variable writes of Iteration rounds that run together.

    Both rounds copy the parent pool before either writes. Round ``a`` writes
    ``conversation.first`` and round ``b`` writes ``conversation.second``; each
    write must reach the parent without the other round's stale copy undoing it.
    """
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *_iteration_nodes("iteration", is_parallel=True, parallel_nums=2),
            {
                "id": "route",
                "data": {
                    "type": "if-else",
                    "container_id": "iteration",
                    "cases": [
                        {
                            "case_id": "true",
                            "logical_operator": "and",
                            "conditions": [
                                {
                                    "variable_selector": ["iteration", "item"],
                                    "comparison_operator": "is",
                                    "value": "a",
                                }
                            ],
                        }
                    ],
                },
            },
            _write_item_node("write-first", variable_name="first"),
            _write_item_node("write-second", variable_name="second"),
            _end_node([
                {"variable": "first", "value_selector": ["conversation", "first"]},
                {"variable": "second", "value_selector": ["conversation", "second"]},
            ]),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration-start", "route"),
            {"source": "route", "target": "write-first", "sourceHandle": "true"},
            {"source": "route", "target": "write-second", "sourceHandle": "false"},
            _edge("iteration", "end"),
        ],
    )
    engine = loads(dsl, start_inputs={"items": ["a", "b"]})
    for name in ("first", "second"):
        engine.runtime_state.variable_pool.add(
            ("conversation", name),
            StringVariable(name=name, value="", selector=["conversation", name]),
        )

    events = list(engine.run())

    assert final_outputs(events) == {"first": "a", "second": "b"}


def test_full_loop_graph_stops_at_loop_end_node() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "loop_count": 3,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "container_id": "loop"},
            },
            {
                "id": "stop",
                "data": {"type": "loop-end", "container_id": "loop"},
            },
            _end_node([]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "stop"),
            _edge("loop", "end"),
        ],
    )

    events = run_workflow(dsl)

    assert event_path(events) == [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->loop"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "loop"),
        _event("NodeRunLoopStartedEvent", "loop"),
        _event(
            "GraphEdgeTakenEvent",
            "loop-start->stop",
            container_id="loop",
        ),
        _event("NodeRunStartedEvent", "stop", container_id="loop"),
        _event("NodeRunSucceededEvent", "stop", container_id="loop"),
        _event("NodeRunLoopSucceededEvent", "loop"),
        _event("GraphEdgeTakenEvent", "loop->end"),
        _event("NodeRunSucceededEvent", "loop"),
        _event("NodeRunStartedEvent", "end"),
        _event("NodeRunSucceededEvent", "end"),
        _event("GraphRunSucceededEvent"),
    ]
    succeeded = next(
        event for event in events if isinstance(event, NodeRunLoopSucceededEvent)
    )
    assert succeeded.outputs == {"loop_round": 1}
    assert succeeded.metadata["completed_reason"] == "loop_break"


def test_loop_keeps_empty_typed_array_outputs_in_the_parent_pool() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "loop_count": 1,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                    "loop_variables": [
                        {
                            "label": "items",
                            "var_type": "array[string]",
                            "value_type": "constant",
                            "value": "[]",
                        }
                    ],
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "container_id": "loop"},
            },
            {
                "id": "stop",
                "data": {"type": "loop-end", "container_id": "loop"},
            },
            _end_node([]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "stop"),
            _edge("loop", "end"),
        ],
    )
    engine = loads(dsl)

    events = list(engine.run())

    items = engine.runtime_state.variable_pool.get(("loop", "items"))
    assert isinstance(items, ArrayStringSegment)
    assert items.value == []
    succeeded = next(
        event for event in events if isinstance(event, NodeRunLoopSucceededEvent)
    )
    assert succeeded.outputs == {"items": [], "loop_round": 1}


def test_loop_completes_after_integer_division_produces_a_fraction() -> None:
    loop_nodes = _loop_nodes("loop")
    loop_nodes[0]["data"]["loop_variables"] = [
        {"label": "number", "var_type": "number", "value_type": "constant", "value": 1},
    ]
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *loop_nodes,
            {
                "id": "divide",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "container_id": "loop",
                    "items": [
                        {
                            "variable_selector": ["loop", "number"],
                            "input_type": "constant",
                            "operation": "/=",
                            "value": 2,
                        },
                    ],
                },
            },
            _end_node([{"variable": "number", "value_selector": ["loop", "number"]}]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "divide"),
            _edge("loop", "end"),
        ],
    )

    events = run_workflow(dsl)

    assert final_outputs(events) == {"number": 0.5}
    succeeded = next(
        event for event in events if isinstance(event, NodeRunLoopSucceededEvent)
    )
    assert succeeded.outputs == {"number": 0.5, "loop_round": 1}


@pytest.mark.parametrize(
    ("operation", "input_type", "value", "expected_value"),
    [
        ("over-write", "variable", ["start", "replacement"], "replacement-token"),
        ("clear", "variable", None, ""),
    ],
)
def test_loop_secret_can_be_assigned_and_cleared(
    operation: str,
    input_type: str,
    value: object,
    expected_value: str,
) -> None:
    loop_nodes = _loop_nodes("loop")
    loop_nodes[0]["data"]["loop_variables"] = [
        {
            "label": "token",
            "var_type": "string",
            "value_type": "variable",
            "value": ["env", "token"],
        },
    ]
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *loop_nodes,
            {
                "id": "assign",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "container_id": "loop",
                    "items": [
                        {
                            "variable_selector": ["loop", "token"],
                            "input_type": input_type,
                            "operation": operation,
                            "value": value,
                        },
                    ],
                },
            },
            _end_node([{"variable": "token", "value_selector": ["loop", "token"]}]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "assign"),
            _edge("loop", "end"),
        ],
    )
    engine = loads(dsl, start_inputs={"replacement": "replacement-token"})
    engine.runtime_state.variable_pool.add(
        ("env", "token"), SecretVariable(name="token", value="initial-token")
    )

    events = list(engine.run())

    assert final_outputs(events) == {"token": expected_value}
    output = engine.runtime_state.variable_pool.get(("loop", "token"))
    assert output is not None
    assert output.value_type == "secret"
    assert WorkflowRuntimeTypeConverter().to_json_encodable({"token": output}) == {
        "token": "replac************en" if expected_value else "",
    }


@pytest.mark.parametrize("is_parallel", [False, True], ids=["serial", "parallel"])
@pytest.mark.parametrize(
    ("items", "flatten_output", "expected_type", "expected_value"),
    [
        (
            [ArrayFileSegment(value=[]), ArrayFileSegment(value=[])],
            True,
            "array[file]",
            [],
        ),
        (
            [ArrayAnySegment(value=["first"]), ArrayAnySegment(value=["last"])],
            True,
            "array[any]",
            ["first", "last"],
        ),
        (
            [
                ArrayStringSegment(value=["first"]),
                NoneSegment(),
                ArrayStringSegment(value=[]),
            ],
            True,
            "array[string]",
            ["first"],
        ),
        (
            [ArrayStringSegment(value=["first"]), ArrayNumberSegment(value=[])],
            True,
            "array[any]",
            ["first"],
        ),
        (
            [
                ArrayStringSegment(value=["first"]),
                ArrayAnySegment(value=[]),
                ArrayNumberSegment(value=[1]),
            ],
            True,
            "array[any]",
            ["first", 1],
        ),
        (
            [
                ArrayAnySegment(value=[]),
                ArrayStringSegment(value=["ok"]),
                ArrayAnySegment(value=[1]),
            ],
            True,
            "array[any]",
            ["ok", 1],
        ),
        (
            [ArrayFileSegment(value=[]), ArrayFileSegment(value=[])],
            False,
            "array[any]",
            [[], []],
        ),
        (
            [ArrayNumberSegment(value=(1, 2))],
            False,
            "array[any]",
            [(1, 2)],
        ),
        (
            [ArrayAnySegment(value=[("nested",)])],
            False,
            "array[any]",
            [[("nested",)]],
        ),
    ],
    ids=[
        "empty-files",
        "declared-any",
        "missing-output",
        "mixed-types",
        "mixed-types-with-untyped-empty",
        "nonempty-any-with-string",
        "unflattened",
        "tuple-array",
        "opaque-elements",
    ],
)
def test_iteration_preserves_array_output_types(
    is_parallel: bool,
    items: list[Segment],
    flatten_output: bool,
    expected_type: str,
    expected_value: list[object],
) -> None:
    iteration_nodes = _iteration_nodes(
        "iteration", is_parallel=is_parallel, parallel_nums=2
    )
    iteration_nodes[0]["data"]["flatten_output"] = flatten_output
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *iteration_nodes,
            _end_node([
                {"variable": "items", "value_selector": ["iteration", "output"]}
            ]),
        ],
        edges=[_edge("start", "iteration"), _edge("iteration", "end")],
    )
    engine = loads(dsl, start_inputs={"items": items})

    events = list(engine.run())

    output = engine.runtime_state.variable_pool.get(("iteration", "output"))
    assert output is not None
    assert output.value_type == expected_type
    assert final_outputs(events) == {"items": expected_value}
    succeeded = next(
        event for event in events if isinstance(event, NodeRunIterationSucceededEvent)
    )
    assert succeeded.outputs == {"output": expected_value}


@pytest.mark.parametrize(
    ("items", "expected_type", "expected_items"),
    [
        ([[], ["ok"]], "array[string]", ["ok"]),
        ([["ok"], []], "array[string]", ["ok"]),
        ([[], [2, 1]], "array[number]", [2, 1]),
        ([[2, 1], []], "array[number]", [2, 1]),
        ([[], []], "array[any]", []),
    ],
)
def test_list_operator_accepts_flattened_output_from_iteration_with_empty_arrays(
    items: list[list[object]], expected_type: str, expected_items: list[object]
) -> None:
    iteration_nodes = _iteration_nodes("iteration")
    iteration_nodes[0]["data"]["flatten_output"] = True
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *iteration_nodes,
            {
                "id": "list",
                "data": {
                    "type": "list-operator",
                    "variable": ["iteration", "output"],
                    "filter_by": {},
                    "order_by": {},
                    "limit": {},
                },
            },
            _end_node([{"variable": "items", "value_selector": ["list", "result"]}]),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration", "list"),
            _edge("list", "end"),
        ],
    )
    engine = loads(dsl, start_inputs={"items": items})

    events = list(engine.run())

    assert final_outputs(events) == {"items": expected_items}
    output = engine.runtime_state.variable_pool.get(("iteration", "output"))
    assert output is not None
    assert output.value_type == expected_type


@pytest.mark.parametrize("flatten_output", [False, True])
def test_iteration_any_array_files_survive_snapshot(flatten_output: bool) -> None:
    file = File(
        file_type=FileType.DOCUMENT,
        transfer_method=FileTransferMethod.LOCAL_FILE,
        reference="example-record",
        filename="report.txt",
    )
    iteration_nodes = _iteration_nodes("iteration")
    iteration_nodes[0]["data"]["flatten_output"] = flatten_output
    dsl = _graph_dsl(
        nodes=[_start_node(), *iteration_nodes, _end_node([])],
        edges=[_edge("start", "iteration"), _edge("iteration", "end")],
    )
    engine = loads(dsl, start_inputs={"items": [ArrayAnySegment(value=[file])]})
    list(engine.run())

    restored = RuntimeState.from_snapshot(engine.runtime_state.dumps())
    output = restored.variable_pool.get(("iteration", "output"))

    assert output is not None
    assert output.value_type == "array[any]"
    assert output.value == ([file] if flatten_output else [[file]])
    runtime = MagicMock(spec=WorkflowFileRuntimeProtocol)
    runtime.resolve_file_url.return_value = "https://host.test/report.txt"
    with use_workflow_file_runtime(runtime):
        expected_files = [file.to_dict()]
        assert WorkflowRuntimeTypeConverter().to_json_encodable({"files": output}) == {
            "files": expected_files if flatten_output else [expected_files],
        }


def test_empty_iteration_output_is_independent_of_its_input() -> None:
    iteration_nodes = _iteration_nodes("iteration")
    iteration_nodes[0]["data"]["iterator_selector"] = ["host", "items"]
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            *iteration_nodes,
            {
                "id": "append",
                "data": {
                    "type": "assigner",
                    "version": "2",
                    "items": [
                        {
                            "variable_selector": ["iteration", "output"],
                            "input_type": "variable",
                            "operation": "append",
                            "value": ["start", "item"],
                        },
                    ],
                },
            },
            _end_node([
                {"variable": "input", "value_selector": ["host", "items"]},
                {"variable": "output", "value_selector": ["iteration", "output"]},
            ]),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration", "append"),
            _edge("append", "end"),
        ],
    )
    engine = loads(dsl, start_inputs={"item": "appended"})
    engine.runtime_state.variable_pool.add(
        ("host", "items"), ArrayStringSegment(value=[])
    )

    events = list(engine.run())

    assert final_outputs(events) == {"input": [], "output": ["appended"]}
    output = engine.runtime_state.variable_pool.get_variable(("iteration", "output"))
    assert isinstance(output, ArrayStringVariable)
    assert list(output.selector) == ["iteration", "output"]
    succeeded = next(
        event for event in events if isinstance(event, NodeRunIterationSucceededEvent)
    )
    assert succeeded.outputs == {"output": []}


def test_full_loop_graph_uses_custom_container_handler_factory() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "loop_count": 1,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "loop_id": "loop"},
            },
            _end_node([]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop", "end"),
        ],
    )
    loaded_handlers: list[LoopContainerHandler] = []

    def load_loop_handler(frame_registry: FrameRegistry) -> LoopContainerHandler:
        handler = LoopContainerHandler(frame_registry)
        loaded_handlers.append(handler)
        return handler

    engine = loads(
        dsl,
        container_handler_factories=(load_loop_handler,),
    )
    events = list(engine.run())

    assert len(loaded_handlers) == 1
    assert (
        engine._container_handlers[LoopContainerHandler.node_type] is loaded_handlers[0]
    )
    assert any(isinstance(event, NodeRunLoopSucceededEvent) for event in events)


def test_nested_iteration_loop_end_stops_ancestor_loop() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "loop_count": 3,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "container_id": "loop"},
            },
            {
                "id": "iteration",
                "data": {
                    "type": "iteration",
                    "container_id": "loop",
                    "iterator_selector": ["start", "items"],
                    "output_selector": ["iteration", "item"],
                    "start_node_id": "iteration-start",
                    "is_parallel": False,
                    "parallel_nums": 1,
                    "error_handle_mode": "terminated",
                    "flatten_output": False,
                },
            },
            {
                "id": "iteration-start",
                "data": {
                    "type": "iteration-start",
                    "container_id": "iteration",
                },
            },
            {
                "id": "stop",
                "data": {
                    "type": "loop-end",
                    "container_id": "iteration",
                },
            },
            _end_node([]),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "iteration"),
            _edge("iteration-start", "stop"),
            _edge("loop", "end"),
        ],
    )

    events = run_workflow(dsl, start_inputs={"items": ["only"]})

    stop_succeeded = next(
        event
        for event in events
        if isinstance(event, NodeRunSucceededEvent) and event.node_id == "stop"
    )
    loop_succeeded = next(
        event for event in events if isinstance(event, NodeRunLoopSucceededEvent)
    )
    iteration_succeeded = [
        event for event in events if isinstance(event, NodeRunIterationSucceededEvent)
    ]
    assert stop_succeeded.container_id == "iteration"
    assert loop_succeeded.outputs == {"loop_round": 1}
    assert loop_succeeded.metadata["completed_reason"] == "loop_break"
    assert len(iteration_succeeded) == 1


def test_loop_condition_error_uses_node_failure_lifecycle() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "loop_count": 2,
                    "start_node_id": "loop-start",
                    "break_conditions": [
                        {
                            "variable_selector": ["missing", "value"],
                            "comparison_operator": "≥",
                            "value": "1",
                        },
                    ],
                    "logical_operator": "and",
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "loop_id": "loop"},
            },
        ],
        edges=[_edge("start", "loop")],
    )

    events = _run_failed_workflow(dsl, start_inputs={})

    assert event_path(events)[-3:] == [
        _event("NodeRunLoopFailedEvent", "loop"),
        _event("NodeRunFailedEvent", "loop"),
        _event("GraphRunFailedEvent"),
    ]
    terminal = events[-1]
    assert isinstance(terminal, GraphRunFailedEvent)
    assert terminal.exceptions_count == 1


def test_full_loop_graph_propagates_child_failure() -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "title": "Failing loop",
                    "loop_count": 2,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "loop_id": "loop"},
            },
            {
                "id": "child-response",
                "data": {
                    "type": "end",
                    "loop_id": "loop",
                    "outputs": [
                        {
                            "variable": "partial",
                            "value_selector": ["start", "value"],
                        },
                    ],
                },
            },
            _failing_assigner(container_field="loop_id", container_id="loop"),
        ],
        edges=[
            _edge("start", "loop"),
            _edge("loop-start", "child-response"),
            _edge("child-response", "fail"),
        ],
    )

    engine = loads(dsl, start_inputs={"value": "partial"})
    events: list[EngineEvent] = []
    with pytest.raises(RuntimeError, match="Variable"):
        events.extend(engine.run())

    assert event_path(events) == [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->loop"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "loop"),
        _event("NodeRunLoopStartedEvent", "loop"),
        _event(
            "GraphEdgeTakenEvent",
            "loop-start->child-response",
            container_id="loop",
        ),
        _event("NodeRunStartedEvent", "child-response", container_id="loop"),
        _event(
            "GraphEdgeTakenEvent",
            "child-response->fail",
            container_id="loop",
        ),
        _event("NodeRunSucceededEvent", "child-response", container_id="loop"),
        _event("NodeRunStartedEvent", "fail", container_id="loop"),
        _event("NodeRunFailedEvent", "fail", container_id="loop"),
        _event("NodeRunLoopFailedEvent", "loop"),
        _event("NodeRunFailedEvent", "loop"),
        _event("GraphRunFailedEvent"),
    ]
    failed = next(
        event for event in events if isinstance(event, NodeRunLoopFailedEvent)
    )
    terminal = events[-1]
    assert isinstance(terminal, GraphRunFailedEvent)
    assert failed.steps == 2
    assert failed.metadata["completed_reason"] == "error"
    assert terminal.exceptions_count == 2
    assert engine.runtime_state.outputs == {}


@pytest.mark.parametrize(
    ("items", "flatten_output", "expected_output"),
    [
        ([], True, []),
        ([["a"], ["b", "c"]], True, ["a", "b", "c"]),
        ([["a"], ["b", "c"]], False, [["a"], ["b", "c"]]),
    ],
)
def test_full_iteration_graph_handles_empty_and_nested_outputs(
    items: list[object],
    flatten_output: bool,
    expected_output: list[object],
) -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "iteration",
                "data": {
                    "type": "iteration",
                    "title": "Identity iteration",
                    "iterator_selector": ["start", "items"],
                    "output_selector": ["iteration", "item"],
                    "start_node_id": "iteration-start",
                    "is_parallel": False,
                    "parallel_nums": 1,
                    "error_handle_mode": "terminated",
                    "flatten_output": flatten_output,
                },
            },
            {
                "id": "iteration-start",
                "data": {
                    "type": "iteration-start",
                    "iteration_id": "iteration",
                },
            },
            _end_node([
                {
                    "variable": "items",
                    "value_selector": ["iteration", "output"],
                }
            ]),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration", "end"),
        ],
    )

    events = run_workflow(dsl, start_inputs={"items": items})
    expected_path = [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->iteration"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "iteration"),
        _event("NodeRunIterationStartedEvent", "iteration"),
    ]
    expected_path.extend(
        _event("NodeRunIterationNextEvent", "iteration") for _ in items
    )
    expected_path.extend([
        _event("NodeRunIterationSucceededEvent", "iteration"),
        _event("GraphEdgeTakenEvent", "iteration->end"),
        _event("NodeRunSucceededEvent", "iteration"),
        _event("NodeRunStartedEvent", "end"),
        _event("NodeRunSucceededEvent", "end"),
        _event("GraphRunSucceededEvent"),
    ])

    succeeded = next(
        event for event in events if isinstance(event, NodeRunIterationSucceededEvent)
    )
    iteration_output = succeeded.outputs["output"]
    if isinstance(iteration_output, Segment):
        iteration_output = iteration_output.to_object()
    assert event_path(events) == expected_path
    assert succeeded.steps == len(items)
    assert iteration_output == expected_output
    assert final_outputs(events) == {"items": expected_output}


@pytest.mark.parametrize(
    ("error_handle_mode", "expected_output"),
    [
        ("terminated", []),
        ("continue-on-error", [None, None]),
        ("remove-abnormal-output", []),
    ],
)
def test_full_iteration_graph_applies_error_handling_mode(
    error_handle_mode: str,
    expected_output: list[object],
) -> None:
    dsl = _graph_dsl(
        nodes=[
            _start_node(),
            {
                "id": "iteration",
                "data": {
                    "type": "iteration",
                    "title": "Failing iteration",
                    "iterator_selector": ["start", "items"],
                    "output_selector": ["fail", "output"],
                    "start_node_id": "iteration-start",
                    "is_parallel": False,
                    "parallel_nums": 1,
                    "error_handle_mode": error_handle_mode,
                    "flatten_output": True,
                },
            },
            {
                "id": "iteration-start",
                "data": {
                    "type": "iteration-start",
                    "iteration_id": "iteration",
                },
            },
            {
                "id": "child-response",
                "data": {
                    "type": "end",
                    "iteration_id": "iteration",
                    "outputs": [
                        {
                            "variable": "partial",
                            "value_selector": ["iteration", "item"],
                        },
                    ],
                },
            },
            _failing_assigner(
                container_field="iteration_id",
                container_id="iteration",
            ),
            _end_node([
                {
                    "variable": "items",
                    "value_selector": ["iteration", "output"],
                }
            ]),
        ],
        edges=[
            _edge("start", "iteration"),
            _edge("iteration-start", "child-response"),
            _edge("child-response", "fail"),
            _edge("iteration", "end"),
        ],
    )
    start_inputs = {"items": ["a", "b"]}
    events = (
        _run_failed_workflow(dsl, start_inputs=start_inputs)
        if error_handle_mode == "terminated"
        else run_workflow(dsl, start_inputs=start_inputs)
    )
    executed_items = 1 if error_handle_mode == "terminated" else 2
    expected_path = [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->iteration"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "iteration"),
        _event("NodeRunIterationStartedEvent", "iteration"),
    ]
    for _ in range(executed_items):
        expected_path.append(_event("NodeRunIterationNextEvent", "iteration"))
        expected_path.extend([
            _event(
                "GraphEdgeTakenEvent",
                "iteration-start->child-response",
                container_id="iteration",
            ),
            _event(
                "NodeRunStartedEvent",
                "child-response",
                container_id="iteration",
            ),
            _event(
                "GraphEdgeTakenEvent",
                "child-response->fail",
                container_id="iteration",
            ),
            _event(
                "NodeRunSucceededEvent",
                "child-response",
                container_id="iteration",
            ),
            _event("NodeRunStartedEvent", "fail", container_id="iteration"),
            _event("NodeRunFailedEvent", "fail", container_id="iteration"),
        ])
    if error_handle_mode == "terminated":
        expected_path.extend([
            _event("NodeRunIterationFailedEvent", "iteration"),
            _event("NodeRunFailedEvent", "iteration"),
            _event("GraphRunFailedEvent"),
        ])
        failed = next(
            event for event in events if isinstance(event, NodeRunIterationFailedEvent)
        )
        terminal = events[-1]
        assert isinstance(terminal, GraphRunFailedEvent)
        assert failed.outputs == {"output": expected_output}
        assert terminal.exceptions_count == 2
    else:
        expected_path.extend([
            _event("NodeRunIterationSucceededEvent", "iteration"),
            _event("GraphEdgeTakenEvent", "iteration->end"),
            _event("NodeRunSucceededEvent", "iteration"),
            _event("NodeRunStartedEvent", "end"),
            _event("NodeRunSucceededEvent", "end"),
            _event("GraphRunPartialSucceededEvent"),
        ])
        succeeded = next(
            event
            for event in events
            if isinstance(event, NodeRunIterationSucceededEvent)
        )
        terminal = events[-1]
        assert isinstance(terminal, GraphRunPartialSucceededEvent)
        assert succeeded.outputs == {"output": expected_output}
        assert terminal.outputs == {"items": expected_output}
        assert terminal.exceptions_count == 2
    assert event_path(events) == expected_path


def test_full_llm_graph_uses_mocked_slim_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_llm = fake_slim_llm(
        monkeypatch,
        responses={"gpt-test": ["mocked answer"]},
    )
    dsl = _graph_dsl(
        dependencies=[_openai_dependency()],
        nodes=[
            _start_node(),
            {
                "id": "llm",
                "data": {
                    "type": "llm",
                    "title": "LLM",
                    "model": {
                        "provider": "langgenius/openai/openai",
                        "name": "gpt-test",
                        "mode": "chat",
                        "completion_params": {"temperature": 0},
                    },
                    "prompt_template": [
                        {"role": "user", "text": "Reply to {{#sys.query#}}"},
                    ],
                    "context": {"enabled": False},
                },
            },
            _end_node([
                {
                    "variable": "text",
                    "value_selector": ["llm", "text"],
                },
            ]),
        ],
        edges=[_edge("start", "llm"), _edge("llm", "end")],
    )

    events = run_workflow(
        dsl,
        credentials=_openai_credentials(),
        start_inputs={"query": "Graphon"},
    )

    assert event_path(events) == [
        _event("GraphRunStartedEvent"),
        _event("NodeRunStartedEvent", "start"),
        _event("GraphEdgeTakenEvent", "start->llm"),
        _event("NodeRunSucceededEvent", "start"),
        _event("NodeRunStartedEvent", "llm"),
        _event("NodeRunStreamChunkEvent", "llm"),
        _event("GraphEdgeTakenEvent", "llm->end"),
        _event("NodeRunSucceededEvent", "llm"),
        _event("NodeRunStartedEvent", "end"),
        _event("NodeRunSucceededEvent", "end"),
        _event("GraphRunSucceededEvent"),
    ]
    assert final_outputs(events) == {"text": "mocked answer"}
    assert fake_llm.instances[-1].invoke_calls[-1]["stream"] is True
