from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from graphon.dsl import loads
from graphon.engine.filter import EngineEventFilterContext, ResponseStreamFilter
from graphon.engine_events.base import EngineEvent, NodeEvent
from graphon.engine_events.frame import FrameStartedEvent, FrameVariablesUpdatedEvent
from graphon.engine_events.node import (
    NodeRunExceptionEvent,
    NodeRunStartedEvent,
    NodeRunStreamChunkEvent,
    NodeRunSucceededEvent,
)
from graphon.engine_events.traversal import GraphEdgeSkippedEvent, GraphEdgeTakenEvent
from graphon.enums import BuiltinNodeTypes
from graphon.variables.variables import StringVariable
from tests.helpers.graphs import dsl_with_start, node_config


def make_body_dsl(
    container_type: str = "iteration",
    *,
    answer: str = "result: {{#source.output#}}!",
    branch: bool = False,
    second_answer: str | None = None,
) -> str:
    container_data: dict[str, Any] = {"start_node_id": "body-start"}
    if container_type == "iteration":
        container_data.update(
            iterator_selector=["start", "items"], output_selector=["answer", "answer"]
        )
    else:
        container_data.update(loop_count=2, break_conditions=[], logical_operator="and")
    nodes = [
        node_config("container", container_type, **container_data),
        node_config("body-start", f"{container_type}-start", container_id="container"),
        node_config(
            "source",
            "template-transform",
            container_id="container",
            template="value",
            variables=[],
        ),
        node_config("answer", "answer", container_id="container", answer=answer),
        node_config("done", "answer", answer="done"),
    ]
    edges = [
        ("start", "container"),
        ("container", "done"),
        ("body-start", "source"),
        ("source", "answer"),
    ]
    if branch:
        nodes.append(
            node_config("branch", "if-else", container_id="container", cases=[])
        )
        edges[-1] = ("source", "branch")
        edges.append(("branch", "answer"))
    if second_answer is not None:
        nodes.append(
            node_config(
                "second", "answer", container_id="container", answer=second_answer
            )
        )
        edges.append(("answer", "second"))
    return dsl_with_start(nodes, edges)


def select_stream_chunks(
    events: Iterable[EngineEvent],
) -> list[NodeRunStreamChunkEvent]:
    return [event for event in events if isinstance(event, NodeRunStreamChunkEvent)]


def join_stream_text(events: Iterable[EngineEvent]) -> str:
    return "".join(event.chunk for event in select_stream_chunks(events))


def make_filter_and_start(
    *,
    answer: str = "[{{#source.output#}}]",
    branch: bool = False,
    second_answer: str | None = None,
    context: EngineEventFilterContext | None = None,
) -> tuple[ResponseStreamFilter, FrameStartedEvent]:
    if context is None:
        context = EngineEventFilterContext.from_engine(
            loads(
                make_body_dsl(answer=answer, branch=branch, second_answer=second_answer)
            )
        )
    stream_filter = ResponseStreamFilter()
    stream_filter.initialize(context)
    start = FrameStartedEvent(
        frame_id="child",
        parent_frame_id="root",
        container_id="container",
        root_node_id="body-start",
        invocation_id="invocation",
        container_execution_id="container-run",
        node_execution_ids={
            node: f"{node}-run"
            for node in ["body-start", "source", "branch", "answer", "second"]
        },
    )
    return stream_filter, start


def make_source_chunk(
    text: str,
    *,
    attempt: int = 0,
    final: bool = False,
    selector: list[str] | None = None,
) -> NodeRunStreamChunkEvent:
    return NodeRunStreamChunkEvent(
        id="source-run",
        frame_id="child",
        container_id="container",
        node_id="source",
        node_type=BuiltinNodeTypes.TEMPLATE_TRANSFORM,
        retry_index=attempt,
        selector=selector or ["source", "output"],
        chunk=text,
        is_final=final,
    )


def make_variable_commit(
    value: str, *, selector: tuple[str, str] = ("source", "output")
) -> FrameVariablesUpdatedEvent:
    return FrameVariablesUpdatedEvent(
        frame_id="child",
        variables=(StringVariable(name=selector[1], selector=selector, value=value),),
    )


def make_edge_event(
    source: str, target: str, index: int, *, skipped: bool = False
) -> EngineEvent:
    event_type = GraphEdgeSkippedEvent if skipped else GraphEdgeTakenEvent
    return event_type(
        frame_id="child",
        edge_id=f"edge_{index}",
        source_node_id=source,
        target_node_id=target,
    )


def make_source_completion(*, failure: bool = False) -> EngineEvent:
    fields: dict[str, Any] = {
        "id": "source-run",
        "node_id": "source",
        "node_type": BuiltinNodeTypes.TEMPLATE_TRANSFORM,
        "frame_id": "child",
        "start_at": datetime.now(UTC),
    }
    if failure:
        return NodeRunExceptionEvent(**fields, error="handled")
    return NodeRunSucceededEvent(**fields)


def make_container_event(
    frame_id: str, node_id: str, *, finished: bool = False
) -> EngineEvent:
    fields: dict[str, Any] = {
        "id": f"{frame_id}-{node_id}",
        "frame_id": frame_id,
        "node_id": node_id,
        "node_type": BuiltinNodeTypes.ITERATION,
        "start_at": datetime.now(UTC),
    }
    if finished:
        return NodeRunSucceededEvent(**fields)
    return NodeRunStartedEvent(**fields, node_title=node_id)


def make_item_frame(start: FrameStartedEvent, index: int) -> FrameStartedEvent:
    return start.model_copy(
        update={
            "frame_id": f"item-{index}",
            "index": index,
            "node_execution_ids": {
                node: f"item-{index}-{node}" for node in start.node_execution_ids
            },
        }
    )


def copy_event_to_frame(event: EngineEvent, frame: FrameStartedEvent) -> EngineEvent:
    updates: dict[str, object] = {"frame_id": frame.frame_id}
    if isinstance(event, NodeEvent):
        updates["id"] = frame.node_execution_ids[event.node_id]
    return event.model_copy(update=updates)
