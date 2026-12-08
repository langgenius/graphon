"""Child Answer completion with concurrent producers and signed file references."""

from __future__ import annotations

import json
from collections.abc import Generator
from datetime import UTC, datetime
from threading import Event
from typing import Any

import pytest

from graphon.dsl import loads
from graphon.engine.filter import (
    EngineEventFilterContext,
    ResponseStreamFilter,
    filter_engine_events,
)
from graphon.engine.frame import ExecutionFrame, FrameRegistry
from graphon.engine_events.base import EngineEvent
from graphon.engine_events.frame import FrameFinishedEvent, FrameVariablesUpdatedEvent
from graphon.engine_events.graph import GraphRunSucceededEvent
from graphon.engine_events.node import (
    NodeRunRetryEvent,
    NodeRunStreamChunkEvent,
    NodeRunSucceededEvent,
)
from graphon.enums import BuiltinNodeTypes, WorkflowNodeExecutionStatus
from graphon.file.runtime import use_workflow_file_runtime
from graphon.node_events.base import NodeEventPayload, NodeRunResult
from graphon.node_events.node import StreamChunkEvent, StreamCompletedEvent
from graphon.nodes.answer.answer_node import AnswerNode
from graphon.nodes.template_transform.template_transform_node import (
    TemplateTransformNode,
)
from graphon.variables.variables import ArrayFileVariable
from tests.engine.test_container_response_streaming import (
    _join_stream_text,
    _make_body_dsl,
    _make_filter_and_start,
    _make_source_chunk,
    _make_source_completion,
    _make_variable_commit,
    _select_stream_chunks,
)
from tests.engine.test_file_runtime import _make_file, _make_file_adapter
from tests.engine.test_response_reply_ordering import (
    _copy_event_to_frame,
    _make_item_frame,
)


def _make_parallel_source_dsl(answer: str, *, delay_source_start: bool = False) -> str:
    config = json.loads(_make_body_dsl(answer=answer, second_answer="|next"))
    next(edge for edge in config["graph"]["edges"] if edge["target"] == "answer")[
        "source"
    ] = "body-start"
    if delay_source_start:
        graph = config["graph"]
        gate = next(node for node in graph["nodes"] if node["id"] == "source").copy()
        gate["id"] = "gate"
        graph["nodes"].append(gate)
        next(edge for edge in graph["edges"] if edge["target"] == "source")[
            "target"
        ] = "gate"
        graph["edges"].append({"source": "gate", "target": "source"})
    return json.dumps(config)


def _run_answer_with_parallel_source(
    first_chunk: str,
    template: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    delay_source_start: bool = False,
    inputs: dict[str, object] | None = None,
) -> tuple[EngineEventFilterContext, list[EngineEvent]]:
    first_chunk_seen, answer_succeeded = Event(), Event()
    last_chunk = "second" if first_chunk else "late"
    render_answer = AnswerNode._run

    def render_after_first_chunk(node: AnswerNode) -> NodeRunResult:
        if node.id == "answer" and first_chunk:
            assert first_chunk_seen.wait(10)
        return render_answer(node)

    def stream_source(node: TemplateTransformNode) -> Generator[NodeEventPayload]:
        if node.id == "gate":
            assert answer_succeeded.wait(10)
            yield StreamCompletedEvent(
                node_run_result=NodeRunResult(
                    status=WorkflowNodeExecutionStatus.SUCCEEDED
                )
            )
            return
        if first_chunk:
            yield StreamChunkEvent(selector=["source", "output"], chunk=first_chunk)
        assert answer_succeeded.wait(10)
        yield StreamChunkEvent(
            selector=["source", "output"], chunk=last_chunk, is_final=False
        )
        yield StreamCompletedEvent(
            node_run_result=NodeRunResult(
                status=WorkflowNodeExecutionStatus.SUCCEEDED,
                outputs={"output": "saved output"},
            )
        )

    monkeypatch.setattr(AnswerNode, "_run", render_after_first_chunk)
    monkeypatch.setattr(TemplateTransformNode, "_run", stream_source)
    engine = loads(
        _make_parallel_source_dsl(template, delay_source_start=delay_source_start),
        start_inputs={"items": [1], **(inputs or {})},
        workers=4,
    )
    context = EngineEventFilterContext.from_engine(engine)
    raw = []
    for event in engine.run():
        raw.append(event)
        if isinstance(event, NodeRunStreamChunkEvent) and event.node_id == "source":
            first_chunk_seen.set()
        if isinstance(event, NodeRunSucceededEvent) and event.node_id == "answer":
            answer_succeeded.set()
    assert isinstance(raw[-1], GraphRunSucceededEvent)
    return context, raw


@pytest.mark.parametrize("first_chunk", ["first", ""])
def test_answer_keeps_streaming_from_source_after_commit(
    first_chunk: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    source_ref, missing_ref = "{{#source.output#}}", "{{#start.absent#}}"
    context, raw = _run_answer_with_parallel_source(
        first_chunk,
        source_ref + missing_ref if first_chunk else missing_ref + source_ref,
        monkeypatch,
        delay_source_start=not first_chunk,
    )
    last_chunk = "second" if first_chunk else "late"
    response = ResponseStreamFilter()
    response.initialize(context)
    output = []
    for event in raw:
        received = list(response.on_event(event))
        if (
            isinstance(event, NodeRunStreamChunkEvent)
            and event.node_id == "source"
            and event.chunk
        ):
            assert _join_stream_text(received) == event.chunk
        output.extend(received)
    assert _join_stream_text(output) == first_chunk + last_chunk + "|nextdone"
    assert [
        chunk.node_id
        for chunk in _select_stream_chunks(output)
        if chunk.is_final and chunk.node_id == "answer"
    ] == ["answer"]


@pytest.mark.parametrize("restore", [False, True])
@pytest.mark.parametrize("replacement_streams", [True, False])
def test_hidden_answer_uses_retried_source_after_commit(
    restore: bool, replacement_streams: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    context, raw = _run_answer_with_parallel_source(
        "", "{{#source.output#}}", monkeypatch
    )
    response, start = _make_filter_and_start(context=context)
    first_frame, second_frame = (_make_item_frame(start, index) for index in range(2))
    answer_commit = next(
        event
        for event in raw
        if isinstance(event, FrameVariablesUpdatedEvent)
        and any(tuple(var.selector) == ("answer", "answer") for var in event.variables)
    )
    retry = NodeRunRetryEvent(
        frame_id=second_frame.frame_id,
        start_at=datetime.now(UTC),
        id=second_frame.node_execution_ids["source"],
        node_id="source",
        node_type=BuiltinNodeTypes.TEMPLATE_TRANSFORM,
        node_title="source",
        error="retry",
        retry_index=1,
    )
    for event in (
        first_frame,
        second_frame,
        _copy_event_to_frame(_make_source_chunk("old"), second_frame),
        _copy_event_to_frame(answer_commit, second_frame),
        retry,
    ):
        assert not _select_stream_chunks(response.on_event(event))
    if restore:
        saved = response.dumps()
        response = ResponseStreamFilter()
        response.loads(saved)
        response.initialize(context)
    output = list(
        response.on_event(
            FrameFinishedEvent(frame_id=first_frame.frame_id, outcome="succeeded")
        )
    )
    assert not [
        chunk
        for chunk in _select_stream_chunks(output)
        if chunk.frame_id == second_frame.frame_id
    ]
    if replacement_streams:
        replacement_chunk = _copy_event_to_frame(
            _make_source_chunk("new", attempt=1, final=True), second_frame
        )
        output.extend(response.on_event(replacement_chunk))
    for event in (
        _make_variable_commit("new"),
        _make_source_completion().model_copy(update={"retry_index": 1}),
    ):
        output.extend(response.on_event(_copy_event_to_frame(event, second_frame)))
    output.extend(
        response.on_event(
            FrameFinishedEvent(frame_id=second_frame.frame_id, outcome="succeeded")
        )
    )
    chunks = [
        chunk
        for chunk in _select_stream_chunks(output)
        if chunk.frame_id == second_frame.frame_id and chunk.node_id == "answer"
    ]
    assert _join_stream_text(chunks) == "new"
    assert [chunk for chunk in chunks if chunk.is_final] == [chunks[-1]]


def _make_replay_events(
    raw: list[EngineEvent], *, completion_source: str, legacy: bool
) -> Generator[EngineEvent]:
    for event in raw:
        if isinstance(event, NodeRunSucceededEvent):
            if event.node_id == "answer" and completion_source == "commit":
                continue
            if legacy:
                yield event.model_copy(
                    update={
                        "node_run_result": event.node_run_result.model_copy(
                            update={"output_segment_ends": None}
                        )
                    }
                )
                continue
        if (legacy or completion_source == "result") and isinstance(
            event, FrameVariablesUpdatedEvent
        ):
            yield FrameVariablesUpdatedEvent(
                frame_id=event.frame_id,
                container_id=event.container_id,
                variables=event.variables,
            )
        else:
            yield event


@pytest.mark.parametrize("completion_source", ["both", "commit", "result"])
@pytest.mark.parametrize("case", ["repeated", "prefix", "unavailable", "legacy"])
def test_file_replay_keeps_displayed_url_and_uses_committed_suffix(
    case: str, completion_source: str
) -> None:
    link = "[report.txt]({})"
    first_url, middle_url, last_url = "https://f/a", "https://f/b", "https://f/c"
    if case == "repeated":
        variable_name, value = "files", [_make_file()]
        text = "{{#sys.files#}}{{#source.missing#}}{{#sys.files#}}{{#sys.files#}}"
        signed_urls = [first_url, middle_url, last_url]
        displayed_url = first_url + "x" * len(link.format(middle_url))
        expected = (
            link.format(displayed_url) + link.format(middle_url) + link.format(last_url)
        )
    else:
        variable_name, value = "doc", _make_file()
        displayed_url = "https://f/a?token=12"
        signed_urls = [displayed_url + "3", last_url]
        if case == "prefix":
            text = "{{#sys.doc.url#}}{{#source.missing#}}{{#sys.doc#}}"
            expected = displayed_url + link.format(last_url)
        else:
            displayed_url = "https://f/a?token=display"
            text = (
                "{{#sys.doc.url#}}{{#source.output#}}"
                "{{#start.payload.missing#}}{{#sys.doc.url#}}"
            )
            expected = displayed_url if case == "legacy" else displayed_url + last_url

    config = json.loads(_make_body_dsl(answer=text, second_answer="|next"))
    next(node for node in config["graph"]["nodes"] if node["id"] == "source")["data"][
        "template"
    ] = ""
    signer = _make_file_adapter("child")
    signer.resolve_file_url.side_effect = signed_urls
    with use_workflow_file_runtime(signer):
        engine = loads(
            json.dumps(config), start_inputs={"items": [1], "payload": {}}, workers=1
        )
        engine.runtime_state.variable_pool.add(["sys", variable_name], value)
        raw = list(engine.run())
    assert isinstance(raw[-1], GraphRunSucceededEvent)
    signer.resolve_file_url.reset_mock()
    signer.resolve_file_url.side_effect = [
        displayed_url,
        RuntimeError("signer unavailable"),
    ]
    output = list(
        filter_engine_events(
            _make_replay_events(
                raw, completion_source=completion_source, legacy=case == "legacy"
            ),
            filters=[ResponseStreamFilter()],
            context=EngineEventFilterContext.from_engine(engine),
        )
    )
    assert _join_stream_text(output) == expected + "|nextdone"
    assert [
        chunk.node_id
        for chunk in _select_stream_chunks(output)
        if chunk.is_final and chunk.container_id
    ] == ["answer", "second"]
    assert output[-1] is raw[-1]
    assert signer.resolve_file_url.call_count == 1


@pytest.mark.parametrize("segment_ends", [[1, 2], [2, 1, 2], [1, 1, 1], [-1, 1, 2]])
def test_invalid_committed_answer_snapshot_leaves_progress_intact(
    segment_ends: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context, raw = _run_answer_with_parallel_source(
        "", "({{#source.output#}})", monkeypatch
    )
    response = ResponseStreamFilter()
    response.initialize(context)
    tail = iter(raw)
    for event in tail:
        list(response.on_event(event))
        if isinstance(event, NodeRunSucceededEvent) and event.node_id == "answer":
            frame_id = event.frame_id
            break
    else:
        pytest.fail("missing child Answer result")
    saved = response.dumps()
    invalid = json.loads(saved)
    active = invalid["frames"][frame_id]["active_session"]
    assert active is not None
    assert active.get("answer_text") == "()"
    assert active["segment_ends"] == [1, 1, 2]
    active["segment_ends"] = segment_ends
    response = ResponseStreamFilter()
    response.loads(saved)
    response.initialize(context)
    with pytest.raises(ValueError, match="segment"):
        response.loads(json.dumps(invalid))
    assert response.dumps() == saved
    remaining = [chunk for event in tail for chunk in response.on_event(event)]
    assert _join_stream_text(remaining) == "late)|nextdone"


def test_answer_reports_character_offsets_for_each_occurrence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    create_child = FrameRegistry.create_child

    def share_parent_pool(registry: FrameRegistry, **kwargs: Any) -> ExecutionFrame:
        kwargs["variable_pool"] = registry[
            kwargs["parent_frame_id"]
        ].state.variable_pool
        return create_child(registry, **kwargs)

    monkeypatch.setattr(FrameRegistry, "create_child", share_parent_pool)
    text = "🐈{{#start.absent#}}{{#start.word#}}{{#start.word#}}"
    config = json.loads(_make_body_dsl("loop", answer=text))
    engine = loads(json.dumps(config, ensure_ascii=False), start_inputs={"word": "雪"})
    events = list(engine.run())
    completions = [
        event
        for event in events
        if isinstance(event, NodeRunSucceededEvent) and event.node_id == "answer"
    ]
    for event in completions:
        assert event.node_run_result.outputs["answer"] == "🐈雪雪"
        assert event.node_run_result.model_dump().get("output_segment_ends") == {
            "answer": (1, 1, 2, 3)
        }
    assert len(completions) == 2
    commits = [
        event
        for event in events
        if isinstance(event, FrameVariablesUpdatedEvent)
        and any(tuple(var.selector) == ("answer", "answer") for var in event.variables)
    ]
    assert any(event.frame_id == "root" for event in commits)
    completion_frame_ids = [
        event.frame_id
        for event in commits
        if event.model_dump().get("completed_node") is not None
    ]
    assert completion_frame_ids == [event.frame_id for event in completions]
    for event in commits:
        if event.frame_id in completion_frame_ids:
            completed_node = event.model_dump()["completed_node"]
            assert completed_node["node_id"] == "answer"
            assert completed_node["status"] == WorkflowNodeExecutionStatus.SUCCEEDED
            assert completed_node["output_segment_ends"] == {"answer": (1, 1, 2, 3)}


def test_ordinary_answer_outputs_cannot_finish_an_open_reply() -> None:
    response, start = _make_filter_and_start(answer="({{#start.absent#}})")
    assert _join_stream_text(response.on_event(start)) == "("
    replacement = FrameVariablesUpdatedEvent(
        frame_id=start.frame_id,
        variables=(
            *_make_variable_commit(
                "(foreign)", selector=("answer", "answer")
            ).variables,
            ArrayFileVariable(name="files", selector=["answer", "files"], value=[]),
        ),
    )
    assert _select_stream_chunks(response.on_event(replacement)) == []
    success = NodeRunSucceededEvent(
        frame_id=start.frame_id,
        start_at=datetime.now(UTC),
        id=start.node_execution_ids["answer"],
        node_id="answer",
        node_type=BuiltinNodeTypes.ANSWER,
        node_run_result=NodeRunResult(
            status=WorkflowNodeExecutionStatus.SUCCEEDED, outputs={"answer": "()"}
        ),
    )
    chunks = _select_stream_chunks(response.on_event(success))
    assert _join_stream_text(chunks) == ")"
    assert [event for event in chunks if event.is_final] == [chunks[-1]]


@pytest.mark.parametrize("has_file", [False, True])
def test_committed_outer_reference_survives_overwrite(
    has_file: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    signer = _make_file_adapter("child")
    with use_workflow_file_runtime(signer):
        context, raw = _run_answer_with_parallel_source(
            "first",
            "{{#source.output#}}/{{#start.doc#}}",
            monkeypatch,
            inputs={"doc": _make_file()} if has_file else {},
        )
    response = ResponseStreamFilter()
    response.initialize(context)
    events = []
    suffix = "[report.txt](https://child.example/report.txt)" if has_file else ""
    for event in raw:
        events.extend(response.on_event(event))
        if isinstance(event, NodeRunSucceededEvent) and event.node_id == "answer":
            assert event.node_run_result.outputs["answer"] == "/" + suffix
            overwrite = _make_variable_commit("changed", selector=("start", "doc"))
            events.extend(
                response.on_event(
                    overwrite.model_copy(
                        update={
                            "frame_id": event.frame_id,
                            "container_id": event.container_id,
                        }
                    )
                )
            )
    assert _join_stream_text(events) == "firstsecond/" + suffix + "|nextdone"


@pytest.mark.parametrize("url_count", [1, 2])
def test_legacy_reply_emits_unread_signed_urls(url_count: int) -> None:
    template = "({{#start.absent#}}" + "{{#sys.doc.url#}}" * url_count + ")"
    signer = _make_file_adapter("child")
    urls = ["https://f/first", "https://f/second"][:url_count]
    signer.resolve_file_url.side_effect = urls
    with use_workflow_file_runtime(signer):
        engine = loads(
            _make_body_dsl(answer=template, second_answer="|next"),
            start_inputs={"items": [1]},
            workers=1,
        )
        engine.runtime_state.variable_pool.add(["sys", "doc"], _make_file())
        raw = list(engine.run())
    assert isinstance(raw[-1], GraphRunSucceededEvent)
    signer.resolve_file_url.reset_mock()
    signer.resolve_file_url.side_effect = RuntimeError("signer unavailable")
    output = list(
        filter_engine_events(
            _make_replay_events(raw, completion_source="commit", legacy=True),
            filters=[ResponseStreamFilter()],
            context=EngineEventFilterContext.from_engine(engine),
        )
    )
    assert _join_stream_text(output) == "(" + "".join(urls) + ")|nextdone"
    assert output[-1] is raw[-1]
    signer.resolve_file_url.assert_not_called()


def test_legacy_files_write_keeps_pending_answer() -> None:
    engine = loads(
        _make_body_dsl(answer="({{#start.absent#}})", second_answer="|next"),
        start_inputs={"items": [1]},
    )
    raw = list(engine.run())
    recorded: list[EngineEvent] = []
    for event in _make_replay_events(raw, completion_source="commit", legacy=True):
        recorded.append(event)
        if isinstance(event, FrameVariablesUpdatedEvent):
            recorded.extend(
                event.model_copy(update={"variables": (value,)})
                for value in event.variables
                if tuple(value.selector) == ("answer", "files")
            )
    output = list(
        filter_engine_events(
            recorded,
            filters=[ResponseStreamFilter()],
            context=EngineEventFilterContext.from_engine(engine),
        )
    )
    assert _join_stream_text(output) == "()|nextdone"
    assert output[-1] is raw[-1]


@pytest.mark.parametrize(
    ("answer", "error_handled", "expected_text"),
    [("false", True, "false"), ("", True, ""), (None, True, ""), ("", False, "!")],
    ids=["default-text", "empty-default", "missing-default", "ordinary-empty"],
)
def test_resume_preserves_default_without_storing_text_twice(
    answer: str | None, error_handled: bool, expected_text: str
) -> None:
    context = EngineEventFilterContext.from_engine(
        loads(_make_body_dsl(answer="{{#source.output#}}!"))
    )
    response, start = _make_filter_and_start(context=context)
    assert not _select_stream_chunks(response.on_event(start))
    variables = (
        _make_variable_commit(answer, selector=("answer", "answer")).variables
        if answer is not None
        else ()
    )
    if error_handled:
        variables += _make_variable_commit(
            "Error", selector=("answer", "error_type")
        ).variables
        variables += _make_variable_commit(
            "failed", selector=("answer", "error_message")
        ).variables
    else:
        variables += (
            ArrayFileVariable(name="files", selector=["answer", "files"], value=[]),
        )
    event = FrameVariablesUpdatedEvent(frame_id=start.frame_id, variables=variables)
    assert not _select_stream_chunks(response.on_event(event))

    saved = response.dumps()
    snapshot = json.loads(saved)
    active = snapshot["frames"][start.frame_id]["active_session"]
    if answer is not None:
        assert list(active.values()).count(answer) == 1
    assert active.get("default_pending") is error_handled

    # An earlier v4 writer stored the default as an optional string.
    active.pop("answer_text", None)
    active.pop("default_pending", None)
    active["committed_answer"] = answer
    active["pending_default"] = (answer or "") if error_handled else None
    checkpoints = [saved, json.dumps(snapshot)]
    if error_handled and answer:
        del active["committed_answer"]
        checkpoints.append(json.dumps(snapshot))
    elif not error_handled:
        for key in ("committed_answer", "segment_ends", "pending_default"):
            active.pop(key)
        checkpoints.append(json.dumps(snapshot))
    for checkpoint in checkpoints:
        restored = ResponseStreamFilter()
        restored.loads(checkpoint)
        restored.initialize(context)
        finished = FrameFinishedEvent(frame_id=start.frame_id, outcome="succeeded")
        chunks = _select_stream_chunks(restored.on_event(finished))
        assert _join_stream_text(chunks) == expected_text
        assert chunks
        assert [chunk for chunk in chunks if chunk.is_final] == [chunks[-1]]


@pytest.mark.parametrize(
    ("fields", "error"),
    [
        ({"committed_answer": "text", "pending_default": 5}, "pending_default"),
        ({"pending_default": "[x]", "segment_ends": [1, 2, 3]}, "segment ends"),
    ],
    ids=["non-text-default", "offsets-without-answer"],
)
def test_v4_rejects_invalid_legacy_answer_fields(
    fields: dict[str, object], error: str
) -> None:
    response, start = _make_filter_and_start()
    list(response.on_event(start))
    snapshot = json.loads(response.dumps())
    active = snapshot["frames"][start.frame_id]["active_session"]
    active.pop("answer_text", None)
    active.pop("default_pending", None)
    active.pop("committed_answer", None)
    active.update(fields)

    with pytest.raises(ValueError, match=error):
        response.loads(json.dumps(snapshot))
