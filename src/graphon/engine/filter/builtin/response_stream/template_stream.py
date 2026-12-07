"""Assembly shared by ResponseStreamFilter's root and child frame sessions.

Frame sessions choose which template drains into the filter's response output.
Legacy root cursors remain snapshot-compatible; child occurrences read their own
source execution and attempt without consuming another response's text.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import cached_property
from uuid import uuid4

from graphon.engine_events.base import NodeEvent
from graphon.engine_events.node import NodeRunRetryEvent, NodeRunStreamChunkEvent
from graphon.enums import BuiltinNodeTypes, NodeState
from graphon.file.enums import FileAttribute, FileType
from graphon.nodes.base.template import Template, TextSegment, VariableSegment
from graphon.runtime.execution import ROOT_FRAME_ID
from graphon.runtime.runtime_state import GraphProtocol, NodeProtocol
from graphon.runtime.runtime_state_protocol import ReadOnlyVariablePool
from graphon.variables.segments import ArrayFileSegment, FileSegment, Segment

from .snapshot import Selector, StreamBufferState, StreamPositionState


def _get_value_without_resolving_file_url(
    variable_pool: ReadOnlyVariablePool, selector: Sequence[str]
) -> Segment | None:
    value = variable_pool.get(selector[:2])
    if selector[2:] and not (
        isinstance(value, FileSegment) and selector[2] == FileAttribute.URL
    ):
        return variable_pool.get(selector)
    return value


@dataclass
class _SourceStream:
    events: list[NodeRunStreamChunkEvent] = field(default_factory=list)
    closed: bool = False


@dataclass
class _ResponseSession:
    """Streaming cursor for one response node template."""

    node_id: str
    template: Template
    index: int = 0
    segment_streams: dict[int, _SourceStream] = field(default_factory=dict)
    segment_positions: dict[int, int] = field(default_factory=dict)
    emitted: bool = False

    @classmethod
    def from_node(cls, node: NodeProtocol) -> _ResponseSession:
        get_streaming_template = getattr(node, "get_streaming_template", None)
        if not callable(get_streaming_template):
            msg = (
                "Response streaming requires get_streaming_template() on response nodes"
            )
            raise TypeError(msg)
        return cls(node_id=node.id, template=get_streaming_template())

    def is_complete(self) -> bool:
        return self.index >= len(self.template.segments)

    def has_missing_or_file_value(self, variable_pool: ReadOnlyVariablePool) -> bool:
        for segment in self.template.segments:
            if isinstance(segment, VariableSegment):
                value = _get_value_without_resolving_file_url(
                    variable_pool, segment.selector
                )
                if value is None or isinstance(value, (FileSegment, ArrayFileSegment)):
                    return True
        return False

    def find_remaining_answer(
        self, answer: str, variable_pool: ReadOnlyVariablePool, *, error_handled: bool
    ) -> str | None:
        streamed_parts: list[str] = []
        committed_parts: list[str] = []
        first_part_after_file = 0
        link_ending = ""
        first_unread_index = self.index
        if self.segment_positions.get(first_unread_index):
            first_unread_index += 1
        for index, segment in enumerate(self.template.segments[:first_unread_index]):
            position = self.segment_positions.get(index, 0)
            if isinstance(segment, TextSegment):
                streamed_parts.append(segment.text)
                committed_parts.append(segment.text)
                continue
            source = self.segment_streams.get(index)
            text = (
                "".join(event.chunk for event in source.events[:position])
                if source
                else ""
            )
            streamed_parts.append(text)
            if error_handled:
                continue
            value = _get_value_without_resolving_file_url(
                variable_pool, segment.selector
            )
            if isinstance(value, (FileSegment, ArrayFileSegment)):
                committed_parts.append(text)
                first_part_after_file = len(committed_parts)
                link_ending = (
                    ")" if not segment.selector[2:] and text.endswith(")") else ""
                )
            elif value is not None:
                committed_parts.append(value.markdown)
        # A producer's live tokens can differ from the value rendered by Answer.
        committed_prefix = "".join(committed_parts)
        if not error_handled and answer.startswith(committed_prefix):
            return answer[len(committed_prefix) :]
        streamed_prefix = "".join(streamed_parts)
        if error_handled:
            return (
                ""
                if streamed_prefix.startswith(answer)
                else answer.removeprefix(streamed_prefix)
            )
        # A freshly signed file can change both the text and the length of the prefix.
        # Locate the cursor using the adjacent template text that the node rendered.
        text_before_cursor = link_ending + "".join(
            committed_parts[first_part_after_file:]
        )
        return self._find_suffix_from_unread_segments(
            answer,
            variable_pool,
            first_unread_index=first_unread_index,
            text_before_cursor=text_before_cursor,
            committed_prefix=committed_prefix,
        )

    def _find_suffix_from_unread_segments(
        self,
        answer: str,
        variable_pool: ReadOnlyVariablePool,
        *,
        first_unread_index: int,
        text_before_cursor: str,
        committed_prefix: str,
    ) -> str | None:
        following_parts: list[str] = []
        next_link_prefix = ""
        for segment in self.template.segments[first_unread_index:]:
            if isinstance(segment, TextSegment):
                following_parts.append(segment.text)
                continue
            value = _get_value_without_resolving_file_url(
                variable_pool, segment.selector
            )
            if isinstance(value, (FileSegment, ArrayFileSegment)):
                if isinstance(value, ArrayFileSegment) and not value.value:
                    continue
                file = (
                    value.value[0]
                    if isinstance(value, ArrayFileSegment)
                    else value.value
                )
                if not segment.selector[2:] and file.filename:
                    next_link_prefix = f"[{file.filename}]("
                    if file.type == FileType.IMAGE:
                        next_link_prefix = "!" + next_link_prefix
                break
            if value is not None:
                following_parts.append(value.markdown)
        else:
            suffix = "".join(following_parts)
            return suffix if answer.endswith(suffix) else None
        return self._find_suffix_by_adjacent_text(
            answer,
            committed_prefix,
            text_before_cursor,
            "".join(following_parts),
            next_link_prefix,
        )

    @staticmethod
    def _find_suffix_by_adjacent_text(
        answer: str,
        committed_prefix: str,
        text_before_cursor: str,
        text_after_cursor: str,
        next_link_prefix: str,
    ) -> str | None:
        search_text = text_before_cursor + text_after_cursor + next_link_prefix
        if search_text:
            expected_start = len(committed_prefix) - len(text_before_cursor)
            if answer.startswith(search_text, expected_start):
                return answer[len(committed_prefix) :]
            match_start = answer.find(search_text)
            if next_link_prefix:
                # Re-signing preserves the order of repeated file links.
                for _ in range(
                    (committed_prefix + text_after_cursor).count(search_text)
                ):
                    if match_start < 0:
                        return None
                    match_start = answer.find(
                        search_text, match_start + len(search_text)
                    )
            if match_start >= 0 and (
                next_link_prefix or answer.find(search_text, match_start + 1) < 0
            ):
                return answer[match_start + len(text_before_cursor) :]
        return None

    @cached_property
    def repeated_selectors(self) -> set[Selector]:
        selector_counts = Counter(
            tuple(segment.selector)
            for segment in self.template.segments
            if isinstance(segment, VariableSegment)
        )
        return {selector for selector, count in selector_counts.items() if count > 1}


@dataclass
class _StreamBuffers:
    """Buffered stream chunks plus per-selector read cursors."""

    events: dict[Selector, list[NodeRunStreamChunkEvent]] = field(default_factory=dict)
    positions: dict[Selector, int] = field(default_factory=dict)
    closed_selectors: set[Selector] = field(default_factory=set)

    @classmethod
    def from_state(
        cls,
        *,
        buffers: Sequence[StreamBufferState],
        positions: Sequence[StreamPositionState],
        closed_selectors: Sequence[Selector],
    ) -> _StreamBuffers:
        stream_buffers = cls(
            events={
                tuple(buffer.selector): [
                    event.model_copy(deep=True) for event in buffer.events
                ]
                for buffer in buffers
            },
            positions={
                tuple(position.selector): position.position for position in positions
            },
            closed_selectors={tuple(selector) for selector in closed_selectors},
        )
        for selector in stream_buffers.events:
            stream_buffers.positions.setdefault(selector, 0)
        return stream_buffers

    def append(
        self,
        selector: Sequence[str],
        event: NodeRunStreamChunkEvent,
    ) -> None:
        key = tuple(selector)
        if key in self.closed_selectors:
            msg = f"Stream {'.'.join(selector)} is already closed"
            raise ValueError(msg)

        if key not in self.events:
            self.events[key] = []
            self.positions[key] = 0

        self.events[key].append(event)

    def pop(
        self,
        selector: Sequence[str],
    ) -> NodeRunStreamChunkEvent | None:
        key = tuple(selector)
        if key not in self.events:
            return None

        position = self.positions.get(key, 0)
        buffer = self.events[key]
        if position >= len(buffer):
            return None

        event = buffer[position]
        self.positions[key] = position + 1
        return event

    def has_unread(self, selector: Sequence[str]) -> bool:
        key = tuple(selector)
        if key not in self.events:
            return False

        position = self.positions.get(key, 0)
        return position < len(self.events[key])

    def has_events(self, selector: Sequence[str]) -> bool:
        return tuple(selector) in self.events

    def close(self, selector: Sequence[str]) -> None:
        self.closed_selectors.add(tuple(selector))

    def is_closed(self, selector: Sequence[str]) -> bool:
        return tuple(selector) in self.closed_selectors

    def dump_buffers(self) -> list[StreamBufferState]:
        return [
            StreamBufferState(
                selector=selector,
                events=[event.model_copy(deep=True) for event in events],
            )
            for selector, events in sorted(self.events.items())
        ]

    def dump_positions(self) -> list[StreamPositionState]:
        return [
            StreamPositionState(selector=selector, position=position)
            for selector, position in sorted(self.positions.items())
        ]

    def dump_closed_selectors(self) -> list[Selector]:
        return sorted(self.closed_selectors)


@dataclass
class _TemplateStream:
    """Source buffers and identities used to drain response templates."""

    stream_buffers: _StreamBuffers = field(default_factory=_StreamBuffers)
    node_execution_ids: dict[str, str] = field(default_factory=dict)
    frame_id: str = ROOT_FRAME_ID
    container_id: str = ""
    skipped_node_ids: set[str] | None = None
    source_streams: dict[tuple[str, int, Selector], _SourceStream] = field(
        default_factory=dict
    )
    latest_streams: dict[Selector, _SourceStream] = field(default_factory=dict)
    finished_node_ids: set[str] = field(default_factory=set)
    frame_finished: bool = False

    def append(self, event: NodeRunStreamChunkEvent) -> None:
        if self.frame_id == ROOT_FRAME_ID:
            self.stream_buffers.append(event.selector, event)
            if event.is_final:
                self.stream_buffers.close(event.selector)
            return
        selector = tuple(event.selector)
        key = (event.id, event.retry_index, selector)
        if key not in self.source_streams:
            self.source_streams[key] = _SourceStream()
            self.latest_streams[selector] = self.source_streams[key]
        source = self.source_streams[key]
        if not source.closed:
            source.events.append(event)
            source.closed = event.is_final

    def forget_replaced_streams(self, selector: Sequence[str]) -> None:
        # Existing occurrences stay pinned; later occurrences see the replacement.
        for key in list(self.latest_streams):
            if key[:2] == tuple(selector):
                del self.latest_streams[key]

    def close_previous_attempts(self, event: NodeRunRetryEvent) -> None:
        for (execution_id, attempt, selector), source in self.source_streams.items():
            if execution_id == event.id and attempt < event.retry_index:
                source.closed = True
                if self.latest_streams.get(selector) is source:
                    del self.latest_streams[selector]

    def finish_source(self, event: NodeEvent) -> None:
        self.finished_node_ids.add(event.node_id)
        for (execution_id, attempt, _), source in self.source_streams.items():
            if execution_id == event.id and attempt == event.retry_index:
                source.closed = True

    def finish_frame(self) -> None:
        self.frame_finished = True
        for source in self.source_streams.values():
            source.closed = True

    def clear(self) -> None:
        self.stream_buffers = _StreamBuffers()
        self.source_streams.clear()
        self.latest_streams.clear()

    def is_skipped(self, node_id: str, *, graph: GraphProtocol) -> bool:
        if self.skipped_node_ids is not None:
            return node_id in self.skipped_node_ids
        node = graph.nodes.get(node_id)
        return bool(node and node.state == NodeState.SKIPPED)

    def finish_response(
        self, session: _ResponseSession, *, graph: GraphProtocol
    ) -> list[NodeRunStreamChunkEvent]:
        if (
            self.frame_id == ROOT_FRAME_ID
            or graph.nodes[session.node_id].node_type != BuiltinNodeTypes.ANSWER
        ):
            return []
        return [
            self._create_stream_chunk_event(
                session.node_id,
                self._get_or_create_execution_id(session.node_id),
                [session.node_id, "answer"],
                "",
                True,
                graph=graph,
            )
        ]

    def flush(
        self,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
        variable_pool: ReadOnlyVariablePool,
    ) -> list[NodeRunStreamChunkEvent]:
        events: list[NodeRunStreamChunkEvent] = []
        while session.index < len(session.template.segments):
            segment = session.template.segments[session.index]

            if isinstance(segment, VariableSegment):
                source_selector_prefix = segment.selector[0] if segment.selector else ""
                if self.is_skipped(source_selector_prefix, graph=graph):
                    session.index += 1
                    continue

                read_chunks = (
                    self._read_root_variable_chunks
                    if self.frame_id == ROOT_FRAME_ID
                    else self._read_child_variable_chunks
                )
                segment_events, is_complete = read_chunks(
                    segment, session, graph=graph, variable_pool=variable_pool
                )
                events.extend(segment_events)

                if is_complete:
                    session.index += 1
                else:
                    break
            else:
                events.extend(
                    self._create_response_text_chunks(
                        segment.text, session, graph=graph
                    )
                )
                session.index += 1

        if (
            self.frame_id != ROOT_FRAME_ID
            and graph.nodes[session.node_id].node_type == BuiltinNodeTypes.ANSWER
        ):
            return [event for event in events if event.chunk]
        return events

    def _get_or_create_execution_id(self, node_id: str) -> str:
        if node_id not in self.node_execution_ids:
            self.node_execution_ids[node_id] = str(uuid4())
        return self.node_execution_ids[node_id]

    def _create_stream_chunk_event(
        self,
        node_id: str,
        execution_id: str,
        selector: Sequence[str],
        chunk: str,
        is_final: bool = False,
        *,
        graph: GraphProtocol,
    ) -> NodeRunStreamChunkEvent:
        node = graph.nodes[node_id]
        return NodeRunStreamChunkEvent(
            id=execution_id,
            frame_id=self.frame_id,
            container_id=self.container_id,
            node_id=node.id,
            node_type=node.node_type,
            selector=list(selector),
            chunk=chunk,
            is_final=is_final,
        )

    def _read_child_variable_chunks(
        self,
        segment: VariableSegment,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
        variable_pool: ReadOnlyVariablePool,
    ) -> tuple[list[NodeRunStreamChunkEvent], bool]:
        source = session.segment_streams.get(session.index)
        if source is None:
            source = self.latest_streams.get(tuple(segment.selector))
            if source is not None:
                session.segment_streams[session.index] = source
        if source is not None:
            position = session.segment_positions.get(session.index, 0)
            events = [
                self._create_child_response_chunk(event, session, graph=graph)
                for event in source.events[position:]
            ]
            session.segment_positions[session.index] = len(source.events)
            return events, source.closed or session.node_id in self.finished_node_ids
        value = _get_value_without_resolving_file_url(variable_pool, segment.selector)
        if value is not None:
            if isinstance(value, (FileSegment, ArrayFileSegment)):
                text = self._render_file_reference(
                    value, segment, session, graph=graph, variable_pool=variable_pool
                )
                if text is None:
                    return [], False
            else:
                text = value.markdown
            node_id = (
                segment.selector[0]
                if segment.selector[0] in graph.nodes
                else session.node_id
            )
            event = self._create_stream_chunk_event(
                node_id,
                self._get_or_create_execution_id(node_id),
                segment.selector,
                text,
                session.index == len(session.template.segments) - 1,
                graph=graph,
            )
            # Rebuilding a hidden retry must preserve other already-read values.
            session.segment_streams[session.index] = _SourceStream(
                events=[event], closed=True
            )
            session.segment_positions[session.index] = 1
            return [
                self._create_child_response_chunk(event, session, graph=graph)
            ], True
        # A completed response cannot acquire a missing value later, including
        # an outer source that was skipped outside this frame's graph.
        source_node_id = segment.selector[0] if segment.selector else ""
        return [], (
            session.node_id in self.finished_node_ids
            or source_node_id in self.finished_node_ids
            or (self.frame_finished and source_node_id in graph.nodes)
        )

    def _render_file_reference(
        self,
        value: FileSegment | ArrayFileSegment,
        segment: VariableSegment,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
        variable_pool: ReadOnlyVariablePool,
    ) -> str | None:
        if self._should_defer_file_rendering(
            session, graph=graph, variable_pool=variable_pool
        ):
            return None
        try:
            file_value = (
                variable_pool.get(segment.selector) if segment.selector[2:] else value
            )
            text = file_value.markdown if file_value is not None else ""
        except (OSError, ValueError):
            if graph.nodes[session.node_id].node_type != BuiltinNodeTypes.ANSWER:
                raise
            # Wait for the node's rendered answer or handled failure.
            session.segment_streams[session.index] = _SourceStream()
            return None
        return text

    def _should_defer_file_rendering(
        self,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
        variable_pool: ReadOnlyVariablePool,
    ) -> bool:
        if (
            session.node_id in self.finished_node_ids
            or graph.nodes[session.node_id].node_type != BuiltinNodeTypes.ANSWER
        ):
            return False
        has_missing_value = False
        for index, segment in enumerate(session.template.segments):
            if not isinstance(segment, VariableSegment) or not segment.selector:
                continue
            source_node_id = segment.selector[0]
            if (
                index > session.index
                and source_node_id in graph.nodes
                and (
                    source_node_id not in self.finished_node_ids
                    or tuple(segment.selector) in self.latest_streams
                )
            ):
                # Rendering the file now lets the following producer stream live.
                return False
            if (
                index not in session.segment_streams
                and tuple(segment.selector) not in self.latest_streams
                and _get_value_without_resolving_file_url(
                    variable_pool, segment.selector
                )
                is None
            ):
                has_missing_value = True
        return has_missing_value

    def _create_child_response_chunk(
        self,
        event: NodeRunStreamChunkEvent,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
    ) -> NodeRunStreamChunkEvent:
        if graph.nodes[session.node_id].node_type != BuiltinNodeTypes.ANSWER:
            return event
        return self._create_stream_chunk_event(
            session.node_id,
            self._get_or_create_execution_id(session.node_id),
            [session.node_id, "answer"],
            event.chunk,
            graph=graph,
        )

    def _read_root_variable_chunks(
        self,
        segment: VariableSegment,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
        variable_pool: ReadOnlyVariablePool,
    ) -> tuple[list[NodeRunStreamChunkEvent], bool]:
        events: list[NodeRunStreamChunkEvent] = []
        source_selector_prefix = segment.selector[0] if segment.selector else ""
        is_complete = False

        is_non_node_selector = source_selector_prefix not in graph.nodes
        if is_non_node_selector:
            output_node_id = session.node_id
        else:
            output_node_id = source_selector_prefix
        execution_id = self._get_or_create_execution_id(output_node_id)
        selector = tuple(segment.selector)

        while self.stream_buffers.has_unread(selector):
            event = self.stream_buffers.pop(selector)
            if event is None:
                continue

            if is_non_node_selector:
                response_node = graph.nodes[session.node_id]
                events.append(
                    NodeRunStreamChunkEvent(
                        id=execution_id,
                        node_id=response_node.id,
                        node_type=response_node.node_type,
                        container_id=event.container_id,
                        selector=list(event.selector),
                        chunk=event.chunk,
                        is_final=event.is_final,
                    )
                )
            else:
                events.append(event)

        buffered_events = self.stream_buffers.events.get(selector)
        if self.stream_buffers.is_closed(selector):
            if (
                not events
                and buffered_events
                and selector in session.repeated_selectors
            ):
                text = "".join(event.chunk for event in buffered_events)
                events = self._create_response_text_chunks(text, session, graph=graph)
            is_complete = True
        elif buffered_events is None and (value := variable_pool.get(segment.selector)):
            is_last_segment = session.index == len(session.template.segments) - 1
            events.append(
                self._create_stream_chunk_event(
                    node_id=output_node_id,
                    execution_id=execution_id,
                    selector=segment.selector,
                    chunk=value.markdown,
                    is_final=is_last_segment,
                    graph=graph,
                ),
            )
            is_complete = True

        return events, is_complete

    def _create_response_text_chunks(
        self,
        text: str,
        session: _ResponseSession,
        *,
        graph: GraphProtocol,
    ) -> list[NodeRunStreamChunkEvent]:
        current_response_node = graph.nodes[session.node_id]
        execution_id = self._get_or_create_execution_id(current_response_node.id)
        is_last_segment = session.index == len(session.template.segments) - 1
        if (
            self.frame_id != ROOT_FRAME_ID
            and current_response_node.node_type == BuiltinNodeTypes.ANSWER
        ):
            is_last_segment = False
        return [
            self._create_stream_chunk_event(
                node_id=current_response_node.id,
                execution_id=execution_id,
                selector=self._get_text_segment_selector(current_response_node),
                chunk=text,
                is_final=is_last_segment,
                graph=graph,
            )
        ]

    def _get_text_segment_selector(self, response_node: NodeProtocol) -> Sequence[str]:
        get_streaming_text_selector = getattr(
            response_node,
            "get_streaming_text_selector",
            None,
        )
        if callable(get_streaming_text_selector):
            selector = get_streaming_text_selector()
            return [str(part) for part in selector]
        return [response_node.id, "answer"]
