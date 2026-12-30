from collections.abc import Generator
from typing import override

import pytest
from pydantic import ValidationError

from graphon import nodes
from graphon.entities.base_node_data import BaseNodeData
from graphon.enums import WorkflowNodeExecutionStatus
from graphon.node_events import (
    BranchSelectedEvent,
    NodeEventPayload,
    NodeRunResult,
    PauseRequestedEvent,
    StreamChunkEvent,
    StreamCompletedEvent,
)
from graphon.nodes.base.node import Node
from graphon.nodes.human_input.entities import (
    Completed,
    HITLDecision,
    HumanInputNodeData,
    PauseRequested,
)
from graphon.nodes.human_input.human_input_node import HumanInputNode
from graphon.runtime import RuntimeState
from tests.helpers import build_init_params, build_variable_pool


class _ContactNode(Node[BaseNodeData]):
    node_type = "test-contact"

    @classmethod
    @override
    def version(cls) -> str:
        return "1"

    @override
    def _run(self) -> NodeRunResult | Generator[NodeEventPayload]:
        if self.get_run_context_value("stream"):
            return self._stream_contact()
        return self._lookup()

    def _lookup(self) -> NodeRunResult:
        email = self.run_context["email"]
        if not email:
            return NodeRunResult(
                status=WorkflowNodeExecutionStatus.FAILED, error="No email"
            )
        return NodeRunResult(
            status=WorkflowNodeExecutionStatus.SUCCEEDED, outputs={"email": email}
        )

    def _stream_contact(self) -> Generator[NodeEventPayload]:
        yield StreamChunkEvent(selector=[self.id, "email"], chunk="Contact: ")
        for team in self.run_context.get("teams", ()):
            yield BranchSelectedEvent(exit_id=team)
        yield StreamCompletedEvent(node_run_result=self._lookup())


def _build_contact_node(**fields: object) -> _ContactNode:
    return _ContactNode(
        node_id="contact",
        data=BaseNodeData(type=_ContactNode.node_type),
        init_params=build_init_params(run_context=fields),
        runtime_state=RuntimeState(
            workflow_id="workflow", variable_pool=build_variable_pool(), start_at=1
        ),
    )


def _run_with_both_exits(node: Node) -> Generator[object]:
    return nodes.invoke_with_recovery(
        node._run,
        exception_type=KeyError,
        recovery_exit_id="review",
        success_exit_id="send",
    )


@pytest.mark.parametrize("stream", [False, True])
def test_only_the_configured_lookup_error_selects_recovery(*, stream: bool) -> None:
    node = _build_contact_node(stream=stream)
    events = _run_with_both_exits(node)
    if stream:
        assert next(events) == StreamChunkEvent(
            selector=["contact", "email"], chunk="Contact: "
        )
    assert list(events) == [BranchSelectedEvent(exit_id="review")]

    with pytest.raises(KeyError, match="email"):
        list(
            nodes.invoke_with_recovery(
                node._run, exception_type=TimeoutError, recovery_exit_id="review"
            )
        )


@pytest.mark.parametrize("stream", [False, True])
def test_success_keeps_the_result_and_only_selects_an_explicit_exit(
    *, stream: bool
) -> None:
    node = _build_contact_node(stream=stream, email="person@example.org")
    events = list(
        nodes.invoke_with_recovery(
            node._run, exception_type=KeyError, recovery_exit_id="review"
        )
    )
    assert not any(isinstance(event, BranchSelectedEvent) for event in events)
    [completed] = [event for event in events if isinstance(event, StreamCompletedEvent)]
    assert completed.node_run_result.status == WorkflowNodeExecutionStatus.SUCCEEDED
    assert completed.node_run_result.outputs == {"email": "person@example.org"}
    if stream:
        assert events == [
            StreamChunkEvent(selector=["contact", "email"], chunk="Contact: "),
            completed,
        ]

    events_with_success_exit = list(_run_with_both_exits(node))
    assert [
        event.exit_id
        for event in events_with_success_exit
        if isinstance(event, BranchSelectedEvent)
    ] == ["send"]
    assert [
        event
        for event in events_with_success_exit
        if not isinstance(event, BranchSelectedEvent)
    ] == events


def test_native_selection_takes_precedence_over_success() -> None:
    node = _build_contact_node(
        stream=True, teams=["support"], email="person@example.org"
    )
    events = list(_run_with_both_exits(node))
    assert [
        event.exit_id for event in events if isinstance(event, BranchSelectedEvent)
    ] == ["support"]
    [completed] = [event for event in events if isinstance(event, StreamCompletedEvent)]
    assert completed.node_run_result.outputs == {"email": "person@example.org"}


def test_lookup_error_after_a_native_selection_stays_visible() -> None:
    events = _run_with_both_exits(_build_contact_node(stream=True, teams=["support"]))
    assert isinstance(next(events), StreamChunkEvent)
    assert next(events) == BranchSelectedEvent(exit_id="support")
    with pytest.raises(KeyError, match="email"):
        next(events)


def test_two_native_selections_are_invalid_even_when_handling_value_errors() -> None:
    node = _build_contact_node(
        stream=True, teams=["support", "sales"], email="person@example.org"
    )
    events = nodes.invoke_with_recovery(
        node._run, exception_type=ValueError, recovery_exit_id="review"
    )
    assert isinstance(next(events), StreamChunkEvent)
    assert next(events) == BranchSelectedEvent(exit_id="support")
    with pytest.raises(ValueError, match="selection"):
        next(events)


def test_invalid_native_exit_is_not_a_recoverable_value_error() -> None:
    node = _build_contact_node(stream=True, teams=[""])
    with pytest.raises(ValidationError, match="exit_id"):
        list(
            nodes.invoke_with_recovery(
                node._run, exception_type=ValueError, recovery_exit_id="review"
            )
        )


def test_consumer_error_is_not_a_lookup_failure() -> None:
    node = _build_contact_node(stream=True, email="person@example.org")
    events = nodes.invoke_with_recovery(
        node._run, exception_type=KeyError, recovery_exit_id="review"
    )
    assert isinstance(next(events), StreamChunkEvent)
    with pytest.raises(KeyError, match="recipient"):
        events.throw(KeyError("recipient"))


@pytest.mark.parametrize("stream", [False, True])
def test_failed_result_does_not_select_an_exit(*, stream: bool) -> None:
    node = _build_contact_node(stream=stream, email="")
    events = list(_run_with_both_exits(node))
    assert not any(isinstance(event, BranchSelectedEvent) for event in events)
    [completed] = [event for event in events if isinstance(event, StreamCompletedEvent)]
    assert completed.node_run_result.status == WorkflowNodeExecutionStatus.FAILED
    assert completed.node_run_result.error == "No email"


def _build_human_input_node(decision: HITLDecision) -> HumanInputNode:
    return HumanInputNode(
        node_id="approve",
        data=HumanInputNodeData(),
        init_params=build_init_params(run_context={"workflow_execution_id": "run"}),
        runtime_state=RuntimeState(
            workflow_id="workflow", variable_pool=build_variable_pool(), start_at=1
        ),
        hitl_callback=lambda _: decision,
    )


def test_pause_does_not_select_an_exit() -> None:
    node = _build_human_input_node(PauseRequested(session_id="session"))
    [event] = _run_with_both_exits(node)
    assert isinstance(event, PauseRequestedEvent)


def test_human_input_keeps_its_selected_handle_without_a_second_choice() -> None:
    node = _build_human_input_node(
        Completed(selected_handle="approve", inputs={}, outputs={})
    )
    events = list(_run_with_both_exits(node))
    assert [event for event in events if isinstance(event, BranchSelectedEvent)] == []
    [completed] = [event for event in events if isinstance(event, StreamCompletedEvent)]
    assert completed.node_run_result.edge_source_handle == "approve"


@pytest.mark.parametrize("branch_event_first", [True, False])
def test_branch_event_and_selected_handle_cannot_both_choose_an_exit(
    *, branch_event_first: bool
) -> None:
    node = _build_human_input_node(
        Completed(selected_handle="inventory", inputs={}, outputs={})
    )
    branch_event = BranchSelectedEvent(exit_id="sales")

    def run() -> Generator[NodeEventPayload]:
        if branch_event_first:
            yield branch_event
        yield from node._run()
        if not branch_event_first:
            yield branch_event

    events = nodes.invoke_with_recovery(
        run,
        exception_type=ValueError,
        recovery_exit_id="recover",
        success_exit_id="success",
    )
    first = next(events)
    if branch_event_first:
        assert first == branch_event
    else:
        assert isinstance(first, StreamCompletedEvent)
        assert first.node_run_result.edge_source_handle == "inventory"
    with pytest.raises(ValueError, match="second branch selection"):
        next(events)
