from collections.abc import Callable, Generator

from pydantic import ValidationError

from graphon.engine_events import NodeEvent, NodeRunSucceededEvent
from graphon.enums import WorkflowNodeExecutionStatus
from graphon.node_events import (
    BranchSelectedEvent,
    NodeEventPayload,
    NodeRunResult,
    StreamCompletedEvent,
)
from graphon.nodes.container_effects import ContainerAwaitRequest

type _RunEvent = NodeEventPayload | NodeEvent | ContainerAwaitRequest
type _Run = Callable[[], NodeRunResult | Generator[_RunEvent]]


def invoke_with_recovery(
    run: _Run,
    *,
    exception_type: type[Exception],
    recovery_exit_id: str,
    success_exit_id: str = "",
) -> Generator[_RunEvent]:
    """Wrap one bound Node._run and carry direct results in StreamCompletedEvent."""
    recovery = BranchSelectedEvent(exit_id=recovery_exit_id)
    events = _invoke(run)
    selected = False
    succeeded = False

    while True:
        # Only advancing the invocation is protected. A consumer can throw at yield.
        try:
            event = next(events)
        except StopIteration:
            break
        except exception_type as error:
            if selected or isinstance(error, ValidationError):
                raise
            yield recovery
            return

        if isinstance(event, NodeRunResult):
            event = StreamCompletedEvent(node_run_result=event)
        if isinstance(event, (StreamCompletedEvent, NodeRunSucceededEvent)):
            result = event.node_run_result
            # A default handle is present even on plain results.
            selects_exit = "edge_source_handle" in result.model_fields_set
            succeeded = result.status == WorkflowNodeExecutionStatus.SUCCEEDED
        else:
            selects_exit = isinstance(event, BranchSelectedEvent)

        if selects_exit:
            if selected:
                msg = "A node invocation cannot make a second branch selection"
                raise ValueError(msg)
            selected = True
        yield event

    if success_exit_id and succeeded and not selected:
        yield BranchSelectedEvent(exit_id=success_exit_id)


def _invoke(run: _Run) -> Generator[NodeRunResult | _RunEvent]:
    result = run()
    if isinstance(result, NodeRunResult):
        yield result
    else:
        yield from result
