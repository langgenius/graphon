import pytest

from graphon.enums import WorkflowNodeExecutionStatus
from graphon.graph import Point
from graphon.runtime.execution import GraphExecution
from graphon.runtime.ready_queue import StartTask


def test_branch_commit_keeps_the_source_and_all_its_work_together() -> None:
    execution = GraphExecution(workflow_id="batch")
    source = Point("route", "false")
    node_execution = execution.get_or_create_node_execution(
        frame_id="item", node_id=source.node_id
    )
    flag = StartTask(frame_id="item", node_id="flag")
    alert = StartTask(frame_id="item", node_id="alert")
    tasks = [flag, alert]

    execution.commit_node_attempt(
        frame_id="item",
        node_id=source.node_id,
        retry_index=0,
        status=WorkflowNodeExecutionStatus.SUCCEEDED,
        exit_id=source.exit_id,
        pending_work=tasks,
    )
    tasks.clear()
    with pytest.raises(ValueError, match="already"):
        execution.commit_node_attempt(
            frame_id="item",
            node_id=source.node_id,
            retry_index=0,
            status=WorkflowNodeExecutionStatus.SUCCEEDED,
            exit_id="other",
            pending_work=(),
        )

    (attempt,) = execution.node_attempts
    assert attempt.execution_id == node_execution.execution_id
    assert attempt.frame_id == "item"
    assert Point(attempt.node_id, attempt.exit_id) == source
    assert attempt.pending_work == (flag, alert)


def test_unconnected_exit_belongs_to_one_attempt_in_one_frame() -> None:
    execution = GraphExecution(workflow_id="batch")
    first = execution.get_or_create_node_execution(frame_id="first", node_id="route")
    second = execution.get_or_create_node_execution(frame_id="second", node_id="route")

    execution.commit_node_attempt(
        frame_id="first",
        node_id="route",
        retry_index=0,
        status=WorkflowNodeExecutionStatus.FAILED,
    )
    first.increment_retry()
    execution.commit_node_attempt(
        frame_id="first",
        node_id="route",
        retry_index=1,
        status=WorkflowNodeExecutionStatus.SUCCEEDED,
        exit_id="fail-branch",
        pending_work=(),
    )
    execution.commit_node_attempt(
        frame_id="second",
        node_id="route",
        retry_index=0,
        status=WorkflowNodeExecutionStatus.SUCCEEDED,
    )

    failed, stopped, plain = execution.node_attempts
    assert failed.status == WorkflowNodeExecutionStatus.FAILED
    assert (failed.exit_id, failed.pending_work) == ("", ())
    assert failed.execution_id == stopped.execution_id == first.execution_id
    assert (failed.retry_index, stopped.retry_index) == (0, 1)
    assert stopped.status == WorkflowNodeExecutionStatus.SUCCEEDED
    assert (stopped.exit_id, stopped.pending_work) == ("fail-branch", ())
    assert plain.execution_id == second.execution_id
    assert plain.frame_id == "second"
    assert (plain.exit_id, plain.pending_work) == ("", ())


@pytest.mark.parametrize(
    ("status", "retry_index", "exit_id", "pending_work", "error_pattern"),
    [
        (WorkflowNodeExecutionStatus.FAILED, 0, "review", (), "failed"),
        (
            WorkflowNodeExecutionStatus.FAILED,
            0,
            "",
            (StartTask(frame_id="item", node_id="flag"),),
            "failed",
        ),
        (WorkflowNodeExecutionStatus.RUNNING, 0, "review", (), "completed"),
        (WorkflowNodeExecutionStatus.SUCCEEDED, 1, "review", (), "retry"),
        (
            WorkflowNodeExecutionStatus.SUCCEEDED,
            0,
            "review",
            (
                StartTask(frame_id="item", node_id="flag"),
                StartTask(frame_id="sibling", node_id="alert"),
            ),
            "frame",
        ),
    ],
)
def test_rejected_attempt_leaves_no_choice_or_partial_work(
    status: WorkflowNodeExecutionStatus,
    retry_index: int,
    exit_id: str,
    pending_work: tuple[StartTask, ...],
    error_pattern: str,
) -> None:
    execution = GraphExecution(workflow_id="batch")
    execution.get_or_create_node_execution(frame_id="item", node_id="route")

    with pytest.raises(ValueError, match=error_pattern):
        execution.commit_node_attempt(
            frame_id="item",
            node_id="route",
            retry_index=retry_index,
            status=status,
            exit_id=exit_id,
            pending_work=pending_work,
        )

    assert execution.node_attempts == ()
