"""A node waiting for its next attempt must not hold back the rest of the run."""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from threading import Timer
from typing import Any

import pytest

from graphon.engine import Engine
from graphon.engine.command import (
    AbortCommand,
    CommandChannel,
    PauseCommand,
)
from graphon.engine.command.builtin.in_memory import InMemoryChannel
from graphon.engine_events import (
    EngineEvent,
    GraphRunAbortedEvent,
    GraphRunPausedEvent,
    NodeRunSucceededEvent,
)
from graphon.enums import WorkflowNodeExecutionStatus
from graphon.node_events import NodeRunResult, StreamCompletedEvent
from graphon.nodes.template_transform.template_transform_node import (
    TemplateTransformNode,
)
from graphon.runtime import RuntimeState
from tests.engine.test_frame_observations import _dsl, _node
from tests.engine.test_runtime_state_serialization import (
    _complete_iteration_hitl,
    _hitl_engine,
    _new_runtime_state,
)

RETRY_WAIT_SECONDS = 1.0


class _NodeAttempts:
    """Attempts per node, and what happens just before a ``flaky…`` node fails."""

    def __init__(self) -> None:
        self.counts: Counter[str] = Counter()
        self.before_failure: Callable[[], object] = lambda: None
        self.failed_at = 0.0

    def run(self, node: TemplateTransformNode) -> Iterator[StreamCompletedEvent]:
        self.counts[node.id] += 1
        if node.id.startswith("flaky") and self.counts[node.id] == 1:
            self.before_failure()
            self.failed_at = time.monotonic()
            message = "connection reset"
            raise ConnectionError(message)
        yield StreamCompletedEvent(
            node_run_result=NodeRunResult(
                status=WorkflowNodeExecutionStatus.SUCCEEDED,
                outputs={"output": f"{node.id} ok"},
            )
        )


@pytest.fixture
def node_attempts(monkeypatch: pytest.MonkeyPatch) -> _NodeAttempts:
    """Make nodes named ``flaky…`` fail on their first attempt."""
    attempts = _NodeAttempts()

    def run(node: TemplateTransformNode) -> Iterator[StreamCompletedEvent]:
        return attempts.run(node)

    monkeypatch.setattr(TemplateTransformNode, "_run", run)
    monkeypatch.setattr(TemplateTransformNode, "retry", property(lambda _: True))
    return attempts


def _template(node_id: str, **data: Any) -> dict[str, Any]:
    return _node(
        node_id,
        "template-transform",
        template="x",
        variables=[],
        retry_config={
            "retry_enabled": True,
            "max_retries": 1,
            "retry_interval": RETRY_WAIT_SECONDS * 1000,
        },
        **data,
    )


def _in_iteration(node_id: str) -> str:
    return _dsl(
        [
            _node(
                "items",
                "iteration",
                start_node_id="item-start",
                iterator_selector=["start", "values"],
                output_selector=[node_id, "output"],
            ),
            _node("item-start", "iteration-start", iteration_id="items"),
            _template(node_id, iteration_id="items"),
        ],
        [("start", "items"), ("item-start", node_id)],
    )


def _engine(
    dsl: str,
    *,
    state: RuntimeState | None = None,
    channel: CommandChannel | None = None,
) -> Engine:
    return _hitl_engine(
        dsl,
        runtime_state=state or _new_runtime_state({"values": ["only"]}),
        callback=_complete_iteration_hitl,
        command_channel=channel,
    )


def _succeeded(events: Sequence[EngineEvent]) -> set[str]:
    return {e.node_id for e in events if isinstance(e, NodeRunSucceededEvent)}


def test_other_nodes_run_while_retries_wait(node_attempts: _NodeAttempts) -> None:
    engine = _engine(
        _dsl(
            [
                _template("flaky-1"),
                _template("flaky-2"),
                _template("steady"),
                _template("after-steady"),
            ],
            [
                ("start", "flaky-1"),
                ("start", "flaky-2"),
                ("start", "steady"),
                ("steady", "after-steady"),
            ],
        )
    )

    started = time.monotonic()
    succeeded_after = {
        event.node_id: time.monotonic() - started
        for event in engine.run()
        if isinstance(event, NodeRunSucceededEvent)
    }

    assert node_attempts.counts["flaky-1"] == node_attempts.counts["flaky-2"] == 2
    assert succeeded_after["after-steady"] < RETRY_WAIT_SECONDS
    # Each retry waits its own interval, not the sum of them.
    for node_id in ("flaky-1", "flaky-2"):
        assert RETRY_WAIT_SECONDS <= succeeded_after[node_id] < 2 * RETRY_WAIT_SECONDS


def test_abort_ends_a_retry_wait(node_attempts: _NodeAttempts) -> None:
    channel = InMemoryChannel()
    engine = _engine(_dsl([_template("flaky")], [("start", "flaky")]), channel=channel)
    node_attempts.before_failure = Timer(
        RETRY_WAIT_SECONDS / 5, channel.send_command, [AbortCommand()]
    ).start

    events = list(engine.run())

    assert isinstance(events[-1], GraphRunAbortedEvent)
    assert time.monotonic() - node_attempts.failed_at < RETRY_WAIT_SECONDS
    assert node_attempts.counts["flaky"] == 1


@pytest.mark.parametrize("failure_timing", ["before the pause", "during the pause"])
@pytest.mark.parametrize("in_iteration", [False, True])
def test_retry_waiting_at_a_pause_runs_after_resume(
    node_attempts: _NodeAttempts, *, in_iteration: bool, failure_timing: str
) -> None:
    dsl = (
        _in_iteration("flaky")
        if in_iteration
        else _dsl([_template("flaky")], [("start", "flaky")])
    )
    channel = InMemoryChannel()
    engine = _engine(dsl, channel=channel)

    def pause_while_running() -> None:
        channel.send_command(PauseCommand())
        deadline = time.monotonic() + RETRY_WAIT_SECONDS
        while not engine.runtime_state.graph_execution.paused:
            assert time.monotonic() < deadline, "the pause was never applied"
            time.sleep(0.01)

    node_attempts.before_failure = (
        pause_while_running
        if failure_timing == "during the pause"
        else Timer(RETRY_WAIT_SECONDS / 5, channel.send_command, [PauseCommand()]).start
    )

    paused_events = list(engine.run())

    assert isinstance(paused_events[-1], GraphRunPausedEvent)
    assert time.monotonic() - node_attempts.failed_at < RETRY_WAIT_SECONDS
    assert node_attempts.counts["flaky"] == 1

    state = RuntimeState.from_snapshot(engine.runtime_state.dumps())
    channel = InMemoryChannel()
    # A lost retry leaves the iteration open forever; abort so the test fails instead.
    give_up = Timer(5 * RETRY_WAIT_SECONDS, channel.send_command, [AbortCommand()])
    give_up.start()
    resumed_events = list(_engine(dsl, state=state, channel=channel).run())
    give_up.cancel()

    assert node_attempts.counts["flaky"] == 2
    assert ("items" if in_iteration else "flaky") in _succeeded(resumed_events)
