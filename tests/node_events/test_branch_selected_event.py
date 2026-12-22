import pytest
from pydantic import ValidationError

from graphon import node_events


@pytest.mark.parametrize("exit_id", ["false", "fail-branch", " Next/1 "])
def test_branch_selection_carries_only_the_exact_exit_id(exit_id: str) -> None:
    event = node_events.BranchSelectedEvent(exit_id=exit_id)

    assert isinstance(event, node_events.NodeEventPayload)
    assert event.exit_id == exit_id
    assert event.model_dump() == {"exit_id": exit_id}


@pytest.mark.parametrize(
    "payload",
    [{}, {"exit_id": ""}, {"exit_id": None}, {"exit_id": 1}, {"exit_id": b"next"}],
)
def test_branch_selection_requires_a_nonempty_string(
    payload: dict[str, object],
) -> None:
    with pytest.raises(ValidationError, match="exit_id"):
        node_events.BranchSelectedEvent.model_validate(payload)


def test_branch_selection_cannot_name_a_destination() -> None:
    with pytest.raises(ValidationError, match="target_node_id"):
        node_events.BranchSelectedEvent.model_validate({
            "exit_id": "next",
            "target_node_id": "publish",
        })
