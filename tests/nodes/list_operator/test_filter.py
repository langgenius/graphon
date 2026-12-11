import pytest

from graphon.engine_events.node import NodeRunFailedEvent, NodeRunSucceededEvent
from graphon.nodes.list_operator.entities import (
    FilterBy,
    FilterCondition,
    Limit,
    ListOperatorNodeData,
    OrderByConfig,
)
from graphon.nodes.list_operator.node import ListOperatorNode
from graphon.runtime.runtime_state import RuntimeState
from graphon.variables.segments import ArrayStringSegment

from ...helpers import build_init_params, build_variable_pool

ITEMS = ["alpha", "beta", "gamma"]


def _run(node_data_filter: FilterBy, items: ArrayStringSegment) -> list[str] | str:
    variable_pool = build_variable_pool(variables=[(["source", "items"], items)])
    node = ListOperatorNode(
        node_id="list_operator",
        init_params=build_init_params(),
        runtime_state=RuntimeState(
            workflow_id="workflow",
            variable_pool=variable_pool,
            start_at=0.0,
        ),
        data=ListOperatorNodeData(
            title="List Operator",
            variable=["source", "items"],
            filter_by=node_data_filter,
            order_by=OrderByConfig(),
            limit=Limit(),
        ),
    )
    node.bind_execution_id("list-operator-run")

    events = list(node.run())
    failed = [event for event in events if isinstance(event, NodeRunFailedEvent)]
    if failed:
        return failed[0].node_run_result.error or ""
    succeeded = next(
        event for event in events if isinstance(event, NodeRunSucceededEvent)
    )
    return list(succeeded.node_run_result.outputs["result"].value)


@pytest.mark.parametrize(
    ("comparison_operator", "expected"),
    [
        pytest.param("in", ["alpha", "gamma"], id="in"),
        pytest.param("not in", ["beta"], id="not-in"),
    ],
)
def test_string_filter_membership_accepts_a_list_of_options(
    comparison_operator: str,
    expected: list[str],
) -> None:
    filter_by = FilterBy(
        enabled=True,
        conditions=[
            FilterCondition(
                comparison_operator=comparison_operator,
                value=["alpha", "gamma"],
            ),
        ],
    )

    assert _run(filter_by, ArrayStringSegment(value=list(ITEMS))) == expected


def test_string_filter_membership_accepts_a_tuple_of_options() -> None:
    filter_by = FilterBy(
        enabled=True,
        conditions=[
            FilterCondition(comparison_operator="in", value=("beta", "gamma")),
        ],
    )

    assert _run(filter_by, ArrayStringSegment(value=list(ITEMS))) == ["beta", "gamma"]


def test_string_filter_membership_keeps_the_scalar_text_behaviour() -> None:
    """A single text value stays a containment test, as it always was."""
    filter_by = FilterBy(
        enabled=True,
        conditions=[
            FilterCondition(comparison_operator="in", value="alphabet"),
        ],
    )

    assert _run(filter_by, ArrayStringSegment(value=list(ITEMS))) == ["alpha"]


@pytest.mark.parametrize("comparison_operator", ["contains", "is", "start with"])
def test_string_filter_rejects_a_list_for_non_membership_operators(
    comparison_operator: str,
) -> None:
    filter_by = FilterBy(
        enabled=True,
        conditions=[
            FilterCondition(
                comparison_operator=comparison_operator,
                value=["alpha", "gamma"],
            ),
        ],
    )

    assert "Invalid filter value" in str(
        _run(filter_by, ArrayStringSegment(value=list(ITEMS))),
    )


def test_string_filter_membership_with_no_options_keeps_nothing() -> None:
    filter_by = FilterBy(
        enabled=True,
        conditions=[FilterCondition(comparison_operator="in", value=[])],
    )

    assert _run(filter_by, ArrayStringSegment(value=list(ITEMS))) == []


def test_string_filter_membership_feeds_the_next_condition() -> None:
    filter_by = FilterBy(
        enabled=True,
        conditions=[
            FilterCondition(comparison_operator="in", value=["alpha", "beta", "delta"]),
            FilterCondition(comparison_operator="start with", value="b"),
        ],
    )

    assert _run(filter_by, ArrayStringSegment(value=list(ITEMS))) == ["beta"]
