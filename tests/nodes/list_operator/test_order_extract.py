from time import perf_counter

import pytest

from graphon.engine_events.node import NodeRunSucceededEvent
from graphon.nodes.list_operator.entities import (
    ExtractConfig,
    FilterBy,
    FilterCondition,
    FilterOperator,
    Limit,
    ListOperatorNodeData,
    Order,
    OrderByConfig,
)
from graphon.nodes.list_operator.node import ListOperatorNode
from graphon.runtime.runtime_state import RuntimeState
from graphon.variables.segments import ArraySegment, ArrayStringSegment

from ...helpers import build_init_params, build_variable_pool


@pytest.mark.parametrize(
    ("order", "serial", "expected"),
    [
        pytest.param(Order.ASC, "1", ["apple"], id="ascending-first"),
        pytest.param(Order.DESC, "1", ["cherry"], id="descending-first"),
        pytest.param(Order.ASC, "2", ["banana"], id="ascending-second"),
    ],
)
def test_extract_selects_from_sorted_values(
    order: Order,
    serial: str,
    expected: list[str],
) -> None:
    items = ArrayStringSegment(value=["banana", "cherry", "apple"])
    variable_pool = build_variable_pool(variables=[(["source", "items"], items)])
    node = ListOperatorNode(
        node_id="list_operator",
        init_params=build_init_params(),
        runtime_state=RuntimeState(
            workflow_id="workflow",
            variable_pool=variable_pool,
            start_at=perf_counter(),
        ),
        data=ListOperatorNodeData(
            title="List Operator",
            variable=["source", "items"],
            filter_by=FilterBy(),
            order_by=OrderByConfig(enabled=True, value=order),
            limit=Limit(),
            extract_by=ExtractConfig(enabled=True, serial=serial),
        ),
    )
    node.bind_execution_id("list-operator-run")

    events = list(node.run())
    succeeded = next(
        event for event in events if isinstance(event, NodeRunSucceededEvent)
    )
    outputs = succeeded.node_run_result.outputs
    result = outputs["result"]

    assert isinstance(result, ArraySegment)
    assert result.value == expected
    assert result.value_type == items.value_type
    assert outputs["first_record"] == expected[0]
    assert outputs["last_record"] == expected[-1]


def test_extract_selects_from_filtered_and_sorted_values() -> None:
    items = ArrayStringSegment(value=["banana", "cherry", "date", "apple"])
    variable_pool = build_variable_pool(variables=[(["source", "items"], items)])
    node = ListOperatorNode(
        node_id="list_operator",
        init_params=build_init_params(),
        runtime_state=RuntimeState(
            workflow_id="workflow",
            variable_pool=variable_pool,
            start_at=perf_counter(),
        ),
        data=ListOperatorNodeData(
            title="List Operator",
            variable=["source", "items"],
            filter_by=FilterBy(
                enabled=True,
                conditions=[
                    FilterCondition(
                        comparison_operator=FilterOperator.CONTAINS,
                        value="a",
                    )
                ],
            ),
            order_by=OrderByConfig(enabled=True, value=Order.ASC),
            limit=Limit(),
            extract_by=ExtractConfig(enabled=True, serial="3"),
        ),
    )
    node.bind_execution_id("list-operator-run")

    events = list(node.run())
    succeeded = next(
        event for event in events if isinstance(event, NodeRunSucceededEvent)
    )
    outputs = succeeded.node_run_result.outputs
    result = outputs["result"]

    # Filtering keeps ["banana", "date", "apple"], sorting gives
    # ["apple", "banana", "date"], so serial 3 selects "date". Skipping the
    # filter would select "cherry", and extracting before sorting would
    # select "apple".
    assert isinstance(result, ArraySegment)
    assert result.value == ["date"]
    assert result.value_type == items.value_type
    assert outputs["first_record"] == "date"
    assert outputs["last_record"] == "date"
