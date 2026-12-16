from typing import Any

import pytest

from graphon import graph


def test_point_equality_uses_both_local_ids() -> None:
    point = graph.Point("review", "route/approve")

    assert point.node_id == "review"
    assert point.exit_id == "route/approve"
    assert point == graph.Point(node_id="review", exit_id="route/approve")
    assert point != graph.Point("publish", "route/approve")
    assert point != graph.Point("review", "reject")


@pytest.mark.parametrize("field", ["node_id", "exit_id"])
def test_point_is_immutable(field: str) -> None:
    point = graph.Point("review", "approve")

    with pytest.raises(AttributeError):
        setattr(point, field, "other")


@pytest.mark.parametrize("ids", [{"node_id": "review"}, {"exit_id": "approve"}])
def test_point_requires_both_ids(ids: dict[str, str]) -> None:
    with pytest.raises(TypeError):
        graph.Point(**ids)


@pytest.mark.parametrize("invalid_id", ["", None, 1])
def test_point_rejects_empty_or_non_string_ids(invalid_id: Any) -> None:
    with pytest.raises(ValueError, match="node_id"):
        graph.Point(invalid_id, "approve")
    with pytest.raises(ValueError, match="exit_id"):
        graph.Point("review", invalid_id)


def test_point_rejects_a_node_path() -> None:
    with pytest.raises(ValueError, match="node_id"):
        graph.Point("orders/review", "approve")
