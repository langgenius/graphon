from typing import Literal

import pytest

from graphon.file import File, FileAttribute, FileTransferMethod, FileType
from graphon.runtime import ReadOnlyVariablePoolWrapper
from graphon.runtime.variable_pool import VariablePool
from graphon.utils.condition.entities import (
    Condition,
    SubCondition,
    SubVariableCondition,
)
from graphon.utils.condition.processor import ConditionProcessor


def test_number_formatting() -> None:
    condition_processor = ConditionProcessor()
    variable_pool = VariablePool()
    variable_pool.add(["test_node_id", "zone"], 0)
    variable_pool.add(["test_node_id", "one"], 1)
    variable_pool.add(["test_node_id", "one_one"], 1.1)

    assert (
        condition_processor.process_conditions(
            variable_pool=variable_pool,
            conditions=[
                Condition(
                    variable_selector=["test_node_id", "zone"],
                    comparison_operator="≤",
                    value="0.95",
                ),
            ],
            operator="or",
        ).final_result
        is True
    )

    assert (
        condition_processor.process_conditions(
            variable_pool=variable_pool,
            conditions=[
                Condition(
                    variable_selector=["test_node_id", "one"],
                    comparison_operator="≥",
                    value="0.95",
                ),
            ],
            operator="or",
        ).final_result
        is True
    )

    assert (
        condition_processor.process_conditions(
            variable_pool=variable_pool,
            conditions=[
                Condition(
                    variable_selector=["test_node_id", "one_one"],
                    comparison_operator="≥",
                    value="0.95",
                ),
            ],
            operator="or",
        ).final_result
        is True
    )

    assert (
        condition_processor.process_conditions(
            variable_pool=variable_pool,
            conditions=[
                Condition(
                    variable_selector=["test_node_id", "one_one"],
                    comparison_operator=">",
                    value="0",
                ),
            ],
            operator="or",
        ).final_result
        is True
    )


def test_process_conditions_converts_boolean_expected_from_string() -> None:
    condition_processor = ConditionProcessor()
    variable_pool = VariablePool()
    variable_pool.add(["test_node_id", "enabled"], False)

    result = condition_processor.process_conditions(
        variable_pool=variable_pool,
        conditions=[
            Condition(
                variable_selector=["test_node_id", "enabled"],
                comparison_operator="is",
                value="false",
            ),
        ],
        operator="and",
    )

    assert result.final_result is True


def test_process_conditions_contains_supports_string_and_list_values() -> None:
    condition_processor = ConditionProcessor()
    variable_pool = VariablePool()
    variable_pool.add(["test_node_id", "text"], "graphon")
    variable_pool.add(["test_node_id", "tags"], ["a", "b"])

    text_result = condition_processor.process_conditions(
        variable_pool=variable_pool,
        conditions=[
            Condition(
                variable_selector=["test_node_id", "text"],
                comparison_operator="contains",
                value="pho",
            ),
        ],
        operator="and",
    )
    list_result = condition_processor.process_conditions(
        variable_pool=variable_pool,
        conditions=[
            Condition(
                variable_selector=["test_node_id", "tags"],
                comparison_operator="contains",
                value="a",
            ),
        ],
        operator="and",
    )

    assert text_result.final_result is True
    assert list_result.final_result is True


@pytest.mark.parametrize("comparison_operator", ["contains", "not contains"])
@pytest.mark.parametrize(
    ("actual_value", "expected_value", "matches"),
    [
        pytest.param([1, 2, 3], "2", True, id="integer"),
        pytest.param([1, 2, 3], "2.0", True, id="decimal-integer"),
        pytest.param([1.0, 2.0], "2.0", True, id="float"),
        pytest.param([1, 2, 2.5], "2.5", True, id="fraction"),
        pytest.param([1, 2, 3], "7", False, id="missing"),
        pytest.param([1, 2, 3], "2.5", False, id="fraction-in-integer-array"),
        pytest.param([1, 2, 3], "two", False, id="non-numeric-text"),
        pytest.param(
            [9_007_199_254_740_993], "9007199254740993.0", True, id="large-integer"
        ),
        pytest.param(
            [9_007_199_254_740_992],
            "9007199254740993.0",
            False,
            id="no-rounding-to-integer",
        ),
        pytest.param([2], None, False, id="none-expected"),
        pytest.param(["2"], "2", True, id="string-array"),
        pytest.param([1, "2"], "2", True, id="mixed-array-text-match"),
        pytest.param([1, "2"], "1", False, id="mixed-array-no-number-match"),
        pytest.param([True], "1", True, id="boolean-array"),
        pytest.param([True, 2], "2", False, id="mixed-array-with-boolean"),
        pytest.param("score: 2", "2", True, id="string-value"),
        pytest.param([], "2", False, id="empty-array"),
        pytest.param(None, "2", False, id="none-value"),
    ],
)
def test_process_conditions_array_contains(
    actual_value: list[int | float | str | bool] | str | None,
    expected_value: str | None,
    matches: bool,
    comparison_operator: Literal["contains", "not contains"],
) -> None:
    variable_pool = VariablePool()
    variable_pool.add(["code", "result"], actual_value)

    result = ConditionProcessor().process_conditions(
        variable_pool=variable_pool,
        conditions=[
            Condition(
                variable_selector=["code", "result"],
                comparison_operator=comparison_operator,
                value=expected_value,
            ),
        ],
        operator="and",
    )

    assert result.final_result is (
        matches if comparison_operator == "contains" else not matches
    )


@pytest.mark.parametrize("comparison_operator", ["contains", "not contains"])
def test_process_conditions_file_array_contains_matches_file_name(
    comparison_operator: Literal["contains", "not contains"],
) -> None:
    variable_pool = VariablePool()
    variable_pool.add(
        ["start", "files"],
        [
            File(
                file_type=FileType.DOCUMENT,
                transfer_method=FileTransferMethod.LOCAL_FILE,
                reference="file-1",
                filename="report-2.pdf",
            ),
        ],
    )

    result = ConditionProcessor().process_conditions(
        variable_pool=variable_pool,
        conditions=[
            Condition(
                variable_selector=["start", "files"],
                comparison_operator=comparison_operator,
                sub_variable_condition=SubVariableCondition(
                    logical_operator="and",
                    conditions=[
                        SubCondition(
                            key=FileAttribute.NAME,
                            comparison_operator=comparison_operator,
                            value="2",
                        ),
                    ],
                ),
            ),
        ],
        operator="and",
    )

    assert result.final_result is (comparison_operator == "contains")


@pytest.mark.parametrize("comparison_operator", ["in", "not in"])
@pytest.mark.parametrize(
    ("actual_value", "members", "matches"),
    [
        ("", ["", "a"], True),
        ("", ["a"], False),
        ("", [], False),
        (False, ["false", "true"], True),
        (False, ["true"], False),
        (False, [], False),
        ("a", ["a"], True),
        ("b", ["a"], False),
        (True, ["true"], True),
        (None, [""], False),
    ],
)
def test_process_conditions_membership(
    actual_value: str | bool | None,
    members: list[str],
    matches: bool,
    comparison_operator: Literal["in", "not in"],
) -> None:
    variable_pool = VariablePool()
    variable_pool.add(["start", "choice"], actual_value)

    result = ConditionProcessor().process_conditions(
        variable_pool=variable_pool,
        conditions=[
            Condition(
                variable_selector=["start", "choice"],
                comparison_operator=comparison_operator,
                value=members,
            ),
        ],
        operator="and",
    )

    assert result.final_result is (
        matches if comparison_operator == "in" else not matches
    )


@pytest.mark.parametrize("comparison_operator", ["in", "not in"])
@pytest.mark.parametrize("actual_value", ["", False])
def test_process_conditions_membership_requires_list(
    actual_value: str | bool,
    comparison_operator: Literal["in", "not in"],
) -> None:
    variable_pool = VariablePool()
    variable_pool.add(["start", "choice"], actual_value)

    with pytest.raises(ValueError, match="Invalid expected value type: array"):
        ConditionProcessor().process_conditions(
            variable_pool=variable_pool,
            conditions=[
                Condition(
                    variable_selector=["start", "choice"],
                    comparison_operator=comparison_operator,
                    value="true",
                ),
            ],
            operator="and",
        )


def test_process_conditions_resolves_templates_from_read_only_variable_pool() -> None:
    condition_processor = ConditionProcessor()
    variable_pool = VariablePool()
    variable_pool.add(["test_node_id", "text"], "graphon")
    variable_pool.add(["test_node_id", "needle"], "pho")

    result = condition_processor.process_conditions(
        variable_pool=ReadOnlyVariablePoolWrapper(variable_pool),
        conditions=[
            Condition(
                variable_selector=["test_node_id", "text"],
                comparison_operator="contains",
                value="{{#test_node_id.needle#}}",
            ),
        ],
        operator="and",
    )

    assert result.final_result is True
