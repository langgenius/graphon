from typing import Any

import pytest
from pydantic import TypeAdapter

from graphon import variables
from graphon.variables import TypedValue, ValueType


def test_declarations_compare_by_name_type_and_value() -> None:
    integer = ValueType("integer")
    total = variables.declaration.Variable(name="total", type=integer)

    assert total.name == "total"
    assert total.type == integer
    assert total.value is None
    assert total == variables.declaration.Variable("total", ValueType("integer"), None)
    assert total != variables.declaration.Variable("count", integer)
    assert total != variables.declaration.Variable("total", ValueType("number"))

    zero = total.with_value(TypedValue(integer, 0))
    assert zero != total
    assert zero == variables.declaration.Variable(
        "total", integer, TypedValue(integer, 0)
    )
    assert zero != variables.declaration.Variable(
        "total", integer, TypedValue(integer, 1)
    )


@pytest.mark.parametrize("field", ["name", "type", "value"])
def test_declarations_are_immutable(field: str) -> None:
    total = variables.declaration.Variable("total", ValueType("number"))
    with pytest.raises(AttributeError):
        setattr(total, field, None)


@pytest.mark.parametrize("name", ["", None, 1])
def test_name_must_be_a_nonempty_string(name: Any) -> None:
    with pytest.raises(ValueError, match="name"):
        variables.declaration.Variable(name, ValueType("string"))


@pytest.mark.parametrize("invalid_type", [None, "integer"])
def test_even_an_unassigned_variable_needs_a_value_type(invalid_type: Any) -> None:
    with pytest.raises(TypeError, match="ValueType"):
        variables.declaration.Variable("count", invalid_type)


@pytest.mark.parametrize("raw_value", [0, False, ""])
def test_raw_values_cannot_be_assigned(raw_value: Any) -> None:
    count = variables.declaration.Variable("count", ValueType("integer"))
    with pytest.raises(TypeError, match="TypedValue"):
        variables.declaration.Variable("count", count.type, raw_value)
    with pytest.raises(TypeError, match="TypedValue"):
        count.with_value(raw_value)


@pytest.mark.parametrize(
    "value",
    [
        TypedValue(ValueType("boolean"), False),
        TypedValue(ValueType("integer"), 0),
        TypedValue(ValueType("float"), 0.0),
        TypedValue(ValueType("string"), ""),
        TypedValue(ValueType("array", ValueType("string")), []),
    ],
)
def test_zero_and_empty_values_are_present(value: TypedValue) -> None:
    unassigned = variables.declaration.Variable("input", value.type)
    assigned = unassigned.with_value(value)

    assert assigned.value == value
    assert assigned == variables.declaration.Variable("input", value.type, value)
    assert unassigned.value is None


def test_replacing_and_clearing_a_number_preserves_earlier_values() -> None:
    number_type = ValueType("number")
    integer_value = TypedValue(ValueType("integer"), 3)
    float_value = TypedValue(ValueType("float"), 2.5)
    original = variables.declaration.Variable("total", number_type, integer_value)
    updated = original.with_value(float_value)
    cleared = updated.with_value(None)
    reassigned = cleared.with_value(integer_value)

    assert original.value == integer_value
    assert updated.type == number_type
    assert updated.value == float_value
    assert cleared == variables.declaration.Variable("total", number_type)
    assert reassigned == original


@pytest.mark.parametrize(
    ("declared", "rejected"),
    [
        (ValueType("number"), TypedValue(ValueType("boolean"), False)),
        (ValueType("integer"), TypedValue(ValueType("float"), 1.0)),
    ],
)
def test_incompatible_values_leave_the_declaration_unchanged(
    declared: ValueType, rejected: TypedValue
) -> None:
    previous = TypedValue(ValueType("integer"), 7)
    total = variables.declaration.Variable("total", declared, previous)

    with pytest.raises(ValueError, match="type"):
        variables.declaration.Variable("total", declared, rejected)
    with pytest.raises(ValueError, match="type"):
        total.with_value(rejected)
    assert total == variables.declaration.Variable("total", declared, previous)


def test_nested_arrays_use_the_declared_element_type_even_when_empty() -> None:
    def matrix(element: str) -> ValueType:
        return ValueType("array", ValueType("array", ValueType(element)))

    scores = variables.declaration.Variable("scores", matrix("number"))
    integers = TypedValue(matrix("integer"), [[1], []])
    assigned = scores.with_value(integers)

    with pytest.raises(ValueError, match="type"):
        assigned.with_value(TypedValue(matrix("boolean"), []))
    assert assigned.type == matrix("number")
    assert assigned.value == integers


def test_an_unresolved_declaration_cannot_infer_a_type_from_assignment() -> None:
    unknown = ValueType("unresolved")
    result = variables.declaration.Variable("result", unknown)
    value = TypedValue(ValueType("integer"), 0)

    with pytest.raises(ValueError, match="type"):
        variables.declaration.Variable("result", unknown, value)
    with pytest.raises(ValueError, match="type"):
        result.with_value(value)
    assert result.type == unknown
    assert result.value is None


def test_package_variable_still_round_trips_segment_values() -> None:
    adapter = TypeAdapter(variables.Variable)
    count = variables.IntegerVariable(name="count", value=0)

    assert adapter.validate_json(adapter.dump_json(count)) == count
