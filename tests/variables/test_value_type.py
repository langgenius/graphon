from __future__ import annotations

import pytest

from graphon import variables


def test_number_accepts_integers_and_floats_without_widening_the_actual_type() -> None:
    number = variables.ValueType("number")
    integer = variables.ValueType("integer")
    float_type = variables.ValueType("float")
    boolean = variables.ValueType("boolean")

    assert integer.accepts_type(variables.ValueType("integer"))
    assert float_type.accepts_type(variables.ValueType("float"))
    assert number.accepts_type(integer)
    assert number.accepts_type(float_type)
    assert not integer.accepts_type(number)
    assert not integer.accepts_type(float_type)
    assert not float_type.accepts_type(integer)
    assert not any(
        numeric.accepts_type(boolean) for numeric in (number, integer, float_type)
    )


@pytest.mark.parametrize("name", ["string", "boolean", "object", "file"])
def test_non_numeric_types_require_an_exact_match(name: str) -> None:
    declared = variables.ValueType(name)
    assert declared.accepts_type(variables.ValueType(name))
    assert not declared.accepts_type(variables.ValueType("integer"))
    assert declared.accepts_type(variables.ValueType("file")) == (name == "file")


def test_nested_arrays_check_each_dimension_and_the_element_type() -> None:
    def matrix(name: str) -> variables.ValueType:
        return variables.ValueType(
            "array", variables.ValueType("array", variables.ValueType(name))
        )

    numbers = matrix("number")
    assert numbers.accepts_type(matrix("integer"))
    assert not numbers.accepts_type(matrix("boolean"))
    assert not numbers.accepts_type(
        variables.ValueType("array", variables.ValueType("integer"))
    )
    assert numbers == matrix("number")
    assert numbers != matrix("integer")


def test_unresolved_elements_cannot_establish_compatibility() -> None:
    unknown = variables.ValueType("array", variables.ValueType("unresolved"))
    strings = variables.ValueType("array", variables.ValueType("string"))
    assert not unknown.is_resolved
    assert strings.is_resolved
    assert not unknown.accepts_type(strings)
    assert not strings.accepts_type(unknown)


def test_only_arrays_take_an_element_type() -> None:
    with pytest.raises(ValueError, match="element type"):
        variables.ValueType("array")
    with pytest.raises(ValueError, match="element type"):
        variables.ValueType("string", variables.ValueType("integer"))


@pytest.mark.parametrize("name", ["any", "none", "array[string]"])
def test_invalid_type_names_are_rejected(name: str) -> None:
    with pytest.raises(ValueError, match="type name"):
        variables.ValueType(name)


@pytest.mark.parametrize("attribute", ["name", "element_type"])
def test_value_types_are_immutable(attribute: str) -> None:
    strings = variables.ValueType("array", variables.ValueType("string"))
    with pytest.raises(AttributeError):
        setattr(strings, attribute, None)
