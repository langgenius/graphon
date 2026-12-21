from collections.abc import Sequence

import pytest

from graphon import variables


@pytest.mark.parametrize(
    ("name", "contents"),
    [("boolean", False), ("integer", 0), ("float", 0.0), ("string", "")],
)
def test_zero_values_keep_their_type_and_contents(name: str, contents: object) -> None:
    value = variables.TypedValue(type=variables.ValueType(name), contents=contents)

    assert value.type == variables.ValueType(name)
    assert value.contents == contents
    assert type(value.contents) is type(contents)


def test_equal_numbers_with_different_types_remain_distinct() -> None:
    integer_value = variables.TypedValue(variables.ValueType("integer"), 1)
    float_value = variables.TypedValue(variables.ValueType("float"), 1.0)
    number_type = variables.ValueType("number")

    assert number_type.accepts_type(integer_value.type)
    assert number_type.accepts_type(float_value.type)
    assert integer_value != float_value
    assert integer_value != variables.TypedValue(integer_value.type, 2)
    assert integer_value == variables.TypedValue(integer_value.type, 1)


def test_empty_arrays_keep_their_element_type() -> None:
    files = variables.ValueType("array", variables.ValueType("file"))
    strings = variables.ValueType("array", variables.ValueType("string"))
    attachments = variables.TypedValue(files, [])

    assert attachments.type == files
    assert isinstance(attachments.contents, Sequence)
    assert len(attachments.contents) == 0
    assert attachments != variables.TypedValue(strings, [])


def test_nested_arrays_check_every_item_without_converting_numbers() -> None:
    row = variables.ValueType("array", variables.ValueType("number"))
    matrix = variables.ValueType("array", row)
    scores = variables.TypedValue(matrix, [[], [1, 2.5]])

    assert scores.type == matrix
    assert isinstance(scores.contents, Sequence)
    assert type(scores.contents[1][0]) is int
    assert scores.contents[1][1] == pytest.approx(2.5)
    with pytest.raises(ValueError, match="number"):
        variables.TypedValue(matrix, [[1], [2.5, False]])
    with pytest.raises(ValueError, match="array"):
        variables.TypedValue(matrix, [[1], 2])


@pytest.mark.parametrize(
    ("name", "contents"),
    [
        ("integer", False),
        ("integer", 1.0),
        ("float", 1),
        ("number", True),
        ("boolean", 0),
        ("string", None),
        ("string", 1),
        ("object", []),
        ("file", "receipt.pdf"),
        ("unresolved", 1),
    ],
)
def test_mismatched_contents_are_rejected(name: str, contents: object) -> None:
    with pytest.raises(ValueError, match=name):
        variables.TypedValue(variables.ValueType(name), contents)


def test_even_an_empty_array_needs_a_resolved_element_type() -> None:
    unknown = variables.ValueType("array", variables.ValueType("unresolved"))
    with pytest.raises(ValueError, match="unresolved"):
        variables.TypedValue(unknown, [])


def test_nested_contents_cannot_change_after_construction() -> None:
    orders_type = variables.ValueType("array", variables.ValueType("object"))
    order = {"items": [{"count": 1}]}
    orders = [order]
    value = variables.TypedValue(orders_type, orders)

    order["items"][0]["count"] = 2
    order["items"].clear()
    orders.clear()
    assert isinstance(value.contents, Sequence)
    with pytest.raises(TypeError):
        value.contents[0]["items"][0] = {}
    with pytest.raises(TypeError):
        value.contents[0]["items"][0]["count"] = 3
    assert value == variables.TypedValue(orders_type, [{"items": [{"count": 1}]}])
    assert value != variables.TypedValue(orders_type, [{"items": [{"count": True}]}])


@pytest.mark.parametrize("attribute", ["type", "contents"])
def test_typed_values_are_immutable(attribute: str) -> None:
    value = variables.TypedValue(variables.ValueType("integer"), 1)
    with pytest.raises(AttributeError):
        setattr(value, attribute, None)
