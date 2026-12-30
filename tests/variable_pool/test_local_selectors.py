from typing import Any

import pytest

from graphon import variable_pool
from graphon.variables import IntegerVariable, TypedValue, ValueType
from graphon.variables.declaration import Variable


def test_lookup_distinguishes_missing_and_unassigned_variables() -> None:
    empty = variable_pool.VariablePool()
    total = Variable("total", ValueType("number"))
    pool = empty.declare(["start", "total"], total)

    assert pool.lookup(["start", "total"]) == total
    with pytest.raises(KeyError):
        empty.lookup(["start", "total"])
    with pytest.raises(KeyError):
        pool.lookup(["other", "total"])
    with pytest.raises(KeyError):
        pool.lookup(["start", "Total"])


def test_producers_can_declare_the_same_name_with_independent_values() -> None:
    zero = Variable("result", ValueType("number"), TypedValue(ValueType("integer"), 0))
    boolean = ValueType("boolean")
    disabled = Variable("result", boolean, TypedValue(boolean, False))
    first = variable_pool.VariablePool().declare(["sys", "result"], zero)
    both = first.declare(["check", "result"], disabled)

    assert both.lookup(("sys", "result")) == zero
    assert both.lookup(("check", "result")) == disabled
    assert first.lookup(["sys", "result"]) == zero
    with pytest.raises(KeyError):
        first.lookup(["check", "result"])


def test_later_declarations_preserve_selectors_and_nested_contents() -> None:
    selector = ["lookup", "order"]
    items = ["coffee"]
    order_type = ValueType("object")
    order = Variable("order", order_type, TypedValue(order_type, {"items": items}))
    original = variable_pool.VariablePool().declare(selector, order)

    selector[1] = "total"
    items.clear()
    total = Variable("total", ValueType("number"))
    updated = original.declare(selector, total)

    expected = TypedValue(order_type, {"items": ["coffee"]})
    assert original.lookup(["lookup", "order"]).value == expected
    assert updated.lookup(["lookup", "order"]).value == expected
    assert updated.lookup(["lookup", "total"]) == total
    with pytest.raises(KeyError):
        original.lookup(["lookup", "total"])


def test_an_unassigned_declaration_still_owns_its_selector() -> None:
    selector = ["start", "count"]
    count = Variable("count", ValueType("integer"))
    pool = variable_pool.VariablePool().declare(selector, count)

    with pytest.raises(ValueError, match="already declared"):
        pool.declare(selector, count)
    with pytest.raises(ValueError, match="already declared"):
        pool.declare(selector, Variable("count", ValueType("string")))
    assert pool.lookup(selector) == count


@pytest.mark.parametrize(
    "selector",
    [
        "ab",
        ["lookup"],
        ["lookup", "order", "items"],
        ["", "order"],
        [1, "order"],
        ["lookup", ""],
        ["lookup", None],
    ],
)
def test_declaration_and_lookup_require_an_exact_pair(selector: Any) -> None:
    order = Variable("order", ValueType("object"))
    pool = variable_pool.VariablePool().declare(["lookup", "order"], order)

    with pytest.raises(ValueError, match="selector"):
        pool.declare(selector, order)
    with pytest.raises(ValueError, match="selector"):
        pool.lookup(selector)


def test_selector_cannot_rename_a_variable() -> None:
    count = Variable("count", ValueType("integer"))
    with pytest.raises(ValueError, match="name"):
        variable_pool.VariablePool().declare(["start", "total"], count)


def test_legacy_variables_are_not_declarations() -> None:
    legacy: Any = IntegerVariable(name="count", value=0)
    with pytest.raises(TypeError, match="Variable"):
        variable_pool.VariablePool().declare(["start", "count"], legacy)
