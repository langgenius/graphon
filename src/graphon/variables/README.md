<!-- knowledge
last_checked: "2026-12-18T13:04:12Z"
-->
# Variables

## Value types

[ValueType](value_type.py) describes a type independently of a value. Use
`declared.accepts_type(actual)` to compare two immutable type descriptions. A
`number` declaration accepts `number`, `integer`, and `float`. Other resolved
scalar declarations require an exact match.

For runtime segments, use [`build_segment`](factory.py) to infer the type or
[`build_segment_with_type`](factory.py) to supply a [`SegmentType`](types.py) tag.

`ValueType("unresolved")` records missing type information independently of
whether a value is present. If either type is unresolved, `accepts_type`
returns `False`.

### Generic arrays

Each array carries an element type, so compatibility checks apply the same
rule at every level without inspecting any values. An array with an
unresolved element type is itself unresolved (`is_resolved` is `False`).

```python
from graphon.variables import ValueType

declared = ValueType("array", ValueType("number"))
actual = ValueType("array", ValueType("integer"))

assert declared.accepts_type(actual)
assert not actual.accepts_type(declared)
assert actual.element_type == ValueType("integer")
```

See the [compatibility tests](../../../tests/variables/test_value_type.py)
for nested arrays and supported declarations.

## Typed values

[TypedValue](typed_value.py) pairs a present value with a resolved `ValueType`.
`False`, zero and `""` are valid contents under their matching types.
Equality compares type and contents, so empty arrays with different element
types compare unequal.

```python
from graphon.variables import TypedValue, ValueType

count = TypedValue(ValueType("integer"), 0)
assert ValueType("number").accepts_type(count.type)
assert count != TypedValue(ValueType("float"), 0.0)

labels = []
saved_labels = TypedValue(ValueType("array", ValueType("string")), labels)
labels.append("paid")
assert saved_labels.contents == ()
```

The constructor checks every array item at every depth without converting
numbers. A type mismatch or `None` raises `ValueError`. Arrays become tuples
and objects become read-only mappings with string keys, so later edits to
the original collections cannot change the value.

An empty `file` array is valid. Support for individual files is deferred
until a file reference type is available.

See the [typed value tests](../../../tests/variables/test_typed_value.py).

## Variable declarations

[`declaration.Variable(name, type, value=None)`](declaration.py) pairs a
nonempty name and a declared `ValueType` with an optional `TypedValue`.
Keeping the two types separate lets a `number` variable hold an integer
now and a float later without converting either value.

```python
from graphon.variables import TypedValue, ValueType
from graphon.variables.declaration import Variable

total = Variable("total", ValueType("number"))
assigned = total.with_value(TypedValue(ValueType("integer"), 0))
cleared = assigned.with_value(None)

assert assigned.type == ValueType("number")
assert assigned.value == TypedValue(ValueType("integer"), 0)
assert cleared == total
assert total.value is None
```

Declarations are immutable. `with_value` returns a new variable with the
same name and declared type. Only `None` clears the value. Construction
and replacement both use [`ValueType.accepts_type`](#value-types) and raise
`ValueError` for an incompatible typed value. A variable with an unresolved
type must remain unassigned.

The package-level [`graphon.variables.Variable`](variables.py) remains the
Pydantic union for parsing and serializing named segments. See the
[declaration tests](../../../tests/variables/test_declaration.py) for both APIs.
