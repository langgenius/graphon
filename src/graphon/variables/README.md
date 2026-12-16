<!-- knowledge
last_checked: "2026-12-16T20:48:19Z"
-->
# Variables

## Value types

[ValueType](value_type.py) is immutable. Use `declared.accepts_type(actual)`
to check compatibility without changing either type. This lets callers
distinguish integers from floats even when a declaration accepts both.

A `number` declaration accepts only `number`, `integer`, and `float`.
Declarations of `integer`, `float`, `boolean`, `string`, `object`, and `file`
each require an exact match.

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
for nested arrays and [SegmentType](types.py) for existing segment tags.
