<!-- knowledge
last_checked: "2026-12-17T01:17:18Z"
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
