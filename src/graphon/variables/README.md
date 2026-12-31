<!-- knowledge
last_checked: "2026-12-31T01:02:31Z"
-->
# Variables

[`ValueType`](value_type.py), [`TypedValue`](typed_value.py), and
[`graphon.variables.declaration.Variable`](declaration.py) define typed
values and declarations. Runtime variable pools and snapshots use the
segment-based models in the [`graphon.variables.Variable` type union](variables.py).
See [the runtime invariants](../../../ARCHITECTURE.md#state-and-execution-invariants).

```mermaid
classDiagram
    direction LR
    accTitle: Declared and actual variable types
    accDescr: A variable has a declared type and an optional value. Each assigned value carries its actual type. An array type specifies the type of its elements.
    class Variable {
        <<Value Object>>
        name
    }
    class TypedValue {
        <<Value Object>>
        contents
    }
    class ValueType {
        <<Value Object>>
        name
    }
    Variable --> "0..1" TypedValue : assigned value
    Variable --> "1" ValueType : declared type
    TypedValue --> "1" ValueType : actual type
    ValueType --> "0..1" ValueType : element type
```

## Value types

A `number` declaration accepts both `integer` and `float` so callers can
supply whole or fractional amounts without conversion. Converting every
input to a float could silently round large integers.

### Generic arrays

An empty array has no elements from which to infer a type. Carrying the
element type at every level keeps compatibility independent of the data,
even for a matrix of empty rows. See the
[type compatibility tests](../../../tests/variables/test_value_type.py).

## Typed values

Equality accounts for types at every depth so a change from `False` to
`0` remains visible even inside a nested object. Immutable contents protect
earlier values from later edits to the original collections. See the
[typed value tests](../../../tests/variables/test_typed_value.py) for supported
contents and validation. The type model can describe a file declaration or an
empty array of files. Use the runtime's [file segments](segments.py) for
present file values.

## Variable declarations

Keeping the declared type separate from the current value lets a `number`
accept a float after holding an integer and reject a boolean even after
clearing. Use `with_value()` to assign or clear a value. It returns a new
declaration so existing readers retain the value they saw.

`None` marks an unassigned variable because zero, `False`, empty strings
and empty arrays are valid data. A variable with an unresolved type cannot
accept a value. Inferring the type from the first assignment would let
write order decide which values are allowed. See the
[declaration tests](../../../tests/variables/test_declaration.py).
