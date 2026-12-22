<!-- knowledge
last_checked: "2026-12-21T05:26:19Z"
-->
# Variables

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
even for a matrix of empty rows.

## Typed values

Equality accounts for types at every depth so a change from `False` to
`0` remains visible even inside a nested object. Immutable contents protect
earlier values from later edits to the original collections.

### File references

A `file` value holds an immutable `FileReference`. The host assigns an
opaque `content_id` that survives a move or rename. Replacing the content
requires a new ID. References with the same ID but different display names
compare unequal because equality includes metadata.

The host controls access to the content. A known MIME type lets each host
classify the file by its own rules without reading it.

## Variable declarations

Keeping the declared type separate from the current value lets a `number`
accept a float after holding an integer and reject a boolean even after
clearing. Assignment and clearing produce a new variable so existing
readers retain the value they saw.

`None` marks an unassigned variable because zero, `False`, empty strings
and empty arrays are valid data. A variable with an unresolved type cannot
accept a value. Inferring the type from the first assignment would let
write order decide which values are allowed.
