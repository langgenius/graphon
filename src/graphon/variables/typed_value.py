from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from .file_reference import FileReference
from .value_type import ValueType

_SCALAR_TYPES: Mapping[type, ValueType] = MappingProxyType({
    bool: ValueType("boolean"),
    int: ValueType("integer"),
    float: ValueType("float"),
    str: ValueType("string"),
    FileReference: ValueType("file"),
})


@dataclass(frozen=True, slots=True, eq=False)
class TypedValue:
    """A present value with its own type and read-only contents."""

    type: ValueType
    contents: object
    __hash__ = None

    def __post_init__(self) -> None:
        if not isinstance(self.type, ValueType) or not self.type.is_resolved:
            msg = "A typed value cannot have an unresolved type"
            raise ValueError(msg)
        object.__setattr__(self, "contents", _freeze(self.contents, self.type))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TypedValue):
            return NotImplemented
        return self.type == other.type and _same_contents(self.contents, other.contents)


def _freeze(contents: object, expected: ValueType | None = None) -> object:
    """Check array items against their element type. Object fields have no schema."""
    if isinstance(contents, (list, tuple)):
        if expected is not None and expected.element_type is None:
            msg = f"Expected {expected.name}, got array"
            raise ValueError(msg)
        element_type = expected.element_type if expected is not None else None
        return tuple(_freeze(item, element_type) for item in contents)

    actual = (
        ValueType("object")
        if isinstance(contents, Mapping)
        else _SCALAR_TYPES.get(type(contents))
    )
    if actual is None or (expected is not None and not expected.accepts_type(actual)):
        name = expected.name if expected is not None else "a supported value"
        msg = f"Expected {name}, got {type(contents).__name__}"
        raise ValueError(msg)
    if isinstance(contents, Mapping):
        if not all(isinstance(key, str) for key in contents):
            msg = "Expected string keys in an object"
            raise ValueError(msg)
        return MappingProxyType({key: _freeze(item) for key, item in contents.items()})
    return contents


def _same_contents(left: object, right: object) -> bool:
    """Python equality alone treats False, 0 and 0.0 as equal inside collections."""
    if isinstance(left, tuple) and isinstance(right, tuple):
        return len(left) == len(right) and all(map(_same_contents, left, right))
    if isinstance(left, Mapping) and isinstance(right, Mapping):
        return left.keys() == right.keys() and all(
            _same_contents(left[key], right[key]) for key in left
        )
    return type(left) is type(right) and left == right
