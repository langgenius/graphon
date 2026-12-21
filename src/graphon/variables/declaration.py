from dataclasses import dataclass, replace
from typing import Self

from .typed_value import TypedValue
from .value_type import ValueType


@dataclass(frozen=True, slots=True)
class Variable:
    """A named declaration that keeps its type across assignments."""

    name: str
    type: ValueType
    value: TypedValue | None = None
    __hash__ = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            msg = "Variable name must be a non-empty string"
            raise ValueError(msg)
        if not isinstance(self.type, ValueType):
            msg = "Variable type must be a ValueType"
            raise TypeError(msg)
        if self.value is None:
            return
        if not isinstance(self.value, TypedValue):
            msg = "Variable value must be a TypedValue or None"
            raise TypeError(msg)
        if not self.type.accepts_type(self.value.type):
            msg = f"Declared type {self.type} does not accept {self.value.type}"
            raise ValueError(msg)

    def with_value(self, value: TypedValue | None) -> Self:
        """Return a copy with the supplied value, or clear it with None."""
        return replace(self, value=value)
