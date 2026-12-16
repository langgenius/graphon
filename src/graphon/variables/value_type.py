from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ValueType:
    """A variable type with an element type for each array dimension."""

    name: str
    element_type: ValueType | None = None

    def __post_init__(self) -> None:
        if self.name == "array":
            if not isinstance(self.element_type, ValueType):
                msg = "An array requires an element type"
                raise ValueError(msg)
        elif self.element_type is not None:
            msg = "Only arrays can have an element type"
            raise ValueError(msg)
        elif self.name not in {
            "string",
            "boolean",
            "integer",
            "float",
            "number",
            "object",
            "file",
            "unresolved",
        }:
            msg = f"Unknown type name: {self.name}"
            raise ValueError(msg)

    @property
    def is_resolved(self) -> bool:
        if self.element_type is not None:
            return self.element_type.is_resolved
        return self.name != "unresolved"

    def accepts_type(self, actual: ValueType) -> bool:
        """Check a supplied type against this declaration without conversion."""
        if self.element_type is not None:
            return actual.element_type is not None and self.element_type.accepts_type(
                actual.element_type
            )
        if self.name == "unresolved":
            return False
        return self == actual or (
            self.name == "number" and actual.name in {"integer", "float"}
        )
