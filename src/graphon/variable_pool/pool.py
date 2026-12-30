from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from types import MappingProxyType

from graphon.variables.declaration import Variable


@dataclass(slots=True)
class VariablePool:
    """Local declarations keyed by producer and variable name."""

    _bindings: MappingProxyType[tuple[str, str], Variable] = field(
        init=False, repr=False, default_factory=lambda: MappingProxyType({})
    )

    def declare(self, selector: Sequence[str], variable: Variable) -> VariablePool:
        """Return a pool with one additional declaration."""
        key = _selector_key(selector)
        if not isinstance(variable, Variable):
            msg = "A declaration requires a Variable"
            raise TypeError(msg)
        if key[1] != variable.name:
            msg = "The selector name must match the variable name"
            raise ValueError(msg)
        if key in self._bindings:
            msg = f"Variable {key!r} is already declared"
            raise ValueError(msg)

        updated = VariablePool()
        updated._bindings = MappingProxyType(self._bindings | {key: variable})
        return updated

    def lookup(self, selector: Sequence[str]) -> Variable:
        """Return the declaration or raise KeyError if the selector is absent."""
        return self._bindings[_selector_key(selector)]


def _selector_key(selector: Sequence[str]) -> tuple[str, str]:
    match selector:
        case [str() as producer, str() as name] if producer and name:
            return producer, name
    msg = "A selector requires two non-empty strings [producer, name]"
    raise ValueError(msg)
