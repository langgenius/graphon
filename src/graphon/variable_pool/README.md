<!-- knowledge
last_checked: "2026-12-22T02:09:05Z"
-->
# Variable Pool

## Local selectors

A [local binding](pool.py) belongs to one exact `[producer, name]` pair
of nonempty strings. Producers can reuse names. Matching the name to the
[variable declaration](../variables/README.md#variable-declarations)
prevents accidental renaming. Reading fields or indices after lookup keeps
the selector independent of the value's structure.

[Lookup](../../../tests/variable_pool/test_local_selectors.py) raises
`KeyError` for a missing pair. Returning the whole declaration keeps an
unassigned variable distinct from both a missing binding and a value of
`0` or `False`. Even an unassigned variable reserves its pair.

Each declaration copies the binding table so earlier readers retain their
view. Sharing immutable variables keeps the cost proportional to the number
of bindings, regardless of the size of their contents.

The [runtime pool](../runtime/variable_pool.py) remains separate. The
planned scope model lets each frame supply its scope to one pool per
execution so shared values need no copying between frames.
