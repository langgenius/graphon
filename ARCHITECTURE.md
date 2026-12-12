<!-- knowledge
last_checked: "2026-12-17T01:17:18Z"
-->
# Architecture

Start with the [domain map](docs/architecture.md). The
[module guides](docs/README.md#domain-modules) describe what each domain owns
and where the implementation still differs from the design.

## Import boundaries

The [package layers](pyproject.toml) define allowed imports. See the
[dependency rules](docs/acceptance.md#domain-and-entity-dependencies) for
the intended boundaries between domain objects.
