<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Domain map

[Key design decisions](README.md#key-design-decisions) · [Module guides](README.md#domain-modules) · [Acceptance criteria](acceptance.md) · [Review and merge order](plans/module-rollout.md#review-and-merge-order)

[![Target UML domain map. The caller can independently convert DSL or load a Graph Package. The package names an entry and shares Graph definitions. Each Graph is an aggregate root owning Node entities and Edge values. The Engine binds implementations and runs the package. Graph Execution owns attempts, input requests, frames and one scoped Variable Pool. Variables and Model Runtime are independent supporting contexts.](diagrams/domain-map.svg)](diagrams/domain-map.svg)
