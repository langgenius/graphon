<!-- knowledge
last_checked: "2026-12-21T06:16:09Z"
-->
# Domain map

[Key design decisions](README.md#key-design-decisions) · [Module guides](README.md#domain-modules) · [Acceptance criteria](acceptance.md) · [Review and merge order](plans/module-rollout.md#review-and-merge-order)

[![Target UML domain map. The DSL Importer gives nested graphs hierarchical IDs. Each Container Node names the graph it calls in ref_graph_id. The Engine binds all graphs up front and selects the entry graph by ID. Node paths follow callers from the entry graph. Frames distinguish repeated calls. Points and selectors use local node IDs. Each node has one input point and one output point per route. Choosing an unconnected exit ends only that path. Graph Execution is the entity and aggregate root for one run. It owns the ordered Node Execution records, input requests, frames and one Variable Pool. Each frame defines a scope. The host can retain live updates. Graph declarations and pool entries use one Variable value object. Reads and assignments use the nearest declaration of the exact selector. Its value is Some(value) or None. Model Runtime supplies capabilities to node implementations.](diagrams/domain-map.svg)](diagrams/domain-map.svg)
