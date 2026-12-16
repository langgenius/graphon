<!-- knowledge
last_checked: "2026-12-16T20:39:24Z"
-->
# Incremental rollout of Variables, Variable Pool, Graph and DSL

**Status:** Active · **Last update:** 2026-12-17 · [Issue #475](https://github.com/langgenius/graphon/issues/475)

## Objective

Merge one useful contract at a time. Keep the existing loader, public imports
and running graphs working while the new contracts take shape. The
[architecture overview](https://github.com/langgenius/graphon/pull/477)
contains documentation only. Each implementation PR owns its module's README,
the reason for its change and a small example.

## Review and merge order

> **User story** · As a reviewer, I want to see which change can land on its own so that I can merge it without waiting for unrelated work.

[![G1 and V1 have merged. G2, D1 and V2 can proceed independently. D2 needs G2 and D1. P1 needs V3. G5 needs G4 and V3. D4 needs D3 and G5.](../diagrams/module-rollout.svg)](../diagrams/module-rollout.svg)

Green marks merged changes and blue marks the next changes. Solid arrows
show technical dependencies. Dashed arrows show review order within a
module when there is no technical dependency. Follow arrows, not columns.

**G1 and V1 have merged. G2, D1 and V2 can proceed in parallel.**
G2 connects `Point` values with edges. D1 reads both points from DSL
without constructing an edge. D2 needs both G2 and D1.

V2 pairs a present value with its `ValueType`. Variable Pool starts at P1
only after V3 supplies the declaration shared with Graph. It does not wait
for G5 or the DSL importer.

## How to take the next change

Name the session **Module — goal**. Use the latest `main` as the base, never
another unmerged branch. Open a PR only when every prerequisite is on
`main` and the module has no open PR. Check off a change only after merge.

Keep each PR to one observable change. Add new contracts alongside existing
entry points so callers can migrate separately. If a change needs a second
module's unfinished API, land that prerequisite first. Do not import its
branch or duplicate its types.

### Variables

- [x] **V1 — Define value types.** [#485](https://github.com/langgenius/graphon/pull/485)
  added [`ValueType`](../../src/graphon/variables/README.md#value-types) for
  numeric compatibility and nested array types.
- [ ] **V2 — Represent typed values.** Preserve the concrete type and
  contents of a present value, including zero, false and an empty typed
  array. Reject mismatched items at any depth. A caller changing an input
  collection must not change a value already created.
- [ ] **V3 — Declare a variable.** Pair a name and type with an optional
  value. A replacement must satisfy the declaration and leave the old value
  unchanged. Use this single contract in G5 and P1.
- [ ] **V4 — Represent a file by reference.** Keep an opaque content ID
  and metadata such as MIME type. Reading bytes remains a host operation.

### Variable Pool

- [ ] **P1 — Bind local selectors.** After V3, declare and look up an exact
  `[producer, name]` pair. Reject duplicate local declarations. A value path
  starts only after lookup succeeds.
- [ ] **P2 — Replace a binding.** Assign, clear or remove without mutating an
  earlier pool. Clearing keeps the declaration. Removal frees the selector.
- [ ] **P3 — Resolve nested scopes.** Search the supplied scope and its
  parents, never siblings. A cleared local still hides its ancestor. Removing
  it exposes the current outer value.
- [ ] **P4 — Assign to the nearest owner.** Use the same lookup for writes.
  Report the declaring scope for the commit. Fail on a missing declaration
  or type mismatch without trying a more distant match.

### Graph

- [x] **G1 — Define connection points.** [#476](https://github.com/langgenius/graphon/pull/476)
  added [`Point(node_id, exit_id)`](../../src/graphon/graph/README.md#connection-points)
  for either end of an edge.
- [ ] **G2 — Connect points with edges.** Keep edge IDs unique within the
  graph and distinct from every point ID there. Multiple edges can reuse
  one point. All incoming edges of a node must share its target point.
- [ ] **G3 — Describe a local node.** Keep its local ID, type key,
  configuration, version and target graph ID independent of registration.
- [ ] **G4 — Validate topology.** Build a graph from local nodes and edges.
  Reject unknown endpoints, cycles and ambiguous starts. Derive the start
  from incoming edges without storing a second identifier.
- [ ] **G5 — Declare graph inputs and outputs.** Once G4 and V3 merge, use
  `Variable(name, type, None)` for each declaration. Enforce unique names
  within each list. Leave required-field policy to the host.

### DSL

- [ ] **D1 — Read explicit points.** Accept `[node_id, exit_id]` pairs for
  both endpoints or legacy node IDs with valid `sourceHandle` and `targetHandle`.
  Reject missing or conflicting point IDs before pruning paths. Never
  generate or rename a point ID. Only the edge ID may default.
- [ ] **D2 — Check branch coverage.** After D1 and G2, check each declared
  choice, including false. Permit multiple edges on the same route. Reject
  missing choices, duplicate declarations and undeclared routes.
- [ ] **D3 — Select one entry.** Choose among nodes with no incoming edges
  using the [local selection rules](../../src/graphon/engine/README.md#entry-selection).
  Keep reachable paths and shared successors. Reject ambiguous starts and
  retained bindings that depend on a removed node.
- [ ] **D4 — Import one flat graph.** After D3 and G5, connect the structural
  import steps. Import without a node registry or a running Engine.
- [ ] **D5 — Extract nested graphs.** Partition by direct owner before local
  entry selection. Preserve reusable local IDs and explicit target IDs.
  Reject cross-level edges.
- [ ] **D6 — Normalize legacy outputs.** Map End and Answer to Output.
  Preserve reply templates, attachments and successors so a reply does not
  end a run.

## Decision log

Starting with `Point` and `ValueType` avoided an Engine migration and a
second type system for Graph. Graph depends on Variables for declarations,
never on a running pool. DSL depends on Graph for structure, never on execution.

Before D4, settle how legacy `any` and omitted types map to the new contract.
An unknown type and an absent value are different decisions. Do not silently
treat a wildcard as either. Keep any breaking loader switch, runtime wiring,
event publication and reply delivery in separate follow-up changes.

## Validation and outcome

G1 and V1 landed independently on `main` in
[`acb6bde`](https://github.com/langgenius/graphon/commit/acb6bdee6753566987c767cf096e8dd39a3bc070)
and [`7613af8`](https://github.com/langgenius/graphon/commit/7613af82361647ddb5cf165054bfdf3cd11038bd).
Existing callers still use the original edge and segment APIs.

For each box, demonstrate its stated behavior with real objects, then follow
the [repository checks](../../CONTRIBUTING.md#testing-and-validation).
Run `just test` and `just check` against that PR alone. Review its entire
diff against `main`, including public imports and documentation links.
Use the [acceptance scenarios](../acceptance.md#executor-feature-tests) for
integration once the relevant contracts have landed. Approval alone does
not unlock the next change.
