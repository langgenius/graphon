<!-- knowledge
last_checked: "2026-12-21T05:17:19Z"
-->
# Incremental rollout of Variables, Variable Pool, Graph and DSL

**Status:** Active · **Last update:** 2026-12-21 · [Issue #475](https://github.com/langgenius/graphon/issues/475)

## Objective

Merge one useful contract at a time. Keep the existing loader, public imports
and running graphs working while the new contracts take shape. The
[architecture overview](https://github.com/langgenius/graphon/pull/477)
contains documentation only. Each implementation PR owns its module's README,
the reason for its change and a small example.

## Review and merge order

> **User story** · As a reviewer, I want to see which change can land on its own so that I can merge it without waiting for unrelated work.

[![G1, G2, D1, V1 and V2 have merged. G3, D2 and V3 can proceed independently. P1 needs V3. G5 needs G4 and V3. D4 needs D3 and G5.](../diagrams/module-rollout.svg)](../diagrams/module-rollout.svg)

Green marks merged changes and blue marks the next changes. Solid arrows
show technical dependencies. Dashed arrows show review order within a
module when there is no technical dependency. Follow arrows, not columns.

**G3, D2 and V3 can proceed in parallel.** D2 can compare IF-ELSE cases
with outgoing source points using D1 and G2, without G3's node declaration.
P1 needs V3's typed variable declaration, not Graph or DSL.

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
- [x] **V2 — Represent typed values.** [#488](https://github.com/langgenius/graphon/pull/488)
  added [`TypedValue`](../../src/graphon/variables/README.md#typed-values)
  to preserve a present value's type and contents.
- [ ] **V3 — Declare a variable.** Pair a name and declared `ValueType` with an
  optional `TypedValue`. Replacing a value checks compatibility and leaves
  the original variable intact. Clearing keeps the declaration. Use the
  same value object for G5 and P1.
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
- [x] **G2 — Connect points with edges.** [#489](https://github.com/langgenius/graphon/pull/489)
  added [structural edges](../../src/graphon/graph/README.md#edges-between-points)
  and checks for graph-local edge IDs and shared points.
- [ ] **G3 — Describe a local node.** Capture the [node's](../../src/graphon/nodes/README.md#node)
  local ID, type key and configuration without consulting a registry.
  Use `""` for an unspecified `version` and for `ref_graph_id` when the node
  calls no graph.
  Changing the caller's configuration must not change an existing node.
- [ ] **G4 — Validate topology.** Build a graph from local nodes and edges.
  Reject unknown endpoints, cycles and ambiguous starts. Derive the start
  from incoming edges without storing a second identifier.
- [ ] **G5 — Declare graph inputs and outputs.** Once G4 and V3 merge, use
  `Variable(name, type, None)` for each declaration. Enforce unique names
  within each list. Leave required-field policy to the host.

### DSL

- [x] **D1 — Read explicit points.** [#490](https://github.com/langgenius/graphon/pull/490)
  added [`read_edge_points`](../../src/graphon/dsl/README.md#edge-points)
  for explicit pairs and legacy node IDs with handles.
- [ ] **D2 — Check IF-ELSE route coverage.** Each node needs at least
  one outgoing edge per case and for the `false` fallback. Several
  edges can share a route. Reject duplicate declarations and undeclared
  routes. See the [branch scenarios](../acceptance.md#if-else-branch-coverage).
- [ ] **D3 — Select one entry.** Choose among nodes with no incoming edges
  using the [local selection rules](../../src/graphon/engine/README.md#entry-selection).
  Keep reachable paths and shared successors. Reject ambiguous starts and
  retained bindings that depend on a removed node.
- [ ] **D4 — Import one flat graph.** After D3 and G5, connect the structural
  import steps. Import without a node registry or a running Engine.
- [ ] **D5 — Extract nested graphs.** Partition by direct owner before local
  entry selection. Allow local ID reuse and preserve explicit `data.ref_graph_id`
  values.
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

The first five changes are on `main` as of
[`8424080`](https://github.com/langgenius/graphon/commit/8424080f48cf05be75b7a5308c75242207e6abd5).
Existing graphs need no migration. Neither `inspect()` nor `loads()` calls
`read_edge_points`. `graphon.graph.Edge` remains the mutable runtime edge,
and [`graphon.variables.Variable`](../../src/graphon/variables/variables.py)
is still a union of segment-based types, not the planned V3 declaration.

For each box, demonstrate its stated behavior with real objects, then follow
the [repository checks](../../CONTRIBUTING.md#testing-and-validation).
Run `just test` and `just check` against that PR alone. Review its entire
diff against `main`, including public imports and documentation links.
Use the [acceptance scenarios](../acceptance.md#executor-feature-tests) for
integration once the relevant contracts have landed. Approval alone does
not unlock the next change.
