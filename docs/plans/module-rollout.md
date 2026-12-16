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

[![Dependency diagram. Start with V1 and G1 independently. D1 needs G1. D2 also needs G2. P1 needs V3. G5 needs G4 and V3. D4 needs D3 and G5. Follow each row in order.](../diagrams/module-rollout.svg)](../diagrams/module-rollout.svg)

Green identifies independent first reviews, not approval or CI status.
Solid arrows mark technical prerequisites. Dashed arrows enforce one open
PR per module even when the next change could be built separately.
Follow incoming arrows, not columns.

Start [V1 in #485](https://github.com/langgenius/graphon/pull/485) and
[G1 in #476](https://github.com/langgenius/graphon/pull/476) in parallel.
After G1 merges, G2 and D1 can start together. After V3 merges, P1 and V4
can start immediately. G5 can also start if G4 has merged.

## How to take the next change

Name the session **Module — goal**. Use the latest `main` as the base, never
another unmerged branch. Open a PR only when every prerequisite is on
`main` and the module has no open PR. Check off a change only after merge.

Keep each PR to one observable change. Add new contracts alongside existing
entry points so callers can migrate separately. If a change needs a second
module's unfinished API, land that prerequisite first. Do not import its
branch or duplicate its types.

### Variables

- [ ] **V1 — Define value types.** Check numeric compatibility and nested
  array element types. A Boolean cannot satisfy Number. Leave existing
  segment types and the runtime untouched.
- [ ] **V2 — Represent typed values.** Preserve the concrete type of a
  present value, including zero, false and an empty typed array.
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

- [ ] **G1 — Define connection points.** Accept a pair of explicit IDs for
  either endpoint. Reject missing IDs and a slash in a local node ID. Keep
  the existing executable edge API unchanged.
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

- [ ] **D1 — Read explicit edge handles.** After G1, require both Points
  before pruning paths. Accept legacy node IDs only with two valid handles.
  Never generate or rename a point ID. Only the edge ID may default.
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

The original drafts changed 115 and 94 files. Splitting by directory alone
would leave two incompatible value type definitions and force an Engine
migration before the graph model could be reviewed. Start with two additive
values instead. Graph depends on Variables for declarations, never on a
running pool. DSL depends on Graph for structure, never on execution.

Before D4, settle how legacy `any` and omitted types map to the new contract.
An unknown type and an absent value are different decisions. Do not silently
treat a wildcard as either. Keep any breaking loader switch, runtime wiring,
event publication and reply delivery in separate follow-up changes.

## Validation and outcome

The initial comparison used the common base `16e129c`. A `git merge-tree`
preview of the pre-split drafts (`fc4cf4c` and `89f76f4`) found 21 conflicting
paths, including 10 production Python files. It did not change either branch.

For each box, demonstrate its stated behavior with real objects, then follow
the [repository checks](../../CONTRIBUTING.md#testing-and-validation).
Run `just test` and `just check` against that PR alone. Review its entire
diff against `main`, including public imports and documentation links.
Use the [acceptance scenarios](../acceptance.md#executor-feature-tests) for
integration once the relevant contracts have landed. Approval alone does
not unlock the next change.
