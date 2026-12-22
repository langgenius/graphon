<!-- knowledge
last_checked: "2026-12-21T05:17:19Z"
-->
# Incremental rollout of Graph Package and execution contracts

**Status:** Active · **Last update:** 2026-12-22 · [Issue #475](https://github.com/langgenius/graphon/issues/475)

## Objective

Keep [#477](https://github.com/langgenius/graphon/pull/477) documentation-only.
Each implementation PR owns one change and its module's key decision.
Build one [Graph Package](../README.md#graph-package) for execution.
Keep [current DSL loading](../README.md#load-only-the-current-dsl)
independent of document conversion. Use [one selection event](../README.md#keep-control-flow-independent-of-node-types)
for both normal choices and handled exceptions.

## Review and merge order

[![Review order. Eight changes have merged. D2, R1, G3.1, V4, P1 and N1 can each proceed directly from main.](../diagrams/module-rollout.svg)](../diagrams/module-rollout.svg)

**Six drafts can be reviewed and merged independently.** Each targets
`main` and depends only on changes already merged.

- [G3 · Graph #495](https://github.com/langgenius/graphon/pull/495) unblocks
  [D2 · DSL #497](https://github.com/langgenius/graphon/pull/497),
  [R1 · Graph Execution #499](https://github.com/langgenius/graphon/pull/499)
  and [G3.1 · Graph #505](https://github.com/langgenius/graphon/pull/505).
  Reading or recording a point ID does not depend on declaring its role.
- [V3 · Variables #496](https://github.com/langgenius/graphon/pull/496)
  supplies the declarations needed by
  [P1 · Variable Pool #503](https://github.com/langgenius/graphon/pull/503).
  [V4 · Variables #502](https://github.com/langgenius/graphon/pull/502)
  follows V3 for review order only.
- [B1 · Node Events #498](https://github.com/langgenius/graphon/pull/498)
  unblocks [N1 · Nodes #504](https://github.com/langgenius/graphon/pull/504).
  Wrapping an invocation needs the event contract, not an Engine that
  dispatches the selection.

Green marks merged changes and blue marks independent reviews. Solid arrows
show prerequisites. Dashed arrows order reviews within a module.

## How to take the next change

Name the session **Module — goal**. Use the latest `main` as the base, never
another unmerged branch. Open a PR only after its predecessors have merged
and no other implementation PR is open for any module it changes. Check off
a change only after merge.

Keep each PR to one observable change. Introduce the new path separately
from retiring the old one. If a change needs another module's unfinished
API, land that prerequisite first. Do not import its branch or duplicate
its types.

### Variables

- [x] **V1 — Define value types.** [#485](https://github.com/langgenius/graphon/pull/485)
  added [`ValueType`](../../src/graphon/variables/README.md#value-types) for
  numeric compatibility and nested array types.
- [x] **V2 — Represent typed values.** [#488](https://github.com/langgenius/graphon/pull/488)
  added [`TypedValue`](../../src/graphon/variables/README.md#typed-values)
  to preserve a present value's type and contents.
- [x] **V3 — Declare a variable.** [#496](https://github.com/langgenius/graphon/pull/496)
  added [typed declarations](../../src/graphon/variables/README.md#variable-declarations)
  for G5 and P1. Clearing a value preserves its declaration.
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
  added a shared [Point](../../src/graphon/graph/README.md#connection-points)
  for either end of an edge.
- [x] **G2 — Connect points with edges.** [#489](https://github.com/langgenius/graphon/pull/489)
  added [structural edges](../../src/graphon/graph/README.md#edges-between-points)
  and checks for graph-local edge IDs and shared points.
- [x] **G3 — Define Node and Point identity.** [#495](https://github.com/langgenius/graphon/pull/495)
  gave editable [Nodes](../../src/graphon/graph/README.md#node-identity)
  stable UUIDv4 IDs. The Point field and constructor keyword changed from
  `exit_id` to `id` without an alias. The positional arguments and
  `[node_id, point_id]` wire format are unchanged.
- [ ] **G3.1 — Declare point roles.** After G3, use the same [Point](../../src/graphon/nodes/README.md#edges-and-points)
  for `Node.input` (at most one) and `Node.outputs` (zero or more).
  Reject foreign and duplicate declarations across both roles.
- [ ] **G4 — Build one Graph aggregate.** Compare by `Graph.id` alone.
  Validate G2 edges against G3.1 declarations. Reject duplicate Node IDs,
  unknown or reversed endpoints, cross-graph edges and cycles. Require
  exactly one node with no incoming edge. Check edge IDs against all
  Point IDs, including unconnected outputs.
- [ ] **G4.1 — Assemble a Graph Package.** Collect definitions once by
  Graph ID. Resolve `entry_graph_id` and all nonempty `ref_graph_id`
  targets. Reject duplicate definitions and repeated Node UUIDs across
  the package. Two references to one target are not two definitions.
- [ ] **G4.2 — Finalize for execution.** Protect every packaged Graph,
  Node, collection and nested configuration from edits. The source
  can still be edited for a later package. Keep all run state separate.
- [ ] **G5 — Declare graph inputs and outputs.** Extend G4.2 with V3
  declarations. Use `Variable(name, type, None)`, preserve them through
  finalization and enforce unique names within each list. Required
  fields are host policy.

### DSL

- [x] **D1 — Read explicit points.** [#490](https://github.com/langgenius/graphon/pull/490)
  added [`read_edge_points`](../../src/graphon/dsl/README.md#edge-points)
  for explicit pairs and legacy node IDs with handles.
- [ ] **D2 — Read graph edges.** Build `graphon.dsl.read_edges` on D1,
  G2 and G3. Reserve `Point.id` from both ends before defaulting a missing
  edge ID. Require two `[node_id, point_id]` pairs with UUIDv4 Node IDs.
  Reject handles, even matching ones. Preserve shared points and keep
  the existing dual-format reader separate.
- [ ] **D3 — Select one start.** Keep the reachable subgraph of one
  [local start](../../src/graphon/engine/README.md#entry-selection).
  Retain shared successors and reject dangling bindings.
- [ ] **D4 — Load a single-graph package.** Combine D2, D3 and G5 in
  `load(dsl)`. Include unconnected outputs when reserving point IDs.
  Return a finalized package without importing the converter, Engine
  or node factory, including through [package exports](../../src/graphon/dsl/__init__.py).
- [ ] **D5 — Partition nested scopes.** Group by direct owner and reuse
  D4's local edge checks before start selection. Reject ambiguous or
  cyclic ownership, duplicate Node UUIDs and cross-scope edges.
- [ ] **D6 — Load a multi-graph package.** Select one start per retained
  scope. Bind nested and explicit `ref_graph_id` targets in one flat
  package. Include shared definitions once, not once per caller.

### DSL Converter

Work on documents only. Each increment must reject any older document it
cannot convert completely. No conversion step gates `load`, registration
or execution.

- [ ] **C1 — Translate legacy Node IDs.** Once D2 defines the current
  edge format, expose `convert(dsl) -> (current_dsl, changed)` for
  supported documents with explicit pairs. Resolve original scopes,
  then rewrite each declaration and its references with one UUIDv4.
  Check the [change flag and idempotence](../acceptance.md#dsl-boundary).
- [ ] **C2 — Convert explicit handles.** Extend conversion to complete
  legacy handle pairs. Retain shared Point IDs. Never invent missing IDs.
- [ ] **C3 — Convert output declarations.** Map End and Answer to Output
  without losing bindings, templates, attachments or successors.
- [ ] **C4 — Convert legacy route bindings.** Wait for the downstream
  configuration contract, not the running replacement required by N3.
  Map known legacy roles to explicit bindings without interpreting
  current IDs or adding an IF-ELSE schema to core.

### Event routing

Follow B1 and R1 in the [review and merge order](#review-and-merge-order).
Routing needs neither the DSL converter nor the proposed Variable Pool
APIs. A host can assemble a package directly. Dispatch (E3) waits for
the package binding (E2.1) and recovery of committed work (R2).

#### Node Events

- [x] **B1 — Define the selection event.** [#498](https://github.com/langgenius/graphon/pull/498)
  added [`BranchSelectedEvent`](../../src/graphon/node_events/README.md#branch-selection)
  with just the selected `exit_id`.

#### Graph Execution

- [ ] **R1 — Commit the choice.** After G3, record a [Branch Decision](../../src/graphon/engine/README.md#branch-decision)
  on one attempt with its pending work, including an empty work set.
  For a selected output, record `(node_id, exit_id)` on the attempt.
  Pass `source.id` as the runtime `exit_id` parameter. Keep
  `NodeAttempt.exit_id` and `BranchSelectedEvent.exit_id` unchanged.
  R1 does not import the B1 event or store a package.
- [ ] **R2 — Restore pending work.** Save and reload that outcome. A
  committed choice cannot be evaluated again on resume.

#### Engine

- [ ] **E1 — Validate one selection.** After B1 and G3.1, resolve the event
  against the invoking node's declared exits. Reject missing required,
  repeated or unknown choices before dispatch. Preserve plain steps.
- [ ] **E2 — Resolve matching work.** Use the validated point and G2 edges
  to find [zero or more successors](../acceptance.md#branch-selection).
  Rule out unselected paths for joins. Do not start work yet.
- [ ] **E2.1 — Bind a Graph Package.** After G4.2 and E2, bind routing
  and all node implementations to a finalized package. Accept an optional
  Graph Execution without fetching definitions or dispatching work.
- [ ] **E3 — Dispatch after commit.** Wire E2.1 to R2 using a real node
  supplied by the host. Dispatch pending work only after commit.
  Resume without repeating a completed successor. This needs neither
  DSL loading nor a new registry. The full
  [batch scenario](../acceptance.md#routing-and-recovery-in-a-batch)
  is a later integration check.
- [ ] **E4 — Retire failure handles.** After N2, remove the special route
  from [failure handling](../../src/graphon/engine/event/node_failure.py).
  Check [graph construction](../../src/graphon/graph/graph.py) and
  [reply gating](../../src/graphon/engine/filter/builtin/response_stream/frame_graph.py)
  no longer infer a branch from the strategy. Preserve ordinary retries
  and failures.

#### Nodes

- [ ] **N1 — Wrap an invocation.** After B1, translate only a configured
  exception into the same event. Pass through other exceptions. Preserve
  native choices and support an explicit success binding for plain steps.
- [ ] **N2 — Inject a handler.** After N1 and E3, let the host install that
  wrapper around a registered invocation before generic failure handling.
  Exercise the [caught and uncaught paths](../acceptance.md#exception-routing).
- [ ] **N3 — Retire built-in IF-ELSE.** First exercise the downstream
  replacement through E3, including its fallback. Remove the
  [default factory binding](../../src/graphon/dsl/node_factory.py) with the
  built-in node. N2 precedes N3 for review order only. E4 and N3 can
  land independently.

## Decision log

Graph and Node identity survive edits. A finalized package fixes their
contents for execution without making editing impossible. A flat collection
avoids making one caller own a shared definition. Neither equal IDs nor a
matching call path is enough to substitute a new package on resume.

Putting the policy in the node leaves exit identity stable when a case,
fallback or exception mapping changes. A selected exit without edges is a
successful end to that path. Inferring a fallback from `"false"` or from a
missing edge would change the node's decision.

Keep the loader independent of conversion so the converter can move
downstream. Once [callers](../../examples/slim_llm/dsl.py) use the new
path, retire the old loader and dual-format reader separately. Do not
keep a compatibility mode or rewrite stored data in Graphon.

## Validation and outcome

G1–G3, D1, V1–V3 and B1 are on `main` as of
[`be26277`](https://github.com/langgenius/graphon/commit/be2627781c7c2953af693f91835d4a87d3022b51).
The [point reader tests](../../tests/dsl/test_edge_points.py) cover both
forms. Neither [`inspect()` nor `loads()`](../../src/graphon/dsl/importer.py)
calls that reader. Today's [frame creation](../../src/graphon/engine/frame.py)
still builds children from the parent's scoped configuration. G2's
[structural Edge](../../src/graphon/graph/structure.py) is separate from
the [mutable runtime Edge](../../src/graphon/graph/edge.py). V3's
[declaration](../../src/graphon/variables/declaration.py) coexists with the
[segment-based variable types](../../src/graphon/variables/variables.py).

For each box, demonstrate its stated behavior with real objects, then follow
the [repository checks](../../CONTRIBUTING.md#testing-and-validation).
Run `just test` and `just check` against that PR alone. Review its entire
diff against `main`, including public imports and documentation links.
Use the [acceptance scenarios](../acceptance.md#executor-feature-tests) for
integration once the relevant contracts have landed. Approval alone does
not unlock the next change.
