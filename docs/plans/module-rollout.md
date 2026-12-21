<!-- knowledge
last_checked: "2026-12-21T05:17:19Z"
-->
# Incremental rollout of graph contracts and routing

**Status:** Active · **Last update:** 2026-12-21 · [Issue #475](https://github.com/langgenius/graphon/issues/475)

## Objective

Keep [#477](https://github.com/langgenius/graphon/pull/477) documentation-only.
Each implementation PR owns one change and its module's key decision.
Target [current DSL only](../README.md#load-only-the-current-dsl) and
[one exit-selection protocol](../README.md#keep-control-flow-independent-of-node-types)
for normal results and handled exceptions. Data migration belongs downstream.

## Review and merge order

> **User story** · As a reviewer, I want to see which change can land on its own so that I can merge it without waiting for unrelated work.

[![G3, D2 and V3 can proceed independently. P1 needs V3. G5 needs G4 and V3. D4 needs D2, D3 and G5. Conversion is a separate track after D2, never a prerequisite for loading.](../diagrams/module-rollout.svg)](../diagrams/module-rollout.svg)

Green means merged. Blue means ready to start, not approved for merge.
Solid arrows are prerequisites. Dashed arrows sequence reviews within a
module. Follow the arrows, not the columns.

**Review in parallel:** [G3](https://github.com/langgenius/graphon/pull/495),
[V3](https://github.com/langgenius/graphon/pull/496), a revised D2, and
[B1 and R1](#event-routing). No routing change needs a DSL converter or
the proposed Variable Pool APIs.

**Use [#497](https://github.com/langgenius/graphon/pull/497) for D2**, not
its [proposed IF-ELSE validator](https://github.com/langgenius/graphon/blob/7bf888b61b96ceaa314c3426dee7ed1f416eaf68/src/graphon/dsl/if_else_routes.py).
That validator assigns meaning to fallback and failure IDs. No later step
needs it.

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
  Reject duplicate local point definitions. Changing the caller's configuration
  must not change an existing node.
- [ ] **G4 — Validate topology.** Build a graph from local nodes and edges.
  Reject unknown endpoints, cycles and ambiguous starts. Check edge IDs
  against all point IDs, including exits not referenced by G2 edges.
  Derive the start from incoming edges without storing a second identifier.
- [ ] **G5 — Declare graph inputs and outputs.** Once G4 and V3 merge, use
  `Variable(name, type, None)` for each declaration. Enforce unique names
  within each list. Leave required-field policy to the host.

### DSL

- [x] **D1 — Read explicit points.** [#490](https://github.com/langgenius/graphon/pull/490)
  added [`read_edge_points`](../../src/graphon/dsl/README.md#edge-points)
  for explicit pairs and legacy node IDs with handles.
- [ ] **D2 — Read current edges.** Reuse D1's explicit point checks with
  G2 edges. Require two point pairs and reject handles, even matching ones.
  Preserve shared points and default only a missing edge ID. Document the
  [format boundary](../acceptance.md#dsl-boundary), not case or catch rules.
- [ ] **D3 — Select one entry.** Keep the reachable subgraph of one
  [local start](../../src/graphon/engine/README.md#entry-selection).
  Retain shared successors and reject dangling bindings.
- [ ] **D4 — Load a flat graph.** Combine D2, D3 and G5 in `load(dsl)`.
  Return one Graph in the result without importing the converter, Engine
  or node factory, including through [package exports](../../src/graphon/dsl/__init__.py).
- [ ] **D5 — Partition nested scopes.** Group by direct owner. Use D4's
  flat reader to validate local edges before entry selection. Reject
  ambiguous or cyclic ownership and cross-scope edges. Allow local ID reuse.
- [ ] **D6 — Load nested graphs.** Select an entry in each retained D5
  scope. Return the root and child Graphs with hierarchical IDs and
  preserve explicit `data.ref_graph_id` targets.

### DSL Converter

Work on documents only. Each increment must reject any older document it
cannot convert completely. No conversion step gates `load`, registration
or execution.

- [ ] **C1 — Convert explicit handles.** After D2 fixes the target shape,
  expose `convert(dsl) -> (current_dsl, changed)`. Translate complete
  handle pairs, preserve IDs and reject ambiguity. Check the
  [change flag and idempotence](../acceptance.md#dsl-boundary).
- [ ] **C2 — Convert output declarations.** Map End and Answer to Output
  without losing bindings, templates, attachments or successors.
- [ ] **C3 — Convert legacy route bindings.** Wait for the downstream
  configuration contract. Map known legacy roles to explicit bindings
  without interpreting current IDs. Do not add an IF-ELSE schema to core.

### Event routing

The G boxes refer to the same Graph changes as in the first diagram.
The downstream box is a prerequisite outside Graphon. B1 and R1 can
start independently: the event needs only an ID and the record uses G1.

```mermaid
flowchart TB
    B1["B1 · BranchSelected"] --> N1["N1 · Wrap an invocation"]
    B1 --> E1["E1 · Validate one selection"]
    G3["G3 · Local node"] --> E1
    E1 --> E2["E2 · Resolve matching work"]
    G2["G2 · Edges"] --> E2
    G1["G1 · Point"] --> R1["R1 · Commit the choice"]
    R1 --> R2["R2 · Restore pending work"]
    E2 --> E3["E3 · Dispatch after commit"]
    R2 --> E3
    N1 --> N2["N2 · Inject a handler"]
    E3 --> N2
    E3 --> Host["Downstream<br/>Bind IF-ELSE"]
    N2 --> E4["E4 · Retire failure handles"]
    N2 -.-> N3["N3 · Retire built-in IF-ELSE"]
    Host --> N3
    classDef merged fill:#d8f5e9,stroke:#007454,color:#00583d
    classDef next fill:#e1eeff,stroke:#2362b3,color:#124b93
    classDef host fill:#fff3e7,stroke:#9f7149,color:#653f24
    class G1,G2 merged
    class G3,B1,R1 next
    class Host host
```

#### Node Events

- [ ] **B1 — Define the selection event.** [`BranchSelected(exit_id)`](../../src/graphon/nodes/README.md#branch)
  carries only an opaque ID. No scheduler or condition logic.

#### Graph Execution

- [ ] **R1 — Commit the choice.** Record a [Branch Decision](../../src/graphon/engine/README.md#branch-decision)
  on one attempt with its pending work, including an empty work set.
- [ ] **R2 — Restore pending work.** Save and reload that outcome. A
  committed choice cannot be evaluated again on resume.

#### Engine

- [ ] **E1 — Validate one selection.** After B1 and G3, resolve the event
  against the invoking node's declared exits. Reject missing required,
  repeated or unknown choices before dispatch. Preserve plain steps.
- [ ] **E2 — Resolve matching work.** Use the validated point and G2 edges
  to find [zero or more successors](../acceptance.md#branch-selection).
  Rule out unselected paths for joins. Do not start work yet.
- [ ] **E3 — Dispatch after commit.** Wire E2 to R2 using a real node
  supplied by a [host factory](../../src/graphon/graph/graph.py).
  Dispatch only after commit, without requiring DSL or a new registry.
  [Resume](../acceptance.md#routing-and-recovery-in-a-batch) must not
  duplicate a completed successor.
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

Putting the policy in the node leaves exit identity stable when a case,
fallback or exception mapping changes. A selected exit without edges is a
successful end to that path. Inferring a fallback from `"false"` or from a
missing edge would change the node's decision.

Keep the loader independent of conversion so the converter can move
downstream. Once [callers](../../examples/slim_llm/dsl.py) use the new
path, retire the old loader and dual-format reader separately. Do not
keep a compatibility mode or rewrite stored data in Graphon.

## Validation and outcome

G1, G2, D1, V1 and V2 are on `main` as of
[`8424080`](https://github.com/langgenius/graphon/commit/8424080f48cf05be75b7a5308c75242207e6abd5).
The [point reader tests](../../tests/dsl/test_edge_points.py) cover both
forms. Neither [`inspect()` nor `loads()`](../../src/graphon/dsl/importer.py)
calls that reader. [`graphon.graph.Edge`](../../src/graphon/graph/edge.py)
remains mutable, and [`graphon.variables.Variable`](../../src/graphon/variables/variables.py)
is still a union of segment-based types.

For each box, demonstrate its stated behavior with real objects, then follow
the [repository checks](../../CONTRIBUTING.md#testing-and-validation).
Run `just test` and `just check` against that PR alone. Review its entire
diff against `main`, including public imports and documentation links.
Use the [acceptance scenarios](../acceptance.md#executor-feature-tests) for
integration once the relevant contracts have landed. Approval alone does
not unlock the next change.
