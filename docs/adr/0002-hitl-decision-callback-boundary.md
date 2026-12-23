---
id: "0002"
status: Accepted
date: "2026-06-23"
prs: [185]
updated_by: ["0003"]
---

# ADR-0002: Define the HITL Decision Callback Boundary

> **Updated by:** [ADR-0003: Generalize Host Pause Reasons to `ExternalWait`](0003-generalize-pause-reasons-to-external-wait.md)

## Motivation

Embedding product-level Human-in-the-Loop (HITL) form schemas, input field types, delivery channels, submission validation, and form repository protocols inside Graphon coupled every host product iteration to upstream engine releases and leaked host domain concepts into Graphon's public API and persisted snapshots.

Graphon is a pure workflow execution library with no database, user directory, notification transport, or UI layer. As host HITL requirements expanded beyond basic text forms—adding richer input types, notification routing, submission persistence, expiry policies, and idempotent resume semantics—keeping form semantics inside the engine forced lockstep breaking changes across repositories. Meanwhile, production databases already held persisted snapshots containing legacy `human_input_required` pause reasons with embedded form payloads, which still had to deserialize cleanly without locking legacy form fields into Graphon forever.

## Decision

1. **Split ownership cleanly: Graphon owns pause/resume control flow; the host owns HITL product semantics:**
   - `HumanInputNode` acts strictly as a synchronous decision translator over a single host-supplied `HITLCallback`. Given read-only execution context (`HITLContext`), the host returns an exhaustive control-flow decision—pause (`PauseRequested`), complete (`Completed` with typed `Segment` inputs/outputs and chosen branch), or expire (`Expired`)—which Graphon translates into engine pause events or normal node completion.
   - Form definitions, UI rendering, notification delivery, persistence, submission decoding, file reconstruction, expiry policy, and resume idempotency/locking belong entirely to the host. `HumanInputNodeData` carries no product form schema and passively preserves unknown DSL fields for round-trip compatibility without interpreting them.
2. **Normalize legacy pause payloads strictly at the deserialization boundary:**
   - Persisted `human_input_required` pause reasons are decoded into canonical `HitlRequired` (mapping legacy `form_id` to `session_id` alongside `node_id` and `node_title`) while intentionally discarding embedded form content, inputs, actions, and resolved defaults.
   - Persisted `pause_reasons` serve only to reconstruct paused-state events; resumption scheduling relies on the engine's paused-node tracking and re-enters the node on resume (restart-based resumption rather than serialized call-stack continuations).

## Alternatives Considered

1. **Keep form schemas and repository protocols inside Graphon:** Rejected because every host UI, field-type, or notification change would require synchronized releases across Graphon and the host, inflating Graphon's persisted snapshot surface with non-engine concerns.
2. **Return a generic `NodeRunResult` or event stream from the host boundary:** Rejected because returning `NodeRunResult` forces hosts to construct engine-internal status/event structures, while an event stream obscures the synchronous, exhaustive three-way decision (`PauseRequested | Completed | Expired`) the engine needs at execution time.
3. **Preserve legacy form fields on canonical `HitlRequired`:** Rejected because keeping form baggage accessible on the canonical model turns migration glue into a permanent contract and encourages hosts to read form state back out of Graphon pause reasons instead of their own session store.

## Consequences

- **Positive:** Host applications can iterate freely on HITL forms, channels, approval workflows, and persistence without changing Graphon.
- **Positive:** Legacy persisted snapshots deserialize safely while Graphon's runtime pause-reason contract stays minimal and host-agnostic.
- **Host Responsibility:** Because Graphon discards legacy form metadata on decode and stores only `session_id` on `HitlRequired`, the host must be able to resolve full form state from `session_id` (matching legacy `form_id`) in its own storage and must own submission idempotency, leasing, and crash recovery.

## References

- [src/graphon/nodes/human_input/entities.py](../../src/graphon/nodes/human_input/entities.py)
- [src/graphon/nodes/human_input/human_input_node.py](../../src/graphon/nodes/human_input/human_input_node.py)
- [src/graphon/entities/pause_reason.py](../../src/graphon/entities/pause_reason.py)
