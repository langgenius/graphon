---
id: "0003"
status: Accepted
date: "2026-11-27"
prs: [446]
updates: ["0002"]
---

# ADR-0003: Generalize Host Pause Reasons to `ExternalWait`

> **Updates:** [ADR-0002: Define the HITL Decision Callback Boundary](0002-hitl-decision-callback-boundary.md)

## Motivation

When host applications needed engine-level pause/resume for non-HITL asynchronous work—such as delegating execution to external agents or asynchronous host services—`HitlRequired` from [ADR-0002](0002-hitl-decision-callback-boundary.md) could neither represent non-human waits cleanly nor identify which execution instance paused when a graph node ran inside loops or concurrent frames.

Without a generic host-wait primitive in upstream Graphon, hosts faced two damaging paths: either fork and vendor Graphon to ship custom pause reasons, or add a new `PauseReason` subclass for every host feature (pulling product taxonomy back into the engine's core union and persisted snapshots). Meanwhile, Graphon's shift toward explicit execution frames meant `node_id` alone was no longer sufficient to attribute a pause unambiguously to a specific node execution.

## Decision

1. **Introduce `ExternalWait` as the single general-purpose pause reason for host-managed waits:**
   - `ExternalWait` is an immutable `PauseReason` variant representing any node waiting on an external host-managed result (human input, external agents, or other async host services).
   - It pairs a namespaced `wait_type` (dot-separated ASCII identifier, with the `dify.*` namespace reserved for upstream Dify) with an opaque `wait_id` whose meaning and lifecycle belong entirely to the host.
   - It requires execution-instance identity (`node_execution_id` and `frame_id` in addition to `node_id` and `node_title`) so concurrent or repeated executions of the same graph node remain distinguishable across pause and resume.
2. **Deprecate `HitlRequired` without breaking existing callers or snapshots:**
   - `HitlRequired` is deprecated in favor of `ExternalWait` for all new pause reasons, while remaining in the `PauseReason` union so existing built-in `HumanInputNode` callers and historical persisted snapshots from [ADR-0002](0002-hitl-decision-callback-boundary.md) continue to work unchanged.

## Alternatives Considered

1. **Add a dedicated `PauseReason` subclass per host integration (e.g., external agent, approval, webhook):** Rejected because it re-couples Graphon's core schema and persisted snapshot union to host product features, requiring upstream engine changes for every new wait domain.
2. **Overload `HitlRequired.session_id` with string prefixes (e.g., `agent:<id>` vs. `form:<id>`):** Rejected because encoding wait taxonomy inside an untyped string prefix is fragile, mislabels non-human waits under a HITL type, and still lacks `node_execution_id` and `frame_id`.
3. **Maintain a host-vendored fork of Graphon for custom pause reasons:** Rejected because diverging from upstream creates severe merge and upgrade debt for a generic boundary capability that belongs in the engine itself.

## Consequences

- **Positive:** One stable engine primitive (`ExternalWait`) covers human input, external agents, and future host waits without further expansion of Graphon's `PauseReason` union.
- **Positive:** Frame-scoped execution identity aligns persisted pause reasons with Graphon's multi-frame execution model.
- **Host Responsibility:** Unchanged from [ADR-0002](0002-hitl-decision-callback-boundary.md), Graphon never interprets or persists host wait payloads; the host remains solely responsible for resolving wait state from `(wait_type, wait_id)`, enforcing timeouts/expiry, and guaranteeing resume idempotency and locking.
- **Boundary:** Existing `HumanInputNode` integrations continue emitting `HitlRequired` for backward compatibility; all new custom host wait nodes should emit `ExternalWait` directly.

## References

- [src/graphon/entities/pause_reason.py](../../src/graphon/entities/pause_reason.py)
