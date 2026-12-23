---
id: "0001"
status: Accepted
date: "2026-06-15"
prs: [151, 182, 184]
---

# ADR-0001: Run LLM Polling Inside `LLMNode` Instead of Workflow Suspension

## Motivation

Long-running generative models—especially video generation models—frequently run longer than the ~10-minute single-invocation timeout imposed by serverless model plugin runtimes, so plugins cannot block until generation finishes. At the same time, host workflow execution ceilings had expanded to roughly 1 hour, comfortably covering these generation jobs.

Reusing Graphon's workflow-level pause/resume mechanism to poll across workflow suspensions would force full-graph snapshot persistence, durable external timer/wakeup infrastructure, and complex interactions with parallel branches and containers—all to bridge a gap between a 10-minute plugin ceiling and a 1-hour workflow budget.

## Decision

1. **Execute long-running model polling continuously inside `LLMNode` without suspending the workflow:**
   - Model runtimes opt into polling through a dedicated polling protocol (`start_llm_polling` / `check_llm_polling`) returning a polling status (`running`, `succeeded`, or `failed`) alongside opaque plugin-owned continuation state. Non-polling models remain unaffected on the standard invocation path.
   - While waiting between polls, `LLMNode` stays active and emits progress events while the engine dispatcher remains responsive to external control commands (such as abort or pause). Once generation succeeds, the terminal output rejoins the normal LLM completion path.
2. **Keep the polling boundary strictly model-layer and aligned with plugin wire contracts:**
   - Because polling does not participate in workflow suspension or persistence, the polling protocol carries no workflow orchestration identifiers (such as workflow run or node IDs).
   - Polling cadence and expiration hints returned by plugins use strictly positive integer seconds, matching downstream plugin daemon and SDK wire contracts rather than silently accepting fractional values that transport layers cannot represent.

## Alternatives Considered

1. **Block and poll inside the model plugin:** Rejected because plugin invocations are capped at ~10 minutes by serverless/plugin-daemon boundaries, causing long video-generation jobs to time out mid-flight.
2. **Suspend and resume the workflow graph on every polling cycle:** Rejected because full-graph checkpointing, durable wait records, and external timer scheduling introduce heavy operational and engine complexity that is unnecessary when host workflow runtimes already permit ~1-hour executions.
3. **Keep workflow/node identifiers on the polling protocol for hypothetical future suspension:** Rejected because unused orchestration metadata leaks engine internals into the model runtime layer and misleads adapter authors into assuming polling integrates with workflow persistence.

## Consequences

- **Positive:** Long-running model generation works across hosts with no external scheduler or durable-timer dependency, while preserving responsive abort/pause handling and a clean model-runtime boundary.
- **Trade-off / Upper Bound:** Because the worker thread remains occupied for the duration of polling (bounded by configured wait limits and attempt caps), this model only applies to jobs that fit within a single host workflow execution window (roughly up to ~1 hour).
- **Boundary:** Workloads that must wait for hours or days without holding a worker process are outside this model and should use Graphon's workflow pause/resume mechanism instead.

## References

- [src/graphon/nodes/llm/runtime_protocols.py](../../src/graphon/nodes/llm/runtime_protocols.py)
- [src/graphon/model_runtime/entities/llm_entities.py](../../src/graphon/model_runtime/entities/llm_entities.py)
