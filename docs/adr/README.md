<!-- knowledge
last_checked: "2026-12-23T09:12:20Z"
-->
# Architecture Decision Records

These records document **architecturally significant** decisions in
`langgenius/graphon`—decisions with high reversal cost that shape execution
models, engine/host ownership boundaries, or persisted cross-release contracts.
Internal algorithms, local refactorings, bug fixes, and routine deprecation
cleanups belong in code comments, component guides, or PR descriptions rather
than ADRs.

Records are ordered chronologically by decision date and are self-contained: a
reader familiar with the codebase can understand the problem, external
constraints, chosen contract, rejected alternatives, and consequences without
consulting external discussions, issue trackers, or host repositories.

Metadata is stored in YAML frontmatter using RFC-style relationship keys
(`updates` / `updated_by`, and when applicable `supersedes` / `superseded_by`).
Accepted ADRs remain immutable in prose; when a later decision updates or
supersedes an earlier one, both documents carry a clickable Markdown banner
immediately below the title. Frontmatter schema and relationship symmetry are
checked by [tests/test_repository_docs.py](../../tests/test_repository_docs.py).

| ID | Date | Title | Status | Relationships | PRs |
| --- | --- | --- | --- | --- | --- |
| [0001](0001-llm-polling-execution-model.md) | 2026-06-15 | Run LLM Polling Inside `LLMNode` Instead of Workflow Suspension | Accepted | — | #151, #182, #184 |
| [0002](0002-hitl-decision-callback-boundary.md) | 2026-06-23 | Define the HITL Decision Callback Boundary | Accepted | Updated by [0003](0003-generalize-pause-reasons-to-external-wait.md) | #185 |
| [0003](0003-generalize-pause-reasons-to-external-wait.md) | 2026-11-27 | Generalize Host Pause Reasons to `ExternalWait` | Accepted | Updates [0002](0002-hitl-decision-callback-boundary.md) | #446 |
