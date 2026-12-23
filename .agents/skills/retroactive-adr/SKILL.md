---
name: retroactive-adr
description: >-
  Mine, verify, filter, and draft Architecture Decision Records (ADRs) from
  historical AI sessions (Codex/T3/Claude/Gemini), git/PR discussions, and team
  docs/IM (e.g., Feishu/Slack/Wiki). Manual-trigger only for retroactive
  historical decision extraction—not for authoring new forward-looking ADRs.
disable-model-invocation: true
---

# Retroactive ADR Extraction

Extract **only** architecturally significant, merged, active decisions from
historical records, and write concise, self-contained, RFC-style ADRs focused
on decision context rather than implementation walkthroughs.

## Hard Gates (Apply in Order)

1. **Upstream Grounding (Action First):** Historical chats are leads, never
   truth. Always `git fetch` the latest upstream default branch and verify each
   candidate is merged and still active on `HEAD` (never trust stale local
   checkouts, open PRs/RFCs, oral consensus, or deleted/reverted work).
2. **Ownership / Reviewability:** Default to decisions authored or explicitly
   driven in design/review by the requester so they can accurately review them.
   Exclude teammate-driven decisions unless team-wide archaeology is explicitly
   requested.
3. **Architecturally Significant Only:** Keep only decisions with **high
   reversal cost** that shape:
   - Execution, concurrency, or durability/persistence models
   - Cross-boundary ownership (e.g., Engine ↔ Host, Service ↔ Client, public API contracts)
   - Cross-boundary persisted or wire contracts shared with external callers or hosts
   - System-wide invariants constraining multiple subsystems or external callers

   **Explicitly reject** (exclusion rules take precedence when external callers'
   interaction model does not change; these belong in PR descriptions, module
   docs, release notes, or test guides—not ADRs):
   - Local bug fixes and compatibility patches
   - Internal refactors or moving functions/classes within existing layering
   - Routine removal of expired deprecation shims
   - Internal algorithm, data-structure, or component-private state/snapshot
     optimizations whose external semantics do not change (even if they bump a
     component-internal serialization version)
   - Test-fixture conventions, validation micro-rules, or release/chore PRs

Report any inaccessible sources or blind spots explicitly rather than implying
complete coverage.

## Workflow

1. **Multi-Source Discovery & Verification:**
   - Inventory and deduplicate historical sessions (skip empty/ping/duplicate
     runs). For >15 sessions, fan out structured JSON extraction across fast
     subagents in bounded batches.
   - Verify every surviving candidate against fetched upstream `HEAD` and git
     history.
   - Run parallel subagents to retrieve merged PR bodies, review threads, and
     team docs/IM (e.g., Feishu/Slack/Wiki) to recover rejected alternatives and
     external constraints absent from code.
2. **Shortlist Checkpoint (Default):** Present a concise **Keep / Drop (with
   1-line reason)** table before drafting full ADRs, unless the user asks to
   execute end-to-end.
3. **Draft Self-Contained RFC-Style ADRs:**
   - Write in English (unless requested otherwise), ordered chronologically
     (`0001-<slug>.md`, ...), plus an index `README.md`. Target ~350–600 words
     per ADR.
   - **YAML frontmatter (non-default rules):**
     - Quote `id` (`"0001"`) and `date` (`"YYYY-MM-DD"`) to prevent YAML type coercion.
     - Use integer list for `prs` (`[151, 182]`) so `#` never becomes a YAML comment.
     - `status` is `Accepted` (or `Superseded` if fully replaced)—**never** `Accepted (Amended)`.
     - Maintain relationship keys **one-directionally on the newer ADR only**
       (`updates: ["0002"]` or `supersedes: ["0002"]`); omit when empty and do
       not add `updated_by`/`superseded_by` to the older ADR's frontmatter.
   - **RFC immutability & banners:**
     - When a later ADR updates or supersedes an earlier one, add clickable
       Markdown banners immediately below `# ADR-XXXX: <Title>` on both files
       (`> **Updates:** [...]` on the newer, `> **Updated by:** [...]` on the older).
     - **Never** append "Subsequent Update" or later-timeline prose to an
       accepted ADR's body.
   - **Exact 4-section skeleton** (plus optional `## References` for external
     articles, RFCs, or papers—do not list repository source files there):
     1. `## Motivation` — **Paragraph 1 (mandatory):** state the concrete
        problem and what breaks without the change directly (no history
        preamble). Follow only with external constraints invisible in code.
     2. `## Decision` — Core semantics, contracts, invariants, and ownership
        boundaries (one core decision per ADR).
     3. `## Alternatives Considered` — 2–3 genuinely debated alternatives and why
        each failed under the constraints at the time. No strawmen.
     4. `## Consequences` — Positives, trade-offs/upper bounds, caller/host
        responsibilities, and explicit boundaries/non-goals.
   - **Self-contained, zero leakage, zero PR noise:**
     - Understandable by a reader familiar with the codebase without external
       chats, trackers, or host repos.
     - **Forbidden in prose:** internal ticket IDs (`ENG-123`, `JIRA-456`),
       chat/tool names (`Feishu`, `Slack`, `Codex`, `T3`), internal codenames,
       bare PR numbers (`#123`), and commit hashes (keep PRs only in frontmatter).
     - **Forbidden PR-spec noise:** private helper/class names (`_FooHelper`),
       field-level validation trivia (`StrictInt`, `ge=1`, regexes, `frozen=True`),
       file-move inventories, or side-quest test patterns.
4. **Automated Verification & Repo Landing:**
   - Validate YAML schema (quoted `id`/`date`, int `prs`), chronological dates,
     one-directional frontmatter + clickable header banners, relative links,
     referenced public symbols on upstream `HEAD`, zero prose leakage/noise,
     and RFC prose immutability.
   - Before committing, check existing repo doc linters (e.g., top-of-file
     freshness comments or rolling staleness checks). ADRs are immutable records
     and must be excluded from staleness checks while kept under link checks.
