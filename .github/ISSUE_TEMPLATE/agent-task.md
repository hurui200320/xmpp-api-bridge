---
name: Agent task
about: A self-contained task ticket that an agent or LLM can implement autonomously, from reading to PR
title: ''
labels:
  - feature
---

<!--
Fill-in rules for the author:
- This issue is the implementing agent's complete specification. The agent never asks
  follow-up questions, so every fact it needs must live in this issue or at an exact
  link. An ambiguous issue gets rejected, not guessed at.
- Repo-wide rules (worktree and branch policy, uv-only tooling, module boundaries,
  testing and coverage gates) live in AGENTS.md and apply automatically. Restate here
  only what is specific to this task.
- Set the issue type to Task and record the relationships natively so GitHub tracks
  them, then keep the lines below in sync:
  gh issue create --template "Agent task" --type Task --parent <epic-number> \
      --blocked-by <n,n> --title "Phase X.Y.Z: <imperative summary>"
  (existing epics and tasks use the native sub-issue and blocked-by features)
- Delete these HTML comments before submitting.
-->

## Context & Parent
- Parent Epic: #<n>
- Blocked by: #<n>, #<n>
- Milestone: <milestone name>
- Related Specs: <exact paths and section names, e.g. docs/30-NATS-RPC.md "Subject and Payload Model"; XEP links with section numbers; AGENTS.md "<section title>">

## Goal
<!-- One short paragraph: what exists once this task is done, and why. State the outcome, not the implementation steps. -->

## Interface / Design Constraints
<!-- The task-specific contract: exact file paths, function signatures, integration points, and which docs/ files this task must update first when it changes documented behavior. Global invariants (single homes, NATS wire boundary, pyright strict, etc.) already live in AGENTS.md; reference them by section, do not restate. -->

## Non-goals
<!-- Explicitly out of scope. Anything not promised under Goal or Interface / Design Constraints is out of scope too; list here only what an agent could plausibly assume is included. -->

## Acceptance Criteria
<!-- Checkboxes a reviewer can verify mechanically without asking questions. Name the files and the scenarios. The full pre-finish gate list lives in AGENTS.md "Testing — must run before finishing a change" and must pass as-is; do not restate the commands here. -->
- [ ] Docs listed under Interface / Design Constraints are updated in the same PR, so behavior and docs no longer diverge
- [ ] Unit tests `tests/unit/test_<module>.py` added, covering: <scenario>, <scenario>, <scenario>
- [ ] Integration impact stated: which real collaborators this touches (NATS, Prosody, OMEMO), or "unit-only change"
- [ ] Deferred leftovers (if any) are recorded in docs/99-TODO.md, not silently dropped
- [ ] Delivered as one PR from a feature branch, with the PR body linking this issue using a closing keyword
