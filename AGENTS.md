# AGENTS.md

## Reference

This repository enforces the "Single Source of Truth" standard, which means one piece of information should NOT be
repeated at multiple place. It MUST only live at its original place, which should be the code and its comments.

Use the following ordered list to source references:

1. [docs](docs): This folder contains design documents, the implementation MUST always match them. To change the
   behavior, these doc files MUST be updated first.
2. [Source code](src): source code is always the ground truth for implementation details.

## Language conventions

- Use **English** for all text in this repo: documents, comments, code, etc.

## Code quality and style rules

These sections describe the rules/items to watch out for when writing or reviewing code. When writing or reviewing
code, look for bugs from the following perspectives:

- Bug detection and correctness: Logic errors, off-by-one mistakes, race conditions, unhandled edge cases, incorrect
  assumptions, regressions.
- Test coverage and test quality: Coverage gaps, weak assertions, tautological tests, missing scenarios. Are key code
  paths tested? Do tests actually validate correct behavior? Are unit tests well-structured with meaningful assertions?
- Performance and security: Inefficiencies, resource leaks, injection risks, insecure defaults, exposed secrets,
  missing input validation.
- Code quality and style: follow existing pattern (project conventions), no dark magic, no hacky solution/workaround,
  no complex logic without comments. Maintainability is the first priority.
  - Single Source of Truth for Comments: Only explain logic at its original/primary location. Other places referencing
    this logic MUST use pointers (e.g., `see Component/File`) and MUST NOT repeat the same explanation.
- File size budget: all main source code files must stay at or below 800 lines — scope: main source. Test files are
  excluded. A change that would push a file past the cap must refactor it first: split by cohesive responsibility
  into named modules. Grab-bag files (`Utils.kt`, `Helpers.kt`, `Common.kt`) are forbidden. They just relocate the
  problem.
- Prefer the solution that fail fast and cause no silent data loss. If loss is unavoidable, we must fail loudly.

## Testing — must run before finishing a change

From this directory:

```bash
uvx reuse@6.2.0 lint                                         # license compliance (REUSE.toml declares the repo defaults)
uvx openapi-spec-validator@0.9.0 docs/openapi-schema.yaml    # valid OpenAPI 3.1 schema
# TODO: unit test and coverage test
```

## Operational rule

- Always use worktree and feature branch to implement changes. Prefer the worktree support from the harness.
- Before implementing any code, first check the reference documents and dependencies. If those have internal conflicts
  and/or don't agree with each other, stop and ask user to clearify, or suggest how to tweak the docs to match the
  dependencies/code/protocol. ONLY start implementing after all reference materials and user instructions matches.
- Track deferred tasks in `docs/99-TODO.md`, so it's not silently discarded
  - Avoid deferring tasks unless it is impossible to do now (for example, modules or code it depends on is not implemented yet).
    If the task can be done and should be done, but just add complexity or take more time, ask user and make your suggestion.
