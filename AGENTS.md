# AGENTS.md

## Reference

This repository enforces the "Single Source of Truth" standard, which means one piece of information should NOT be
repeated at multiple place. It MUST only live at its original place, which should be the code and its comments.

Use the following ordered list to source references:

1. [OpenAPI schema](docs/api/openapi.yaml): This OpenAPI schema serves as a design document, the implementation MUST
   always match it. To change the behavior, this schema file MUST be updated first.
2. [Source code](src): source code is always the ground truth for implementation details.
3. [The exported chat](docs/chat-export-discuss-and-design.json): Currently the project is at its very early stage.
   The author has previously discussed and finalized the idea within OpenWebUI, this is the exported chat that captures
   the whole discussion. Use this as reference if no source code can be found for a given topic.
   + Later messages always override previous messages, double check the chat so you don't take early overridden
     decisions as final decision.

## Language conventions

- Use **English** for everything.

## Code quality and style rules

These sections describe the rules/items to watch out for when writing or
reviewing code. When writing or reviewing code, look for bugs from the
following perspectives:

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
- File size budget: all main source code files must stay at or below 800 lines — scope: `src/`, test files excluded
  (`tests/`). A change that would push a file past the cap must refactor it first: split by cohesive responsibility
  into named modules. Grab-bag files (`utils.py`, `helpers.py`, `common.py`) are forbidden. They just relocate the
  problem.
- HTTP layer (FastAPI): FastAPI's default handler maps `RequestValidationError` to HTTP 422, but the schema requires
  request validation failures as `400 BAD_REQUEST` in the standard error envelope (the `422` of the send endpoints
  is a business outcome, not a validation failure). Register a global `RequestValidationError` handler that
  overrides the framework default.

## Type checking — pyright, strict mode

Configured in `pyrightconfig.json` (`typeCheckingMode: "strict"`). Run through `uv run pyright`; imports
resolve from `.venv`, so run `uv sync` once after cloning or after dependency changes.

- Every function needs full parameter **and** return annotations. Use precise types
  (`tuple[bytes, int, tuple[int, int]]`) rather than bare `Any`.
- Functions that always exit or raise (e.g. `fail()`) must be annotated `-> NoReturn` so callers get control-flow
  narrowing (possibly-unbound variables after an `except` branch, unreachable returns, etc.).
- `Any` is acceptable only at the JSON boundary (values coming from `json.loads`) and at the argparse `Namespace`
  boundary; do not let it leak into XMPP/HTTP layer signatures.
- Gotcha: `isinstance(x, list)` narrows an `Any` value to `list[Unknown]` under strict mode, which then fails
  `reportUnknownArgumentType` on `len()`/subscripts. Prefer defensive unpacking (`code, data = payload` in a
  `try/except`) or `typing.cast("list[Any]", ...)` over chained isinstance checks.
- Do not silence diagnostics with `# pyright: ignore` unless there is a comment explaining why; restructure the code
  instead when possible.
- slixmpp / slixmpp-omemo are not fully typed. Confine the calls strict pyright cannot infer to thin wrapper
  functions inside the `xmpp/` layer (for the wrapper pattern see `tests/integration/xmpp_server.py`); do not
  scatter `# pyright: ignore` through HTTP routes or business logic.

## Lint & format — ruff

Configured in `ruff.toml`. ruff and pyright come from the `dev` dependency group in `pyproject.toml` (exact
versions pinned by `uv.lock`); run them through `uv run ruff ...` / `uv run pyright`.

- Code must be `ruff format`-clean.
- Typical fixes the ruleset enforces:
  - `UP012`: `.encode()` instead of `.encode("utf-8")` (UTF-8 is the default).
  - `ISC004`: parenthesize implicitly concatenated strings when they sit inside a collection literal, or split them
    across lines inside existing parentheses.
- No unused imports/variables (F401/F841); no bare `except:` (E722).
- Max line width: 120 chars
- 2-space indentation for py src

## Testing — must run before finishing a change

From this directory:

```bash
uv sync                              # keep .venv / uv.lock in sync
uvx reuse@6.2.0 lint                 # license compliance (REUSE.toml declares the repo defaults)
uv run openapi-spec-validator docs/api/openapi.yaml   # valid OpenAPI 3.1 schema
uv run pyright                       # 0 errors (strict)
uv run ruff check .                  # all checks passed
uv run ruff format --check .         # no diff
uv run python -m unittest discover -s tests   # unit + integration tests
```

The OpenAPI schema validation runs before the code checks in CI as well: `docs/api/openapi.yaml` is the design
source of truth (see Reference), so an invalid schema must fail before lint, type checking or tests. The validator
comes from the `dev` dependency group, so `uv.lock` pins its exact version.

The `reuse` invocation above is pinned to the exact version CI runs (`.github/workflows/tests.yml`). `REUSE.toml`
declares the repository's default licenses: a new file must either carry a valid SPDX header or be covered by a
`REUSE.toml` entry, otherwise the violation surfaces only in CI.

The discover command also runs the integration tests in `tests/integration/`,
which drive the local Prosody stack in `tests/xmpp_server/` through docker
compose (c2s, TLS, MUC, file share, MAM/PEP) and skip automatically when
`docker compose` is unavailable. The same stack serves manual development; see
`tests/xmpp_server/README.md` for accounts, ports and client setup.

During development iterations, run only the unit tests (they never touch
docker):

```bash
uv run python -m unittest discover -s tests/unit
```

The full suite above must still run before finishing any change.

HTTP route tests use the same `unittest` stack, not pytest (do not add it):
`unittest.IsolatedAsyncioTestCase` driving the ASGI app directly with
`httpx.AsyncClient(transport=httpx.ASGITransport(app=...))`.

Once routes exist, a contract alignment test must compare the
`(path, method)` set exposed by `app.openapi()` against `docs/api/openapi.yaml`
exactly (both directions: no implemented-but-undocumented route, no
documented-but-unimplemented path). This is what turns "the implementation
must match the schema" (see Reference) into a CI gate, since
`openapi-spec-validator` only checks the YAML's validity.

### Test isolation

- Unit tests share nothing: each test writes its SQLite database and any other files into its own temporary
  directory (`tempfile`), never a fixed path.
- The local Prosody stack is shared across integration tests, so PEP device lists, MUC memberships and MAM
  archives accumulate between cases. Tests that need clean XMPP state must not depend on the persistent state of
  the fixed accounts: register ephemeral accounts (`register-user.sh` / `prosodyctl register`) and create MUC
  rooms with random names (e.g. a per-test uuid prefix) instead of reusing long-lived state.

When touching `pyproject.toml`, also run `uv build` to catch packaging problems early.

## Operational rule

- uv owns the entire Python setup: interpreter, virtualenv, and dependencies. NEVER use pip directly, NEVER create or
  activate a virtualenv manually, and NEVER install a system Python for this repo — uv downloads the pinned interpreter
  on demand.
  - `uv sync` to create/update `.venv` from `uv.lock` (also run once after cloning).
  - `uv add` / `uv remove` to change dependencies; `uv python pin` to change the Python version.
  - Run everything inside the environment through `uv run <command>` (e.g. `uv run python -m ...`); the `.venv`'s
    binaries are not activated in your shell.
  - `.python-version` and `uv.lock` are committed; do not add them to `.gitignore`.
- DO NOT touch git after making changes. User should review the change and manually stage the changes.
  - Do not mutate git state (stage, stash, commit, push, rebase, etc.) unless user explicitly asked you to do so.
  - Read-only operations are always fine, no user confirmation required.
