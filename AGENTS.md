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
- Prefer the solution that fail fast and cause no silent data loss. If loss is unavoidable, we must fail loudly.

## Internal architecture invariants

These constraints come from the design discussion (see Reference item 3) and must hold in the implementation.
Until the corresponding code exists, this section is their home; afterwards the code and its comments are the
single source of truth and this section only points at the relevant modules.

- Single event loop: `slixmpp` and `uvicorn` must run on the same `asyncio` event loop in one process (startup
  order: SQLite init → slixmpp connect → `await uvicorn.Server(config).serve()`). Never operate slixmpp objects
  from another thread or a second loop.
- SQLite: one database file. Every connection sets `PRAGMA journal_mode = WAL`, `synchronous = FULL`,
  `foreign_keys = ON`, `busy_timeout = 5000`. OMEMO Storage `_store`/`_delete` calls commit immediately. Inbound
  OMEMO messages follow the atomic order: decrypt → build update JSON → persist into `updates` with COMMIT →
  wake long-poll waiters (Double Ratchet forward secrecy makes re-fetching impossible, so skipping the commit
  loses the message forever).
- Single homes: all runtime configuration lives in `src/xmpp_api_bridge/config.py` (the module docstring
  defines the environment-access policy); all DDL lives in one database module. No other module reads
  environment variables or executes schema statements.
- Single-account exclusivity: the bridge owns exactly one bot JID and never shares it with another client.
  With `purge_stale_devices_on_boot = true` (default), every startup overwrites the account's PEP device lists
  so only the current device remains: any other device on the account counts as stale, because the bridge is the
  account's only legitimate client. This converges the published list to the local OMEMO state after a database
  loss, a crash during recovery, or a restored backup. Never restore an outdated SQLite backup over a running
  OMEMO database.
- Media handling: stream into bounded temporary files under the configured temp dir and delete them in `finally`;
  no long-term file store.
- XML parsing: all inbound/outbound XML parsing uses `defusedxml`; `xml.etree.ElementTree` must not be imported
  anywhere.

## Module boundaries — Kotlin-style encapsulation

The codebase follows Kotlin/Java-style object orientation: each package exposes a small, typed API for the
resources it owns, and callers never reach past that API to the underlying resource. This section prescribes both
the implemented and the planned boundaries; where a referenced anchor does not exist yet (for example the slixmpp
client construction in `main.py`), the bullet is the requirement the upcoming code must satisfy. The rules govern
production code under `src/`; the white-box tests of a module may exercise that module's internals, including
underscore-prefixed names and package-internal entry points (see `tests/unit/test_database.py`, which constructs
`Database` directly around a raw connection instead of calling `Database.open()`).

- Immutable config objects: configuration is parsed once into frozen pydantic value objects shared by the whole
  program (see the frozen models in `config.py`). A component MUST receive the specific config section it
  needs (e.g. `XmppConfig`), never the whole parsed tree (`BridgeConfig`) and never values re-read from the
  environment (environment access is pinned to `config.py`, see the `Single homes` invariant above).
- Repository-gated database access: every read and write of stored data goes through a repository class
  or the OMEMO storage. No module outside the `db` package may import `sqlite3`/`aiosqlite` or touch the raw
  connection. Adding a table, column or query means extending the owning repository's public methods. Schema
  statements (DDL) are covered separately by the `Single homes` invariant above.
- Exposed db surface: outside the `db` package, data access goes through the repository classes (and the OMEMO
  storage) and atomic multi-statement blocks through `Database.transaction()` (see the `db/repositories.py` module
  docstring for the combination pattern, and the `Database` class docstring in `db/sqlite.py` for the cross-task
  transaction guard and the package-internal audience of the statement methods and the `connection` property).
  `Database`'s statement methods (`execute`, `execute_insert`, `fetch_one`, `fetch_all`) and the raw `connection`
  property are package-internal, reserved for the repositories and the OMEMO storage; calling them from outside
  the package, or handing them to another module so it can run its own SQL, bypasses the repositories and is a
  violation. Apart from the composition root's opening and wiring role (see the "Constructor wiring" bullet
  below), a component outside the `db` package may therefore hold a `Database` reference only to open
  transactions around repository calls.
- XMPP access through the wrapper: only the `xmpp/` wrapper package imports slixmpp (and slixmpp-omemo) and holds
  the live client. Business logic, dispatch and HTTP routes receive the wrapper's typed methods and plain value
  objects; they must never import slixmpp or operate client objects directly (this is the seam the type-checking
  and mock-hygiene rules below already assume).
- Constructor wiring: only the composition root (`main.py`) opens the `Database` and constructs repositories and
  the slixmpp client. Every other component receives its collaborators through constructor parameters (see the
  `__init__(db: Database, ...)` pattern in `db/repositories.py`), never by acquiring them itself.
- Underscore means internal: a leading underscore marks names that belong to their module or class
  (`self._connection`, module-private helpers). Other modules must not import or call them; sharing at package
  level happens only through the public names a module exposes (see the re-exports in `db/__init__.py`).
  Package-internal names that stay public carry no underscore; each one is declared in the owning module's or
  class's docstring and listed for its package in this section (e.g. `Database`'s statement methods). When a
  module reaches for an underscore-prefixed name, the owning package is missing a public method; add the method
  instead of reaching in. The added method performs the operation itself and must never hand out the underlying
  resource (a connection, cursor, or raw row tuple) to the caller.
- Value objects over raw rows: repositories return named record classes (e.g. `UpdateRecord`, `RoomRecord`; see
  `db/repositories.py`), so callers never decode SQLite tuples themselves.

## Implementation notes — known pitfalls

Pointers for upcoming implementation work; the details live in the schema and in the code once written.

- TLS trust in tests: the test stack's upload slot URLs use `https://127.0.0.1:5281/` behind the local CA
  (`tests/xmpp_server/certs/ca/ca.crt`). `httpx.AsyncClient` needs the same CA `ssl_context` as slixmpp for the
  XEP-0363 upload and `GET /v1/media/{media_id}` integration tests, otherwise TLS verification fails there.
- Media download SSRF handling: do not enable `follow_redirects`. Follow redirects in a manual loop with a hop
  cap, resolve DNS per hop, check the resolved IP against the private-address policy, and connect using the
  resolved IP while keeping the `Host` header (and TLS SNI) of the original hostname — this closes the
  DNS-rebinding hole.
- `POST /v1/messages/media` in FastAPI: receive the `payload` part as a form field (`Form()`) and validate the
  JSON manually (`model_validate_json`); FastAPI's generated OpenAPI will not map it to
  `$ref: SendMessageMediaRequest` (the contract alignment test only compares `(path, method)` sets, so this is
  expected, not a failure). Note that python-multipart treats a part carrying a `filename` as a file, so a client
  that puts a filename on the `payload` part arrives as an upload rather than a string — handle that case
  explicitly (reject or parse). Integration tests must cover a `payload` part carrying a
  `Content-Type: application/json` header.
- Integration-test MUC helpers: instant rooms on the test Prosody are semi-anonymous by default
  (`whois = "moderators"`). That is exactly right for `MUC_SEMI_ANONYMOUS_NOT_SUPPORTED` tests; a test that needs
  an OMEMO-capable room must set `muc#roomconfig_whois = "anyone"` and `muc#roomconfig_membersonly = true`
  through the XEP-0045 room configuration form.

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
uv run coverage run -m unittest discover -s tests/unit   # unit suite under coverage
uv run coverage report               # enforce the 95% unit coverage gate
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

CI runs three separate discovery steps instead of full-suite discovery:
`tests/unit` (unit coverage gate), `tests/integration` (integration coverage
gate) and the explicit `test_mock_hygiene.py` pattern. A new test module
placed elsewhere under `tests/` runs under local full-suite discovery but
would be skipped by CI unless a discovery step covers it.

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

Two lightweight gates go into the same test module (or the suite generally):

- Auth coverage: a static assertion that every registered route except
  `GET /v1/health` carries the auth dependency, so a forgotten
  `Depends(require_auth)` fails the suite instead of shipping an open route.
- Validation-envelope check: a unit test posting an invalid body (e.g.
  malformed JSON) to a JSON endpoint must receive the `400 BAD_REQUEST`
  standard envelope, never FastAPI's default `422` (see the HTTP layer rule
  in Code quality and style rules).

### Coverage gates

Two independent gates are enforced, one per test suite; they are never merged into a single combined number.
Line coverage takes the logical OR over all tests, so a strong suite can mask a weak one: unit tests that mock
everything can report 100% while the integration suite exercises nothing against the real server.

- Unit gate (active): at least 95% branch coverage over all of `src/xmpp_api_bridge`, measured on the
  `tests/unit` run alone. Scope and threshold live in `[tool.coverage.run]` / `[tool.coverage.report]` of
  `pyproject.toml`; CI runs `uv run coverage run -m unittest discover -s tests/unit` followed by
  `uv run coverage report`.
- Integration gate (active): measured on the `tests/integration` run alone, with its own threshold calibrated
  from the first real integration suite. The wiring (the threshold and the omit pattern, in the `Run integration
  tests with coverage` and `Enforce integration coverage threshold` steps) lives in `.github/workflows/tests.yml`.
  Its counted scope is the whole XMPP-related logic: the XMPP layer,
  message parsing, OMEMO, media handling (XEP-0363), dispatch and long-poll, and the HTTP routes. These modules
  are never omit-able. In particular, OMEMO must always be exercised against the real server, because mocking
  the crypto layer can produce perfect line coverage while the security properties are never validated. Only
  non-XMPP infrastructure may be omitted from the integration report: `config.py`, `main.py`, and the database
  module (`db/sqlite.py`). The omit list declares what integration tests must own, not what they may not touch.
  Because the database module is omitted from the integration gate, the atomic inbound-OMEMO order invariant (see
  `Internal architecture invariants`) is a unit-test responsibility.

### Coverage rules for tests

- Production code paths must be exercised in-process. Subprocess-driven tests (for example `ConfigCliTest`)
  validate the real entry point end to end but never feed either coverage gate, because `coverage` does not
  trace child processes.
- `# pragma: no cover` requires an adjacent comment explaining why the line cannot be exercised; restructure the
  code instead when possible. The `if __name__ == "__main__"` guard is excluded centrally in `pyproject.toml`.
- In async tests (`unittest.IsolatedAsyncioTestCase`) no coverage flags are needed: coroutines run on the same
  process and are traced normally. Every task or future created during a test must be awaited, or explicitly
  cancelled and joined, before the test returns; abandoned coroutines show as uncovered lines and can hide
  deadlocks.

### Mock hygiene

Coverage records which lines executed; it does not verify that assertions are meaningful. Mocks are allowed only
at a dependency seam declared by the module under test, and only when the real collaborator cannot run
hermetically. In review, every `mock.patch` target must be classifiable as a declared dependency of the module
under test: never mock the module under test itself, nothing below the seam being replaced, and no collaborator
of a collaborator.

- Allowed mock targets: the slixmpp client object (when testing the thin `xmpp/` wrapper layer) or the wrapper
  module (when testing business logic above it); outbound third-party HTTP, preferring `httpx.MockTransport` or a
  local test server so the real redirect/DNS policy code runs; wall-clock or monotonic time; environment
  variables via `mock.patch.dict`.
- Never mock: the database (use real SQLite in a temporary directory), the filesystem (use real temporary
  directories), and the OMEMO/crypto layer (slixmpp-omemo runs for real in-process; tests that need a live
  server belong to the integration suite).
- Every direct mock construction must pin a spec (`create_autospec` / `MagicMock(spec=...)`); `create=True` and
  unspec'd constructions are forbidden. Spec'd mocks fail at patch time when the attribute does not exist and at
  call time when signatures drift, so mock drift surfaces loudly instead of passing silently. The static gate in
  `tests/test_mock_hygiene.py` (a suite-level check: it scans the whole `tests/` tree and runs with the full-suite
  discovery, not the unit-only pass) enforces the mechanical part of these rules.
- A mock target outside the allow-list needs a justification comment at the patch site, mirroring the
  `pyright: ignore` convention.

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
- Before implementing any code, first check the reference documents and dependencies. If those documents have internal
  conflicts and/or don't agree with each other, stop and ask user to clearify, or suggest how to tweak the docs to
  match the dependencies/code/protocol. ONLY start implementing after every reference material and user instructions
  matches.
- Track deferred tasks in `docs/TODO.md`, so it's not silently discarded
  - Avoid deferring tasks unless it is impossible to do now (for example, modules or code it depends on is not implemented yet).
    If the task can be done and should be done, but just add complexity or take more time, ask user and make your suggestion.
