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
- File size budget: all main source code files must stay at or below 800 lines — scope: `src/`, test files excluded
  (`tests/`). A change that would push a file past the cap must refactor it first: split by cohesive responsibility
  into named modules. Grab-bag files (`utils.py`, `helpers.py`, `common.py`) are forbidden. They just relocate the
  problem.
- NATS wire boundary: all RPC payloads are UTF-8 JSON validated against `docs/nats-schema.yaml`. Malformed JSON,
  schema violations, and field-combination failures receive the standard `status=ERROR` / `BAD_REQUEST` reply defined
  in `30-NATS-RPC.md`; parser or validation exceptions must never escape without a typed reply after a request has been
  accepted for processing. Reject any command lacking a NATS reply inbox before validation or XMPP side effects.
  Core NATS transport failures remain transport errors rather than synthetic API replies.
- Probe HTTP layer: only `docs/40-Health-Probe.md` defines operational HTTP behavior. The implementation uses
  `asyncio.start_server` for bounded `GET /health` and `GET /ready` handling, not FastAPI/Uvicorn or business routes.
  Do not grow this listener into a general JSON/XML API, add keep-alive, or return internal diagnostics. Liveness never
  depends on NATS, XMPP, JetStream retention, or downstream consumers.
- Prefer the solution that fail fast and cause no silent data loss. If loss is unavoidable, we must fail loudly.

This project has automated checks for linting and formatting, during review, focus on actual logic instead of formatting.

## Trust and defense boundaries

Inbound XMPP data is untrusted input — RFC 6120 lets the peer send arbitrary bytes, and a buggy server sends
garbage without malice. The c2s server itself, however, is a deployment-time trust decision owned by the
operator's configuration and TLS authentication. From these two facts:

- Defend: anything inbound that can crash the process, wedge the event loop, or silently corrupt bridge
  state — framing and budget violations, inconsistent peer bookkeeping, and any peer element that would flip
  an internal state machine (counters, identities, latches). The reaction is either inert handling or a loud
  typed close (stream error / `status=ERROR` reply), never a silent state change. Internal facts must not be
  read out of peer-visible data; they travel in-process (for example the admission rejection side channel,
  the gate's outstanding-round marker).
- Do not defend: a malicious or buggy server's out-of-process capabilities (dropping, altering, duplicating,
  or withholding stanzas; fabricating message content or origins) and a compromised transport (TLS
  termination is the trust boundary). Validate where the protocol gives us a check — acknowledgement
  accounting closes the stream on inconsistency — but never build mechanisms premised on hostility: the
  Defend bullet's premise is arbitrary peer input (a buggy server sends the same bytes), so defending
  what the peer sends is never "building against a hostile server", and the out-of-process items above
  stay undefended however hostile the server is.

Review discipline: when a proposed defense cannot be classified by the two bullets above, resolve the
boundary question first (in the issue or docs) instead of merging a preventive mechanism "just in case".
Extra mechanisms for hypothetical attackers (rate limits, alerting, config knobs) are scope creep unless a
documented requirement demands them.

## Internal architecture invariants

These constraints come from the design discussion (see Reference) and must hold in the implementation.
The composed process now exists: the composition root is `src/xmpp_api_bridge/main.py` (construction, signals,
exit codes) and the application coordinator is `src/xmpp_api_bridge/application.py` (staged startup, supervision,
shutdown) with the event-production drain at `src/xmpp_api_bridge/transition_drain.py` (ordered transition
consumption and publication); their module docstrings are the single source of truth for the composed
lifecycle, and this section only points at the relevant modules.

- Single event loop: `slixmpp`, `nats-py`, and the minimal HTTP probe listener must run on the same `asyncio` event loop
  in one process (implemented by `src/xmpp_api_bridge/application.py` and `src/xmpp_api_bridge/main.py`). Startup order:
  event loop and `asyncio.start_server` probe listener → local OMEMO storage init and
  lock → NATS connect and stream validation → slixmpp connect → drive long-lived client tasks. The early probe state
  and later transitions follow `docs/40-Health-Probe.md`. Never operate slixmpp objects from another thread or a second
  loop. Filesystem helpers offloaded to a worker thread must not receive live slixmpp objects.
- Durable inbound events: there is no local message history, polling cursor, or event SQLite database. Every accepted
  message, presence, and connection event uses the ordered path in `20-NATS-Producer.md`: build complete immutable JSON
  → publish serially with stable `eventId` / `Nats-Msg-Id` → await JetStream `PubAck` → for a stanza-backed event,
  mark its source XMPP stanza handled. A missing confirmation leaves the result uncertain; retry only the same identity,
  never skip silently, and never acknowledge the XMPP stanza early.
- OMEMO persistence: only the OMEMO storage package touches its state files; the durability, locking, permission,
  key-encoding, and corruption-detection contract lives in `src/xmpp_api_bridge/omemo_storage/` (module docstring).
  Inbound OMEMO order is decrypt → build event JSON → await `PubAck` → acknowledge XMPP. Double Ratchet advancement
  makes recovering that crash boundary a Phase 5 requirement rather than an ordinary JetStream deduplication problem;
  the recovery contract lives in `docs/99-TODO.md`.
- Single homes: all runtime configuration lives in `src/xmpp_api_bridge/config.py` (the module docstring
  defines the environment-access policy). All OMEMO key encoding and state-file operations live in the OMEMO storage
  package (`src/xmpp_api_bridge/omemo_storage/`). No other module reads environment variables, manipulates OMEMO
  files, or creates a second persistence path.
- Single-account exclusivity: the bridge owns exactly one bot JID and never shares it with another client. The one
  logical downstream boundary in `00-Intro.md` does not authorize a second bridge or an independent second bot.
  Every startup overwrites the account's PEP device lists so only the current device remains: any other device on the
  account counts as stale, because the bridge is the account's only legitimate client. This converges the published
  list to the local OMEMO state after state loss, a crash during recovery, or a restored backup. Never restore an
  outdated storage-directory snapshot over a running OMEMO state directory.
- Validation layering: configuration parsing validates only the bridge's own rules — cross-field consistency
  (field pairing, conflicts, allowlist combinations), surface semantics (absolute paths, port bounds, credential
  presence), and a uniform NUL-byte hygiene rule. It never re-implements the grammar of the executing layer: the
  JID grammar belongs to slixmpp's connect-time parser (typed errors through the `xmpp/` wrapper), a connect-endpoint
  host string is used as-is against the platform resolver, and TLS trust material is judged by the TLS stack.
  Operator mistakes (typos, unresolvable names) surface as connect-time typed errors and are the operator's
  responsibility; a duplicated grammar would drift from its authority and mislead. The policy statement lives in
  the `config.py` module docstring ("Validation layering").
- Media handling: stream into bounded temporary files under the configured temp dir and delete them in `finally`;
  no long-term file store.
- XML parsing: all inbound/outbound XML parsing in bridge code uses `defusedxml`; `xml.etree.ElementTree` must not
  be imported in `src/` (slixmpp's internal parser usage is out of scope). Enforcing this on the inbound stream is
  implemented inside the `xmpp/` wrapper by wrapping slixmpp's parser; there is no second XML parsing path.
- Non-blocking upstream issues should be recorded instead of fix. For example, if slixmpp has non-standard
  implementation, but it's not blocking us from implementing our code, then we should record that defect to TODO, so
  we can re-verify them when we upgrade packages. If the upstream bug is blocking us, we should apply the fix or
  workaround with detailed docstring or comments to explain, so we can re-verify upstream and avoid double fix when we
  upgrade packages.

## Module boundaries — Kotlin-style encapsulation

The codebase follows Kotlin/Java-style object orientation: each package exposes a small, typed API for the
resources it owns, and callers never reach past that API to the underlying resource. This section prescribes both
the implemented and the planned boundaries; where a referenced anchor does not exist yet (for example the slixmpp
client construction in `main.py`), the bullet is the requirement the upcoming code must satisfy. The rules govern
production code under `src/`; the white-box tests of a module may exercise that module's internals, including
underscore-prefixed names and package-internal entry points.

- Immutable config objects: configuration is parsed once into frozen pydantic value objects shared by the whole
  program (via frozen models). A component MUST receive the specific config section it needs (e.g. `XmppConfig`),
  never the whole parsed tree (`BridgeConfig`) and never values re-read from the environment (environment access is
  pinned to `config.py`, see the `Single homes` invariant above).
- Storage-gated OMEMO state: every read, write, deletion, lock operation, and recovery inspection of local OMEMO
  state goes through the owning storage package. Other packages use the typed OMEMO storage interface; they never
  open state files directly. No repository or local event store is introduced for JetStream data.
- XMPP access through the wrapper: only the `xmpp/` wrapper package imports slixmpp (and slixmpp-omemo) and holds
  the live client. Business logic, event production, and RPC handling receive the wrapper's typed methods and plain
  value objects; they must never import slixmpp or operate client objects directly.
- NATS access through the wrapper: only the `nats_io/` wrapper package imports `nats-py` and holds the NATS client,
  JetStream context, event publish method, and RPC subscriptions. XMPP and business code receive typed events and
  methods rather than `nats.aio.Msg` objects, raw subject strings, or JetStream API dictionaries.
- Single runtime-status home: readiness, liveness, degraded-reason precedence, and XMPP-activity tracking live only in
  `src/xmpp_api_bridge/runtime_status.py` (the module docstring defines the transition rules and reason precedence).
  Every component reports its own conditions through the owner's typed setters; consumers read `RuntimeStatusSnapshot`
  values only, and the probe listener receives the read-only `RuntimeStatusProvider` interface.
- Minimal probe ownership: only the `probe/` package parses bounded HTTP requests and writes probe responses. It reads
  one typed runtime-status snapshot through a public provider interface; it does not call NATS, XMPP, business logic,
  OMEMO storage, or NATS/HTTP convenience operations to assemble its own readiness decision.
- Constructor wiring: only the composition root (`main.py`, the `compose` function) creates the probe listener and
  constructs the storage backend, NATS client/wire wrappers, and the XMPP client wrapper
  (`XmppClient`; the wrapper itself builds a fresh slixmpp client per connect, see the `src/xmpp_api_bridge/xmpp`
  package docstring). It injects every collaborator, including the `OmemoStorage.open` opener, into the
  application coordinator (`application.py`); the coordinator drives the actual storage open and lock during the
  staged startup, because the listener must be up first (docs/40-Health-Probe.md, Listener and Lifecycle). Every
  other component receives its collaborators through constructor parameters, never by
  acquiring them itself.
- Underscore means internal: a leading underscore marks names that belong to their module or class
  (`self._connection`, module-private helpers). Other modules MUST NOT import or call them; sharing at package
  level happens only through the public names a module exposes. Package-internal names that stay public carry no
  underscore; each one is declared in the owning module's or class's docstring and listed for its package in this
  section. When a module reaches for an underscore-prefixed name, the owning package is missing a public method; add
  the method instead of reaching in. The added method performs the operation itself and must never hand out the
  underlying resource (a socket, file descriptor, client connection, cursor, or raw payload) to the caller.
- Value objects over transport payloads: the `xmpp/` and `nats_io/` wrappers return named record classes so callers
  never decode stanza implementation objects, NATS messages, JetStream API dictionaries, or JSON-compatible raw values
  a second time. Local OMEMO storage returns the library's declared storage value types rather than raw files.

## Type checking — pyright, strict mode

Configured in `pyrightconfig.json` (`typeCheckingMode: "strict"`). Run through `uv run pyright`; imports
resolve from `.venv`, so run `uv sync` once after cloning or after dependency changes.

- Every function needs full parameter **and** return annotations. Use precise types
  (`tuple[bytes, int, tuple[int, int]]`) rather than bare `Any`.
- Functions that always exit or raise (e.g. `fail()`) must be annotated `-> NoReturn` so callers get control-flow
  narrowing (possibly-unbound variables after an `except` branch, unreachable returns, etc.).
- `Any` is acceptable only at the JSON boundary (values coming from `json.loads`), schema-defined codec extension
  values, and the argparse `Namespace` boundary; do not let it leak into XMPP, NATS, or probe-layer signatures.
- Gotcha: `isinstance(x, list)` narrows an `Any` value to `list[Unknown]` under strict mode, which then fails
  `reportUnknownArgumentType` on `len()`/subscripts. Prefer defensive unpacking (`code, data = payload` in a
  `try/except`) or `typing.cast("list[Any]", ...)` over chained isinstance checks.
- Do not silence diagnostics with `# pyright: ignore` unless we must. When using `# pyright: ignore`, a comment
  is required to explain why; restructure the code instead when possible.
- slixmpp / slixmpp-omemo and some `nats-py` payloads are not fully typed. Confine calls strict pyright cannot
  infer to thin wrapper functions inside `xmpp/` or `nats_io/`; do not scatter `# pyright: ignore` through event
  production, RPC handling, or business logic.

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
uv run python -m unittest discover -s tests -p 'test_nats_schema.py'   # NATS payload schema gate (metaschema + $ref integrity)
uv run pyright                       # 0 errors (strict)
uv run ruff check .                  # all checks passed
uv run ruff format --check .         # no diff
uv run coverage run -m unittest discover -s tests/unit -t tests   # unit suite under coverage
uv run coverage report               # enforce the 7% unit coverage gate
uv run python -m unittest discover -s tests   # unit + integration tests
```

The NATS payload schema gate (`tests/test_nats_schema.py`) runs before the code checks in CI as well:
`docs/nats-schema.yaml` is part of the design source of truth (see Reference), so an invalid schema must fail before
lint, type checking or tests. The module checks metaschema validity and that every `$ref`/`$dynamicRef` in the document
resolves; instance validation resolves references lazily, so reference integrity needs this explicit walk. The
`jsonschema` validator comes from the `dev` dependency group, so `uv.lock` pins its exact version.

The `reuse` invocation above is pinned to the exact version CI runs (`.github/workflows/tests.yml`). `REUSE.toml`
declares the repository's default licenses: a new file must either carry a valid SPDX header or be covered by a
`REUSE.toml` entry, otherwise the violation surfaces only in CI.

The discover command also runs the integration tests in `tests/integration/`, which drive the local test stack in
`tests/xmpp_server/` through docker compose — Prosody (c2s, TLS, MUC, file share, MAM/PEP) and a JetStream-enabled
NATS 2.15 server (event streams, consumers, ACL) — and skip automatically when `docker compose` is unavailable. The
integration tests own the stack: every run starts it from a wiped state and wipes it again at process exit; see
`tests/xmpp_server/README.md`.

CI runs five separate discovery steps instead of full-suite discovery: `tests/unit` (unit coverage gate),
`tests/integration` (integration coverage gate) and the explicit `test_mock_hygiene.py`, `test_nats_schema.py`,
and `test_source_hygiene.py` patterns. A new test module placed elsewhere under `tests/` runs under local
full-suite discovery but would be skipped by CI unless a discovery step covers it.

During development iterations, run only the unit tests (they never touch docker):

```bash
uv run python -m unittest discover -s tests/unit -t tests
```

The full suite above must still run before finishing any change.

NATS and probe contract tests use the same `unittest` stack, not pytest (do not add it):
`unittest.IsolatedAsyncioTestCase` drives the real bridge components in process. Unit tests may substitute the declared
NATS wrapper seam where a broker cannot run hermetically; integration tests use real sockets, the real NATS server, and
JetStream.

Once handlers exist, contract tests must cover every RPC subject in `30-NATS-RPC.md` and every event kind in
`20-NATS-Producer.md`. Every request, event, and reply is validated against the corresponding definition in
`docs/nats-schema.yaml`. The registered RPC set must have no implemented-but-undocumented operation and no
documented-but-unimplemented operation, so the implementation cannot drift from the documents while the schema still
passes metaschema validation. Probe tests exercise `/health` and `/ready` through actual TCP clients for every state in
`40-Health-Probe.md`, plus malformed methods/paths, bounded header input, early startup, graceful shutdown, and the rule
that responses never expose internal diagnostics.

Four lightweight gates go into the same test module (or the suite generally):

- ACL coverage: integration tests verify the documented publish/subscribe permissions and prove that downstream
  credentials cannot publish forged bridge events or invoke another bridge's subjects.
- Validation-envelope check: malformed JSON and schema-invalid requests receive `status=ERROR` with `BAD_REQUEST`,
  never an uncaught parser failure, missing reply, or synthetic transport error.
- Event durability check: before `PubAck`, the source XMPP stanza is not marked handled; publication retry reuses
  `Nats-Msg-Id=<eventId>` and concurrent work cannot reorder unified message/presence/connection events.
- Probe dependency-isolation check: with a live probe listener, NATS/XMPP failure produces the exact documented probe
  results without restarting or calling those clients from liveness handling; definitive ingestion failure remains
  latched until a new process.

### Coverage gates

Two independent gates are enforced, one per test suite; they are never merged into a single combined number.
Coverage takes the logical OR over all tests, so a strong suite can mask a weak one: unit tests that mock everything
can report 100% while the integration suite exercises nothing against the real server.

- Unit gate: at least 97% branch coverage over all of `src/xmpp_api_bridge`, measured on the `tests/unit` run alone.
  Scope and threshold live in `[tool.coverage.run]` / `[tool.coverage.report]` of `pyproject.toml`; CI runs
  `uv run coverage run -m unittest discover -s tests/unit -t tests` followed by `uv run coverage report`.
- Integration gate: measured on the `tests/integration` run alone, with its own threshold, to be calibrated from the
  first integration suite that exercises bridge code. The wiring (the threshold and the omit pattern, in the `Run
  integration tests with coverage` and `Enforce integration coverage threshold` steps) lives in
  `.github/workflows/tests.yml`. Its counted scope is the whole XMPP-related logic: the XMPP layer, message parsing,
  OMEMO and its local storage, media handling (XEP-0363), event publication, NATS RPC handling, and the minimal HTTP
  probe layer. These modules are
  never omit-able. In particular, OMEMO and JetStream must be exercised against real collaborators, because mocked
  crypto or broker delivery can produce perfect line coverage without validating the required security and durability
  properties. Only non-XMPP infrastructure may be omitted from the integration report, for example `config` and
  `main.py`. The omit list declares what integration tests must own, not what they may not touch. The unit suite also
  owns deterministic filesystem crash cases using real temporary directories; integration tests own end-to-end
  `PubAck` / XMPP acknowledgement ordering against the real NATS and XMPP servers.

Both gates are enforced independently and never merged into one number. The unit gate enforces its threshold from
the first slice onward. Since Phase 0.2.2 the integration suite exercises integration-counted bridge code (the
`nats_io` wrapper against the real broker), so the integration run produces data and its threshold is enforced;
`config.py` and `main.py` remain omitted as non-XMPP infrastructure, and the layers without an integration driver
yet (`omemo_storage`, the `probe` listener, the future `xmpp/` wrapper) read 0% until their suites land, which is
why the integration threshold starts calibrated low and ratchets up as those drivers arrive. A run that collects
no data ("No data to report.") fails the gate loudly: the former no-data escape hatch was removed together with
the first data-producing suite, so a suite error that fails before exercising counted code can never pass
silently.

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
at a dependency seam declared by the module under test, and only when the real collaborator cannot run hermetically.
In review, every `mock.patch` target must be classifiable as a declared dependency of the module under test: never mock
the module under test itself, nothing below the seam being replaced, and no collaborator of a collaborator.

- Allowed mock targets: the slixmpp client object (when testing the thin `xmpp/` wrapper layer), the `nats-py`
  client object (when testing the thin `nats_io/` wrapper), or either wrapper module when testing business logic
  above its declared seam; outbound third-party HTTP, preferring `httpx.MockTransport` or a local test server so
  the real redirect/DNS policy code runs; wall-clock or monotonic time; environment variables via `mock.patch.dict`.
- Never mock: the filesystem (use real temporary directories), the OMEMO/crypto layer (slixmpp-omemo runs for real
  in-process), or NATS/Prosody in integration tests. Unit broker mocks must preserve the documented `PubAck`,
  timeout, redelivery, and connection-failure semantics rather than silently dropping events.
- Every direct mock construction must pin a spec (`create_autospec` / `MagicMock(spec=...)`); `create=True` and
  unspec'd constructions are forbidden. Spec'd mocks fail at patch time when the attribute does not exist and at
  call time when signatures drift, so mock drift surfaces loudly instead of passing silently. The static gate in
  `tests/test_mock_hygiene.py` (a suite-level check: it scans the whole `tests/` tree and runs with the full-suite
  discovery, not the unit-only pass) enforces the mechanical part of these rules.
- A mock target outside the allow-list needs a justification comment at the patch site, mirroring the `pyright: ignore`
  convention.

### Test isolation

- Unit tests share nothing: each test writes OMEMO state and any other files into its own temporary directory
  (`tempfile`), never a fixed path.
- The local Prosody and NATS servers are shared across integration tests, so PEP device lists, MUC memberships,
  MAM archives, JetStream streams, and consumers accumulate between cases. Tests use ephemeral XMPP accounts
  (`prosodyctl register` through the compose stack) and per-test UUID prefixes for MUC rooms, bridge IDs, event streams,
  and consumers instead of reusing long-lived protocol or broker state.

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
- DO NOT touch main git worktree for making changes. ALWAYS use/reuse worktree and feature branch to implement changes.
  Prefer the worktree support from the harness, instead of creating worktree and change directory by yourself.
  - Read-only operations are always fine, no need to create worktree for read-only git operations.
  - Always commit your changes to the feature branch. User cannot review your uncommitted changes from main worktree.
- Before implementing any code, first check the reference documents and dependencies. If those have internal conflicts
  and/or don't agree with each other, stop and ask user to clearify, or suggest how to tweak the docs to match the
  dependencies/code/protocol. ONLY start implementing after all reference materials and user instructions matches.
- Track deferred tasks in `docs/99-TODO.md`, so it's not silently discarded
  - Avoid deferring tasks unless it is impossible to do now (for example, modules or code it depends on is not implemented yet).
    If the task can be done and should be done, but just add complexity or take more time, ask user and make your suggestion.
