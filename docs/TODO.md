+ Apache 2.0 for OpenAPI schema
+ workflow/pipeline to run test (Lint, typecheck, test, build)
+ Dockerfile for the project, add workflow to publish to ghcr
+ Docker/ghcr images containing the OMEMO dependencies (slixmpp-omemo / python-omemo, AGPL-3.0-only) have an effective
  combined license of AGPL-3.0-only: state this in README and the org.opencontainers.image.licenses label when the
  image is published
+ If client SDK generation (OpenAPI Generator / Kiota) is ever used instead of hand-written DTOs, revisit
  RecipientError's if/then in docs/api/openapi.yaml (generator support for if/then is weak); hand-written DTOs are
  unaffected
+ Integration coverage gate (gate 2 in AGENTS.md "Coverage gates"): wire into CI together with the first
  integration tests that import xmpp_api_bridge: run the integration suite with
  `uv run coverage run --data-file=.coverage.integration -m unittest discover -s tests/integration` and enforce
  `uv run coverage report --data-file=.coverage.integration --omit='*/config.py,*/main.py,*/<db module>.py'
  --fail-under=<T>` (the CLI --fail-under overrides the 95 in pyproject.toml); calibrate T from the first honest
  integration measurement, finalize the database module omit pattern, and shrink the plain `Run tests` step in
  .github/workflows/tests.yml: unit tests already run under the unit gate and integration tests under this one,
  but a step must still run tests/test_mock_hygiene.py, which only runs under full-suite discovery today (for
  example `uv run python -m unittest discover -s tests -p 'test_mock_hygiene.py'`)
+ Mock hygiene ratchet: extend tests/test_mock_hygiene.py to require `autospec=True` on `mock.patch` calls
  once the current conventions hold
+ Optional: mutation testing (e.g. mutmut) scoped to pure-logic modules, to detect executed-but-unverified code
  that coverage cannot see; not per-PR CI, because the docker-backed integration suite makes it too expensive
+ Confirm slixmpp-omemo can run its real crypto in-process for unit tests (two clients exchanging stanzas without
  a server); OMEMO crypto is never mocked, and the integration gate keeps the full stanza flow covered regardless
