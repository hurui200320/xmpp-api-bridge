+ Apache 2.0 for OpenAPI schema
+ workflow/pipeline to run test (Lint, typecheck, test, build)
+ Dockerfile for the project, add workflow to publish to ghcr
+ Docker/ghcr images containing the OMEMO dependencies (slixmpp-omemo / python-omemo, AGPL-3.0-only) have an effective
  combined license of AGPL-3.0-only: state this in README and the org.opencontainers.image.licenses label when the
  image is published
+ If client SDK generation (OpenAPI Generator / Kiota) is ever used instead of hand-written DTOs, revisit
  RecipientError's if/then in docs/api/openapi.yaml (generator support for if/then is weak); hand-written DTOs are
  unaffected
+ Mock hygiene ratchet: extend tests/test_mock_hygiene.py to require `autospec=True` on `mock.patch` calls
  once the current conventions hold
+ MAM phase: decide the dedup fallback for stanzas without a stanza-id, origin-id or id attribute (currently
  dedup_key is null, so replays insert duplicates; the design mentions a content-hash plus short time window, or
  accept always-insert) (see xmpp/translator.py)
+ MUC phase: handle or filter MUC invitations and other service-originated chat/normal messages, so they do not
  surface as direct-chat message updates with the room/service JID and empty segments (see the storable-type
  filter in xmpp/client.py)
+ OMEMO phase: classify inbound OMEMO stanzas before translation; until this lands, encrypted stanzas are stored
  as `encryption.mechanism="plaintext"` with empty or fallback segments (see xmpp/translator.py)
+ Message-actions phase: classify inbound XEP-0424 retractions and XEP-0444 reactions before translation; until
  this lands they are stored as plain message updates with fallback text (see xmpp/translator.py)
+ HTTP wiring step: raise the integration coverage `--fail-under` in .github/workflows/tests.yml (currently 55,
  measured ~61% with the HTTP routes and long-poll wait side still uncovered)
+ HTTP wiring step: define the send-outcome semantics for the send endpoints. `send_direct_plaintext` returns as
  soon as slixmpp accepted the stanza into its asynchronous send loop: a stream dropped after the handoff
  discards the stanza with only an internal log entry, so the returned `message_id` is a handoff confirmation,
  not a delivery confirmation (see `send_direct_plaintext` in `xmpp/client.py`). Decide how `sent` is derived
  (e.g. XEP-0184 receipt correlation)
+ HTTP wiring step: serialize `connect()`/`disconnect()` lifecycle calls (ops endpoints, startup): a
  `disconnect()` in flight does not wake a waiting `connect()`, which hangs until its own timeout and then fails
  with a generic timeout error (see `disconnect` in `xmpp/client.py`)
+ HTTP wiring step: validate and normalize `Chat.jid` as a bare JID per docs/api/openapi.yaml before calling the
  wrapper's send methods (the wrapper itself accepts full JIDs)
+ Optional: mutation testing (e.g. mutmut) scoped to pure-logic modules, to detect executed-but-unverified code
  that coverage cannot see; not per-PR CI, because the docker-backed integration suite makes it too expensive
+ Confirm slixmpp-omemo can run its real crypto in-process for unit tests (two clients exchanging stanzas without
  a server); OMEMO crypto is never mocked, and the integration gate keeps the full stanza flow covered regardless
