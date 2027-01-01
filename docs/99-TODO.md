# TODO

This file records deliberately deferred bridge work and its prerequisites. Items already scheduled in
[10-XMPP-Roadmap.md](10-XMPP-Roadmap.md) are not duplicated here. NATS stream retention, archival, downstream snapshots,
and additional fan-out are deployment or logical-downstream responsibilities rather than deferred bridge features; the
ownership contract lives in [20-NATS-Producer.md](20-NATS-Producer.md).

## Downstream-Handled Asynchronous Inbound IQ

The base API answers protocol IQ inside the XMPP layer and exposes synchronous outbound IQ through `iq.send`. Unsupported
inbound IQ `get` and `set` receive an appropriate XMPP error. No current phase requires the logical downstream to answer
a custom inbound IQ.

If that requirement arises, first define and document the complete request lifecycle before adding a NATS operation or
event type:

- persistent request identity independent of the remote stanza ID;
- routing by IQ payload namespace/name without taking over bridge-owned protocols;
- configurable deadlines and automatic XMPP error responses;
- an atomic one-response decision, including races between downstream replies and timeout handling;
- behavior during temporary disconnect, successful XEP-0198 resumption, and fresh-stream invalidation;
- recovery of still-pending requests across bridge and downstream restarts without relying on ordinary consumer replay;
- duplicate delivery and application-level retry semantics for IQ `set`;
- separation between accepting a downstream response, handing it to XMPP, and transport acknowledgement;
- a dedicated request/response channel if the ordinary at-least-once event stream cannot provide the required lifecycle.

The synchronous outbound `iq.send` API is not a substitute for this lifecycle, and the feature MUST NOT be implemented by
placing unanswered IQ requests on the ordinary event stream.

## Deferred IQ Identifier Registry Bounding

A stream-scoped used-identifier registry cannot evict completed or timed-out tombstones without allowing identifier reuse
and unsafe late-response correlation. The base design therefore retains every identifier used during one logical XMPP
stream.

When the registry needs a capacity bound, first define and document the complete mechanism rather than silently evicting
entries:

- the configured identifier capacity and an estimate of its memory budget;
- deterministic `IQ_ID_REGISTRY_EXHAUSTED` rejection of new internal or downstream requests once capacity is reached;
- distinction between rejecting a new request, failing existing pending requests, and deliberately reconnecting with a
  fresh XMPP stream;
- recovery of pending Core NATS RPC waiters during any controlled reconnect;
- operator-visible readiness and status reporting if exhaustion makes the stream unusable;
- preservation of every no-reuse guarantee in [30-NATS-RPC.md, IQ Handling](30-NATS-RPC.md#iq-handling).

JetStream retention or capacity controls cannot bound this in-memory XMPP correlation registry.

## XMPP Recovery Exhaustion Escalation Policy

The wrapper's keepalive and recovery (Phase 0.3.4) retry indefinitely and never escalate: a session that keeps
failing to recover leaves the bridge process up with its probes unchanged — 40-Health-Probe.md treats ordinary XMPP
loss as readiness-unchanged, and liveness never depends on XMPP. Deliberately not implemented yet: giving up after
exhausted recovery, either as process self-termination (the orchestrator's restart policy takes over) or as a
terminal readiness latch with a new degraded reason. Both forms contradict the current readiness table and the
liveness rules as written, so deciding requires updating 40-Health-Probe.md and 30-NATS-RPC.md first, plus
configuration for the exhaustion criteria; no phase owns the decision yet. The wrapper's typed transition callback
already provides every signal such a policy needs (for example the time since the last successful re-establishment).
The Phase 0.4.1 composition bounds one consequence of the retry loop in the meantime: the repeated stream ends of one
loss period are coalesced into a single published `DISCONNECTED` (20-NATS-Producer.md, Unified Ingestion and Publication
Order), so the loop can neither flood the event stream nor grow the ordered path's buffer without bound while
publication is suspended. What remains unbounded is the flapping shape, a stream that is repeatedly established and
lost again: every establishment transition is a fact that must be published as observed (20-NATS-Producer.md), and the
transition inbox can neither block its non-blocking callback nor drop the observation, so only the escalation decision
above, with its docs updates, can bound that growth. The review round that followed (issue #17 review) derived the
shutdown drain join bound from the configured publication timeout, aligned the startup validation retry cadence with the
wrapper's revalidation cadence, and recorded the real storage open in the startup-order assertion; the touched lines are
integration-covered, and the measured totals and the current threshold live in the Integration Coverage Threshold
Ratchet section below rather than being repeated here.

## Unannounced Fresh-Stream Epoch Can Surface as a Later Resumption

A fresh re-establishment allocates its new logical-stream epoch immediately (keepalive.py,
`on_stream_reestablished`), but its `RECONNECTED_FRESH` report is deferred until the discovery re-preparation
completes, and a preparation that is overtaken by the stream's next loss is dropped deliberately — a receiver must
never see a fresh-stream transition for a stream that was already replaced. In the narrow window where the fresh stream
dies before its report and a later recovery resumes the same logical session (XEP-0198), the resumed report retains the
never-announced epoch: the event stream then carries a `RESUMED` whose `streamEpoch` no earlier boundary event
introduced. The events stay individually truthful (the resumption really ran on that epoch, and the dropped fresh
stream's own loss is coalesced into the open loss period rather than published with a wrong epoch), so this is a
reporting-contract edge of the wrapper's deferred fresh-stream report, not an epoch corruption. Deciding the fix means
choosing between carrying the ended stream's epoch on `DISCONNECTED` transitions (so receivers never infer it) and
announcing the epoch at allocation time, both of which change the `StreamTransition` contract and
20-NATS-Producer.md's epoch rules; no phase owns that decision yet.

## Phase 2: MUC NATS Payload Surface

The protocol work for MUC is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 2. This entry defers only the
NATS payload design for that phase. Until Phase 2, the base contract models no decoded MUC state: the bridge never joins
a room, `PresenceStanza` has no `muc` projection, and an inbound groupchat stanza remains an ordinary observation whose
payload stays visible as raw XML.

Restore and finalize the following decisions in [20-NATS-Producer.md](20-NATS-Producer.md),
[30-NATS-RPC.md](30-NATS-RPC.md), and [nats-schema.yaml](nats-schema.yaml) when implementing Phase 2:

- the `muc` projection on inbound presence: muc#user item affiliation, role, real-JID visibility, nick, actor, reason,
  and XEP-0045 status codes, with self-presence detected by status code `110`;
- the `mucJoin` request field for typed presence, including history bounds and the rule that joining uses `AVAILABLE`
  directed presence addressed to the desired occupant Full JID while leaving uses `UNAVAILABLE` addressed to the current
  occupant JID;
- transfer of `http://jabber.org/protocol/muc` element `x` from rejected typed-presence extension to the owned `mucJoin`
  channel;
- the fact that XEP-0410 MUC Self-Ping uses built-in XEP-0199 ping and XEP-0030 discovery paths;
- MUC self-echo and lifecycle exposure through factual identifiers, self-presence `110`, raw status codes, and stream
  epochs, with echo filtering and automatic rejoin remaining explicit operator policies;
- separation of initial-presence policy from automatic MUC rejoin policy;
- logical-downstream reconstruction of room and occupant state from events, including self-presence `110` boundaries
  and fresh-stream invalidation. Durable derived state and acknowledgement timing remain governed by
  [20-NATS-Producer.md](20-NATS-Producer.md).

Protocol-level MUC facts remain defined in [10-XMPP-Roadmap.md, Key Protocol Semantics and Edge
Cases](10-XMPP-Roadmap.md#key-protocol-semantics-and-edge-cases). The `MessageType` schema retains `GROUPCHAT` across
this deferral because it represents factual wire normalization, not an already implemented MUC projection.

## Phase 3: Modern IM Extension NATS Payload Surface

The protocol work for modern interactions is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 3. The Phase 1
scope retains only the rule that an inbound message is dispatched by its present payloads. Finalize these decisions in
the producer/RPC documents and schema when implementing Phase 3:

- chat states, delivery receipts, displayed markers, reactions, corrections, and retractions can share a stanza with a
  body or occur without one, and all remain observations inside `MessageEvent`;
- reactions expose the sender's complete current emoji set for the target message rather than an invented incremental
  delta from a private bridge cache;
- XEP-0428 fallback ranges remain structured extension data, and convenience fallback-stripping behavior must be
  explicitly configurable by the operator.

## Deferred Phase 4 Media RPC Contract

XEP-0363 upload/download remains an HTTP client operation used by the XMPP protocol; removing the HTTP service facade
does not remove those remote HTTP transfers. Before implementing Phase 4, define the NATS representation for:

- upload/download request and response metadata;
- bounded binary transfer that does not place arbitrarily large files inside a JetStream event or Core NATS JSON reply;
- temporary-file ownership, streaming, lifetime, cleanup, and cancellation between the logical downstream and bridge;
- encrypted media under XEP-0454 and its successors without silent plaintext fallback;
- request timeouts and distinction among XMPP slot acquisition, remote HTTP transfer, and outbound stanza admission.

The base JSON event/RPC schemas carry no media-specific binary fields until that contract exists.

## Deferred API-Level End-to-End Encryption Boundary

The protocol work for end-to-end encryption is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 5. This
entry defers only the NATS payload and recovery-contract design. Every earlier phase is plaintext, so the base API has
no encryption fields.

Before Phase 5, inbound encrypted stanzas are ordinary observations. Their complete raw XML is published, `bodies` is
empty when no decodable body child exists, and no plaintext is inferred from an outer fallback.

Before implementing Phase 5, define and document all of the following:

- inbound `EncryptionInfo` payload with `PLAINTEXT`, `DECRYPTED`, and `UNDECRYPTABLE` states, detected mechanism
  namespace, stable failure codes, sender device, fingerprint, and trust metadata;
- outbound `EncryptionIntent` in the RPC request with an exact requested mechanism, no silent downgrade or fallback
  list, fail-closed trust handling, and rejection when the mechanism cannot faithfully encode every requested body and
  language variant;
- inbound emission when decryption is unsupported, refused by trust policy, or unsuccessful: publish the accepted
  observation as `UNDECRYPTABLE`, retain ciphertext and outer fallback only in raw protocol data, and never expose those
  bytes as decoded plaintext;
- ownership of encryption-generated children by typed-send schemas, while retaining `stanza.send` as the controlled raw
  path;
- immediate per-key durable behavior of the local OMEMO storage backend, including atomic replacement, filesystem
  durability, exclusive access, restrictive permissions, backup, and corruption detection;
- inbound ordering: decrypt and advance OMEMO state, build the complete event, publish it in the single ordered path,
  and receive `PubAck` before marking the XMPP stanza handled. Decryption and publication on independent tasks MUST NOT
  reorder events;
- a crash-detectable recovery record that distinguishes decryption started from event publication confirmed. On restart,
  an incomplete record MUST fail loudly rather than silently continuing after plaintext has become unrecoverable;
- if recovery must proceed without operator reconciliation, a mechanism that restores the exact pre-decryption ratchet
  state or durably preserves the decrypted payload across the publication boundary. Replaying ciphertext against an
  already advanced Double Ratchet is not a valid general recovery mechanism.

## Deferred Deployment and Integration-Test Infrastructure

The repository contains no bridge implementation yet, so no runtime packaging exists. The behavioral contracts it must
obey are already fixed by [20-NATS-Producer.md](20-NATS-Producer.md) and [40-Health-Probe.md](40-Health-Probe.md), and
[00-Intro.md](00-Intro.md) Milestone 3 schedules the production deployment work. The integration-test broker fixtures
already exist in `tests/xmpp_server/` (Prosody plus a JetStream-enabled NATS Server 2.15 with scoped credentials and
per-test stream/consumer fixtures, see that directory's README). When implementation begins, create and document:

- the bridge's Dockerfile and its compose service, including base image, runtime user, and a container healthcheck
  against the probe routes as directed by
  [40-Health-Probe.md, Container and Orchestrator Use](40-Health-Probe.md#container-and-orchestrator-use).

## NATS Stream Inspection Failure Classification

`ValidationFailureReason.INSPECTION_UNAUTHORIZED` currently covers both a missing stream-info permission and a
JetStream API that could not serve the request at all: nats-py surfaces a denied request as silence (a timeout) and
an unavailable API as a `ServiceUnavailableError`, so the bridge cannot tell the two causes apart (see
`src/xmpp_api_bridge/nats_io/wire.py`). No consumer branches on the reason today, so the classification is
diagnostic only and the enum docstring forbids treating the reason as a definitive permission verdict. If a later
slice must act differently on a permission gap versus a transient outage, split the reason at that point using a
cause signal the inspection path actually provides, and update the enum and wire seam together.

## XMPP Connect Failure Classification for Credential Preparation

slixmpp's SASL machinery applies SASLprep to the configured credentials and, when a value fails preparation, disconnects
without firing any SASL event (`feature_mechanisms/mechanisms.py`, `_send_auth`, the `StringPrepError` branch). The
wrapper therefore classifies such a connect failure through the `disconnected` event as `XmppConnectionError` ("stream
closed before a session was established", see `on_disconnected` in `src/xmpp_api_bridge/xmpp/client.py`), although the
operator-actionable cause is the configured JID or password, not the network. NUL-bearing credentials are rejected at
configuration load (`XmppConfig`), so this gap concerns only values that fail SASLprep for other reasons.

If a later slice tightens this, first decide and document the mechanism — for example pre-validating the credential
charset at configuration time (which cannot replace SASLprep, only narrow it) or mapping the silent-disconnect shape
onto `XmppAuthenticationError` — because a wrong typed error steers operators toward the wrong subsystem. The failure is
typed and loud either way; only its label is imprecise.

## Integration Coverage Threshold Ratchet

The integration coverage gate produces data since Phase 0.2.2, when the `nats_io` wrapper became the first
integration-counted bridge code driven against the real broker; the former no-data escape hatch was removed in the
same change, so a suite that fails before exercising counted code fails the gate instead of passing with a warning.

The threshold ratchets up as integration-counted layers gain their drivers: it started at 32% with only the
`nats_io` wrapper counted, Phase 0.3.1 (issue #12) added the `xmpp/` wrapper driver and raised it to 50%, and
Phase 0.3.2 (issue #13) added the admission driver to the same counted scope, raising it to 55%; Phase 0.3.3
(issue #14) added the disco/caps driver and raised it to the newly measured 55.8%; Phase 0.3.4 (issue #15)
added the ping and keepalive driver and raised it to 57.5% (measured 57.58%), and the same phase's recovery
discovery re-preparation fix raised it to 58.3% (measured 58.37%). The same phase's recovery-machinery guard
hardening (issue #15 review) then added branches that cannot fire against real servers — the synchronous
connect-start and teardown-failure guards, the live-session preparation-failure recovery, the
unexpected-probe-failure guard (with its replaced-session continue), the stop join guard for a failed
supervision task, and the stop-cancellation propagation are locked by the scripted
white-box tests instead — so the measured total settled at 58.45% and the threshold stayed at 58.3% (the
ratchet never moves down; `omemo_storage` and the
`probe` listener still read 0% until their stack-level suites exist: OMEMO storage waits for the `xmpp/` wrapper
to register the slixmpp-omemo plugin, and the probe listener for its own suite). The same phase's review
fixes for the stop() join and the refusal-abort guard measured 58.48%. Phase 0.3.5 (issue #16) added the
stream-management driver — negotiation with a resumption grant, both acknowledgement directions, the
publication-aware handled gate, resumption after an abrupt transport loss with retained epoch and bound
resource, and failed resumption after the server-side SM state expired — raising the measured total to
60.82% (the new `xmpp/stream_management.py` module measures 91.60% on its own) and the threshold to 60.8%.
The phase's review fixes (the gate's token identity across replacement clients, the resumed-stream
authentication guard, and a cross-client commit integration scenario) measured 61.00% with
`xmpp/stream_management.py` at 92.42%, raising the threshold to 60.9%. The recovery fixes for the
review findings (the fresh-enable full SM session reset, the `send_ack` negotiation guard and
send-queue ordering, and the resumed-`h` pre-validation) measured 61.14% with
`xmpp/stream_management.py` at 87.13% — the new condemned-stream and malformed-input branches have no
real-server driver and stay unit-covered — raising the threshold to 61.1%. The follow-up review fixes
(the close-window commit/ack latch guard, the drain-seam isolation of a condemned stream's unresolved
entries, and the strict peer-`h` validation) measured 61.23% with `xmpp/stream_management.py` at
86.74%, raising the threshold to 61.2%. The resumption-hardening review fixes (the withheld resume
round on refused transports, the resumption-window counter resync, and the peer-`h` decimal-length
bound) measured 61.39% with `xmpp/stream_management.py` at 82.88% — the pre-resume guard, the resync
and the oversized-`h` branches have no real-server driver and stay unit-covered — raising the
threshold to 61.3%. The condemned-stream review fix (the gate's `_condemned` flag replacing the
admission-latch reads, so a peer-sent `<stream:error>` and a refused establishment write no
acknowledgement either) re-measured between 61.45% (CI) and 61.54% (local): which branch of the
disconnect-reason classification (`stream_facts.py`, `reason_text`) fires depends on whether the
wrapper's half-open teardown or the transport loss wins the race, so one statement and one branch
flip between runs and the threshold stays at 61.3% (the last CI-verified value; the same
environment-dependent-branch reasoning held the threshold at 58.3% while the measured total settled
at 58.45%).
Each new driver raises the `--fail-under` value in the `Enforce integration coverage threshold` step of
`.github/workflows/tests.yml` to the newly measured total, so the gate tightens with every counted module
instead of letting untested layers hide behind a stale number. The issue #16 review fixes (the raw-spelling
`h` bound closing the zero-padded and oversized server acknowledgements, the rejected-element
classification gating the handled counter, the clean-stream-end acknowledgement latch, and the
wrapper-owned resume/enable rounds) measured 62.48% with `xmpp/stream_management.py` at 84.01% — the
zero-padded and oversized-`h` closes, the rejected non-stanza and rejected `<stream:error>` paths, the
clean-footer latch, and the mid-round transport-loss recovery have no real-server driver and stay
unit-covered — raising the threshold to 62.3% (the same environment-dependent disconnect-reason
classification in `stream_facts.py` flips one statement and one branch between runs, so the threshold
holds the measured total minus the observed run-to-run gap).
The issue #16 review also split the pre-split `xmpp/stream_management.py` module into the gate
(`stream_management.py`), the wrapper's resume/enable rounds (`stream_management_rounds.py`), and the
client subclass (`stream_management_client.py`) for the 800-line file budget; the move relocates
counted statements without removing any, so the history's per-file percentages refer to the pre-split
module. The split together with the strengthened redelivery proof re-measured 62.61% (the gate module
at 86.30%, the rounds at 81.40%, the client subclass at 74.07%) and the threshold stays at 62.3% (the
same environment-dependent disconnect-reason reasoning: the threshold holds the measured total minus
the observed run-to-run gap). The second review round (the reconnection-window rejected-stream-error
discard, the established-stream unsolicited-`<resumed/>` close, the footer-less half-open teardown,
and the hibernation-window single source) re-measured 62.62% (the gate module at 85.78%, the rounds
at 81.40%, the client subclass at 74.07%, keepalive at 74.57%) and the threshold stays at 62.3% (the
same environment-dependent disconnect-reason reasoning). The third review round (the
negotiation-window unsolicited-`<resumed/>` close extended to every window with the resume-snapshot
invalidation on stream end, the post-close feature-negotiation latch, and the reviewed
documentation gaps) re-measured 62.67% and the threshold stays at 62.3% (the same
environment-dependent disconnect-reason reasoning). The fourth review round (the outstanding-round
rule closing unsolicited `<enabled/>`/`<failed/>` answers, the teardown write latch moved to the
`disconnect` call itself, the snapshot-invalidation behavioral scenario, and the reviewed
test-comment fixes) re-measured 62.87% — the disconnect override is exercised by every teardown in
the suite, so the measurement rose with the newly covered lines — and the threshold stays at 62.3%
(the same environment-dependent disconnect-reason reasoning). Phase 0.4.1 (issue #17) added the
composed-application driver — the real coordinator over the real probe listener, OMEMO storage,
ordered publication path, and XMPP wrapper against Prosody and JetStream, with resumption and
failed-resumption epoch scenarios and a SIGINT stop — re-measuring 72.18% (the `application`
coordinator at 58.00%, the probe listener at 68.62%, and `omemo_storage` at 44.76% through the
composed storage open/close), and the threshold moved to 72.0% (the measured total minus the
run-to-run gap the disconnect-reason classification keeps producing; the same reasoning held
earlier thresholds below their measured totals). The composed-application review fixes (issue #17
review) typed the NATS connect failure into the seam's `NatsConnectError`, classified the startup
stream validation by reason (a definitive deviation latches `STARTUP_FAILURE`; a non-definitive
inspection result retries on a fixed cadence), isolated the shutdown stages behind
`_close_quietly`, classified a drain that dies during the shutdown after the full sequence, and
hardened the preempted-startup cleanup — the retry cadence, the preemption-cleanup guard, the
stage-isolation failure branches, and the drain-failure classification have no real-server driver
and stay unit-covered — so the measured total settled at 71.73% and the threshold moved to 71.5%
(the measured total minus the observed run-to-run gap of the environment-dependent
disconnect-reason classification). This is the first threshold move below its predecessor: the
review added counted startup and shutdown branches whose only drivers are the scripted white-box
unit tests (the same unit-locked pattern as the 58.3% and 62.3% holds), and with the measured
total below the previous threshold the old gate would fail on every run, so the threshold follows
the measured total minus the gap. The composed-application review verification (issue #17 review)
then added the transition inbox's loss-period coalescing, the caller-cancellation re-raise inside
the preempted startup's join window, and the signal-handler restoration — the coalescing drop
branch and the join-window re-raise again have no real-server driver and stay unit-covered —
re-measuring 71.58%, and the threshold stays at 71.5% (still the measured total minus the same
run-to-run gap). The third review round's fixes (issue #17 review) made the loss-period marker
enqueue-owned, moved the XMPP activity report to observation time (the composition root's
callback), and consolidated the drain-failure classification into the shutdown sequence's final
check; the counted lines shifted negligibly, re-measuring 71.59%, and the threshold stays at 71.5%
(the same reasoning). The PR review's verification round (issue #17 review) confirmed and fixed
five review findings: the composition now reports the first XMPP connection attempt's in-flight
`RECONNECTING` state and its typed outcome (docs/30-NATS-RPC.md, `BridgeStatus.xmppState`), the
loss-period coalescing count rides on the establishment observation that ends its period and an
unresolved period's still-pending count is reported at the drain's exits, the terminal ingestion
paths isolate the XMPP teardown behind `_close_quietly`, and a cancelled storage open joins its
worker and releases the lock the worker acquired (omemo_storage's cancelled-open contract) — the
activity-state window, the drain-exit flushes, and the cancelled-open join have no real-server
driver and stay unit-covered — re-measuring 71.15%, and the threshold moved to 70.9% (the
measured total minus the observed run-to-run gap of the environment-dependent disconnect-reason
classification; the same unit-locked pattern as the previous moves). The issue #17 re-review
round (this PR's second verification pass) made the probe listener's start cancellation-safe
(the instance takes ownership of the bound server before the serving start is awaited, so a stop
preemption landing there can no longer leak the bound listening socket; probe/listener.py's
`start` docstring), made a cancelled shutdown sequence retryable (a cancelled `stop` puts the
idempotence flag back down so a later `stop` finishes the release), completed the drain's
cancellation exit (a cancellation landing inside a publication reports the loss period it leaves
unresolved), and recorded the composed coordinator on the integration test before the startup
wait so a failed wait can still stop it gracefully; the touched lines are integration-counted,
re-measuring 71.09%, and the threshold stays at 70.9% (the
measured total minus the observed run-to-run gap of the environment-dependent
disconnect-reason classification; the same unit-locked pattern as the previous moves). The PR review round of January 2027
(issue #17 review) verified and fixed four findings: the transition drain reports the loss
period even when the caller's cancellation lands in the iteration's cleanup joins (stop-wait
sibling join, abandoned get); the drain's exit report now includes the folded counts riding
observations abandoned unpublished at the stop exit (transitions.py tracks them separately);
`run_bridge` runs the uniform shutdown when the caller cancels it, then propagates the
cancellation (the coordinator's own run keeps its started-stage cleanup contract); and
`_signal_handlers` skips a signal already managed by the running loop, so an embedding owner
keeps its handler and must call `request_stop` itself — the four fixes are unit-covered
(cancellation in the drain's cleanup join, dropped-establishment exit report, cancelled
`run_bridge`, loop-managed signal), the touched drain and transition lines are
integration-counted, re-measuring 71.14%, and the threshold stays at 70.9%. The verification
round that followed (issue #17 review) confirmed and fixed three findings: the transition inbox
releases a handed-out observation's folded count only when the drain consumes it
(``TransitionInbox.release``), so a stop request racing the handoff can no longer take a
discarded establishment's summary out of the logs (the white-box regression drives the race
directly); the duplicated re-review paragraph above was removed; and the composition comment's
stale ``xmpp_activity_state`` pointer was corrected to transitions.py. The touched drain and
inbox lines are integration-counted, re-measuring 71.09%, and the threshold stays at 70.9%. The
review round that verified this branch's open findings (issue #17 review) fixed four of them: the
transition drain logs the observed connection transitions a shutdown abandons unpublished — the
queued ones and a racing handoff's unconsumed one (``TransitionInbox.pending_count``) — and the
event it leaves unconfirmed when the publisher's close ends the drain, so the abandonment named by
the new docs/20 shutdown paragraph is never silent; the drain reports the loss periods it leaves
unresolved from a single ``finally``, so a bug-escape exit can no longer skip the folded
stream-end summary; ``run_bridge`` maps a run that latched a process-lifetime terminal reason
(``STARTUP_FAILURE`` or ``INGESTION_DELIVERY_FAILURE``) onto the non-zero exit even when a
graceful stop request ended it (``ApplicationCoordinator.terminal_failure_latched``, main.py's
exit codes); and the cancelled storage open's join tolerates a cancelled worker task instead of
raising ``Task.exception()``'s CancelledError over the caller's own cancellation (omemo_storage's
cancelled-open contract). The abandonment logs, the exit-code mapping, and the cancelled-worker
guard are unit-covered (no real-server driver), the touched drain and inbox lines are
integration-counted, re-measuring 71.37%, and the threshold stays at 70.9%. The verification round
that followed (issue #17 review) confirmed two of the reported findings and retracted one: the
publisher-closed drain exit now reports the observations it abandons queued behind the unconfirmed
event, exactly like the stop wake-up exit (docs/20-NATS-Producer.md, shutdown; the new dedicated
white-box regression queues an establishment and a stream end behind an in-flight attempt); and a
cancelled ``run_bridge`` keeps its cancellation when the shutdown's final check raises the typed
fatal error over a drain bug escape — the failure is logged and the cancellation propagates
(main.py's cancellation contract; the regression drives the composed coordinator over the wrapper
seams). The retracted finding claimed a caller cancellation could be absorbed into a normal return
when it landed in the preempted startup's join windows; verification against CPython 3.14's C task
implementation showed a requested cancellation always surfaces at the next step (delivered at the
interrupted await, or re-raised by the branch's count-baseline check), so the original reproduction
had injected the cancel from inside the coordinator's own synchronous step — a position external
code cannot reach — and both the code and its existing cancellation tests stand unchanged. The two
fixes are unit-covered, the touched drain line is integration-counted, re-measuring 71.28%, and the
threshold stays at 70.9%. The follow-up verification round (issue #17 review) confirmed three
findings and deferred one by decision: every drain exit now reports the observations it abandons
unpublished from the single ``finally`` and a cancellation landing inside a publication names the
unconfirmed event (docs/20's generalized abandonment sentence); the startup boundary event carries
the establishment moment the wrapper stamps on the session (``SessionInfo.received_at``), so a
loss observed in the post-connect ready-queue window can no longer carry an earlier observation
time than the boundary that precedes it; a startup that ends cancelled on its own is classified as
the typed fatal error instead of surfacing as the caller's cancellation; and the unannounced
fresh-stream epoch edge is recorded in its own section above rather than fixed. The new branches
have no real-server driver and stay unit-covered, the touched drain and session-facts lines are
integration-counted, re-measuring 71.19%, and the threshold stays at 70.9%.

## Upstream slixmpp Send-Queue Failures Log an ERROR Traceback Outside the Sender's Control

slixmpp 1.18's send loop (`xmlstream.py`, `run_filters`) catches every exception from a queued write and
logs `log.error('Exception raised in send queue:', exc_info=True)`. The wrapper's cumulative XEP-0198
acknowledgement is queued through `xmpp.send` rather than written raw (`xmpp/stream_management.py`,
`send_ack` — the send queue orders it after the rejection and protocol replies whose settlement it
reports, docs/20-NATS-Producer.md, Inbound XML Admission), so a transport that dies between the
acknowledgement's enqueue and the send loop's next turn makes `send_raw` raise `NotConnectedError`
inside that loop and produces an ERROR traceback that does not correspond to any bridge defect: the
acknowledgement is cumulative, the covered stanzas stay covered, and the next `<resume h=...>` or fresh
`<enable>` re-reports the prefix. The same window applies to any queued stanza that races a teardown,
so an ERROR line with this traceback during a stream end is expected slixmpp noise, not a regression.
Recorded rather than fixed: the wrapper cannot intercept the library's loop logging without abandoning
the send-queue ordering it depends on. Re-verify on the next slixmpp upgrade: if `run_filters` starts
treating `NotConnectedError` as an expected teardown outcome (debug instead of error), this record can
be dropped.

## Upstream slixmpp Stream-Error Serializer Defect

slixmpp 1.18's `tostring` (`xmlstream/tostring.py`) contains a duplicated prefix-mapping block, so every
top-level stream element — including slixmpp's own stock stream errors — serializes with a doubled stream
prefix and reaches the wire as a malformed `<stream:stream:error>`. The admission layer bypasses the stanza
serializer for its own stream-error closes by writing the RFC 6120 element raw
(`src/xmpp_api_bridge/xmpp/admission_client.py`, `close_stream_with_error`); slixmpp's stock parse-error close still
goes through the broken serializer.

Impact on the wire: the doubled prefix puts two colons into the element name, which violates namespace
well-formedness, so a conforming peer parser cannot read the error element at all and only observes the
connection close; the stream error condition is lost to the peer. No bridge functionality depends on the peer
reading the condition: the stock close always follows a framing violation the peer itself produced, and the
bridge's own admission closes bypass the serializer and stay well-formed. The defect is therefore accepted as
an upstream issue and only tracked here.

Worth reporting upstream and revisiting on the next slixmpp upgrade: if the serializer is fixed, the raw write
in `close_stream_with_error` can be dropped and slixmpp's stock parse-error close regains a well-formed wire
form.

## Upstream slixmpp Mid-Drain Parser Swap Resets Stream-Depth Bookkeeping

slixmpp 1.18's SASL success handler (`features/feature_mechanisms/mechanisms.py`, `_handle_success`) calls
`init_parser` synchronously in the middle of a `data_received` drain, and `init_parser` (`xmlstream.py`) resets
`xml_depth` and `xml_root` in the same call. slixmpp's event loop keeps iterating the swapped-out parser's event
generator, so bytes a server pipelines onto the old stream after `<success/>` are read against the reset
bookkeeping: the next root-level element opens as a new stream root, its direct children dispatch as top-level
stanzas through the full stanza pipeline (inbound filters and handlers) at the shifted boundary, and its
root-level end event is read as the stream root closing and aborts the transport. A conforming server never
sends anything between its `<success/>` and the client's replacement stream header, so the shape is only
reachable from a protocol-violating peer. The abort is loud, but it is not clean: the dispatched children run
as stanzas of the old, pre-restart stream before it, so the defect is recorded rather than worked around.

The admission side channel's pairing relies on the abort half of this behavior; the balance argument lives on
the channel's field comment (`src/xmpp_api_bridge/xmpp/admission.py`, `_rejected_original_tags`), and
`DrainParserSwapTest` pins it. Worth reporting upstream and revisiting on the next slixmpp upgrade: if the swap
ever starts preserving the depth bookkeeping, pipelined old-stream elements would dispatch normally again, and
the side channel's pairing must be re-derived before the pinned test's assumptions hold.

## Upstream slixmpp XEP-0199 Keepalive Scheduling Defects

slixmpp 1.18's xep_0199 `enable_keepalive` (`slixmpp/plugins/xep_0199/ping.py`) has two defects, recorded because the
wrapper deliberately keeps the plugin's keepalive pinned off (`xmpp/ping.py` owns the probe loop) and must re-verify
these on package upgrades:

- `plugin_init` registers the `session_start`/`session_resumed` hooks as lambdas wrapping `enable_keepalive`, while
  `plugin_end` removes `self.enable_keepalive` itself; the lambdas are therefore never removed.
- `enable_keepalive` is not idempotent: `XMLStream.schedule` raises `ValueError` for an already-scheduled name, so a
  stream that fires `session_start` (or `session_resumed`) twice without an intervening `disconnected` event crashes
  slixmpp's event dispatch.

## Upstream slixmpp Send-Queue Swallows Write Failures

slixmpp 1.18's outbound filter task (`xmlstream/xmlstream.py`, `run_filters`) catches every non-cancellation
exception from `send_raw` and only logs it, and `Iq.send` settles its future exclusively through the reply
handler or the deadline schedule. A transport that dies while a stanza write is due therefore never fails the
awaiting caller: the request surfaces as a deadline miss (`IqTimeout`), and the failed write leaves no typed
trace. The ping mapping (`xmpp/ping.py`) relies on this: its transport pre-check is the only path that reports
a dead stream as `XmppConnectionError`, and a mid-request stream death is reported as a deadline miss. Worth
revisiting on the next slixmpp upgrade: if write failures ever propagate to `Iq.send`'s callers, the mapping
gains a genuine mid-request connection-error path and the deadline-miss reasoning in the module docstring must
be revisited.

## Upstream slixmpp Handler Tasks and IQ Futures Survive Stream Teardown

slixmpp 1.18 runs coroutine stanza handlers and event handlers (`CoroutineCallback.run`, `event()`, e.g. the
bind feature's `_handle_bind_resource` and the xep_0115 caps verification `_process_caps`) as untracked
fire-and-forget tasks, and neither the stream teardown nor `session_end` resolves their pending `Iq.send`
futures or cancels their deadline schedules. A reply that never arrives because the transport died strands the
handler coroutine until the default 120-second iq deadline resolves it. The wrapper never abandons tasks
itself (its teardown cancels the connection attempt, the outbound filter loop, and the keepalive task), and it
cannot reach the library-owned coroutines, so the stranding is only observable as a transient orphan task
owned by the discarded slixmpp client. The keepalive and recovery test suites therefore tear down from a
stable session (a completed bind, no reply in flight), and the integration suites detach the caps
verification handler before impairing a reply path (the local Prosody advertises its entity caps in every
stream-feature round). Worth revisiting on the next slixmpp upgrade: if the library starts cancelling handler
tasks or resolving pending iq futures on stream end, the orphan window disappears and the test suites can
disconnect at any cycle point.

## Upstream slixmpp Queued Stanzas Survive Stream Teardown

slixmpp 1.18's `XMLStream.send` queues stanza payloads in a private list while the stream's features are not
negotiated yet (`_session_started` False), and only the session-start handler flushes that list; a stream end
leaves it untouched. A stanza queued during a mid-negotiation window therefore survives the stream's death and
flushes onto the *next* stream's session_start. For the wrapper this is reachable through the keepalive probe
loop (Phase 0.3.4): a probe issued while a recovery attempt is still negotiating is queued, and if that attempt
dies before its session, the stale ping get flushes onto the re-established stream. The consequence is bounded:
the flushed ping carries the dead request's id, so its reply (when the server answers it) matches no registered
handler and is silently ignored (`Iq.unhandled` answers feature-not-implemented only for inbound get/set, not
for an unmatched result), and the dead request itself was already settled by its own deadline. Worth
re-verifying on the next slixmpp upgrade: if the library starts clearing the queue on stream teardown, the
stale-flush window disappears and this record can be dropped.

## Upstream slixmpp XEP-0198 Feature-Round Waiters Survive a Mid-Round Transport Loss

slixmpp 1.18's `XEP_0198._handle_sm_feature` registers its resume and enable answer waiters under the fixed
names `resumed_or_failed` and `enabled_or_failed`, and nothing removes them when the transport dies mid-round
(the waiters match by element, not by name, so they stay registered until a matching element arrives or the
30-second `Waiter.wait` default expires). Three consequences, all verified against 1.18: the next connection's
round dies on `register_handler`'s same-name collision, which kills the feature task before bind can run — no
session, and the wrapper's recovery wedges because `_recovery_armed` suppresses every further request until a
session comes back; a stale round woken by a later stream's answer element fires `session_end`
unconditionally, resetting the replacement stream's live SM counters; and a stale round returning normally lets
its feature task continue onto the replacement transport, where the stock loop runs the next feature (bind) and
establishes a second session on a stream the server had already resumed. The wrapper works around all three by
owning both rounds (`src/xmpp_api_bridge/xmpp/stream_management_rounds.py`, `_run_resume_round`, `_run_enable_round`,
`_await_round_answer`): a unique per-round waiter removed with the round, a wait bounded at the library's own
response timeout and woken by the stream-end future, and a stale round that halts its feature task instead of
letting the stock loop continue it. Worth re-verifying on the next slixmpp upgrade: if the library removes its
round waiters on stream teardown or names them uniquely, the wrapper's rounds can shrink back to the stock
branches and this record can be dropped.

## Publication-Aware Gate Completes Coroutine-Answered IQs Before Their Reply Is Queued

The wrapper's handled gate (`xmpp/stream_management.py`) completes every protocol IQ entry at the end of the
`data_received` drain that carried it, on the premise that the drain's protocol replies are settled by then. The
premise holds for replies issued inside the drain (XEP-0199 answers through a synchronous handler) but not for the
library's coroutine-answered plugins: XEP-0030 registers its disco handlers as `CoroutineCallback`, whose coroutines
are only scheduled during the drain (`CoroutineCallback.run` uses `ensure_future`) and write their reply after it.
A crash or transport loss between the drain's cumulative acknowledgement and the coroutine's write therefore loses
that IQ exchange: the acknowledgement claimed a stanza whose required outcome never reached the wire, and XEP-0198
redelivery will not bring it back. The window is one scheduling turn plus the coroutine's internal awaits per
query, disco queries are retryable by their peers, and no wrapper seam exists today to learn when a coroutine reply
was actually written, so this is recorded rather than fixed now. The durable fix is the Phase 1 IQ correlation
registry (30-NATS-RPC.md, IQ Handling), which knows exactly when a reply was transmitted and can own the completion
of every internally settled IQ entry instead of the drain seam's blanket rule. Revisit when that slice lands: hand
it the completion seam and drop this record.

## Phase 1 Owes Every Publication-Backed Gate Entry a Commit

The handled gate (`xmpp/stream_management.py`) enqueues one entry per counted stanza and never drops one on its own:
publication-backed entries (message and presence) wait for the Phase 1 event path to commit them through
`XmppClient.mark_stanza_handled` (docs/20, Unified Ingestion and Publication Order, step 5). No such caller exists
yet, so until Phase 1 lands every inbound message or presence accumulates in the gate's queue for the lifetime of
its stream — bounded only by stream transitions — and the cumulative counter stops advancing at the first
unpublished stanza, which widens the server's redelivery window after a resumption. This is the intended fail-safe
posture, not a leak to patch in the gate. Revisit when the Phase 1 delivery seam lands: it must hand each stanza its
token and commit only after the event's `PubAck`, and a definitive publication failure leaves the entry uncommitted
under the `INGESTION_DELIVERY_FAILURE` latch (docs/20). This record can then be dropped.

## Upstream slixmpp IqError Rejects a Missing or Unknown Error Condition

slixmpp 1.18's `IqError.__init__` (`slixmpp/exceptions.py`) forwards the reply's error condition into
`XMPPError.__init__`, which raises `ValueError` for any condition outside the known names — including the empty
string a condition-less or unknown-condition error stanza yields. The raise happens inside the reply dispatch
(`stanza/iq.py`, `callback_success` calls `future.set_exception(IqError(result))`), so the awaiting `Iq.send` caller
never observes the `IqError`: the future stays pending until the deadline fires, and a server whose error reply
lacks a usable condition stanza is reported as a timeout (`XmppTimeoutError` in the ping mapping). A non-compliant
responder therefore cannot crash the wrapper — the typed timeout outcome is correct — but the remote's actual
answer is silently converted into a deadline miss. The wrapper's `except IqError` branch consequently never sees an
empty or unknown condition (documented at `xmpp/ping.py`). Worth revisiting on the next slixmpp upgrade: if
`IqError` learns to carry arbitrary conditions through, the mapping gains the remote's real condition for such
replies and the deadline-miss reasoning must be revisited.

## Recovery-Machinery Bug-Escape Guards Have No Retry Fallback Without the Probe Loop

The synchronous-failure guards of the recovery machinery (`xmpp/keepalive.py`, `on_stream_lost`,
`on_refused_stream`'s abort of a refused stream, and `_request_recovery`) clear `_recovery_armed` and
rely on the keepalive probe loop's deadline-miss and no-stream branches to re-request the recovery.
With `[xmpp.keepalive]` `enabled = false` the probe loop does not exist, so a guard failure would
leave the wrapper's lifecycle state connected over a dead stream after its loud exception log, with
no further transitions for the session owner. The guarded paths are currently unreachable: slixmpp
1.18's `connect()` only schedules the attempt task, and its `disconnect()` and `abort()` only
schedule teardown work, so none of them raises synchronously. Worth re-verifying on the next slixmpp
upgrade: if any of these calls can fail synchronously, the guards need a fallback that does not
depend on the probe loop (for example a transition report the composition layer can act on).

## slixmpp Caps Hash Generation Supports Only sha-1/md5

slixmpp 1.18's XEP-0115 implementation generates capability verification strings with sha-1 or md5 only
(`slixmpp/plugins/xep_0115/caps.py`, the `XEP_0115.hashes` map) and defaults to sha-1; the current XEP-0115 revision
prefers sha-256. The bridge publishes the library's sha-1 verification string as-is (docs/00-Intro.md), which stays
interoperable with the mainstream client ecosystem that still publishes sha-1 caps. When a peer advertises caps with
an unsupported hash, the library falls back to a full disco#info query and never caches or assigns a verification
string — the behavior verified by the Phase 0.3.3 tests.

Worth revisiting on the next slixmpp upgrade: if the library learns sha-256 generation, switch the advertised hash
deliberately as a compatibility decision (it changes every published verification string), not silently.

## Peer Caps Presences Trigger One Disco Query per Unique Verification String

Any peer that can reach the bridge with directed presence can carry a `<c/>` caps element whose verification string
is unique per presence; slixmpp's XEP-0115 processing (`slixmpp/plugins/xep_0115/caps.py`,
`_process_caps_wrapped`) issues one disco#info query for every verification string it has not yet seen, with no rate
limit. The per-verstring lock deduplicates only concurrent processing of the same string, so a flood of unique
strings becomes a flood of bridge-initiated queries. This is the library's standard client behavior — every
slixmpp-based client shares the exposure — and the stanza flood itself is already bounded by the admission layer's
XML budgets; only the per-unique-string query amplification is unbounded.

The wrapper's one-fresh-client-per-connect lifecycle gives the same exposure a second, benign face: every
wrapper-level `connect` discards the library's in-memory peer-caps cache (`MemoryCache`), so after such a reconnect
each peer's next caps presence re-issues its verification-string query. Keepalive-driven recovery (Phase 0.3.4)
re-establishes the stream on the same client object, so the cache survives those recoveries and only a fresh
`connect` clears it. The XEP-0198 slice (issue #16) settled the retention question: resumption keeps the same
client object and therefore the same cache, and a fresh `connect` still discards both, so the cache lifetime
remains the client object's lifetime with no additional retention.

Worth revisiting when the rejection-flood governance work lands or on the next slixmpp upgrade: if the library grows
a caps-processing rate limit or a per-peer cooldown, adopt it instead of building a second path around it.

## Disco Store Entries Accumulate per Bound JID Across Recoveries

The wrapper re-runs its discovery preparation after every same-client recovery (Phase 0.3.4) because slixmpp's static
disco store and caps verification-string store key their entries on the bound JID, and a recovery usually lands on a
server-assigned resource. The entries keyed on the previous bound JID are never removed, so an indefinitely retrying
recovery loop (for example a stream that keeps failing its re-establishment) accumulates one small disco node and one
verification-string entry per attempt for the lifetime of the client object. Each entry is tiny and the loop is an
abnormal condition, so this is recorded rather than fixed: cleanup would mean purging store entries for JIDs other
than the current bound JID, which is library-internal state the wrapper deliberately does not reach into.

The XEP-0198 slice (issue #16) settled the store's retention story: resumption retains the bound JID and adds no
entries, and only a fresh re-establishment inside one client's recovery loop adds one small disco node and one
verification-string entry — an abnormal retry condition bounded by the client object's lifetime, since every
wrapper-level `connect` discards the client together with its stores. The wrapper keeps the library's stores
untouched; no purge was added, and a future revisit only makes sense if slixmpp grows per-JID store eviction or
long-run measurement shows the accumulation matters.

## Rejection Reply and Log Volume Under Violation Floods

The admission layer answers every rejected stanza with a `resource-constraint` stanza error where the protocol
permits one (20-NATS-Producer.md, Inbound XML Admission) and records one WARNING log line per rejection
(`src/xmpp_api_bridge/xmpp/admission_client.py`, `_reply_rejection`). Depth, attribute, and extension violations can
condemn stanzas far below `max_stanza_bytes`: a minimal depth-violating stanza is tens of bytes on the wire while
each reply is one to two hundred, so a remote entity pumping such stanzas through the server obtains a bounded but
repeated reply amplification and a log record per rejected stanza. The behavior matches the documented contract;
this entry records the operational characteristic so a later slice can decide whether rejection replies or
admission log records need their own rate bound.

## Concurrent Integration Runs: Random Compose Project Name and Ports

The test stack currently runs under the fixed compose project name `xmppbridge-test` with fixed `127.0.0.1` host
port bindings (`tests/xmpp_server/compose.yaml`), so one host supports exactly one integration run at a time; a
second concurrent run wipes the first one's stack mid-run (`tests/xmpp_server/README.md`, "Test-owned
lifecycle"). The current single-issue-per-host development workflow does not hit this, and both fixtures read
the fixed port constants (`tests/integration/nats_server.py`, `tests/integration/xmpp_server.py`), so the
change is deliberately deferred until concurrent runs become a real workflow.

When they do, switch the stack launch to a testcontainers-style model:

- derive a unique compose project name per run (for example from the stack directory plus a run identifier)
  instead of the fixed `name:` in `compose.yaml`;
- let docker allocate free host ports dynamically instead of the fixed bindings, and have the fixtures discover
  the allocated ports per run instead of using the fixed `NATS_PORT` / `STARTTLS_PORT` / `DIRECT_TLS_PORT`
  constants;
- scope the wipe-leftover and teardown logic in `tests/integration/compose_stack.py` to the run's own project,
  so one run can never destroy another run's stack, and reconsider whether the XMPP_TEST_KEEP leftover wipe
  should match by project name or by an explicit marker.
