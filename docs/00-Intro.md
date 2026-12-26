# Intro

This document defines the architectural goals, ownership boundaries, and operational assumptions governing
`xmpp-api-bridge`.

## Purpose

`xmpp-api-bridge` lets an application use XMPP without adopting the implementation language or library ecosystem of the
bridge. It connects to an XMPP server through the Python `slixmpp` ecosystem and exposes protocol-faithful operations to
one downstream application through NATS. A Kotlin/JVM application, for example, can use XMPP and OMEMO without depending
on a less suitable JVM client stack or moving its business logic into Python.

The bridge handles XMPP XML streams, protocol state machines, and end-to-end cryptography. The downstream handles its
own business behavior, language-specific SDK integration, durable application state, and any further distribution of
events inside its trust boundary.

## Architectural Boundaries

### Thin process wrapper

The bridge is an independently running equivalent of an XMPP client library, not a multi-tenant bot platform or a
general-purpose message archive. Its downstream business boundary has two responsibilities:

- **Event production**: inbound XMPP message, presence, and connection observations are serialized and published to
  JetStream under [20-NATS-Producer.md](20-NATS-Producer.md).
- **Synchronous operations**: the downstream uses Core NATS request/reply for outbound stanzas, IQ, roster reads, and
  runtime diagnosis under [30-NATS-RPC.md](30-NATS-RPC.md).

The wire structures shared by those documents live in [nats-schema.yaml](nats-schema.yaml). A separate minimal HTTP
listener exists only for orchestrator liveness/readiness probes under [40-Health-Probe.md](40-Health-Probe.md); it is not
a business API or a return to an HTTP facade.

### One account, one bridge, one logical downstream

One bridge instance owns exactly one XMPP account and one client/device identity. It serves one logical downstream rather
than allowing unrelated bots to share that identity. A second independent bot needs another account and bridge.

The logical downstream can be a clustered or highly available application with many physical processes. Those processes
use one shared consumer identity and compatible RPC credentials, and they implement one coherent application by sharing
state or coordinating active/standby ownership. Physical process count does not change the one-to-one logical relation.
Any reuse, archival, or fan-out after this boundary is a downstream design concern rather than an additional bridge API.

### Explicit state ownership

Full statelessness is impossible because XMPP streams and cryptographic ratchets are stateful. The bridge owns only state
that belongs to its XMPP client role, most importantly OMEMO identity, session, device, and trust data. It does not build
a second local message history or downstream cursor database.

JetStream assumes durable responsibility for each published event only after its publication acknowledgement. From that
point, the NATS administrator and logical downstream choose retention, replay, acknowledgement, archival, and derived
state behavior that match their application. Inbound publication ordering and failure semantics are specified in
[20-NATS-Producer.md](20-NATS-Producer.md).

When Phase 5 decrypts an inbound message before publication, JetStream stores the resulting plaintext event. The bridge
and NATS deployment therefore belong to the same data-sovereignty and confidentiality boundary. Transport TLS,
authorization, broker storage protection, and backup handling MUST protect that material; OMEMO between XMPP peers and
the bridge does not imply that a remote or separately administered brokerage provides end-to-end storage confidentiality.

### Minimal policy with required configurability

The bridge avoids convenience policies that silently change XMPP behavior. Every convenience behavior it does provide
MUST be explicitly configurable by the operator. Configuration is not dynamically delegated to downstream callers, so
those callers MUST account for the effective deployment contract.

## Protocol and Deployment Assumptions

- **Standard C2S client identity**: the bridge connects to any XMPP server as a standard Client-to-Server (C2S) client
  (`bot@example.com/resource`), not as a privileged external server component (XEP-0114). XEP-0114 requires server
  administrator configuration and restricts client-oriented capabilities such as OMEMO.
- **Mandatory transport TLS with an explicit operator opt-out**: XMPP client-to-server transport is TLS-protected by
  default (STARTTLS, or direct TLS per XEP-0368). An operator MAY explicitly disable transport TLS for an isolated
  deployment that protects the path by other means, but this is strongly discouraged: account credentials and stanza
  plaintext then cross the network unencrypted. The bridge emits a clear warning at startup whenever it runs with
  transport TLS disabled; the opt-out never changes how the NATS connection selects its own TLS policy. Whenever
  transport TLS is configured, the XMPP client wrapper verifies that the negotiated session is actually encrypted
  before accepting it: a server that completes stream negotiation without STARTTLS or Direct TLS produces a
  transport-TLS failure instead of an authenticated plaintext session. A server that offers no transport TLS at all
  produces the same transport-TLS failure before authentication is even attempted: slixmpp's SASL security policy
  refuses every mechanism on a plaintext stream, and the wrapper classifies that refusal as a TLS failure rather
  than an authentication failure. The wrapper also refuses any session that
  completed without authentication in every mode: SASL negotiation is mandatory before resource binding, so a
  server that offers binding without any SASL mechanism produces an authentication failure instead of an
  unauthenticated session. When transport TLS is disabled, the bridge
  permits the PLAIN SASL mechanism on the plaintext stream (the XMPP library refuses every mechanism there by
  default): the account password then crosses the network unprotected by any challenge mechanism, which is part of
  why the opt-out is strongly discouraged. The SCRAM mechanisms remain TLS-only in every mode; pinning one while
  transport TLS is disabled is rejected at configuration load.
- **Configurable service discovery and entity capabilities**: as a standard C2S client the bridge answers XEP-0030
  discovery and XEP-0199 pings directly inside the XMPP layer (30-NATS-RPC.md, IQ Handling). The identity it advertises
  (category, type, name) and its XEP-0115 capabilities node are operator-configurable under `[xmpp.disco]`
  (`config.example.toml` lists the defaults); the capability verification string is never configured or hardcoded — the
  XMPP library computes it from the actually advertised disco#info with its supported hash algorithm, so the advertised
  feature set is the library's session-bind result for the protocols the bridge enables, plus the one library
  contribution `jabber:x:data` for the data forms the caps machinery itself processes (the precise list lives in the
  `xmpp` package docstring). Capabilities ride on available presence as the initial-presence bootstrap defines
  (30-NATS-RPC.md); the bridge publishes no presence before that gate opens.
- **Configurable XMPP keepalive and self-recovery**: the `[xmpp.keepalive]` section (enabled by default; see
  `config.example.toml`) controls the wrapper's periodic server probes. When a probe deadline expires, or an
  established stream ends for any reason the wrapper did not cause, the wrapper re-establishes the stream on the same
  XMPP client and reports the transition through its typed callback (docs/10-XMPP-Roadmap.md, Phase 0), so the
  session owner re-runs the fresh-stream bootstrap; the bridge keeps its XMPP connection alive without process-level
  intervention. Disabling keepalive leaves inbound pings, manual pings, and transport-loss recovery in place.
- **Single-owner account and solo device**: the account belongs exclusively to one bridge instance, and that bridge is
  its sole legitimate XMPP client. This removes multi-device synchronization mechanisms such as XEP-0280 Message
  Carbons. Starting another bridge against the same account or local OMEMO state is invalid even if NATS subjects are
  isolated.
- **NATS-owned event persistence**: a deployment supplies a JetStream-enabled NATS environment and the event stream
  required by [20-NATS-Producer.md](20-NATS-Producer.md). The bridge does not provide an HTTP business facade or an
  offline durable command queue in the base architecture.
- **Protocol-faithful, language-neutral contract**: message, presence, and IQ remain distinct XMPP primitives. The
  bridge does not flatten them into an opinionated chat-bot abstraction, and every raw XML escape hatch remains subject
  to strict parser and resource policies.

## License Isolation

Some cryptographic and XMPP dependencies, including OMEMO and Signal protocol libraries, use GPL or AGPL licenses, so the
bridge implementation is licensed under AGPL-3.0-or-later. Design documents and the NATS payload schema under `docs/`
are licensed separately under Apache-2.0.

- Downstream users can build their own NATS clients and SDKs from the published contract without inheriting the bridge's
  implementation license.
- Isolating downstream applications does not waive the bridge's own AGPLv3 source-disclosure obligations when external
  network users interact with it, or GPLv3 obligations when distributing binaries.
- The external contract remains generic and protocol-faithful so the bridge is an independent reusable program rather
  than a package containing downstream-specific business logic.

## Roadmap

Milestone 1: Implement the core XMPP client behavior, NATS event production, and synchronous RPC under ideal conditions,
then verify the end-to-end happy paths.

Milestone 2: Improve robustness, failure detection, connection recovery, publication retry, and consumer interoperability.

Milestone 3: Add production deployment assets for the bridge and NATS, long-running container operation, diagnostics,
backup, and recovery procedures.

Milestone 4: Add quality-of-life capabilities only where they preserve the thin-wrapper and single-logical-downstream
boundaries.
