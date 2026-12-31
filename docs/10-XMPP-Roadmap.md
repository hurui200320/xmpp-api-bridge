# XMPP Roadmap

This document describes the roadmap for supporting XMPP RFCs and XEPs targeted by this project in incremental
implementation phases.

## Reference Baseline: Compliance Suites

The XSF publishes compliance checklists as XEPs; the latest published suite is **XEP-0479: XMPP Compliance Suites
2023** (replacing XEP-0459 from 2022 and XEP-0443 from 2021). Although intended to update roughly annually, no newer
revision has been published since 2023, so it lags behind active client deployments.

> XMPP Compliance Suites: https://xmpp.org/about/compliance-suites/

In this project, XEP-0479 (Core and IM sections) serves as a **foundational checklist**, not a verbatim target,
because it targets full-featured human clients and servers:

| Deviation | Specific Examples | Impact on Bridge |
| :--- | :--- | :--- |
| **Omits modern chat features** | XEP-0444 (Reactions), XEP-0461 (Replies), XEP-0424 (Retraction), XEP-0333 (Displayed Markers), XEP-0421 (Occupant IDs), and XEP-0384 (OMEMO) are absent from XEP-0479 required profiles. | Following XEP-0479 alone omits capabilities expected by modern chat clients. |
| **Includes human-UI / mobile / web overhead** | Jingle P2P file transfer (XEP-0234/0261), legacy avatar conversion (XEP-0398/0153), mobile Push Notifications (XEP-0357), Web BOSH (XEP-0124/0206), and Private XML Storage (XEP-0049). | Low value for a server-side XMPP client wrapper; explicitly excluded from scope. |

Feature selection therefore pairs the Core/IM skeleton from XEP-0479 with practical support matrices of mainstream
clients (Conversations, Gajim, Dino, Monal, and Converse.js).

**Unknown element tolerance**: Per RFC 6120, unrecognized child namespaces are ignored without breaking stanza
parsing. Internally, the bridge models stanzas as an envelope containing typed decoded extensions alongside
preserved raw XML nodes for unrecognized elements.

## Phased Protocol Roadmap

Protocols are introduced incrementally so each phase yields a working, testable vertical slice.

### Phase 0: Connection, Capability Discovery, and Stream Reliability

Establishes a resilient C2S connection before handling chat traffic.

- **RFC 6120 (XMPP Core)**: Defines the protocol foundation:
  1. **Long-lived XML streams**: Client and server each maintain an open XML document over TCP (`<stream:stream>` to
     `</stream:stream>`).
  2. **Stream feature negotiation (`<stream:features>`)**: Sequential negotiation of transport encryption (STARTTLS),
     authentication (SASL, such as `SCRAM-SHA-256`), and Resource Binding (assigning `/resource`).
  3. **Three Stanza primitives**: Direct child elements of the XML stream carrying all application semantics:
     - **`<message>`**: Asynchronous push delivery (no application-level reply required). Common `type` values are
       `chat`, `groupchat`, `normal`, `headline`, and `error`.
     - **`<presence>`**: Publish-subscribe availability broadcast (online, offline, away, friend subscription requests).
       MUC (XEP-0045) also reuses `<presence>` for joining rooms, leaving rooms, and changing nicknames.
     - **`<iq>` (Info/Query)**: Strict request-response RPC. Every `get` or `set` MUST be answered by the peer with a
       `result` or `error` carrying the matching `id`.
- **RFC 7590 (Use of TLS in XMPP)**: Updated TLS security requirements for RFC 6120.
- **RFC 7622 (Address Format)**: JID grammar, Unicode PRECIS normalization, and equivalence rules.
- **XEP-0368 (SRV records for XMPP over TLS)**: Direct TLS connection without plaintext STARTTLS upgrade; widely
  supported by modern servers.
- **XEP-0030 (Service Discovery)**: Discovers server components (MUC, HTTP Upload) and answers peer capability queries,
  for example: `disco#info`, `disco#items`
- **XEP-0115 (Entity Capabilities)**: Publishes a hash of `disco#info` features in `<presence>` to avoid repeated IQ
  discovery storms on connect.
- **XEP-0199 (XMPP Ping)**: Application-layer heartbeat to detect half-open connections dropped by NAT or firewalls.
  The XMPP layer answers inbound pings inside the stream and can explicitly ping the server or a peer's full JID; a
  successful ping returns round-trip seconds measured on a monotonic clock, an IQ error answer is a typed remote-error
  outcome that carries the stanza condition, a missing reply before the deadline is a typed timeout, and a stream that
  ends while a ping is pending is a typed connection failure. Internal ping exchanges never produce NATS events
  (30-NATS-RPC.md, IQ Handling).
  After session establishment the wrapper runs one server probe at a time, waiting the configured `[xmpp.keepalive]`
  interval before the first and each subsequent probe; a correlated IQ error answer still demonstrates that the stream
  is responsive. The wrapper owns reconnection: when a keepalive reply misses its deadline, or an established stream
  ends for any other reason the wrapper did not cause, it ends a half-open stream itself — aborting the transport
  without the closing stream tag, because a graceful close revokes the server's XEP-0198 resumption token (XEP-0198) —
  and re-establishes the stream
  on the same slixmpp client through its own connect seam, which keeps XEP-0198 stream resumption (below) possible for
  a recovered stream. A re-establishment attempt that fails before its session is established (a rejected
  authentication round, a mid-negotiation stream error) is a stream end of its own and re-enters the same path, so the
  retry continues until the session comes back. The session owner observes every such transition through a typed
  wrapper callback (DISCONNECTED, then RECONNECTED_FRESH, or RESUMED once XEP-0198 is active) and re-runs the
  fresh-stream bootstrap defined in 30-NATS-RPC.md; the fresh-stream transition is reported only after the
  re-established stream's discovery advertisement is prepared and only while that stream is still the live one,
  so the bootstrap's initial presence carries the capabilities stamp and never describes a stream that was
  already replaced. Recovery failure escalation (for example giving up or exiting after exhausted retries) is a
  composition-layer policy no phase owns yet (docs/99-TODO.md, XMPP Recovery Exhaustion Escalation Policy). An
  intentional shutdown cancels the probe loop
  and the probe it has in flight; a manually issued ping that is still in flight is not cancelled and resolves
  through its own deadline with the typed timeout outcome (the slixmpp reply handler survives the stream teardown
  until the library's deadline housekeeping settles it). Liveness and readiness never change because of ordinary
  XMPP loss or recovery (40-Health-Probe.md).
- **XEP-0198 (Stream Management)**: Tracks inbound/outbound stanza counts with ACKs and enables Stream Resumption to
  prevent message loss across transient disconnects. The wrapper registers the library's stream-management plugin with
  resumption requested and adapts it inside the `xmpp/` package (issue #16): the library's stock inbound filter counts
  every stanza as handled the moment it parses, which would claim a stanza before the publication contract of
  20-NATS-Producer.md completes, so the wrapper suppresses that automatic advancement and owns the cumulative handled
  counter through a publication-aware gate. The gate records every counted stanza — admitted or admission-rejected —
  in arrival order and advances the
  counter only to the longest completed prefix: a stanza-backed event is marked handled only after its JetStream
  `PubAck`, while handling that completes inside the XMPP layer (protocol IQ answers, rejected stanzas once their
  error reply has been issued or dropped) completes at its own point in the same order. An inbound `<r/>` is answered
  with the current durable prefix — never past work still blocked on publication — and a completion that unblocks the
  prefix later emits exactly one cumulative acknowledgement; the acknowledgement is written only while stream management
  is negotiated on the current stream and neither the stream's error close nor its clean end has run (nothing may
  follow the end of the stream on the wire, 20-NATS-Producer.md, Inbound XML Admission; a completion landing inside
  either window is a typed no-op, and the cleanly ended stream keeps its resumption state), and it is queued through
  the client's send path so it reaches the wire after the
  replies whose settlement it reports. A server acknowledgement inconsistent with the bridge's outbound state, or one
  carrying no usable `h` sequence (missing, non-integer, or outside the 0..2^32-1 sequence range, padded or oversized
  digit strings included), closes the stream
  instead of clamping counters; the validation runs before the
  library's resumption handler, so a bad `<resumed>` can neither report a resumed session nor resend stanzas onto the
  stream being closed. A `<resumed/>` with no outstanding `<resume/>` request is the same class of unusable input in
  every negotiation window and closes the stream the same way: accepting one would mark stream management negotiated
  without an enable round, leaving the bridge counting inbound stanzas the server does not track while `<enable>` is
  never sent; the outstanding-request snapshot dies with the stream that sent the request, so a request whose transport
  was lost mid-round cannot vouch for a later window either. The same rule covers the other two answer elements: an
  `<enabled/>` that no outstanding `<enable/>` round requested would mark stream management negotiated without an
  enable round, reset the counters and the pending entries, and let the bridge acknowledge stanzas the server does not
  track, and a `<failed/>` that no outstanding `<enable/>` or `<resume/>` round requested would drop the outbound
  queue while the counters and the resumption identity survive — both close the stream the same way, and the
  outstanding-round marker dies with the stream that sent the request. A fresh `<enable>` starts a new SM session with both sides' counters at zero (the library clears
  only its unacknowledged queue), so a replacement stream is never closed by the previous session's stale counters.
  Successful resumption retains the logical stream's
  `streamEpoch`; a fresh, non-resumed stream allocates a new one, and a dead stream's pending work is never migrated
  into its replacement — a late completion for dropped work is a typed no-op that never advances the replacement
  stream's counter, a condemned stream never resumes at all (every stream-error close discards the resumption state,
  including the library's own framing-violation close through the wrapper's close latch and a peer-sent `<stream:error>`,
  whose session the server destroys together with the stream), and a completion landing
  inside the resumption window is resynced onto the `h` the `<resume>` request actually carried, so the server's
  redelivery and the client's counter stay aligned; the token's gate identity (`InboundStanzaToken.gate_id`) extends
  the same rule across replacement
  wrapper clients, whose fresh gates restart their sequences at zero. The resume and enable rounds are the wrapper's
  own: the library's fixed-name answer waiters survive a mid-round transport loss and would collide with the next
  attempt, so each wrapper round carries a unique waiter, bounds its wait at the library's response timeout, wakes when
  the round's stream ends, and halts a stale round's feature negotiation instead of letting it run the next feature on
  the replacement transport. A resumed stream must still satisfy the
  configured transport-TLS mode and the per-stream authentication fact: the wrapper withholds the `<resume>` request
  itself from a transport that cannot satisfy those guards (the plugin ends the stream with the condemned-stream close
  before the resume round) and refuses the establishment like any other fresh stream. SASL runs again on the resumed
  stream's new transport (the library negotiates its mechanisms feature
  before its resume round) and the library resets the authentication fact on every new connection, so the wrapper
  enforces the same authentication refusal for resumed establishments as for fresh ones.

**Excluded**: RFC 7395 (XMPP over WebSocket) is out of scope because the bridge use TCP+TLS directly.

### Phase 1: 1:1 Plaintext IM and Message Identification

Enables end-to-end 1:1 messaging and establishes stable message identifiers required by all later phases.

- **RFC 6121 (XMPP IM)**: 1:1 `<message type="chat">`, Roster queries/updates, and `<presence type="subscribe">`
  subscription flows.
- **XEP-0359 (Unique and Stable Stanza IDs)**: `urn:xmpp:sid:0`, provides client `<origin-id>` and server
  `<stanza-id>`; required by replies, edits, retractions, and reactions.
- **XEP-0203 (Delayed Delivery)**: `urn:xmpp:delay`, parses `<delay stamp="..."/>` to distinguish real-time stanzas
  from offline/historical delivery and preserve original timestamps.
- **XEP-0334 (Message Processing Hints)**: `urn:xmpp:hints`, marks ephemeral messages (typing, receipts) with
  `<no-store/>` and bodyless persistent extensions (reactions) with `<store/>`.
- **XEP-0313 (Message Archive Management) + XEP-0059 (Result Set Management)**: Paginated history catch-up when
  downtime exceeds the XEP-0198 resumption timeout. Requires ID deduplication against offline pushes.

**Excluded**: **XEP-0280 (Message Carbons)** is out of scope because the bridge is assumed to be the sole device for
its XMPP account.

### Phase 2: Plaintext Group Chat (MUC)

- **XEP-0045 (Multi-User Chat)**: Core group chat, join via `<presence to="room@muc/nick">`, leave via 
  `type="unavailable"`, exchange `type="groupchat"` messages, track occupant lists, `<subject>`, and mediated invites.
- **XEP-0249 (Direct MUC Invitations)**: `jabber:x:conference`, many modern clients send direct `<message>` invitations
  instead of XEP-0045 mediated invitations; support both.
- **XEP-0410 (MUC Self-Ping)**: Detects silent room eviction (for example, after MUC service restart while C2S remains
  up) by pinging the bridge's own room Full JID; optional auto-rejoin must be toggleable.
- **XEP-0421 (Occupant Identifiers)**: `urn:xmpp:occupant-id:0`, supplies a stable `<occupant-id>` per participant in
  semi-anonymous rooms where real Bare JIDs are hidden and nicknames can change.

**Excluded**: **XEP-0402 (PEP Native Bookmarks)** is out of scope because the bridge or downstream (depends on config)
owns the room list.

### Phase 3: Modern IM Interactions

These extensions attach independently to `<message>` stanzas and can be added incrementally. Several are `Experimental`
or `Proposed` in XSF status despite broad real-world deployment; verify exact namespace versions during implementation.

- **XEP-0085 (Chat State Notifications)**: `active`, `composing`, `paused`, `inactive`, `gone`. Standalone
  notifications omit `<body>` and include `<no-store/>` (XEP-0334).
- **XEP-0184 (Message Delivery Receipts)**:  Per-message 1:1 acknowledgement (`<request/>` / `<received id="..."/>`).
- **XEP-0333 (Displayed Markers)**: `urn:xmpp:chat-markers:0`, cursor-based read receipts (`<markable/>` /
  `<displayed id="..."/>`) indicating all messages up to `id` are read; works in MUC.
- **XEP-0461 (Message Replies) + XEP-0428 (Fallback Indication)**: `urn:xmpp:reply:0` + `urn:xmpp:fallback:0`, provide
  `<reply to="..." id="..."/>`. Use XEP-0428 character ranges to strip legacy `> quote` fallback prefixes from `<body>`.
- **XEP-0444 (Message Reactions)**: `urn:xmpp:reactions:0`, provides
  `<reactions id="..."><reaction>...</reaction></reactions>`. Full-set replacement semantics: an empty `<reactions/>`
  clears all reactions from that sender.
- **XEP-0308 (Last Message Correction)**: `urn:xmpp:message-correct:0`, provides `<replace id="original-id"/>` with
  replacement `<body>`. MUST verify that the editor matches the original message sender to prevent spoofing.
- **XEP-0424 (Message Retraction)**: `urn:xmpp:message-retract:1`, sender retracts own message. Implement `:1`
  primarily; legacy `:0` (Fastening `apply-to`) may be parsed inbound if legacy peers require it.
- **XEP-0425 (Moderated Message Retraction)**: Required only when the account acts as a MUC moderator retracting other
  occupants' messages.
- **XEP-0393 (Message Styling) + XEP-0245 (`/me` Command)**: Lightweight plain-text styling (`*bold*`, `_italic_`) and
  `/me` action convention.

### Phase 4: Plaintext File Upload and Download

P2P file transfers (Jingle / SOCKS5) are explicitly excluded. All file sharing uses asynchronous HTTP transfer:

- **XEP-0363 (HTTP File Upload)**: `urn:xmpp:http:upload:0`, de facto upload standard: (1) discover upload component
  via XEP-0030; (2) request upload slot via `<iq type="get">` with filename, byte size, and `Content-Type`; (3) receive
  one-time `PUT` URL (with optional headers) and `GET` URL; (4) upload via HTTP `PUT` and send the `GET` URL in a
  message.
- **XEP-0066 (Out of Band Data)**: `jabber:x:oob`, include both `<body>https://...</body>` and
  `<x xmlns="jabber:x:oob"><url>https://...</url></x>` so clients render inline media/attachments instead of plain
  links.
- **XEP-0447 (Stateless File Sharing)**: `urn:xmpp:sfs:0`, next-generation attachment metadata (dimensions,
  cryptographic hashes, thumbnails, multiple sources). Can be dual-written alongside XEP-0066.

Inbound file downloads parse the OOB or SFS URL from inbound messages and retrieve the resource via standard HTTP
`GET`.

### Phase 5: End-to-End Encryption (E2EE)

E2EE introduces persistent cryptographic state machines and trust management.

#### Shared Foundation

- **XEP-0060 (PubSub) + XEP-0163 (Personal Eventing Protocol)**: Publish and fetch per-account device lists, public
  identity keys, and PreKey Bundles.
- **XEP-0380 (Explicit Message Encryption)**: Attaches `<encryption namespace="..."/>` so peers recognize which
  encryption protocol is used.
- **XEP-0420 (Stanza Content Encryption)**: Modern encryption envelope packaging `<body>` and sibling extensions
  (`<reply>`, `<reactions>`, `<oob>`, etc.) inside an encrypted `<envelope>`.

#### Primary Target: OMEMO (XEP-0384)

OMEMO (Signal Double Ratchet + X3DH) is the dominant E2EE protocol across mainstream XMPP clients (Conversations,
Gajim, Dino, Monal). Implementation must account for four constraints:

1. **Ecosystem namespace split**:
   - **Legacy OMEMO (v0.3.0)** uses namespace `eu.siacs.conversations.axolotl` and encrypts only `<body>`. It still
     accounts for the broadest deployed client base (notably Conversations on Android).
   - **OMEMO 2 (v0.9.x)** uses namespace `urn:xmpp:omemo:2` and mandates **XEP-0420 (SCE)** to encrypt full stanza
     payloads including extensions. Adoption is growing (Dino, Converse.js 14, aTalk, `libomemo.js` v2), often via
     dual-stack clients.
2. **Encrypted file sharing (XEP-0454)**:
   - **XEP-0454 (OMEMO Media Sharing)** encrypts the file locally with a random AES-GCM key, uploads the ciphertext via
     XEP-0363, and sends `aesgcm://host/path#<iv+key_hex>` inside the OMEMO-encrypted message. Although marked
     Historical/Experimental, it is the protocol used by virtually all current OMEMO clients. Its future standardized
     successor is **XEP-0448 (Encryption for Stateless File Sharing)**.
3. **MUC encryption prerequisites**:
   - OMEMO works **only** in **non-anonymous, members-only** rooms because the bridge must resolve every occupant's
     real Bare JID to fetch their PEP device keys. Public or anonymous rooms cannot use OMEMO.
4. **Persistence and trust policy**:
   - Persistent key and session requirements are stored as bridge state. Because automated accounts rarely have
     interactive fingerprint verification, the typical default trust policy is **BTBV (Blind Trust Before
     Verification)**, which MUST remain configurable.

#### Secondary Alternative: OpenPGP (XEP-0373 OX + XEP-0374 OXIM)

Supersedes obsolete XEP-0027. OX avoids fragile per-message Double Ratchet synchronization and simplifies state
management, but lacks forward secrecy and has limited mobile client adoption (for example, Conversations does not
support OX). Treat as optional behind OMEMO unless a target deployment specifically requires OpenPGP.

## Extension Coexistence and Versioning Strategy

Because XMPP routes extensions by versioned XML namespaces, older and newer specifications generally coexist on the
same XML stream. Implementation cost falls into three distinct modes:

| Coexistence Mode | Representative Pairs | Mechanism | Engineering Cost |
| :--- | :--- | :--- | :--- |
| **Mode A: Same-stanza dual-write** | File sharing: XEP-0066 (`jabber:x:oob`) + XEP-0447 (`urn:xmpp:sfs:0`)<br>Replies: XEP-0461 + XEP-0428 Fallback | Outbound stanzas include both elements; inbound parsers prefer the newer element and fall back to the older one. | Low |
| **Mode B: Capability-negotiated selection** | Retraction: XEP-0424 `:1` vs `:0`<br>MUC invites: XEP-0045 vs XEP-0249 | Inbound parsers accept both namespaces and normalize them to a single representation; outbound selection checks peer/server `disco#info` (XEP-0030). | Low to moderate |
| **Mode C: Parallel independent state machines** | Legacy OMEMO (`eu.siacs.conversations.axolotl`) vs OMEMO 2 (`urn:xmpp:omemo:2` + XEP-0420) | Different PEP nodes, key derivation, and envelope formats cannot be dual-written in one stanza. Separate per-device session state machines are maintained in parallel and selected per peer device. | High |

### Practical Versioning Policy

Adopt **"liberal inbound parsing, ecosystem-baseline outbound defaults, and namespace-keyed internals"**:

- **Non-encrypted extensions**: Start with universal baselines and layer newer specs smoothly. Implement XEP-0363 +
  XEP-0066 first and add XEP-0447 later via Mode A. Implement XEP-0424 `:1` primarily and add inbound `:0` fallback if
  interoperating with older peers via Mode B.
- **OMEMO version selection**:
  - Interoperating with general public XMPP clients today requires legacy `eu.siacs.conversations.axolotl` plus
    XEP-0454.
  - Controlled deployments where all peers support OMEMO 2 benefit from starting with `urn:xmpp:omemo:2` plus XEP-0420
    (SCE), which encrypts extensions in addition to `<body>`.
  - Regardless of which version is implemented first, scoping cryptographic storage and provider interfaces by
    `(bareJid, deviceId, namespace)` allows dual-stack support to be added later without migrating unrelated local state
    or breaking the NATS event/RPC contract.

## Key Protocol Semantics and Edge Cases

The following XMPP behaviors directly shape how the bridge handles stanzas and exposes events and operations over NATS:

1. **Multiple message IDs and scope rules**: A single `<message>` can carry `<message id="...">`, `<origin-id
   id="..."/>`, and one or more `<stanza-id id="..." by="..."/>`. MUC servers routinely rewrite `<message id>`, so
   references in MUC (replies, reactions, retractions) MUST prefer the room-assigned `<stanza-id by="room@muc"/>`. In
   1:1 chat, references typically use `<origin-id>` or `<message id>`.
2. **MUC self-echo**: MUC rooms broadcast messages back to all occupants, including the sender. Self-echoes are
   identified using the account's room nickname, XEP-0045 status code `110` on self-presence, and `<origin-id>`.
3. **Transient MUC membership**: MUC participation is bound to live `<presence>`. If a disconnect cannot be recovered
   via XEP-0198 stream resumption, the account is no longer in any room. Rejoining requires sending join `<presence>`
   again, typically specifying `<history maxstanzas="0"/>` unless historical replay is explicitly desired.
4. **Polymorphic `<message>` stanzas**: Chat states (XEP-0085), delivery receipts (XEP-0184), displayed markers
   (XEP-0333), reactions (XEP-0444), retractions (XEP-0424), and edits (XEP-0308) are all transmitted as `<message>`
   stanzas, typically without `<body>`. Conversely, a single `<message>` may carry both `<body>` and an extension such
   as `<active/>`. Processing MUST dispatch by present extensions rather than assuming every `<message>` is text chat.
5. **Full-snapshot reactions**: XEP-0444 transmits a sender's complete current emoji set for a target message rather
   than incremental add/remove deltas.
6. **Presence synchronization is stateful, not ordinary message storage**: RFC 6121 §8.5.2.2.2 does not provide offline
   storage for ordinary available/unavailable presence comparable to chat messages. Initial presence and server probes
   obtain current contact state (RFC 6121 §4.2-4.3), while XEP-0045 §7.2.2 supplies a complete initial MUC room roster
   delimited by self-presence status `110`. Roster state has its own authoritative synchronization and versioning rules
   in RFC 6121 §2.2 and §2.6. The bridge MUST publish every accepted current-stream presence with complete raw XML so
   the logical downstream can build and persist its synchronization state, including extensions the bridge does not
   parse. Replay durability belongs to the selected JetStream retention policy and downstream consumer, as defined in
   [20-NATS-Producer.md](20-NATS-Producer.md); it is not a separate bridge history guarantee.
7. **Presence delta negotiation requires its full state machine**: Deferred XEP-0311 and XEP-0436 demonstrate
   versioned/session-based MUC presence deltas. Both define a full-state reset when the server cannot supply a
   continuous delta. The bridge MUST NOT opt into these mechanisms merely because it can carry their XML. Unknown
   presence payloads may be preserved opaquely, but enabling such an extension requires its version tracking and reset
   behavior.
8. **IQ errors are still protocol responses**: RFC 6120 §8.2.3 requires each IQ `get` or `set` to receive a matching
   `result` or `error`. Unsupported inbound functionality therefore results in an appropriate XMPP error rather than
   silence. An incoming IQ `result` or `error` belongs to an in-flight request and MUST NOT receive another IQ response.
