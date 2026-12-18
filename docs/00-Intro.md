# Intro

This document defines the architectural goals, state boundaries, and operational assumptions governing project
`xmpp-api-bridge`.

## Goals

`xmpp-api-bridge` sits between an XMPP server and HTTP API consumers, translating XML wire traffic into structured HTTP
payloads and performing end-to-end cryptography transparently without embedding downstream business logic.

- **License isolation**: Some cryptographic and XMPP dependencies (such as OMEMO and Signal protocol libraries) use GPL
  or AGPL licenses, so the bridge implementation itself is licensed under AGPL-3.0-or-later. Design documents and the
  HTTP OpenAPI schema under `docs/` are licensed separately under Apache-2.0.
  - Downstream users can build their own SDKs under Apache-2.0 and start there, without being forced to license
    their application with AGPL or GPL.
  - Isolating downstream applications does not waive the bridge's own AGPLv3 source-disclosure obligations when
    external network users interact with it (or GPLv3 obligations when distributing binaries).
  - To maintain a clear boundary as an independent, reusable program rather than a coupled derivative, the bridge
    exposes a generic, protocol-faithful XMPP gateway API free of downstream-specific business logic.
- **Minimal decisions with mandatory toggleability**: The bridge avoids making policy decisions on behalf of downstream
  clients. Convenience behaviors may be provided, but every such behavior MUST be explicitly toggleable via
  configuration. The bridge may not provide these configurations to downstream client. So downstream clients MUST know
  these configurations before-hand and change their behavior accordingly. 
- **Minimal state**: Full statelessness is impossible because of long-lived transport streams and cryptographic state
  machines, but the bridge MUST avoid introducing unnecessary state.

## Assumptions

The following assumptions simplify and constrain the implementation:

- **Standard C2S client identity**: The bridge connects to any XMPP server as a standard Client-to-Server (C2S) client
  (`bot@example.com/resource`), not as a privileged external server component (XEP-0114). XEP-0114 requires server
  administrator configuration and restricts client-oriented capabilities such as OMEMO.
- **Single-owner account (solo device)**: The XMPP account is owned exclusively by one bridge instance; the active
  bridge is the sole device logged into that account. This removes the need for multi-device synchronization extensions
  such as XEP-0280 Message Carbons.

## Roadmap

Milestone 1: Get basic stuff working, assuming everything is ideal, implement the core logic and verify happy path and
core logic is working.

Milestone 2: Robustness improvement, error recovery, stream rotation, etc.

Milestone 3: Deployment, long live process in docker, etc.

Milestone 4: QoL features, like presence snapshot, etc.
