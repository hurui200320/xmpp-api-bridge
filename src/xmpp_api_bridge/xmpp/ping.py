"""XEP-0199 ping requests for the wrapper (docs/10-XMPP-Roadmap.md, Phase 0).

The xep_0199 plugin owns the protocol: its stream handler answers inbound pings inside the stream and its
``send_ping`` builds the outbound request over slixmpp's own IQ correlation. This module adds only the typed
outcome mapping and the target rules. The plugin's higher-level ``ping`` method is deliberately not used: it
treats a server's IQ error answer as success and measures on the wall clock. The keepalive probe loop lives
in ``keepalive.py`` because it shares the wrapper's recovery state; this module stays a pure request mapping.

Verified slixmpp 1.18 behavior this mapping relies on: ``Iq.send`` hands the stanza to the outbound filter
task and only the reply handler or the deadline schedule settles its future, and ``run_filters`` logs and
swallows a write failure from ``send_raw`` instead of failing the awaiting caller. A stream that dies while
a ping is pending therefore surfaces as a deadline miss (``XmppTimeoutError``), never as a transport
exception; the pre-check below is what turns an already-dead stream into the immediate typed connection
error and keeps the doomed request from registering a reply handler and a deadline schedule at all
(docs/99-TODO.md records the swallow behavior for re-verification on upgrades).

Package-internal module: other packages import the public names from ``xmpp_api_bridge.xmpp``.

Package-internal API: ``ping_once``.
"""

import time

from slixmpp import ClientXMPP
from slixmpp.exceptions import IqError, IqTimeout
from slixmpp.jid import JID, InvalidJID
from slixmpp.plugins.xep_0199 import XEP_0199

from xmpp_api_bridge.xmpp.errors import (
  XmppClientError,
  XmppConnectionError,
  XmppPingError,
  XmppTimeoutError,
)


def _ping_plugin(client: ClientXMPP) -> XEP_0199:
  """Return the client's XEP-0199 plugin; see ``client.py``'s ``_disco_plugin`` for the registry boundary
  (slixmpp's plugin manager is a string-keyed registry with untyped ``__getitem__``, slixmpp 1.18)."""
  plugin: XEP_0199 = client.plugin["xep_0199"]  # pyright: ignore[reportUnknownVariableType]
  return plugin


async def ping_once(client: ClientXMPP, timeout_seconds: float, target: str | None = None) -> float:
  """Send one XEP-0199 ping and return the round-trip seconds on the monotonic clock.

  ``None`` targets the connected server's domain. An explicit target must be a full JID: XEP-0199 probes an
  entity, and a bare JID would let the server answer on the account's behalf, blurring whose responsiveness
  was measured. Every failure mode is typed: ``XmppTimeoutError`` for a missing reply before the deadline,
  ``XmppPingError`` for an IQ error answer (a completed exchange that still proves the wire responsive),
  and ``XmppConnectionError`` when the stream is gone before the request can be written. ``XmppPingError``
  reports the target the caller asked for: the caller-provided string for an explicit target, the server's
  domain for the default (the domain-only JID the request was built from, never the full bound JID).
  """
  if timeout_seconds <= 0:
    raise ValueError("timeout_seconds must be positive")
  try:
    jid = JID(client.boundjid.domain if target is None else target)
  except InvalidJID:
    raise XmppClientError(f"ping() target is not a usable XMPP JID: {target!r}") from None
  if target is not None and not (jid.local and jid.resource):
    raise XmppClientError(f"ping() requires a full JID for an explicit target: {target!r}")
  if client.transport is None:
    # Iq.send registers its reply handler and timeout schedule before the write fails in send_raw, so a
    # ping onto a dead transport would leak both until the deadline fires; refuse before registering.
    raise XmppConnectionError("the XMPP stream is not available for a ping")
  started = time.monotonic()
  try:
    await _ping_plugin(client).send_ping(jid, timeout=timeout_seconds)  # pyright: ignore[reportUnknownMemberType]
  except IqTimeout as exc:
    raise XmppTimeoutError(f"no ping answer from {jid} within {timeout_seconds:g}s") from exc
  except IqError as exc:
    # IqError.iq is untyped in slixmpp 1.18; the condition names the remote answer (client.py precedent).
    # The condition is always a valid non-empty name here: IqError's own constructor rejects an empty
    # or unknown one, so a non-compliant reply without a usable condition never reaches this branch
    # (it surfaces as a deadline miss; docs/99-TODO.md records the upstream behavior).
    condition = str(exc.iq["error"]["condition"])  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    raise XmppPingError(target if target is not None else str(jid), condition) from exc
  return time.monotonic() - started
