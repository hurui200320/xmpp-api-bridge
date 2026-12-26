"""XEP-0199 requests and the per-session keepalive loop (docs/10-XMPP-Roadmap.md, Phase 0).

The plugin replies to inbound ping requests and builds outbound pings. Use its ``send_ping``
instead of ``ping``: slixmpp 1.18's higher-level method treats server IQ errors as successes and
measures time on the wall clock. The wrapper also owns scheduling: the plugin's keepalive calls
``XMLStream.reconnect`` directly, reusing a client and bypassing the wrapper's setup and teardown.

Public API (package-internal): ``ping_once`` and ``run_keepalive``.
"""

import asyncio
import logging
import math

from slixmpp import ClientXMPP
from slixmpp.exceptions import IqError, IqTimeout
from slixmpp.jid import JID, InvalidJID
from slixmpp.plugins.xep_0199 import XEP_0199

from xmpp_api_bridge.config import KeepaliveConfig
from xmpp_api_bridge.xmpp.errors import XmppClientError, XmppConnectionError, XmppPingError, XmppTimeoutError
from xmpp_api_bridge.xmpp.iq_correlation import IqStreamEnded
from xmpp_api_bridge.xmpp.values import SessionEndReason

_LOGGER = logging.getLogger(__name__)


async def ping_once(client: ClientXMPP, timeout_seconds: float, target: str | None = None) -> float:
  """Send a ping using the connected server's domain or an explicit full JID."""
  if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
    raise ValueError("timeout_seconds must be finite and positive")
  try:
    jid = JID(client.boundjid.domain if target is None else target)
  except InvalidJID:
    raise XmppClientError("ping() target is not a usable XMPP JID") from None
  if target is not None and not (jid.user and jid.resource):
    raise XmppClientError("ping() requires a full JID for a peer target")

  # slixmpp's plugin manager does not type the result of a lookup by name.
  plugin: XEP_0199 = client.plugin["xep_0199"]  # pyright: ignore[reportUnknownVariableType]
  loop = asyncio.get_running_loop()
  started = loop.time()
  try:
    # The unused callback parameter of send_ping is partially untyped in slixmpp 1.18.
    await plugin.send_ping(jid, timeout=timeout_seconds)  # pyright: ignore[reportUnknownMemberType]
  except IqTimeout:
    raise XmppTimeoutError(f"no ping answer from {jid} within {timeout_seconds:g}s") from None
  except IqError as exc:
    raise XmppPingError(jid.full, exc.condition) from None
  except IqStreamEnded:
    raise XmppConnectionError("XMPP stream closed while waiting for a ping reply") from None
  return loop.time() - started


async def run_keepalive(client: ClientXMPP, config: KeepaliveConfig) -> SessionEndReason:
  """Probe serially until cancelled or until a timeout or unexpected error requires recovery."""
  while True:
    await asyncio.sleep(config.interval_seconds)
    try:
      await ping_once(client, config.timeout_seconds)
    except XmppPingError as exc:
      _LOGGER.debug("XMPP server answered the keepalive with %s", exc.condition)
    except XmppTimeoutError as exc:
      _LOGGER.warning("XMPP keepalive expired: %s", exc)
      return SessionEndReason.KEEPALIVE_TIMEOUT
    except Exception:
      _LOGGER.exception("XMPP keepalive failed")
      return SessionEndReason.KEEPALIVE_FAILED
