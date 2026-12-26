"""One C2S stream's outbound IQ registry (docs/30-NATS-RPC.md, IQ Handling).

``IqRegistry`` is installed on the admission client. Its IQ factory is used by slixmpp's binding,
discovery and XEP-0199 plugins. The resulting stanza delegates to slixmpp for serialization, dispatch,
futures and deadlines. The registry reserves IDs before ``Iq.send`` registers its handler.
Keep the IDs after settlement: an old response then cannot match a new request, even if its address
would otherwise be valid. Only active requests own a future and callback. A fresh client starts empty.

slixmpp 1.18's ``MatchIDSender`` does not validate the stanza type or recipient, admits some unrelated
senders, and rejects full-JID replies to bare-JID requests. The registry supplies the matcher for the
library's callback and unregisters abandoned callbacks, which ``Iq.send`` does not do on cancellation.
The native callback settles the future synchronously; an optional async callback runs afterward so it
cannot lose a reply to a later timer or consume a second reply before the first settlement. Recheck the
integration on slixmpp upgrades.

Public API (package-internal): ``IqRegistry`` (``make_iq``, ``configure_handler``, ``close``) and ``IqStreamEnded``.
"""

import asyncio
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from inspect import iscoroutinefunction
from typing import cast

from slixmpp import ET, ClientXMPP
from slixmpp.exceptions import XMPPError
from slixmpp.jid import JID, InvalidJID
from slixmpp.stanza import Error, Iq
from slixmpp.xmlstream import ElementBase, StanzaBase
from slixmpp.xmlstream.handler import CoroutineCallback
from slixmpp.xmlstream.handler.base import BaseHandler
from slixmpp.xmlstream.matcher.base import MatcherBase

from xmpp_api_bridge.xmpp.errors import XmppClientError

type _IqFuture = asyncio.Future[Iq | None]
type _IqCallback = Callable[[Iq], None | Coroutine[object, object, None]]
type _SyncIqCallback = Callable[[Iq], None]

_CALLBACK_PREFIX = "IqCallback_"
_TIMEOUT_PREFIX = "IqTimeout_"


class IqStreamEnded(XMPPError):
  """An internal IQ failed when its stream closed; slixmpp plugins handle XMPPError."""

  def __init__(self) -> None:
    # slixmpp 1.18 does not type the optional extension arguments.
    super().__init__(condition="recipient-unavailable")  # pyright: ignore[reportUnknownMemberType]


@dataclass(frozen=True)
class _ReplyAddress:
  requester: JID
  target: JID

  def matches(self, reply: Iq) -> bool:
    try:
      sender = reply.get_from()
      recipient = reply.get_to()
    except InvalidJID:
      return False
    if recipient and recipient.full not in (self.requester.full, self.requester.bare):
      return False

    # RFC 6120 §§8.1.1–8.1.2 and 10.3.3; XEP-0199 §§4.2, 4.4 and 7.
    # An empty address is meaningful only for the server (directly or on behalf of the account).
    if self.target.full in ("", self.requester.domain, self.requester.bare) and sender.full in (
      "",
      self.requester.bare,
      self.requester.domain,
    ):
      return True
    if self.target.user and not self.target.resource:
      return sender.bare == self.target.bare
    return sender.full == self.target.full


@dataclass(frozen=True)
class _PendingIq:
  address: _ReplyAddress
  future: _IqFuture


class _ReplyMatcher(MatcherBase):
  def __init__(self, iq_id: str, active: dict[str, _PendingIq]) -> None:
    super().__init__(iq_id)
    self._id = iq_id
    self._active = active

  def match(self, xml: StanzaBase) -> bool:
    stanza = xml  # Slixmpp calls the parsed stanza argument ``xml``.
    if not isinstance(stanza, Iq) or stanza.xml.get("id") != self._id:
      return False
    reply_type = stanza.xml.get("type")
    if reply_type not in ("result", "error"):
      return False
    pending = self._active.get(self._id)
    if pending is None or pending.future.done() or not pending.address.matches(stanza):
      return False
    if reply_type == "error":
      error = stanza.get_plugin("error", check=True)
      # IqError in slixmpp 1.18 raises ValueError for a missing/unrecognized condition. Drop this
      # malformed reply instead of letting callback dispatch send an error in response to an error.
      return isinstance(error, Error) and bool(error.get_condition())
    return True


class IqRegistry:
  """Track the IQ requests sent by one client and validate its inbound replies before dispatch."""

  def __init__(self, client: ClientXMPP) -> None:
    self._client = client
    self._used: set[str] = set()
    self._active: dict[str, _PendingIq] = {}
    self._closed = False

  def make_iq(
    self,
    xml: ET.Element | None = None,
    stype: str | None = None,
    sto: str | JID | None = None,
    sfrom: str | JID | None = None,
    sid: str | None = None,
    parent: ElementBase | None = None,
    recv: bool = False,
  ) -> Iq:
    return _CorrelatedIq(self._client, xml, stype, sto, sfrom, sid, parent, recv, registry=self)

  def send(self, iq: _CorrelatedIq, callback: _IqCallback | None, timeout: float | None) -> _IqFuture:
    if self._closed:
      raise IqStreamEnded
    iq_id = iq.xml.get("id") or self._client.new_id()
    if iq_id in self._used:
      raise XmppClientError(f"IQ ID {iq_id!r} was already used on the current stream")
    iq["id"] = iq_id
    address = _ReplyAddress(JID(self._client.boundjid), iq.get_to())
    self._used.add(iq_id)
    try:
      future = iq.send_with_slixmpp(self._synchronous_callback(callback), timeout)
    except Exception:
      # An exception after partial registration must not leave a handler or deadline behind.
      self._remove_callbacks(iq_id)
      raise
    self._active[iq_id] = _PendingIq(address, future)
    future.add_done_callback(lambda _: self._retire(iq_id))
    return future

  def _synchronous_callback(self, callback: _IqCallback | None) -> _SyncIqCallback | None:
    if callback is None or not iscoroutinefunction(callback):
      return cast("_SyncIqCallback | None", callback)

    # Keep the native CoroutineCallback's error handling for user work without giving it control
    # of the IQ settlement. Pass the validated stanza directly, after the library settled the IQ.
    async def complete(stanza: StanzaBase) -> None:
      await callback(cast("Iq", stanza))

    handler = CoroutineCallback("IQ completion callback", MatcherBase(None), complete)
    return handler.run

  def configure_handler(self, handler: BaseHandler) -> None:
    """Install the C2S reply matcher on the callback created by ``Iq.send``."""
    if not handler.name.startswith(_CALLBACK_PREFIX):
      return
    iq_id = handler.name.removeprefix(_CALLBACK_PREFIX)
    if iq_id not in self._used:
      # A stock Iq.send scheduled the timeout before registering the callback.
      self._client.cancel_schedule(f"{_TIMEOUT_PREFIX}{iq_id}")
      raise XmppClientError("an outbound IQ bypassed the stream registry")
    # slixmpp 1.18 has no public way to supply a matcher to Iq.send. Replacing it at registration
    # preserves the native callback, deadline and future without duplicating their settlement code.
    handler._matcher = _ReplyMatcher(iq_id, self._active)  # pyright: ignore[reportPrivateUsage]

  def _retire(self, iq_id: str) -> None:
    if self._active.pop(iq_id, None) is not None:
      self._remove_callbacks(iq_id)

  def _remove_callbacks(self, iq_id: str) -> None:
    self._client.cancel_schedule(f"{_TIMEOUT_PREFIX}{iq_id}")
    self._client.remove_handler(f"{_CALLBACK_PREFIX}{iq_id}")

  def close(self) -> None:
    self._closed = True
    for iq_id, pending in tuple(self._active.items()):
      self._retire(iq_id)
      if not pending.future.done():
        pending.future.set_exception(IqStreamEnded())
    self._used.clear()


class _CorrelatedIq(Iq):
  """Use the registry for outgoing get/set only; replies still go through slixmpp unchanged."""

  def __init__(
    self,
    stream: ClientXMPP,
    xml: ET.Element | None = None,
    stype: str | None = None,
    sto: str | JID | None = None,
    sfrom: str | JID | None = None,
    sid: str | None = None,
    parent: ElementBase | None = None,
    recv: bool = False,
    *,
    registry: IqRegistry | None = None,
  ) -> None:
    # slixmpp's Iq.__init__ forwards these StanzaBase arguments but doesn't type them.
    super().__init__(stream, xml=xml, stype=stype, sto=sto, sfrom=sfrom, sid=sid, parent=parent, recv=recv)  # pyright: ignore[reportUnknownMemberType]
    self._registry = registry

  def send(self, callback: _IqCallback | None = None, timeout: float | None = None) -> _IqFuture:
    if self._registry is not None and self.xml.get("type") in ("get", "set"):
      return self._registry.send(self, callback, timeout)
    return self.send_with_slixmpp(callback, timeout)

  def send_with_slixmpp(self, callback: _IqCallback | None, timeout: float | None) -> _IqFuture:
    # Iq.send returns an unparameterized Future in slixmpp 1.18 (Iq for requests; None for replies).
    return cast("_IqFuture", super().send(callback, timeout))  # pyright: ignore[reportUnknownMemberType]
