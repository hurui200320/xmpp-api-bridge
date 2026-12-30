"""The admission layer's slixmpp client subclass: verdicts as protocol reactions (issue #13,
docs/20-NATS-Producer.md, Inbound XML Admission).

The secured parser this client drives — the defused composition, the inbound budget enforcement, and the
verdict and substitute production — lives in ``admission.py``; this subclass changes nothing about
slixmpp's connect, authentication, or dispatch machinery. It replaces the inbound parser (``init_parser``)
and observes ``data_received`` so the admission verdicts become the documented protocol reactions.

Every admission verdict is settled synchronously inside ``data_received`` — an admitted stanza dispatches,
a rejected stanza's reply (if any) is issued or explicitly dropped before ``data_received`` returns, and a
fatal framing violation closes the stream. Rejection replies (decisions recorded here once): a budget
violation is answered with a stanza error (``resource-constraint``, error type ``cancel``) where the
protocol permits one: never for a stanza already of type ``error``, never for an IQ of type ``result``, and
only for IQs of type ``get``/``set`` otherwise. The reply mirrors the original addressing and id — a
rejected iq that carried no id is answered with an id-less reply (mirroring, not invention) — and echoes
none of the rejected payload; a stanza without a usable ``from`` cannot be answered and is dropped with a
log record, and so is a reply before the session started (slixmpp would park it in its pre-session send
queue until the session starts instead of settling the verdict synchronously; ``_deliver_reply``). When a
fatal allowance close shares a drain with condemned terminated stanzas, those replies are issued before the
stream error; when framing is already broken (the stock close ran), pending verdicts stand without replies,
because nothing may follow a stream error on the wire. The reply and log volume this produces under a flood
of violating stanzas is recorded in docs/99-TODO.md ("Rejection Reply and Log Volume Under Violation
Floods").

Stream-management seams: the XEP-0198 acknowledgement gate (``stream_management.py``) pops the rejection
side channel through ``take_rejected_original_tag`` at the substitute's own dispatch; the channel's
mechanics and balance argument live on admission.py's module docstring and the channel's field comment,
and the drain boundary of ``data_received`` runs the balance check (``clear_rejected_original_tags``).
``stream_footer_seen`` reports the parser's clean-footer flag for the gate's write latch
(stream_management.py, the write latch), and ``stream_close_latched`` reports whether a stream-error close
already ran for the current stream (the ``_closing`` latch), the seam the stream-management client
subclass's ``data_received`` branch reads (stream_management_client.py).

Public API (package-internal): ``AdmissionClientXMPP``, ``AdmissionClientXMPP.close_stream_with_error``,
``AdmissionClientXMPP.stream_close_latched``, ``AdmissionClientXMPP.stream_footer_seen``,
``AdmissionClientXMPP.take_rejected_original_tag``, and ``AdmissionClientXMPP.clear_rejected_original_tags``.
"""

import logging
import ssl
from collections.abc import Mapping
from typing import cast

from defusedxml.common import DefusedXmlException
from slixmpp import ClientXMPP
from slixmpp.jid import JID, InvalidJID
from slixmpp.stanza import Iq, Message, Presence, StreamFeatures

from xmpp_api_bridge.config import InboundXmlBudgets
from xmpp_api_bridge.xmpp.admission import SecuredStreamParser, StanzaRejection

_LOGGER = logging.getLogger(__name__)


class AdmissionClientXMPP(ClientXMPP):
  """The slixmpp client subclass the wrapper builds: secure inbound XML admission on the parser seam.

  The subclass changes nothing about slixmpp's connect, authentication, or dispatch machinery; it replaces
  the inbound parser (``init_parser``) and observes ``data_received`` so the admission verdicts become the
  documented protocol reactions (module docstring). Everything else is inherited unchanged.
  """

  def __init__(
    self,
    jid: str,
    password: str,
    budgets: InboundXmlBudgets,
    *,
    plugin_config: Mapping[str, Mapping[str, object]] | None = None,
    ssl_context: ssl.SSLContext | None = None,
    sasl_mech: str | None = None,
  ) -> None:
    # slixmpp's constructor chain is untyped (xmpp wrapper convention: targeted ignores at the seam);
    # the Mapping types keep the feature-mechanisms relaxation of client.py assignable despite the
    # dict invariance.
    super().__init__(  # pyright: ignore[reportUnknownMemberType]
      jid, password, plugin_config=plugin_config, ssl_context=ssl_context, sasl_mech=sasl_mech
    )
    self._budgets = budgets
    # Installed by init_parser before any data can arrive; asyncio delivers no data callback before
    # connection_made, which is where slixmpp builds its parser.
    self._admission: SecuredStreamParser | None = None
    # Set by the first stream-error close (admission close or the stock ParseError latch);
    # data_received then drops everything (see init_parser for the per-stream reset).
    self._closing = False

  @property
  def stream_close_latched(self) -> bool:
    """Whether a stream-error close already ran for the current stream (module docstring).

    Package-internal read seam for the stream-management client subclass's ``data_received`` branch:
    after the latch, nothing may follow the stream error on the wire, so the drain's gate completion
    must not run and the resumption state is discarded with the stream (stream_management_client.py). The
    gate's own write paths read the gate's condemnation flag instead, which every latching close
    sets through ``discard_resumption_state``.
    """
    return self._closing

  @property
  def stream_footer_seen(self) -> bool:
    """Whether the peer's closing footer arrived on the current stream (module docstring).

    Package-internal read seam for the stream-management client subclass's ``data_received``
    branch: a clean stream end allows nothing after the closing tag on the wire (docs/20, Inbound
    XML Admission), so the drain that carried the footer latches the gate's write paths instead of
    completing its entries (stream_management.py, ``note_stream_ended``).
    """
    return self._admission is not None and self._admission.footer_seen

  def take_rejected_original_tag(self) -> str | None:
    """Pop the original Clark tag of the oldest vetoed element not consumed by the gate yet, if any.

    Package-internal read seam for the stream-management gate (stream_management.py,
    ``_handle_incoming``): the substitute element is inert, and the classification fact — the original
    tag the wire actually carried — travels only through this channel, so a peer-forged marker element
    pops nothing and changes no gate state (issue #33). ``None`` before the first parser exists.
    """
    if self._admission is None:
      return None
    return self._admission.take_rejected_original_tag()

  def clear_rejected_original_tags(self) -> list[str]:
    """Drop every tag still on the rejection side channel and return it (the drain boundary's check).

    Package-internal seam for ``data_received``'s drain boundary: the channel's balance invariant
    (admission.py, the ``_rejected_original_tags`` field comment) keeps it empty across a drain, so a
    non-empty return means the pairing was violated — a recorded tag whose substitute never reached the
    gate's dispatch. The caller logs the leftover and the dropped facts can never misclassify the next
    drain's rejections. Empty before the first parser exists.
    """
    if self._admission is None:
      return []
    return self._admission.clear_rejected_original_tags()

  def init_parser(self) -> None:
    super().init_parser()  # resets slixmpp's xml_depth / xml_root for the fresh stream
    self._admission = SecuredStreamParser(self._budgets)
    # A fresh stream also clears the close latch: _closing is set only by a stream-error close (an
    # admission close or the stock ParseError latch), a closed stream never restarts, and a reconnect
    # builds a new stream on the same client object.
    self._closing = False
    # The parser slot is duck-typed: slixmpp 1.18 only calls feed/read_events on it (xmlstream.py
    # data_received); the base class annotation names ET.XMLPullParser, which this wrapper is not.
    self.parser = self._admission  # pyright: ignore[reportAttributeAccessIssue]

  async def _handle_stream_features(self, features: StreamFeatures) -> bool | None:
    """Stop the stream-feature negotiation once the stream's error close has run (module docstring).

    A close can land before the negotiation's own task starts: the feature element and the element
    that triggers the close (for example the gate's unusable ``<resumed/>``, stream_management.py)
    can arrive in one transport chunk, and slixmpp dispatches the features through a scheduled
    coroutine while the close runs synchronously inside the same drain. Running the remaining
    features then queues work — a SASL round, a resource bind — onto the closing transport where
    the send loop is torn down and the coroutine's futures can never settle, leaking the
    negotiation task (verified). Returning without processing also keeps the close's own teardown
    as the only wire activity after the stream error (docs/20-NATS-Producer.md, Inbound XML
    Admission).
    """
    if self._closing:
      return None
    return await super()._handle_stream_features(features)  # pyright: ignore[reportUnknownMemberType] — slixmpp's coroutine handler is untyped

  def data_received(self, data: bytes | str) -> None:
    if self._closing:
      # A stream-error close already ran; bytes arriving inside slixmpp's teardown window must not
      # re-enter the abandoned parse or produce a second stream error behind the footer.
      return
    admission = self._admission
    try:
      super().data_received(data)
    except DefusedXmlException as exc:
      # DTD and entity declarations raise their typed exceptions from feed; they are ValueErrors, so
      # slixmpp's stock ParseError branch never runs and the exception would escape into the asyncio
      # transport (module docstring). The bridge closes the stream itself with the condition the RFC
      # names for policy-forbidden XML.
      self.close_stream_with_error("restricted-xml", f"inbound XML carries a forbidden declaration: {exc}")
      return
    if admission is None:  # pragma: no cover
      # Defensive parity with slixmpp's own parser-None branch in data_received: unreachable through
      # asyncio, which delivers no data before connection_made or after connection_lost.
      return
    # The drain boundary enforces the side channel's balance invariant (admission.py, the
    # ``_rejected_original_tags`` field comment): a recorded tag is always popped at its substitute's
    # own dispatch inside the drain above, so the live parser's channel is empty here. A leftover means
    # the pairing was violated — a substitute never reached the dispatch — and dropping it keeps the
    # stale fact from misclassifying the next drain's rejections. The parser swapped out mid-drain is
    # deliberately not consulted: no substitute of a swapped-out parser dispatches after the swap
    # (admission.py, the ``_rejected_original_tags`` field comment), so its pending tag can only die
    # with the parser.
    leftover_tags = self.clear_rejected_original_tags()
    if leftover_tags:
      _LOGGER.warning(
        "the admission rejection side channel kept unconsumed tags across a drain boundary; dropped: %s",
        leftover_tags,
      )
    rejections: list[StanzaRejection] = []
    while True:
      rejection = admission.take_rejection()
      if rejection is None:
        break
      rejections.append(rejection)
    if admission.take_framing_broken():
      # slixmpp's stock ParseError branch answered not-well-formed and closed the stream inside
      # super().data_received(); the single-shot close spans both paths (admission.py, the
      # single-shot close rule), so the stream is latched against teardown-window bytes. Nothing may
      # follow the stream error on the wire (docs/20), so the pending verdicts stand without replies.
      for rejection in rejections:
        _LOGGER.warning(
          "rejected inbound %s stanza (%s) from %r; the stream closed before a reply could be issued",
          rejection.name,
          rejection.reason.value,
          rejection.from_addr,
        )
      self._closing = True
      return
    if admission.take_stream_fatal():
      # Framing is still parseable: the terminated violations are answered first (module docstring),
      # then the stream error ends the stream.
      for rejection in rejections:
        self._reply_rejection(rejection)
      self.close_stream_with_error("resource-constraint", "an inbound stanza exceeded the parse allowance")
      return
    for rejection in rejections:
      self._reply_rejection(rejection)

  def close_stream_with_error(self, condition: str, detail: str) -> None:
    """Close the stream with a stream error, without resumption (docs/20, Inbound XML Admission).

    Package-internal public seam: the stream-management client subclass (``stream_management_client.py``)
    overrides this to discard the resumption state of a condemned stream (stream_management.py,
    Resumption and the logical stream).

    The element is written raw because slixmpp 1.18's serializer is broken for top-level stream
    elements: a duplicated prefix-mapping block in ``tostring`` (xmlstream/tostring.py) emits every
    StreamError — including its own stock parse errors — as a malformed ``<stream:stream:error>``.
    The bridge writes the RFC 6120 element directly; the condition set is fixed and the detail goes
    to the log only, so no dynamic content is serialized. Once the session started, the raw element
    is queued through the ordinary send queue instead of written immediately, so it stays ordered
    behind any rejection replies queued in the same drain, and ``disconnect`` drains the queue before
    its footer (xmlstream.py ``_consume_send_queue_before_disconnecting``): replies, then the stream
    error, then the footer. Before the session started (a prolog attack) no reply can precede the
    header and a queued element would never flush, so the element is written directly. ``data_received``
    drops every byte after the first close (the ``_closing`` latch): slixmpp's teardown window keeps
    the transport open, and neither a repeated violation nor leftover chunks may write a second stream
    error behind the footer. ``disconnect`` rather than ``abort``: ``transport.write`` buffers, and an
    immediate ``abort`` discards those bytes before they flush; ``disconnect`` flushes them together
    with its footer and bounds the wait with its own abort fallback, the same shape as the stock
    parse-error close.
    """
    _LOGGER.warning("closing the stream with %s: %s", condition, detail)
    # The first stream-error close latches data_received (see the _closing field comment): both
    # admission close paths share this latch with the stock ParseError path's explicit latch there.
    self._closing = True
    error = (
      '<stream:error xmlns:stream="http://etherx.jabber.org/streams">'
      f'<{condition} xmlns="urn:ietf:params:xml:ns:xmpp-streams" />'
      "</stream:error>"
    )
    try:
      if self._session_started:
        self.send(error)  # run_filters writes str payloads verbatim (xmlstream.py run_filters)
      else:
        self.send_raw(error)
    except Exception as exc:  # the transport died concurrently; the disconnect below still ends the stream
      _LOGGER.debug("stream error %s could not be delivered: %s", condition, exc)
    self.disconnect(reason=f"admission: {condition}")  # pyright: ignore[reportUnknownMemberType] — slixmpp's disconnect return is untyped

  def _reply_rejection(self, rejection: StanzaRejection) -> None:
    """Issue the rejection reply where the protocol permits one (module docstring for the rules)."""
    if rejection.from_addr is None:
      # A stanza without a from has no answerable origin; the verdict stands, only the reply is skipped.
      _LOGGER.warning(
        "rejected inbound %s stanza (%s) without a from address; dropped without a reply",
        rejection.name,
        rejection.reason.value,
      )
      return
    try:
      # slixmpp parses JIDs lazily on attribute reads and never on the send path, so an unusable from
      # would otherwise reach the wire verbatim as the reply's to (module docstring: unusable origins).
      JID(rejection.from_addr)
    except InvalidJID:
      _LOGGER.warning(
        "rejected inbound %s stanza (%s) carries an unusable from address %r; dropped without a reply",
        rejection.name,
        rejection.reason.value,
        rejection.from_addr,
      )
      return
    _LOGGER.warning(
      "rejected inbound %s stanza (%s) from %r",
      rejection.name,
      rejection.reason.value,
      rejection.from_addr,
    )
    if rejection.name == "iq":
      if rejection.stanza_type not in ("get", "set"):
        # Only a request may be answered: results and errors are completed exchanges (docs/20: never
        # answer an error with an error).
        return
      # make_iq_error fills the error payload itself; its slixmpp signature is untyped (xmpp wrapper
      # convention: targeted ignores at the seam), so the result is narrowed with an explicit cast.
      iq_reply = cast(
        "Iq",
        self.make_iq_error(  # pyright: ignore[reportUnknownMemberType]
          id=rejection.stanza_id,
          type="cancel",
          condition="resource-constraint",
          ito=rejection.from_addr,
          ifrom=self.boundjid,
        ),
      )
      self._deliver_reply(iq_reply, rejection.from_addr)
    elif rejection.name == "presence":
      if rejection.stanza_type == "error":
        return
      presence_reply = self.make_presence(pto=rejection.from_addr, pfrom=self.boundjid, ptype="error")
      # The reply mirrors the original id and carries the condition only: echoing the rejected payload
      # back would widen the reflection surface the admission layer exists to shrink.
      presence_reply["id"] = rejection.stanza_id
      presence_reply["error"]["type"] = "cancel"
      presence_reply["error"]["condition"] = "resource-constraint"
      self._deliver_reply(presence_reply, rejection.from_addr)
    elif rejection.name == "message":
      if rejection.stanza_type == "error":
        return
      message_reply = self.make_message(mto=rejection.from_addr, mfrom=self.boundjid, mtype="error")
      message_reply["id"] = rejection.stanza_id
      message_reply["error"]["type"] = "cancel"
      message_reply["error"]["condition"] = "resource-constraint"
      self._deliver_reply(message_reply, rejection.from_addr)

  def _deliver_reply(self, reply: Iq | Message | Presence, from_addr: str) -> None:
    """Send a prepared rejection reply; every skip keeps the rejection verdict standing."""
    if not self._session_started:
      # Before the session started slixmpp queues stanza payloads instead of sending them
      # (xmlstream.py ``send``; the queue flushes with the session start), so the reply would be
      # parked — possibly surfacing stale after the bind — instead of settled synchronously inside
      # ``data_received`` (module docstring). The verdict stands; the reply is dropped explicitly.
      _LOGGER.warning(
        "rejection reply for %r cannot be sent before the session started; the verdict stands without a reply",
        from_addr,
      )
      return
    try:
      reply.send()  # pyright: ignore[reportUnknownMemberType] — Iq.send's slixmpp signature is untyped
    except Exception as exc:  # the reply raced a closing transport; the rejection verdict stands
      _LOGGER.warning("rejection reply for %r could not be delivered: %s", from_addr, exc)
