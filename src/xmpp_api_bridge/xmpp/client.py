"""The slixmpp client wrapper: connection lifecycle, inbound dispatch and outbound sends.

This package is the only place that imports slixmpp (see AGENTS.md, "XMPP
access through the wrapper"); business logic and HTTP routes receive the
typed methods and value objects exposed here. The calls strict pyright
cannot infer carry targeted ``pyright: ignore`` comments with the reason.

The wrapper owns reconnection: slixmpp 1.18 only retries while a connection
attempt is in flight, so an established session that drops needs an explicit
restart of the attempt loop (see :meth:`BridgeXmppClient._schedule_reconnect`).
Intentional :meth:`BridgeXmppClient.disconnect` calls suppress reconnection.
A restarted session fires ``session_start`` again, so the handlers stay
idempotent, and :attr:`BridgeXmppClient.is_connected` keeps reflecting the
live state for the health endpoint.
"""

import asyncio
import contextlib
import datetime
import logging
import ssl
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import cast

from slixmpp import JID, ClientXMPP
from slixmpp.stanza import Message
from slixmpp.types import MessageTypes
from slixmpp.xmlstream.handler import CoroutineCallback
from slixmpp.xmlstream.matcher import MatchXPath
from slixmpp.xmlstream.stanzabase import StanzaBase

from ..config import XmppConfig
from ..contracts import ReplyReference
from .errors import XmppConnectionError, XmppInvalidRecipient, XmppNotConnectedError
from .translator import (
  RECEIPTS_NS,
  STANZA_ID_NS,
  InboundMessage,
  has_own_archive_stanza_id,
  translate_inbound_message,
)

logger = logging.getLogger(__name__)

type InboundCallback = Callable[[InboundMessage], Awaitable[None]]

# The plugin set that inbound translation, receipt answering and connection
# handling depend on; register_plugin loads their stanza interfaces globally.
# Public so integration tests can give peer clients the same stanza interfaces.
BRIDGE_PLUGINS: tuple[str, ...] = ("xep_0030", "xep_0184", "xep_0199", "xep_0203", "xep_0359", "xep_0461")

# XEP-0184's plugin auto-ack would answer receipt requests synchronously
# before ingest (and ignore auto_answer_receipts), so the wrapper owns receipt
# answering (see BridgeXmppClient._on_message) and the plugin's auto_ack is
# disabled.
_PLUGIN_CONFIGS: dict[str, dict[str, object]] = {"xep_0184": {"auto_ack": False}}

# groupchat is deferred to the MUC phase, headline carries server broadcasts
# that are not direct chats, and error stanzas are transport feedback about our
# own outbound sends (surfaced through the send endpoints, not the event log).
_STORABLE_MESSAGE_TYPES = frozenset({"chat", "normal"})

_DEFAULT_C2S_PORT = 5222
_RECONNECT_INITIAL_DELAY_SECONDS = 1.0
_RECONNECT_MAX_DELAY_SECONDS = 60.0
# Slixmpp's IQ send defaults to a 120s response timeout and does not cancel
# pending IQ futures when the stream drops, so the stanza-id feature check
# bounds its disco query explicitly (see _verify_own_archive_stanza_id_support).
_OWN_ARCHIVE_DISCO_TIMEOUT_SECONDS = 5.0
# A failed or timed-out trust check fails closed for this long before the next
# message retries it, so a burst of messages is not serialized behind repeated
# bounded disco timeouts.
_OWN_ARCHIVE_DISCO_RETRY_SECONDS = 30.0


def _utc_now() -> datetime.datetime:
  return datetime.datetime.now(datetime.UTC)


def _validate_jid(address: str, *, field: str) -> None:
  """Reject addresses slixmpp would otherwise carry onto the wire unvalidated.

  slixmpp stores stanza ``to`` and reply ``to`` attributes as raw strings and
  only constructs a JID when reading them back, so a malformed recipient
  would fail late (a ValueError from a stanza read) or serialize without
  ever being parsed. Constructing the JID eagerly turns the failure into the
  typed :class:`XmppInvalidRecipient` before any stanza is built. The empty
  string parses as a JID without a domain and is rejected as well: the stanza
  would lose its ``to`` attribute on the wire.
  """
  message = f"{field} is not a valid JID: {address!r}"
  try:
    jid = JID(address)
  except ValueError as exc:
    raise XmppInvalidRecipient(message) from exc
  if not jid.domain:
    raise XmppInvalidRecipient(message)


def build_client(*, config: XmppConfig, ssl_context: ssl.SSLContext | None = None) -> ClientXMPP:
  """Construct the slixmpp client for the configured account.

  The config JID gains the configured resource when it has none (a trailing
  slash with an empty resource counts as none); a non-empty resource embedded
  in ``xmpp.jid`` wins over ``xmpp.resource``. TLS verification uses the given
  context (the local test CA in tests, system defaults in production when
  ``None``).
  """
  bare_jid, separator, resource = config.jid.partition("/")
  jid = config.jid if separator and resource else f"{bare_jid}/{config.resource}"
  client = ClientXMPP(jid, config.password.get_secret_value(), ssl_context=ssl_context)
  for plugin in BRIDGE_PLUGINS:
    # register_plugin's parameters are untyped in slixmpp 1.18.
    client.register_plugin(plugin, _PLUGIN_CONFIGS.get(plugin))  # pyright: ignore[reportUnknownMemberType]
  return client


class BridgeXmppClient:
  """Owns the live slixmpp client and translates between stanzas and value objects.

  The wrapper receives the constructed ``ClientXMPP`` (see :func:`build_client`)
  through constructor injection, so tests can substitute it: only this class
  and :mod:`.translator` touch slixmpp objects.
  """

  def __init__(
    self,
    *,
    config: XmppConfig,
    client: ClientXMPP,
    on_inbound: InboundCallback,
    clock: Callable[[], datetime.datetime] | None = None,
    monotonic_clock: Callable[[], float] | None = None,
  ) -> None:
    self._config = config
    self._client = client
    self._on_inbound = on_inbound
    self._clock = clock or _utc_now
    self._monotonic_clock = monotonic_clock or time.monotonic
    self._connected = False
    self._ever_connected = False
    self._closing = False
    self._connect_failure: str | None = None
    self._connecting = False
    self._session_ready = asyncio.Event()
    self._next_reconnect_delay_seconds = 0.0
    self._reconnect_task: asyncio.Task[None] | None = None
    self._own_archive_sid_trusted: bool | None = None
    self._own_archive_sid_failed_until: float | None = None
    self._session_generation = 0
    self._archive_feature_lock = asyncio.Lock()
    client.add_event_handler("session_start", self._on_session_start)
    client.add_event_handler("session_end", self._on_session_end)
    client.add_event_handler("disconnected", self._on_disconnected)
    client.add_event_handler("failed_auth", self._on_failed_auth)
    client.add_event_handler("failed_all_auth", self._on_failed_all_auth)
    client.add_event_handler("reconnect_delay", self._on_reconnect_delay)
    # slixmpp's built-in "message" event only fires for stanzas carrying a
    # <body> (the IM callback matches message/body); body-less messages such
    # as XEP-0184 receipt acks must reach the event log too, so the dispatch
    # hooks every message stanza directly.
    client.register_handler(
      CoroutineCallback("bridge-inbound-message", MatchXPath(f"{{{Message.namespace}}}message"), self._on_message)
    )

  @property
  def is_connected(self) -> bool:
    """Whether an XMPP session is currently established (see HealthResponse.xmpp_connected)."""
    return self._connected

  @property
  def own_bare_jid(self) -> str:
    return str(self._client.boundjid.bare)

  async def connect(self, *, timeout_seconds: float = 30.0) -> None:
    """Open the connection and wait for the session to start.

    Uses the configured host and port when set (``xmpp.port`` defaults to the
    standard c2s port when only the host is configured) and SRV discovery
    otherwise. Raises :class:`XmppConnectionError` on authentication failure,
    when every connection attempt fails, when the stream closes before the
    session starts, or on timeout; slixmpp keeps retrying transport failures
    in the background, and a session that drops later is reconnected
    automatically (see :meth:`_schedule_reconnect`).
    Calling again while connected is a no-op; calling while a scheduled
    reconnect is pending cancels it and connects immediately.
    """
    if self._connected:
      return
    self._closing = False
    self._next_reconnect_delay_seconds = 0.0
    await self._stop_scheduled_reconnect()
    self._session_ready.clear()
    self._connect_failure = None
    self._connecting = True
    self._open_connection()
    try:
      await asyncio.wait_for(self._session_ready.wait(), timeout_seconds)
    except TimeoutError as exc:
      raise XmppConnectionError(f"no XMPP session within {timeout_seconds}s") from exc
    finally:
      self._connecting = False
    if self._connect_failure is not None:
      raise XmppConnectionError(self._connect_failure)

  async def disconnect(self, *, timeout_seconds: float = 5.0) -> None:
    """Disconnect and wait for the stream to close (bounded, best effort).

    Suppresses automatic reconnection until :meth:`connect` is called again
    and cancels any scheduled or in-flight reconnect attempt. A
    ``connect()`` waiting for the session is not woken by a disconnect: it
    waits out its own timeout and then fails with the generic timeout error
    (tracked for the HTTP wiring step in docs/TODO.md).
    """
    self._closing = True
    await self._stop_scheduled_reconnect()
    # Capture the future before disconnect(): slixmpp's no-transport branch
    # resolves the current `disconnected` future and replaces it with a fresh
    # pending one, so reading the attribute afterwards would wait on a future
    # nothing ever resolves. It is a bare Future in slixmpp 1.18 (strict
    # pyright cannot infer its result type).
    disconnected = self._client.disconnected  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    if self._client.transport is None:
      # disconnect() only cancels a pending connection attempt when a
      # transport already exists; for a client that never connected the
      # retry loop would keep running in the background otherwise.
      self._client.cancel_connection_attempt()
    # Bound slixmpp's graceful stream-close wait (its default is 2s) by the
    # caller's timeout so a short timeout is not left with a live close task.
    self._client.disconnect(wait=max(0.0, min(2.0, timeout_seconds)))  # pyright: ignore[reportUnknownMemberType]
    self._connected = False
    try:
      # The captured future is a bare Future in slixmpp 1.18 (strict pyright
      # cannot infer its result type).
      await asyncio.wait_for(disconnected, timeout_seconds)  # pyright: ignore[reportUnknownArgumentType]
    except TimeoutError:
      pass
    await self._stop_outbound_filter_task()

  async def send_direct_plaintext(self, *, to: str, text: str, reply_to: ReplyReference | None = None) -> str:
    """Send one plaintext direct-message stanza and return its origin-id.

    The origin-id is the reference id for 1:1 chats (docs/api/openapi.yaml,
    "Message identity"); the caller echoes it as ``message_id``. Attaching
    ``extensions`` and ``raw_children_xml`` lands together with the HTTP send
    route, whose outcome semantics they feed.

    slixmpp hands the stanza to its asynchronous send loop and returns without
    raising (slixmpp 1.18): a stream that drops before the bytes are written
    discards the stanza with only an internal log entry. The returned id
    therefore confirms the handoff to the stream, not delivery; the
    send-outcome semantics are decided with the HTTP wiring step
    (docs/TODO.md).

    Raises:
      XmppNotConnectedError: no XMPP session is active.
      XmppInvalidRecipient: ``to`` is not a valid JID, ``reply_to.to`` is not
        a valid JID, or ``reply_to.message_id`` is empty.
    """
    # Recipient validation comes before the session check: a malformed
    # address is a caller error independent of the transport state.
    _validate_jid(to, field="recipient")
    if reply_to is not None:
      if not reply_to.message_id:
        raise XmppInvalidRecipient("reply_to.message_id must not be empty")
      if reply_to.to is not None:
        _validate_jid(reply_to.to, field="reply target")
    if not self._connected:
      raise XmppNotConnectedError("no active XMPP session")
    message_id = uuid.uuid4().hex
    stanza = self._client.make_message(mto=to, mbody=text, mtype="chat")
    stanza["origin_id"]["id"] = message_id
    if reply_to is not None:
      stanza["reply"]["id"] = reply_to.message_id
      # A null `to` resolves to the chat JID on outbound sends
      # (docs/api/openapi.yaml, ReplyReference); in 1:1 chats that is the
      # bare address of the stanza target.
      stanza["reply"]["to"] = reply_to.to if reply_to.to is not None else str(stanza["to"].bare)
    stanza.send()
    return message_id

  def _open_connection(self) -> None:
    """Start slixmpp's connect attempt loop at the configured address."""
    if self._config.host is not None:
      # connect() returns a bare (unparameterized) Future in slixmpp 1.18,
      # which is not consumed here.
      self._client.connect(  # pyright: ignore[reportUnknownMemberType]
        self._config.host, self._config.port if self._config.port is not None else _DEFAULT_C2S_PORT
      )
    else:
      self._client.connect()  # pyright: ignore[reportUnknownMemberType]

  def _schedule_reconnect(self) -> None:
    """Restart the connect attempt loop after an established session dropped.

    slixmpp 1.18 retries transport failures only while a connect attempt is in
    flight, so an established session that drops needs an explicit kick. The
    first kick is immediate; a kick whose connection dies before
    ``session_start`` (e.g. a failed negotiation) backs off exponentially,
    while transport failures inside one kick are already retried with
    slixmpp's own backoff. A successful session resets the wrapper backoff.
    Intentional :meth:`disconnect` calls set ``_closing`` and are excluded.
    """
    if self._closing or not self._ever_connected:
      return
    if self._reconnect_task is not None and not self._reconnect_task.done():
      return
    delay = self._next_reconnect_delay_seconds
    self._next_reconnect_delay_seconds = (
      _RECONNECT_INITIAL_DELAY_SECONDS if delay == 0.0 else min(_RECONNECT_MAX_DELAY_SECONDS, delay * 2)
    )
    self._reconnect_task = asyncio.get_running_loop().create_task(self._reconnect_after(delay))

  async def _reconnect_after(self, delay: float) -> None:
    if delay > 0.0:
      await asyncio.sleep(delay)
    if self._closing or self._connected:
      return
    self._connect_failure = None
    self._open_connection()

  async def _stop_scheduled_reconnect(self) -> None:
    task = self._reconnect_task
    self._reconnect_task = None
    if task is not None and not task.done():
      task.cancel()
      with contextlib.suppress(asyncio.CancelledError):
        await task

  async def _stop_outbound_filter_task(self) -> None:
    """Stop slixmpp's outbound filter loop so no task outlives disconnect.

    slixmpp only cancels the loop in ``XMLStream.__del__``, which leaves a
    pending task when the event loop closes after disconnect. Autospec'd test
    doubles expose no such private attribute, hence the getattr default.
    """
    out_filters = cast("asyncio.Future[object] | None", getattr(self._client, "_run_out_filters", None))
    if out_filters is None or out_filters.done():
      return
    out_filters.cancel()
    with contextlib.suppress(asyncio.CancelledError):
      await out_filters

  def _invalidate_archive_trust(self) -> None:
    """Drop the cached stanza-id feature verdict and backoff for the next session."""
    self._session_generation += 1
    self._own_archive_sid_trusted = None
    self._own_archive_sid_failed_until = None

  def _on_session_start(self, _event: object) -> None:
    # Synchronous so the connected state is visible to every other
    # session_start handler and to connect() before they run.
    self._connected = True
    self._ever_connected = True
    self._next_reconnect_delay_seconds = 0.0
    self._connect_failure = None
    self._invalidate_archive_trust()
    self._session_ready.set()
    self._client.send_presence()

  def _on_session_end(self, _event: object) -> None:
    self._connected = False
    self._invalidate_archive_trust()
    self._session_ready.clear()

  def _on_disconnected(self, _event: object) -> None:
    was_signaled = self._session_ready.is_set()
    self._connected = False
    self._invalidate_archive_trust()
    self._session_ready.clear()
    if self._connecting and not self._closing and not was_signaled:
      # A connection attempt can reach TCP (and TLS) and still die before
      # session_start; slixmpp does not retry that case (see the connect loop
      # in _schedule_reconnect), so wake the waiting connect() immediately
      # with a concrete failure instead of waiting out its timeout. A waiter
      # already signaled (e.g. by failed_all_auth or reconnect_delay) keeps
      # its more specific _connect_failure, and a session that just started
      # falls through to _schedule_reconnect so its drop is reconnected.
      if self._connect_failure is None:
        self._connect_failure = "connection closed before session start"
      self._session_ready.set()
      return
    self._schedule_reconnect()

  def _on_failed_auth(self, stanza: object) -> None:
    # slixmpp fires this for every rejected SASL mechanism and then retries
    # with the next one; only failed_all_auth marks the round as failed.
    logger.debug("SASL mechanism rejected: %s", stanza)

  def _on_failed_all_auth(self, _event: object) -> None:
    self._connect_failure = "authentication rejected"
    self._session_ready.set()

  def _on_reconnect_delay(self, _wait: object) -> None:
    # slixmpp fires connection_failed per transport attempt, including the
    # direct-TLS attempt that normally fails before STARTTLS succeeds on the
    # same port, so that event cannot mark a round as failed. reconnect_delay
    # fires once after every attempt in a round failed, right before slixmpp
    # backs off and keeps retrying in the background.
    if not self._connected:
      self._connect_failure = "connection attempts failed"
      self._session_ready.set()

  async def _own_archive_supports_stanza_id(self) -> bool:
    """Whether the bridge's own archive advertises ``urn:xmpp:sid:0``.

    A definitive verdict is cached until the next session lifecycle event. A
    failed or timed-out query fails closed for
    ``_OWN_ARCHIVE_DISCO_RETRY_SECONDS`` before the next message retries it,
    so a message burst is not serialized behind repeated bounded disco
    timeouts; session lifecycle events reset the backoff with the verdict. A
    session generation token prevents an in-flight query from the previous
    session from populating the next session's cache. Concurrent message
    tasks wait on the same lock so the disco#info query is sent once.
    """
    if self._own_archive_sid_trusted is not None:
      return self._own_archive_sid_trusted
    generation = self._session_generation
    async with self._archive_feature_lock:
      if self._session_generation != generation:
        return False
      if self._own_archive_sid_trusted is not None:
        return self._own_archive_sid_trusted
      failed_until = self._own_archive_sid_failed_until
      if failed_until is not None and self._monotonic_clock() < failed_until:
        return False
      verdict = await self._verify_own_archive_stanza_id_support()
      if self._session_generation != generation:
        return False
      if verdict is None:
        self._own_archive_sid_failed_until = self._monotonic_clock() + _OWN_ARCHIVE_DISCO_RETRY_SECONDS
        return False
      self._own_archive_sid_trusted = verdict
      self._own_archive_sid_failed_until = None
      return verdict

  async def _verify_own_archive_stanza_id_support(self) -> bool | None:
    """Query the own archive's disco#info; return None when the check failed."""
    own_bare_jid = self.own_bare_jid
    try:
      # slixmpp's plugin manager and plugin members are untyped in 1.18.
      plugin = self._client.plugin["xep_0030"]  # pyright: ignore[reportUnknownMemberType]
      # plugin.supports returns a bare Future in slixmpp 1.18; strict pyright
      # cannot infer its type, hence the cast before the bounded wait.
      supports_future = cast(
        "Awaitable[object]",
        plugin.supports(  # pyright: ignore[reportUnknownMemberType]
          jid=JID(own_bare_jid), feature=STANZA_ID_NS, cached=True
        ),
      )
      supported = await asyncio.wait_for(supports_future, _OWN_ARCHIVE_DISCO_TIMEOUT_SECONDS)
    except TimeoutError:
      logger.warning(
        "could not verify stanza-id support of %s: disco query timed out after %ss",
        own_bare_jid,
        _OWN_ARCHIVE_DISCO_TIMEOUT_SECONDS,
      )
      return None
    except Exception as exc:  # fail closed: tier-1 dedup stays off without a verified feature
      logger.warning("could not verify stanza-id support of %s: %s", own_bare_jid, exc)
      return None
    if supported is True:
      return True
    if supported is False:
      logger.debug("own archive %s does not advertise %s", own_bare_jid, STANZA_ID_NS)
      return False
    logger.warning("could not verify stanza-id support of %s: disco query returned no result", own_bare_jid)
    return None

  async def _on_message(self, stanza: StanzaBase) -> None:
    """Handle one inbound message stanza (slixmpp schedules one task per stanza).

    Ingest failures surface through slixmpp's event exception logging; they
    must not tear down the connection.
    """
    message = cast("Message", stanza)  # the callback matcher only passes message stanzas
    msg_type = str(message["type"])
    if msg_type not in _STORABLE_MESSAGE_TYPES:
      return
    own_bare_jid = self.own_bare_jid
    sender = cast("JID", message["from"])
    if not sender.bare or sender.bare == own_bare_jid:
      return
    arrival = self._clock()
    own_stanza_id_trusted = (
      await self._own_archive_supports_stanza_id()
      if has_own_archive_stanza_id(message, own_bare_jid=own_bare_jid)
      else False
    )
    inbound = translate_inbound_message(
      message,
      own_bare_jid=own_bare_jid,
      arrival=arrival,
      own_stanza_id_trusted=own_stanza_id_trusted,
    )
    await self._on_inbound(inbound)
    # Answer the receipt only after the update is stored: a failed translate
    # or ingest must not tell the sender the message was delivered. The
    # request flag comes from the translated extensions, which parse the
    # receipt elements in exactly one place (see translator._receipt_extension).
    receipts = inbound.update.extensions.get(RECEIPTS_NS, {})
    if self._config.auto_answer_receipts and receipts.get("request") and "received" not in receipts:
      # A stanza that is itself a receipt is never acked (XEP-0184; the same
      # rule the disabled plugin auto-ack applies). Only "chat" and "normal"
      # pass the storable-type filter above.
      self._send_receipt(to=sender, receipt_for=str(message["id"]), msg_type=cast("MessageTypes", msg_type))

  def _send_receipt(self, *, to: JID, receipt_for: str, msg_type: MessageTypes) -> None:
    """Answer one XEP-0184 receipt request (a no-op for stanzas without id)."""
    if not receipt_for:
      return
    if not self._connected:
      # Best effort after the update was already committed: the stream can
      # close while the ingest await in _on_message was pending. slixmpp
      # would queue the receipt for the next reconnect, so drop it instead.
      logger.debug("dropped receipt for %s from %s: stream closed", receipt_for, to)
      return
    receipt = self._client.make_message(mto=to, mtype=msg_type)
    receipt["receipt"] = receipt_for
    receipt.send()
    logger.debug("answered receipt request for %s from %s", receipt_for, to)
