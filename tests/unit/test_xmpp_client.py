"""Unit tests for the slixmpp client wrapper.

The slixmpp client is replaced with a spec'd mock (the allowed seam for the
thin xmpp/ layer, see AGENTS.md "Mock hygiene"); the stanzas handed across
the seam are real slixmpp objects with the plugin interfaces registered, so
the assertions check actual wire shapes.
"""

import asyncio
import unittest
from collections.abc import Callable
from typing import cast
from unittest.mock import AsyncMock, create_autospec, patch

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.plugins.xep_0030 import XEP_0030
from slixmpp.stanza import Message
from slixmpp.xmlstream.handler import CoroutineCallback

from tests.unit.stanza_plugins import parse_message, register_message_stanza_plugins
from xmpp_api_bridge.config import XmppConfig
from xmpp_api_bridge.contracts import ReplyReference
from xmpp_api_bridge.xmpp import (
  BridgeXmppClient,
  InboundMessage,
  XmppConnectionError,
  XmppInvalidRecipient,
  XmppNotConnectedError,
)
from xmpp_api_bridge.xmpp import client as client_module


async def _accept(message: InboundMessage) -> None:
  """Spec source for the inbound callback mock."""


def default_config() -> XmppConfig:
  return XmppConfig(jid="bot@xmpp.test", password=SecretStr("pw"), host="127.0.0.1", port=5222)


class ClientTestCase(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    register_message_stanza_plugins()
    self.client = create_autospec(ClientXMPP, instance=True)
    # Instance attributes set by slixmpp's constructors are invisible to
    # create_autospec; the wrapper touches these attributes directly.
    self.client.boundjid = JID("bot@xmpp.test/api-bridge")
    self.client.transport = None
    self.client.disconnected = asyncio.get_running_loop().create_future()
    # The wrapper queries xep_0030's disco#info cache for the own archive's
    # urn:xmpp:sid:0 feature before trusting tier-1 stanza-id dedup keys.
    self.disco = create_autospec(XEP_0030, instance=True)
    self.client.plugin = {"xep_0030": self.disco}
    self.set_stanza_id_support(True)
    self.on_inbound = AsyncMock(spec=_accept)

  def set_stanza_id_support(self, supported: bool) -> None:
    future = asyncio.get_running_loop().create_future()
    future.set_result(supported)
    self.disco.supports.return_value = future

  def make_wrapper(
    self,
    config: XmppConfig | None = None,
    *,
    monotonic_clock: Callable[[], float] | None = None,
  ) -> BridgeXmppClient:
    return BridgeXmppClient(
      config=config or default_config(),
      client=self.client,
      on_inbound=self.on_inbound,
      monotonic_clock=monotonic_clock,
    )

  def set_reconnect_delay(self, wrapper: BridgeXmppClient, seconds: float) -> None:
    # White-box test access (AGENTS.md, "Underscore means internal").
    wrapper._next_reconnect_delay_seconds = seconds  # pyright: ignore[reportPrivateUsage]

  async def wait_until(self, predicate: Callable[[], bool], *, timeout_seconds: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while not predicate():
      if loop.time() >= deadline:
        self.fail("condition was not met before the deadline")
      await asyncio.sleep(0.001)

  def sync_handler(self, name: str) -> Callable[[object], None]:
    """Return a registered synchronous event handler (lifecycle events)."""
    return cast("Callable[[object], None]", self._find_handler(name))

  def _find_handler(self, name: str) -> object:
    for call in self.client.add_event_handler.call_args_list:
      if call.args[0] == name:
        handler = call.args[1]
        assert callable(handler)
        return handler
    raise AssertionError(f"no handler registered for {name!r}")

  def go_online(self, wrapper: BridgeXmppClient) -> None:
    self.sync_handler("session_start")(None)

  async def dispatch(self, wrapper: BridgeXmppClient, message: Message) -> None:
    # White-box access to the internal dispatch handler (AGENTS.md, "Underscore
    # means internal"): the CoroutineCallback seam is asynchronous, so tests
    # invoke the handler coroutine directly instead of through slixmpp.
    await wrapper._on_message(message)  # pyright: ignore[reportPrivateUsage]

  def stub_make_message(self) -> list[Message]:
    """Replace make_message with a stub building real stanzas like slixmpp does.

    Returns the list the built stanzas are appended to, so tests can inspect
    the exact stanza the wrapper sent. Real stanza objects keep the send path
    honest: ``stanza.send()`` routes through the mock client's ``send``.
    """
    made: list[Message] = []

    def make_message(
      *,
      mto: object,
      mbody: str | None = None,
      msubject: str | None = None,
      mtype: str | None = None,
      mhtml: str | None = None,
      mfrom: object = None,
      mnick: str | None = None,
    ) -> Message:
      stanza = Message(stype=mtype, sto=cast("str", mto), sfrom=cast("str | None", mfrom))
      if mbody is not None:
        stanza["body"] = mbody
      # Real ClientXMPP.make_message auto-assigns a stanza id (its
      # use_message_ids flag is on); the stub mirrors that so assertions see
      # the identity attributes the bridge actually puts on the wire.
      stanza["id"] = f"stub-{len(made)}"
      stanza.stream = self.client
      made.append(stanza)
      return stanza

    self.client.make_message.side_effect = make_message
    return made

  # -- connection lifecycle ------------------------------------------------

  async def test_connect_waits_for_session_and_sends_presence(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    self.sync_handler("session_start")(None)
    await asyncio.wait_for(task, 1.0)
    self.assertTrue(wrapper.is_connected)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)
    self.client.send_presence.assert_called_once_with()

  async def test_connect_uses_default_port_without_configured_port(self) -> None:
    wrapper = self.make_wrapper(default_config().model_copy(update={"port": None}))
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    self.sync_handler("session_start")(None)
    await asyncio.wait_for(task, 1.0)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)

  async def test_connect_without_host_uses_srv_discovery(self) -> None:
    config = default_config().model_copy(update={"host": None, "port": None})
    wrapper = self.make_wrapper(config)
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    self.sync_handler("session_start")(None)
    await asyncio.wait_for(task, 1.0)
    self.client.connect.assert_called_once_with()

  async def test_connect_is_noop_while_connected(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    await wrapper.connect()
    self.client.connect.assert_not_called()

  async def test_connect_times_out(self) -> None:
    wrapper = self.make_wrapper()
    with self.assertRaises(XmppConnectionError):
      await wrapper.connect(timeout_seconds=0.05)
    self.assertFalse(wrapper.is_connected)

  async def test_connect_fails_fast_when_stream_closes_before_session_start(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # slixmpp does not reschedule a connection attempt that established TCP
    # but closed before session_start; connect() must wake with the concrete
    # failure instead of hanging until its timeout.
    self.sync_handler("session_end")(None)
    self.sync_handler("disconnected")(None)
    with self.assertRaises(XmppConnectionError) as ctx:
      await asyncio.wait_for(task, 1.0)
    self.assertIn("before session start", str(ctx.exception))
    self.assertFalse(wrapper.is_connected)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)

  async def test_connect_reports_auth_failure(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # failed_all_auth: every SASL mechanism was rejected.
    self.sync_handler("failed_all_auth")({})
    with self.assertRaises(XmppConnectionError) as ctx:
      await asyncio.wait_for(task, 1.0)
    self.assertIn("authentication rejected", str(ctx.exception))

  async def test_auth_failure_reason_survives_stream_close_race(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # slixmpp internally disconnects after failed_all_auth; the close can
    # reach the wrapper before the waiting connect() resumes. The concrete
    # auth reason must win over the generic pre-session close message, and
    # no reconnect kick may be scheduled for a session that never started.
    self.sync_handler("failed_all_auth")({})
    self.sync_handler("disconnected")(None)
    with self.assertRaises(XmppConnectionError) as ctx:
      await asyncio.wait_for(task, 1.0)
    self.assertIn("authentication rejected", str(ctx.exception))
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)

  async def test_auth_failure_reason_survives_session_end_and_disconnect(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # session_end clears the readiness signal after failed_all_auth recorded
    # the failure; the subsequent disconnected must not replace the concrete
    # reason with the generic pre-session close message.
    self.sync_handler("failed_all_auth")({})
    self.sync_handler("session_end")(None)
    self.sync_handler("disconnected")(None)
    with self.assertRaises(XmppConnectionError) as ctx:
      await asyncio.wait_for(task, 1.0)
    self.assertIn("authentication rejected", str(ctx.exception))

  async def test_session_drop_before_connect_returns_schedules_reconnect(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # The stream closes after session_start but before the waiting connect()
    # task resumes: the session did start, so connect() succeeds and the
    # wrapper's reconnect kick protects it like any later drop.
    self.sync_handler("session_start")(None)
    self.sync_handler("disconnected")(None)
    await asyncio.wait_for(task, 1.0)
    self.assertFalse(wrapper.is_connected)
    await asyncio.sleep(0)
    self.assertEqual(self.client.connect.call_count, 2)

  async def test_connect_reports_connection_failure(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # slixmpp fires reconnect_delay after a full round of connection attempts
    # failed and keeps retrying in the background; the failure surfaces to the
    # waiting caller.
    self.sync_handler("reconnect_delay")(1)
    with self.assertRaises(XmppConnectionError):
      await asyncio.wait_for(task, 1.0)
    self.assertFalse(wrapper.is_connected)

  async def test_single_mechanism_failure_does_not_abort_connect(self) -> None:
    wrapper = self.make_wrapper()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    # slixmpp fires failed_auth per rejected SASL mechanism and retries with
    # the next one; a lone mechanism failure must not fail the connect.
    self.sync_handler("failed_auth")("<failure/>")
    self.sync_handler("session_start")(None)
    await asyncio.wait_for(task, 1.0)
    self.assertTrue(wrapper.is_connected)

  async def test_reconnect_delay_while_connected_is_ignored(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.sync_handler("reconnect_delay")(1)
    self.assertTrue(wrapper.is_connected)
    await wrapper.connect()
    self.client.connect.assert_not_called()

  async def test_disconnect_cancels_pending_attempt(self) -> None:
    wrapper = self.make_wrapper()
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    self.client.cancel_connection_attempt.assert_called_once_with()
    self.client.disconnect.assert_called_once_with(wait=2.0)
    self.assertFalse(wrapper.is_connected)

  async def test_disconnect_does_not_wait_on_the_replaced_future(self) -> None:
    # slixmpp's disconnect() resolves the current `disconnected` future and
    # replaces it with a fresh pending one; the wrapper must await the future
    # captured before the call, otherwise a never-connected client blocks for
    # the full timeout.
    wrapper = self.make_wrapper()
    replaced = asyncio.get_running_loop().create_future()

    def replace_future(*, wait: float) -> None:
      self.assertEqual(wait, 2.0)
      current = self.client.disconnected
      if not current.done():
        current.set_result(None)
      self.client.disconnected = replaced

    self.client.disconnect.side_effect = replace_future
    await asyncio.wait_for(wrapper.disconnect(timeout_seconds=5.0), 1.0)
    self.assertFalse(wrapper.is_connected)
    self.client.disconnect.assert_called_once_with(wait=2.0)

  async def test_disconnect_with_transport_keeps_attempt(self) -> None:
    wrapper = self.make_wrapper()
    self.client.transport = object()
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    self.client.cancel_connection_attempt.assert_not_called()
    self.client.disconnect.assert_called_once_with(wait=2.0)

  async def test_disconnect_cancels_outbound_filter_task(self) -> None:
    wrapper = self.make_wrapper()

    async def run_forever() -> None:
      await asyncio.sleep(10)

    out_filters = asyncio.create_task(run_forever())
    # White-box test access (AGENTS.md, "Underscore means internal").
    self.client._run_out_filters = out_filters  # pyright: ignore[reportPrivateUsage]
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    self.assertTrue(out_filters.cancelled())

  async def test_disconnect_tolerates_timeout(self) -> None:
    wrapper = self.make_wrapper()
    await wrapper.disconnect(timeout_seconds=0.05)
    # The graceful close wait is bounded by the caller's timeout.
    self.client.disconnect.assert_called_once_with(wait=0.05)

  async def test_session_events_track_state(self) -> None:
    wrapper = self.make_wrapper()
    self.sync_handler("session_end")(None)
    self.assertFalse(wrapper.is_connected)
    self.go_online(wrapper)
    self.assertTrue(wrapper.is_connected)
    self.sync_handler("disconnected")(None)
    self.assertFalse(wrapper.is_connected)
    # A dropped established session schedules the immediate reconnect kick.
    await asyncio.sleep(0)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)

  # -- reconnection --------------------------------------------------------

  async def test_unexpected_disconnect_reconnects_after_established_session(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.sync_handler("disconnected")(None)
    await asyncio.sleep(0)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)
    self.assertFalse(wrapper.is_connected)
    # slixmpp fires session_start again on the reconnected stream.
    self.sync_handler("session_start")(None)
    self.assertTrue(wrapper.is_connected)
    self.assertEqual(self.client.send_presence.call_count, 2)

  async def test_disconnected_before_first_session_does_not_reconnect(self) -> None:
    # Transport-level failures of the initial attempt round are retried by
    # slixmpp's own attempt loop; the wrapper's reconnect kick only covers a
    # session that was established, while a pre-session stream loss wakes a
    # waiting connect() (see test_connect_fails_fast_when_stream_closes_before_session_start).
    wrapper = self.make_wrapper()
    self.sync_handler("disconnected")(None)
    await asyncio.sleep(0)
    self.assertFalse(wrapper.is_connected)
    self.client.connect.assert_not_called()

  async def test_disconnect_suppresses_reconnect(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    # The stream close fires disconnected while the disconnect is in flight.
    self.sync_handler("disconnected")(None)
    await asyncio.sleep(0)
    self.client.connect.assert_not_called()
    self.assertFalse(wrapper.is_connected)

  async def test_explicit_connect_after_disconnect_reenables_reconnect(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    self.sync_handler("disconnected")(None)
    await asyncio.sleep(0)
    self.client.connect.reset_mock()
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    await asyncio.sleep(0)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)
    self.sync_handler("session_start")(None)
    await asyncio.wait_for(task, 1.0)
    # The fresh session is protected by the wrapper reconnect again.
    self.client.connect.reset_mock()
    self.sync_handler("disconnected")(None)
    await asyncio.sleep(0)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)

  async def test_reconnect_kicks_back_off_when_attempt_dies_before_session(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.sync_handler("disconnected")(None)
    await asyncio.sleep(0)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)
    # The reconnecting transport dropped before session_start: the next kick
    # waits for a backoff instead of hammering the server immediately.
    self.set_reconnect_delay(wrapper, 0.01)
    self.sync_handler("disconnected")(None)
    self.client.connect.assert_called_once_with("127.0.0.1", 5222)
    await self.wait_until(lambda: self.client.connect.call_count == 2)
    self.assertEqual(self.client.connect.call_count, 2)

  async def test_scheduled_reconnect_skips_when_session_returns_meanwhile(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.set_reconnect_delay(wrapper, 0.01)
    self.sync_handler("disconnected")(None)
    # A session comes back before the delayed kick fires (e.g. an external
    # reconnect); the scheduled kick must not open a second connection.
    # White-box test access (AGENTS.md, "Underscore means internal").
    reconnect_task = wrapper._reconnect_task  # pyright: ignore[reportPrivateUsage]
    assert reconnect_task is not None
    self.sync_handler("session_start")(None)
    await asyncio.wait_for(reconnect_task, 2.0)
    self.client.connect.assert_not_called()

  async def test_disconnected_while_reconnect_scheduled_is_ignored(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.set_reconnect_delay(wrapper, 10.0)
    self.sync_handler("disconnected")(None)
    self.sync_handler("disconnected")(None)
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    await asyncio.sleep(0)
    self.client.connect.assert_not_called()

  async def test_disconnect_cancels_scheduled_reconnect(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.set_reconnect_delay(wrapper, 10.0)
    self.sync_handler("disconnected")(None)
    self.client.disconnected.set_result(None)
    await wrapper.disconnect()
    await asyncio.sleep(0)
    self.client.connect.assert_not_called()

  async def test_connect_cancels_scheduled_reconnect_and_connects_immediately(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.client.connect.reset_mock()
    self.set_reconnect_delay(wrapper, 10.0)
    self.sync_handler("disconnected")(None)
    task = asyncio.create_task(wrapper.connect(timeout_seconds=5.0))
    try:
      # connect() awaits the cancelled reconnect task before opening its own
      # attempt.
      await self.wait_until(lambda: self.client.connect.call_count == 1)
      self.client.connect.assert_called_once_with("127.0.0.1", 5222)
    finally:
      self.sync_handler("session_start")(None)
      await asyncio.wait_for(task, 1.0)

  # -- inbound dispatch ----------------------------------------------------

  async def test_message_dispatch_is_registered_for_all_stanzas(self) -> None:
    self.make_wrapper()
    callbacks = [
      call.args[0]
      for call in self.client.register_handler.call_args_list
      if isinstance(call.args[0], CoroutineCallback)
    ]
    self.assertEqual(len(callbacks), 1)
    # The matcher must cover every message stanza, not only body-carrying
    # ones (slixmpp's built-in event filters those out); exercise the public
    # match/run path with a body-less stanza.
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m6b">'
      '<received xmlns="urn:xmpp:receipts" id="m5b"/></message>'
    )
    callback = callbacks[0]
    self.assertTrue(callback.match(message))
    callback.run(message)
    for _ in range(10):
      if self.on_inbound.await_count:
        break
      await asyncio.sleep(0)
    self.on_inbound.assert_awaited_once()

  async def test_bodyless_message_reaches_the_event_log(self) -> None:
    # slixmpp's built-in "message" event only fires for stanzas carrying a
    # body; the dispatch must pass body-less stanzas (receipt acks, markers,
    # chat states) through to the event log as well.
    wrapper = self.make_wrapper()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m6">'
      '<received xmlns="urn:xmpp:receipts" id="m5"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.update.payload.segments, [])
    self.assertEqual(inbound.update.extensions, {"urn:xmpp:receipts": {"received": "m5"}})

  async def test_message_dispatch_translates_and_calls_back(self) -> None:
    wrapper = self.make_wrapper()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" to="bot@xmpp.test" id="m1">'
      "<body>hi</body></message>"
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.update.chat.jid, "alice@xmpp.test")
    self.assertEqual(inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m1")
    self.disco.supports.assert_not_called()

  async def test_message_without_own_stanza_id_skips_disco_check(self) -> None:
    wrapper = self.make_wrapper()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-foreign">'
      "<body>hi</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-x" by="alice@xmpp.test"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    self.disco.supports.assert_not_called()

  async def test_message_without_type_defaults_to_normal(self) -> None:
    wrapper = self.make_wrapper()
    message = parse_message(
      '<message xmlns="jabber:client" from="alice@xmpp.test/phone" id="m-normal"><body>hi</body></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-normal")

  async def test_inbound_stanza_id_is_trusted_after_disco_check(self) -> None:
    wrapper = self.make_wrapper()
    self.set_stanza_id_support(True)
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-sid">'
      "<body>hi</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-own" by="bot@xmpp.test"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.dedup_key, "sid:bot@xmpp.test:sid-own")
    self.assertEqual(inbound.update.payload.stanza_id, "sid-own")
    self.disco.supports.assert_called_once_with(jid=JID("bot@xmpp.test"), feature="urn:xmpp:sid:0", cached=True)

  async def test_inbound_stanza_id_is_ignored_without_disco_feature(self) -> None:
    wrapper = self.make_wrapper()
    self.set_stanza_id_support(False)
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-sid-off">'
      "<body>hi</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-forged" by="bot@xmpp.test"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-sid-off")
    self.assertIsNone(inbound.update.payload.stanza_id)

  async def test_inbound_stanza_id_is_ignored_when_disco_check_fails(self) -> None:
    wrapper = self.make_wrapper()
    self.disco.supports.side_effect = RuntimeError("disco unavailable")
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-sid-err">'
      "<body>hi</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-forged" by="bot@xmpp.test"/></message>'
    )
    with self.assertLogs("xmpp_api_bridge.xmpp.client", level="WARNING") as logs:
      await self.dispatch(wrapper, message)
    self.assertEqual(len(logs.output), 1)
    self.assertIn("disco unavailable", logs.output[0])
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-sid-err")
    self.assertIsNone(inbound.update.payload.stanza_id)

  async def test_disco_failure_is_retried_only_after_backoff(self) -> None:
    now = 100.0
    wrapper = self.make_wrapper(monotonic_clock=lambda: now)
    supported = asyncio.get_running_loop().create_future()
    supported.set_result(True)
    self.disco.supports.side_effect = [RuntimeError("disco unavailable"), supported]
    first = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-retry-1">'
      "<body>one</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-1" by="bot@xmpp.test"/></message>'
    )
    during_backoff = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-retry-2">'
      "<body>two</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-2" by="bot@xmpp.test"/></message>'
    )
    after_backoff = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-retry-3">'
      "<body>three</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-3" by="bot@xmpp.test"/></message>'
    )
    with patch.object(client_module, "_OWN_ARCHIVE_DISCO_RETRY_SECONDS", 10.0):
      with self.assertLogs("xmpp_api_bridge.xmpp.client", level="WARNING"):
        await self.dispatch(wrapper, first)
      # Within the backoff window the failed query is not repeated.
      await self.dispatch(wrapper, during_backoff)
      self.assertEqual(self.disco.supports.call_count, 1)
      now += 10.0
      await self.dispatch(wrapper, after_backoff)
    self.assertEqual(self.disco.supports.call_count, 2)
    calls = self.on_inbound.await_args_list
    first_inbound = calls[0].args[0]
    during_inbound = calls[1].args[0]
    after_inbound = calls[2].args[0]
    assert isinstance(first_inbound, InboundMessage)
    assert isinstance(during_inbound, InboundMessage)
    assert isinstance(after_inbound, InboundMessage)
    self.assertIsNone(first_inbound.update.payload.stanza_id)
    self.assertIsNone(during_inbound.update.payload.stanza_id)
    self.assertEqual(during_inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-retry-2")
    self.assertEqual(after_inbound.update.payload.stanza_id, "sid-3")
    self.assertEqual(after_inbound.dedup_key, "sid:bot@xmpp.test:sid-3")

  async def test_disco_failure_backoff_resets_on_new_session(self) -> None:
    now = 100.0
    wrapper = self.make_wrapper(monotonic_clock=lambda: now)
    supported = asyncio.get_running_loop().create_future()
    supported.set_result(True)
    self.disco.supports.side_effect = [RuntimeError("disco unavailable"), supported]
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-reset">'
      "<body>hi</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-reset" by="bot@xmpp.test"/></message>'
    )
    with self.assertLogs("xmpp_api_bridge.xmpp.client", level="WARNING"):
      await self.dispatch(wrapper, message)
    # A new session clears the failure backoff without advancing the clock.
    self.go_online(wrapper)
    await self.dispatch(wrapper, message)
    self.assertEqual(self.disco.supports.call_count, 2)
    calls = self.on_inbound.await_args_list
    second_inbound = calls[1].args[0]
    assert isinstance(second_inbound, InboundMessage)
    self.assertEqual(second_inbound.update.payload.stanza_id, "sid-reset")

  async def test_disco_none_result_is_retried_only_after_backoff(self) -> None:
    now = 100.0
    wrapper = self.make_wrapper(monotonic_clock=lambda: now)
    loop = asyncio.get_running_loop()
    timed_out = loop.create_future()
    timed_out.set_result(None)
    supported = loop.create_future()
    supported.set_result(True)
    self.disco.supports.side_effect = [timed_out, supported]
    first = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-timeout-1">'
      "<body>one</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-t1" by="bot@xmpp.test"/></message>'
    )
    during_backoff = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-timeout-2">'
      "<body>two</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-t2" by="bot@xmpp.test"/></message>'
    )
    after_backoff = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-timeout-3">'
      "<body>three</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-t3" by="bot@xmpp.test"/></message>'
    )
    with patch.object(client_module, "_OWN_ARCHIVE_DISCO_RETRY_SECONDS", 10.0):
      with self.assertLogs("xmpp_api_bridge.xmpp.client", level="WARNING") as logs:
        await self.dispatch(wrapper, first)
      self.assertIn("no result", logs.output[0])
      await self.dispatch(wrapper, during_backoff)
      self.assertEqual(self.disco.supports.call_count, 1)
      now += 10.0
      await self.dispatch(wrapper, after_backoff)
    self.assertEqual(self.disco.supports.call_count, 2)
    calls = self.on_inbound.await_args_list
    after_inbound = calls[2].args[0]
    assert isinstance(after_inbound, InboundMessage)
    self.assertEqual(after_inbound.update.payload.stanza_id, "sid-t3")

  async def test_disco_query_timeout_is_bounded_and_backed_off(self) -> None:
    now = 100.0
    wrapper = self.make_wrapper(monotonic_clock=lambda: now)
    loop = asyncio.get_running_loop()
    never = loop.create_future()
    supported = loop.create_future()
    supported.set_result(True)
    self.disco.supports.side_effect = [never, supported]
    first = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-bounded-1">'
      "<body>one</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-b1" by="bot@xmpp.test"/></message>'
    )
    during_backoff = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-bounded-2">'
      "<body>two</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-b2" by="bot@xmpp.test"/></message>'
    )
    after_backoff = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-bounded-3">'
      "<body>three</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-b3" by="bot@xmpp.test"/></message>'
    )
    # Timing constant patches: keep the bounded-timeout test instantaneous (same
    # intent as the allowed wall-clock patch target).
    with (
      patch.object(client_module, "_OWN_ARCHIVE_DISCO_TIMEOUT_SECONDS", 0.05),
      patch.object(client_module, "_OWN_ARCHIVE_DISCO_RETRY_SECONDS", 10.0),
    ):
      with self.assertLogs("xmpp_api_bridge.xmpp.client", level="WARNING") as logs:
        await self.dispatch(wrapper, first)
      self.assertIn("timed out", logs.output[0])
      await self.dispatch(wrapper, during_backoff)
      self.assertEqual(self.disco.supports.call_count, 1)
      now += 10.0
      await self.dispatch(wrapper, after_backoff)
    self.assertEqual(self.disco.supports.call_count, 2)
    calls = self.on_inbound.await_args_list
    first_inbound = calls[0].args[0]
    after_inbound = calls[2].args[0]
    assert isinstance(first_inbound, InboundMessage)
    assert isinstance(after_inbound, InboundMessage)
    self.assertIsNone(first_inbound.update.payload.stanza_id)
    self.assertEqual(first_inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-bounded-1")
    self.assertEqual(after_inbound.update.payload.stanza_id, "sid-b3")
    self.assertEqual(after_inbound.dedup_key, "sid:bot@xmpp.test:sid-b3")

  async def test_inflight_disco_check_does_not_leak_into_a_new_session(self) -> None:
    wrapper = self.make_wrapper()
    loop = asyncio.get_running_loop()
    old_pending = loop.create_future()
    new_pending = loop.create_future()
    self.disco.supports.side_effect = [old_pending, new_pending]
    old_message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-old-session">'
      "<body>old</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-old" by="bot@xmpp.test"/></message>'
    )
    new_message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-new-session">'
      "<body>new</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-new" by="bot@xmpp.test"/></message>'
    )
    old_task = asyncio.create_task(self.dispatch(wrapper, old_message))
    await asyncio.sleep(0)
    # The old session's disco query is still in flight when a new session
    # starts and its first message waits on the shared lock.
    self.go_online(wrapper)
    new_task = asyncio.create_task(self.dispatch(wrapper, new_message))
    await asyncio.sleep(0)
    old_pending.set_result(True)
    await old_task
    await asyncio.sleep(0)
    # The old session's successful verdict must not satisfy the new session:
    # its message ran a fresh disco check instead of reusing the old result.
    self.assertEqual(self.disco.supports.call_count, 2)
    new_pending.set_result(True)
    await new_task
    self.assertEqual(self.disco.supports.call_count, 2)
    calls = self.on_inbound.await_args_list
    old_inbound = calls[0].args[0]
    new_inbound = calls[1].args[0]
    assert isinstance(old_inbound, InboundMessage)
    assert isinstance(new_inbound, InboundMessage)
    self.assertIsNone(old_inbound.update.payload.stanza_id)
    self.assertEqual(old_inbound.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-old-session")
    self.assertEqual(new_inbound.update.payload.stanza_id, "sid-new")
    self.assertEqual(new_inbound.dedup_key, "sid:bot@xmpp.test:sid-new")

  async def test_queued_disco_check_is_dropped_when_the_session_changes_while_waiting(self) -> None:
    wrapper = self.make_wrapper()
    loop = asyncio.get_running_loop()
    pending = loop.create_future()
    self.disco.supports.side_effect = [pending]
    first = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-q1">'
      "<body>one</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-q1" by="bot@xmpp.test"/></message>'
    )
    second = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-q2">'
      "<body>two</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-q2" by="bot@xmpp.test"/></message>'
    )
    first_task = asyncio.create_task(self.dispatch(wrapper, first))
    await asyncio.sleep(0)
    second_task = asyncio.create_task(self.dispatch(wrapper, second))
    await asyncio.sleep(0)
    # The queued message belongs to the old session; after the session
    # changes while it waits for the lock it must fail closed without
    # trusting the old check or querying on the old session's behalf.
    self.go_online(wrapper)
    pending.set_result(True)
    await asyncio.gather(first_task, second_task)
    self.assertEqual(self.disco.supports.call_count, 1)
    for call in self.on_inbound.await_args_list:
      inbound = call.args[0]
      assert isinstance(inbound, InboundMessage)
      self.assertIsNone(inbound.update.payload.stanza_id)

  async def test_disco_check_is_cached_per_session(self) -> None:
    wrapper = self.make_wrapper()
    first = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-c1">'
      "<body>one</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-1" by="bot@xmpp.test"/></message>'
    )
    second = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-c2">'
      "<body>two</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-2" by="bot@xmpp.test"/></message>'
    )
    await self.dispatch(wrapper, first)
    await self.dispatch(wrapper, second)
    self.assertEqual(self.disco.supports.call_count, 1)
    # A new session re-runs the check.
    self.go_online(wrapper)
    await self.dispatch(wrapper, first)
    self.assertEqual(self.disco.supports.call_count, 2)

  async def test_concurrent_messages_share_one_disco_check(self) -> None:
    wrapper = self.make_wrapper()
    pending = asyncio.get_running_loop().create_future()
    self.disco.supports.return_value = pending
    first = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-p1">'
      "<body>one</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-1" by="bot@xmpp.test"/></message>'
    )
    second = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m-p2">'
      "<body>two</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-2" by="bot@xmpp.test"/></message>'
    )
    first_task = asyncio.create_task(self.dispatch(wrapper, first))
    await asyncio.sleep(0)
    second_task = asyncio.create_task(self.dispatch(wrapper, second))
    await asyncio.sleep(0)
    pending.set_result(True)
    await asyncio.gather(first_task, second_task)
    self.assertEqual(self.disco.supports.call_count, 1)
    self.assertEqual(self.on_inbound.await_count, 2)

  async def test_groupchat_is_ignored(self) -> None:
    wrapper = self.make_wrapper()
    message = parse_message(
      '<message xmlns="jabber:client" type="groupchat" from="room@conference.xmpp.test/alice" id="m2">'
      "<body>hi</body></message>"
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_not_awaited()

  async def test_error_and_headline_are_ignored(self) -> None:
    wrapper = self.make_wrapper()
    for msg_type in ("error", "headline"):
      message = parse_message(
        f'<message xmlns="jabber:client" type="{msg_type}" from="alice@xmpp.test/phone" id="m3">'
        "<body>hi</body></message>"
      )
      await self.dispatch(wrapper, message)
    self.on_inbound.assert_not_awaited()

  async def test_self_messages_are_ignored(self) -> None:
    wrapper = self.make_wrapper()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="bot@xmpp.test/elsewhere" id="m4"><body>hi</body></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_not_awaited()

  async def test_message_without_sender_is_ignored(self) -> None:
    wrapper = self.make_wrapper()
    message = parse_message('<message xmlns="jabber:client" type="chat" id="m5"><body>hi</body></message>')
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_not_awaited()

  # -- receipt answering ---------------------------------------------------

  async def test_receipt_request_is_answered(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    made = self.stub_make_message()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m9">'
      "<body>ack me</body>"
      '<request xmlns="urn:xmpp:receipts"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.client.make_message.assert_called_once_with(mto=JID("alice@xmpp.test/phone"), mtype="chat")
    self.assertEqual(made[0]["receipt"], "m9")
    self.client.send.assert_called_once_with(made[0])
    # The message itself still reaches the event log.
    self.on_inbound.assert_awaited_once()

  async def test_receipt_answering_can_be_disabled(self) -> None:
    config = default_config().model_copy(update={"auto_answer_receipts": False})
    wrapper = self.make_wrapper(config)
    self.go_online(wrapper)
    self.stub_make_message()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m10">'
      "<body>ack me</body>"
      '<request xmlns="urn:xmpp:receipts"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_receipt_request_without_id_gets_no_answer(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.stub_make_message()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone">'
      "<body>ack me</body>"
      '<request xmlns="urn:xmpp:receipts"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_receipt_is_not_sent_when_ingest_fails(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.stub_make_message()
    self.on_inbound.side_effect = RuntimeError("store failed")
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m11">'
      "<body>ack me</body>"
      '<request xmlns="urn:xmpp:receipts"/></message>'
    )
    with self.assertRaises(RuntimeError):
      await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_receipt_request_on_a_receipt_is_not_answered(self) -> None:
    # XEP-0184: a stanza that is itself a receipt is never acked, even when
    # it also carries a request element.
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.stub_make_message()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m13">'
      '<received xmlns="urn:xmpp:receipts" id="m12"/><request xmlns="urn:xmpp:receipts"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_receipt_request_on_an_id_less_receipt_is_not_answered(self) -> None:
    # Receipt presence, not a non-empty id, decides that the stanza is itself
    # a receipt (XEP-0184: a receipt is never acknowledged).
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    self.stub_make_message()
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m14b">'
      '<received xmlns="urn:xmpp:receipts"/><request xmlns="urn:xmpp:receipts"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    call = self.on_inbound.await_args
    assert call is not None
    inbound = call.args[0]
    assert isinstance(inbound, InboundMessage)
    self.assertEqual(inbound.update.extensions, {"urn:xmpp:receipts": {"request": True, "received": None}})
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_receipt_is_dropped_when_stream_closes_during_ingest(self) -> None:
    # The stream can close while the ingest await in _on_message is pending;
    # the receipt is best effort after the update was already committed and
    # must not be queued for the next reconnect (see _send_receipt).
    wrapper = self.make_wrapper()
    self.stub_make_message()
    self.go_online(wrapper)

    def close_stream(_message: InboundMessage) -> None:
      # Simulate slixmpp firing session_end while the ingest is in flight.
      self.sync_handler("session_end")(None)

    self.on_inbound.side_effect = close_stream
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m14">'
      "<body>ack me</body>"
      '<request xmlns="urn:xmpp:receipts"/></message>'
    )
    await self.dispatch(wrapper, message)
    self.on_inbound.assert_awaited_once()
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  # -- outbound sends ------------------------------------------------------

  async def test_send_direct_plaintext_builds_stanza(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    made = self.stub_make_message()
    message_id = await wrapper.send_direct_plaintext(to="alice@xmpp.test/phone", text="hello")
    self.client.make_message.assert_called_once_with(mto="alice@xmpp.test/phone", mbody="hello", mtype="chat")
    self.assertEqual(made[0]["origin_id"]["id"], message_id)
    # The stanza id comes from the stub's make_message (see the comment
    # there); the bridge sends id and origin-id together.
    self.assertTrue(made[0]["id"])
    self.assertEqual(made[0]["body"], "hello")
    self.assertIsNone(made[0].xml.find("{urn:xmpp:reply:0}reply"))
    self.client.send.assert_called_once_with(made[0])

  async def test_send_direct_plaintext_with_reply(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    made = self.stub_make_message()
    await wrapper.send_direct_plaintext(
      to="alice@xmpp.test/phone",
      text="a reply",
      reply_to=ReplyReference(message_id="m0", to="alice@xmpp.test"),
    )
    self.assertEqual(made[0]["reply"]["id"], "m0")
    self.assertEqual(made[0]["reply"]["to"], "alice@xmpp.test")

  async def test_send_direct_plaintext_with_reply_without_target(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    made = self.stub_make_message()
    await wrapper.send_direct_plaintext(
      to="alice@xmpp.test/phone",
      text="a reply",
      reply_to=ReplyReference(message_id="m0", to=None),
    )
    self.assertEqual(made[0]["reply"]["id"], "m0")
    # ReplyReference.to=null resolves to the chat JID on outbound sends
    # (docs/api/openapi.yaml, ReplyReference): the bare address of the
    # stanza target.
    self.assertEqual(made[0]["reply"]["to"], "alice@xmpp.test")

  async def test_send_requires_connection(self) -> None:
    wrapper = self.make_wrapper()
    with self.assertRaises(XmppNotConnectedError):
      await wrapper.send_direct_plaintext(to="alice@xmpp.test", text="x")
    self.client.make_message.assert_not_called()

  # -- recipient validation ------------------------------------------------

  async def test_send_rejects_invalid_recipient(self) -> None:
    # slixmpp stores stanza addresses as raw strings and parses lazily, so
    # without the wrapper's eager check a malformed recipient would fail
    # late or serialize without ever being parsed (see _validate_jid).
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    with self.assertRaises(XmppInvalidRecipient):
      await wrapper.send_direct_plaintext(to="not a jid@@", text="x")
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_send_rejects_invalid_reply_target(self) -> None:
    # The reply element's `to` is a plain string attribute in slixmpp; an
    # invalid address would reach the wire verbatim without the check.
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    with self.assertRaises(XmppInvalidRecipient):
      await wrapper.send_direct_plaintext(
        to="alice@xmpp.test",
        text="x",
        reply_to=ReplyReference(message_id="m0", to="not a jid@@"),
      )
    self.client.make_message.assert_not_called()

  async def test_send_rejects_empty_recipient(self) -> None:
    # The empty string parses as a JID without a domain; on the wire the
    # stanza would lose its `to` attribute and be treated as addressed to the
    # bridge's own account (see _validate_jid).
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    with self.assertRaises(XmppInvalidRecipient):
      await wrapper.send_direct_plaintext(to="", text="x")
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_send_rejects_empty_reply_target(self) -> None:
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    with self.assertRaises(XmppInvalidRecipient):
      await wrapper.send_direct_plaintext(
        to="alice@xmpp.test",
        text="x",
        reply_to=ReplyReference(message_id="m0", to=""),
      )
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_send_rejects_empty_reply_message_id(self) -> None:
    # An XEP-0461 <reply> without a message id is meaningless; the translator
    # already drops id-less replies inbound, and outbound must match.
    wrapper = self.make_wrapper()
    self.go_online(wrapper)
    with self.assertRaises(XmppInvalidRecipient):
      await wrapper.send_direct_plaintext(
        to="alice@xmpp.test",
        text="x",
        reply_to=ReplyReference(message_id="", to="alice@xmpp.test"),
      )
    self.client.make_message.assert_not_called()
    self.client.send.assert_not_called()

  async def test_invalid_recipient_is_checked_before_connection(self) -> None:
    # A malformed address is a caller error independent of the transport
    # state, so the typed error surfaces even while disconnected.
    wrapper = self.make_wrapper()
    with self.assertRaises(XmppInvalidRecipient):
      await wrapper.send_direct_plaintext(to="not a jid@@", text="x")
