"""Exercise address matching and the lifetime of the shared slixmpp IQ registry."""

import asyncio
import unittest
from typing import cast

from slixmpp import JID
from slixmpp.exceptions import IqTimeout
from slixmpp.stanza import Iq

from support.iq import assert_iq_released
from xmpp_api_bridge.config import InboundXmlBudgets
from xmpp_api_bridge.xmpp import XmppClientError
from xmpp_api_bridge.xmpp.admission import AdmissionClientXMPP
from xmpp_api_bridge.xmpp.iq_correlation import IqStreamEnded

_SELF = "bot@example.test/bridge"
_PEER_BARE = "peer@example.test"
_PEER_FULL = f"{_PEER_BARE}/Desktop"


class IqCorrelationTest(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self.client = AdmissionClientXMPP(_SELF, "password", InboundXmlBudgets())
    self.client.session_bind_event.set()
    self.addCleanup(self.client.end_iq_stream)

  def send(self, target: str, iq_id: str, timeout: float = 10.0) -> asyncio.Future[Iq]:
    iq = self.client.make_iq(id=iq_id, ito=target, itype="get")
    return self.track(iq, timeout)

  def track(self, iq: Iq, timeout: float) -> asyncio.Future[Iq]:
    # The real Iq.send signature leaves the return type unparameterized.
    pending = cast("asyncio.Future[Iq]", iq.send(timeout=timeout))  # pyright: ignore[reportUnknownMemberType]
    self.addCleanup(pending.cancel)
    return pending

  def deliver(self, iq_id: str, *, sender: str = "", recipient: str = "") -> Iq:
    iq = Iq(self.client, stype="result", sfrom=JID(sender), sto=JID(recipient), sid=iq_id)
    self.client.recv_stanza(iq)
    return iq

  async def test_bare_target_accepts_a_full_reply_from_that_account(self) -> None:
    pending = self.send(_PEER_BARE, "bare-target")
    self.deliver("bare-target", sender="example.test")
    self.assertFalse(pending.done())
    reply = self.deliver("bare-target", sender=_PEER_FULL, recipient="bot@example.test")
    self.assertIs(await asyncio.wait_for(pending, 1.0), reply)

  async def test_async_callback_runs_once_after_the_reply_settles(self) -> None:
    calls: asyncio.Queue[Iq] = asyncio.Queue()

    async def completed(reply: Iq) -> None:
      calls.put_nowait(reply)

    iq = self.client.make_iq(id="async-callback", ito=_PEER_FULL, itype="get")
    # slixmpp leaves Iq.send partially untyped; the bridge still returns its native IQ Future.
    pending = cast("asyncio.Future[Iq]", iq.send(callback=completed, timeout=1.0))  # pyright: ignore[reportUnknownMemberType]
    self.addCleanup(pending.cancel)
    first = self.deliver("async-callback", sender=_PEER_FULL)
    self.assertTrue(pending.done())
    self.deliver("async-callback", sender=_PEER_FULL)
    self.assertIs(await pending, first)
    self.assertIs(await asyncio.wait_for(calls.get(), 1.0), first)
    self.assertTrue(calls.empty())

  async def test_reservations_survive_result_timeout_and_cancellation(self) -> None:
    result = self.send(_PEER_FULL, "completed")
    with self.assertRaisesRegex(XmppClientError, "already used"):
      self.send(_PEER_FULL, "completed")
    reply = self.deliver("completed", sender=_PEER_FULL)
    self.assertIs(await asyncio.wait_for(result, 1.0), reply)
    expired = self.send(_PEER_FULL, "expired", timeout=0.02)
    with self.assertRaises(IqTimeout):
      await asyncio.wait_for(expired, 1.0)
    cancelled = self.send(_PEER_FULL, "cancelled")
    cancelled.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await asyncio.wait_for(cancelled, 1.0)
    await asyncio.sleep(0)  # A cancelled Future's done callbacks run on the next loop turn.
    for iq_id in ("completed", "expired", "cancelled"):
      with self.subTest(iq_id=iq_id):
        assert_iq_released(self, self.client, iq_id)
        with self.assertRaisesRegex(XmppClientError, "already used"):
          self.send(_PEER_FULL, iq_id)

  async def test_missing_id_is_generated_and_stream_end_fails_open_request(self) -> None:
    iq = self.client.make_iq_get(ito=_PEER_FULL)
    del iq["id"]
    pending = self.track(iq, 10.0)
    iq_id = iq.xml.attrib["id"]
    self.assertTrue(iq_id)
    self.client.end_iq_stream()
    with self.assertRaises(IqStreamEnded):
      await pending
    assert_iq_released(self, self.client, iq_id)
    with self.assertRaises(IqStreamEnded):
      self.send(_PEER_FULL, "another")

  async def test_an_iq_that_bypasses_the_factory_fails_without_leaking_a_deadline(self) -> None:
    iq = Iq(self.client, stype="get", sto=JID(_PEER_FULL), sid="bypassed-factory")
    with self.assertRaisesRegex(XmppClientError, "bypassed the stream registry"):
      self.track(iq, 10.0)
    assert_iq_released(self, self.client, "bypassed-factory")
