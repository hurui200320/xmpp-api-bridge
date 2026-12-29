"""Unit tests for the publication-aware XEP-0198 handled gate and stream resumption (issue #16).

The gate semantics (docs/10-XMPP-Roadmap.md, Phase 0; docs/20-NATS-Producer.md, Unified Ingestion and
Publication Order) are exercised against the real slixmpp stack with the scripted fake server: the
enable round, the ``<r/>``/``<a/>`` exchange, the durable-prefix rule for publication-backed stanzas,
the internal-completion ordering, the inconsistent-acknowledgement close, rejection counting, and the
resumption flows with the stream-epoch mapping. The fake server records the client's acknowledgement
traffic, so the assertions see the exact cumulative acknowledgements the gate emitted.

The white-box seam reaches the wrapper's private slixmpp client for the gate plugin (AGENTS.md,
"Underscore means internal"); every counter assertion otherwise reads the wrapper's typed surface.
"""

import asyncio
import unittest
from collections import deque
from collections.abc import Callable, Coroutine
from typing import Any, cast

from pydantic import SecretStr
from slixmpp.xmlstream import StanzaBase

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.xmpp import (
  InboundStanzaToken,
  XmppClient,
  XmppConnectionError,
)
from xmpp_api_bridge.xmpp.stream_management import (
  PublicationAwareStreamManagement,
  stream_management_gate,
)
from xmpp_api_bridge.xmpp.stream_management_client import StreamManagementClientXMPP
from xmpp_api_bridge.xmpp.values import SessionInfo, StreamTransition

from .fake_xmpp_server import _SM_NAMESPACE, FakeXmppServer, _ScriptedPeer  # pyright: ignore[reportPrivateUsage]

# The gate's counter ceiling (XEP-0198 sequences are mod 2^32); mirrored here for the wraparound poke.
_MAX_SEQ = 2**32


class StreamManagementTestCase(unittest.IsolatedAsyncioTestCase):
  """Shared fixture: one fake server and one wrapper per test, torn down before the quiescence check."""

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._server: FakeXmppServer | None = None
    self.transitions: list[StreamTransition] = []

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    if self._server is not None:
      await self._server.close()
    await assert_quiescent(self)

  async def start_server(
    self,
    *,
    tls: str = "none",
    stream_management_resume: bool = True,
    resume_failed_after_first: bool = False,
    downgrade_second_session: bool = False,
    unauthenticated_after_first: bool = False,
    unauthenticated_second_session: bool = False,
    resume_answer_h: int | str | None = None,
    resume_omit_h: bool = False,
    resume_gate: bool = False,
    unsolicited_resumed_before_auth: bool = False,
    unsolicited_resumed_after_auth: bool = False,
    unsolicited_resumed_on_connection: int | None = None,
    unsolicited_enabled_before_auth: bool = False,
    unsolicited_enabled_after_auth: bool = False,
    hold_after_footer: bool = False,
    hold_after_stream_error: bool = False,
    drop_connection_on_resume: int = 0,
    drop_connection_on_enable: int = 0,
    pre_bind: Callable[[_ScriptedPeer], Coroutine[Any, Any, None]] | None = None,
    post_bind: Callable[[_ScriptedPeer], Coroutine[Any, Any, None]] | None = None,
    post_resume: Callable[[_ScriptedPeer], Coroutine[Any, Any, None]] | None = None,
  ) -> FakeXmppServer:
    server = FakeXmppServer(
      tls=tls,
      downgrade_second_session=downgrade_second_session,
      stream_management=True,
      stream_management_resume=stream_management_resume,
      resume_failed_after_first=resume_failed_after_first,
      unauthenticated_after_first=unauthenticated_after_first,
      unauthenticated_second_session=unauthenticated_second_session,
      resume_answer_h=resume_answer_h,
      resume_omit_h=resume_omit_h,
      resume_gate=resume_gate,
      unsolicited_resumed_before_auth=unsolicited_resumed_before_auth,
      unsolicited_resumed_after_auth=unsolicited_resumed_after_auth,
      unsolicited_resumed_on_connection=unsolicited_resumed_on_connection,
      unsolicited_enabled_before_auth=unsolicited_enabled_before_auth,
      unsolicited_enabled_after_auth=unsolicited_enabled_after_auth,
      hold_after_footer=hold_after_footer,
      hold_after_stream_error=hold_after_stream_error,
      drop_connection_on_resume=drop_connection_on_resume,
      drop_connection_on_enable=drop_connection_on_enable,
      pre_bind=pre_bind,
      post_bind=post_bind,
      post_resume=post_resume,
    )
    await server.start()
    self._server = server
    return server

  def client(
    self,
    server: FakeXmppServer,
    *,
    budgets: InboundXmlBudgets | None = None,
    tls_mode: TlsMode = TlsMode.DISABLED,
  ) -> XmppClient:
    self._client = XmppClient(
      XmppConfig(
        jid=f"probe@{server.domain}",
        password=SecretStr("secret-pw"),
        tls_mode=tls_mode,
        tls_ca_file=str(server.cert_path) if tls_mode is not TlsMode.DISABLED else None,
        host=server.host,
        port=server.port,
      ),
      inbound_budgets=budgets if budgets is not None else InboundXmlBudgets(),
      on_stream_transition=self.transitions.append,
    )
    return self._client

  def inner_client(self) -> StreamManagementClientXMPP:
    """White-box access to the live slixmpp client (AGENTS.md, "Underscore means internal")."""
    wrapper = self._client
    assert wrapper is not None
    inner = wrapper._client  # pyright: ignore[reportPrivateUsage]
    assert inner is not None
    # The wrapper's field is declared with the library's client type; the factory seam
    # (client.py, _build_client) always constructs the wrapper's subclass.
    return cast("StreamManagementClientXMPP", inner)

  def gate(self) -> PublicationAwareStreamManagement:
    """White-box access to the live gate plugin (AGENTS.md, "Underscore means internal")."""
    return stream_management_gate(self.inner_client())

  def scripted_server(self) -> FakeXmppServer:
    """The server a scripted phase runs against: the phase fires only after ``start_server`` set it."""
    server = self._server
    assert server is not None
    return server

  async def wait_until(
    self, predicate: Callable[[], bool], timeout_seconds: float = 5.0, message: str = "condition never held"
  ) -> None:
    """Poll an observation until it holds; a deadline miss fails the test deterministically."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while not predicate():
      if loop.time() >= deadline:
        self.fail(f"{message} within {timeout_seconds:g}s")
      await asyncio.sleep(0.005)

  async def wait_enabled(self) -> None:
    """Scripted-phase wait for the enable round: the phase runs inside the serving loop, so it waits
    on the event the loop sets after the ``<enabled/>`` wire answer (a counter poll would deadlock —
    the suspended loop is the counter's producer)."""
    server = self.scripted_server()
    await asyncio.wait_for(server.sm_enabled.wait(), 5.0)

  async def wait_for_acks(self, expected: list[int]) -> None:
    await self.wait_until(
      lambda: self.scripted_server().sm_client_acks == expected, message=f"the client acks never reached {expected}"
    )


class EnableAndAckTest(StreamManagementTestCase):
  """The enable round, both acknowledgement directions, and the drain's internal completion."""

  async def test_enable_negotiates_and_internal_completions_advance_the_prefix(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # The server requests an acknowledgement before anything counted has arrived: the durable
      # prefix is zero and the answer must say so.
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")
      # A server-sent ping get: the bridge's xep_0199 answers inside the stream, and the inbound IQ
      # is internally completed at the drain's end (30-NATS-RPC.md, IQ Handling).
      await peer.send("<iq id='srv-ping-1' type='get'><ping xmlns='urn:xmpp:ping'/></iq>")
      # The client's answer is the first stanza the server counts post-enable (the bind arrived
      # before the enable and a fresh stream starts both counters at zero); acknowledging it
      # exercises the stock outbound bookkeeping (the unacknowledged queue).
      server = self.scripted_server()
      await self.wait_until(lambda: server.sm_server_inbound >= 1, message="the client never answered the server ping")
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='1' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    session = await client.connect()
    await self.wait_for_acks([0, 1])
    # The client's ack of the server's ping answer drained the outbound queue; the library's queue
    # attribute is untyped (slixmpp 1.18), so the emptiness check goes through a pinned cast.
    gate = self.gate()
    unacked_queue = cast(
      "deque[tuple[int, StanzaBase]]",
      gate.unacked_queue,  # pyright: ignore[reportUnknownMemberType]
    )
    await self.wait_until(lambda: not unacked_queue, message="the outbound queue never drained")
    self.assertTrue(gate.enabled_in)
    self.assertTrue(gate.enabled_out)
    self.assertIsNotNone(gate.sm_id)
    self.assertEqual(gate.handled, 1)
    self.assertEqual(gate.pending_tokens(), ())
    # The connect's returned session carries the attempt's logical-stream epoch (issue #16).
    self.assertTrue(session.stream_epoch)

  async def test_padded_legal_ack_h_is_accepted(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # One outbound stanza (the client's ping answer) and a legal h padded with leading zeros
      # within the ten-digit raw bound: a conforming spelling of a legal value the validation must
      # still accept, because the bound only rejects spellings the stock int() cannot parse.
      await peer.send("<iq id='srv-ping-pad' type='get'><ping xmlns='urn:xmpp:ping'/></iq>")
      await self.wait_until(
        lambda: self.scripted_server().sm_server_inbound >= 1, message="the client's ping answer never arrived"
      )
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='0000000001' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: self.gate().last_ack == 1, message="the padded acknowledgement never drained the queue"
    )
    gate = self.gate()
    unacked_queue = cast(
      "deque[tuple[int, StanzaBase]]",
      gate.unacked_queue,  # pyright: ignore[reportUnknownMemberType]
    )
    self.assertEqual(gate.last_ack, 1)
    self.assertEqual(list(unacked_queue), [])
    await asyncio.sleep(0.05)
    self.assertEqual(self.transitions, [])
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class PublicationGateTest(StreamManagementTestCase):
  """The durable-prefix rule for publication-backed stanzas (issue #16 acceptance criterion 2)."""

  async def test_message_stays_unhandled_until_commit_then_emits_the_cumulative_ack(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")
      # The server asks for an acknowledgement while the message is still unpublished: the answer
      # must not claim it. The phase returns; the loop records the client's answer.
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_for_acks([0])
    tokens = self.gate().pending_tokens()
    self.assertEqual(len(tokens), 1)
    # No source stanza is reported handled before completion: the counter never moved.
    self.assertEqual(self.gate().handled, 0)
    self.assertTrue(client.mark_stanza_handled(tokens[0]))
    # Completion emits exactly the correct cumulative acknowledgement.
    await self.wait_for_acks([0, 1])
    self.assertEqual(self.gate().handled, 1)
    self.assertEqual(self.gate().pending_tokens(), ())

  async def test_out_of_order_completion_never_overtakes_the_blocked_prefix(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")
      # An internally completed IQ behind the blocked message: it may complete, but the cumulative
      # sequence cannot claim past the blocked head.
      await peer.send("<iq id='srv-ping-2' type='get'><ping xmlns='urn:xmpp:ping'/></iq>")
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>two</body></message>")
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_for_acks([0])
    tokens = self.gate().pending_tokens()
    self.assertEqual(len(tokens), 2)
    # The later message's completion cannot advance the prefix past the blocked head.
    self.assertTrue(client.mark_stanza_handled(tokens[1]))
    # Re-committing the same still-pending entry is idempotent and emits nothing further.
    self.assertTrue(client.mark_stanza_handled(tokens[1]))
    await asyncio.sleep(0.05)
    self.assertEqual(self.scripted_server().sm_client_acks, [0])
    self.assertEqual(self.gate().handled, 0)
    # Completing the blocked head releases the whole prefix in one cumulative acknowledgement.
    self.assertTrue(client.mark_stanza_handled(tokens[0]))
    await self.wait_for_acks([0, 3])
    self.assertEqual(self.gate().handled, 3)
    self.assertEqual(self.gate().pending_tokens(), ())

  async def test_presence_stays_pending_and_a_consumed_token_replies_false(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<presence from='peer@srv.unit.test/x' to='probe@srv.unit.test'/>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the presence entry never enqueued")
    token = self.gate().pending_tokens()[0]
    self.assertTrue(client.mark_stanza_handled(token))
    self.assertEqual(self.gate().handled, 1)
    await self.wait_for_acks([1])
    # The prefix advance claimed the entry: the consumed token replies False and emits nothing.
    self.assertFalse(client.mark_stanza_handled(token))
    await asyncio.sleep(0.05)
    self.assertEqual(self.scripted_server().sm_client_acks, [1])

  async def test_counter_wraps_mod_2_pow_32(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
    gate = self.gate()
    gate.handled = _MAX_SEQ - 1
    token = gate.pending_tokens()[0]
    self.assertTrue(client.mark_stanza_handled(token))
    self.assertEqual(gate.handled, 0)
    await self.wait_for_acks([0])

  async def test_commit_does_not_acknowledge_while_the_stream_is_not_negotiated(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
    gate = self.gate()
    # Between a transport loss and the next establishment the inbound direction is disabled while
    # the gate still holds the dead stream's entries: a commit may complete one, but the dead
    # stream's cumulative acknowledgement must never reach a replacement transport (send_ack's
    # guard, stream_management.py).
    gate.enabled_in = False
    token = gate.pending_tokens()[0]
    self.assertTrue(client.mark_stanza_handled(token))
    self.assertEqual(gate.handled, 1)
    await asyncio.sleep(0.05)
    self.assertEqual(server.sm_client_acks, [])


class InconsistentAckTest(StreamManagementTestCase):
  """Inconsistent server input closes the stream instead of corrupting the counters (issue #16)."""

  async def test_server_ack_beyond_the_outbound_state_closes_with_policy_violation(self) -> None:
    first_session_peer: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      first_session_peer.append(peer)
      await self.wait_enabled()
      # The server acknowledges seven stanzas the client never sent (nothing is tracked yet).
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='7' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    # The condemned stream closed with the raw stream error, and the recovery re-established a
    # fresh stream (the resumption state was discarded with the close).
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the inconsistent acknowledgement never produced the close-and-recover pair",
    )
    self.assertIn(b"<policy-violation", bytes(first_session_peer[0].raw_received))
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never re-enabled SM")
    self.assertEqual(server.sm_enable_count, 2)
    # The gate of the replacement stream is clean: no entry migrated, the counter restarted.
    self.assertEqual(self.gate().handled, 0)
    self.assertEqual(self.gate().pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_ack_without_h_closes_instead_of_being_swallowed(self) -> None:
    first_session_peer: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      first_session_peer.append(peer)
      await self.wait_enabled()
      # An acknowledgement element without any h value: the validation reads the raw attribute
      # because the library's get_h returns None (or raises) inside the stream handler, where
      # slixmpp swallows the failure into a no-op stanza exception (stream_management.py).
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the h-less acknowledgement never produced the close-and-recover pair",
      )
    self.assertIn(b"<policy-violation", bytes(first_session_peer[0].raw_received))
    self.assertTrue(any("no h value" in line for line in logs.output))
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_oversized_numeric_ack_h_closes_instead_of_hitting_the_int_limit(self) -> None:
    first_session_peer: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      first_session_peer.append(peer)
      await self.wait_enabled()
      # A digit string past the interpreter's integer-string limit: a plain int() raises inside the
      # stream handler, where slixmpp's Callback.prerun runs outside the recv_stanza guard, so the
      # exception escapes data_received into the transport; the raw-spelling bound closes the
      # stream instead.
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='{'9' * 4301}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the oversized acknowledgement never produced the close-and-recover pair",
      )
    self.assertIn(b"<policy-violation", bytes(first_session_peer[0].raw_received))
    self.assertTrue(any("out-of-range h value" in line for line in logs.output))
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_zero_padded_ack_h_closes_instead_of_hitting_the_int_limit(self) -> None:
    first_session_peer: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      first_session_peer.append(peer)
      await self.wait_enabled()
      # A zero-padded h whose significant digits fit a legal sequence: the significant-digit view
      # of the bound would accept it, but the stock get_h parses the raw attribute and the
      # interpreter's conversion limit counts leading zeros too — the ValueError escapes
      # data_received into the transport (verified). The raw-spelling bound closes the stream.
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='{'0' * 4301}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the zero-padded acknowledgement never produced the close-and-recover pair",
      )
    self.assertIn(b"<policy-violation", bytes(first_session_peer[0].raw_received))
    self.assertTrue(any("out-of-range h value" in line for line in logs.output))
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_backward_ack_h_closes_instead_of_aliasing_forward(self) -> None:
    first_session_peer: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      first_session_peer.append(peer)
      await self.wait_enabled()
      # A server ping gives the client one tracked outbound stanza; the legal ack claims it, then a
      # backward h re-claims it: through the modular arithmetic the backward move is the same
      # impossibility as a forward claim past the outstanding queue. The phase never touches the
      # reader (the serving loop owns it); it waits for the loop to record the client's answer.
      await peer.send("<iq id='srv-ping-bw' type='get'><ping xmlns='urn:xmpp:ping'/></iq>")
      await self.wait_until(
        lambda: self.scripted_server().sm_server_inbound >= 1, message="the client's ping answer never arrived"
      )
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='1' />")
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='0' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the backward acknowledgement never produced the close-and-recover pair",
      )
    self.assertIn(b"<policy-violation", bytes(first_session_peer[0].raw_received))
    self.assertTrue(any("outstanding stanzas" in line for line in logs.output))
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class StaleCounterRecoveryTest(StreamManagementTestCase):
  """A fresh <enable> restarts the SM session state (verified: a stale last_ack closed every recovery)."""

  async def test_recovery_after_a_condemned_close_restarts_the_counters(self) -> None:
    inject = asyncio.Event()

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # The server acknowledges the client's pings only on the client's <r/> (the outbound window),
      # so the client's last_ack is nonzero when the inconsistent acknowledgement lands.
      await inject.wait()
      await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='100' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    for _ in range(10):
      await client.ping(timeout_seconds=2.0)
    await self.wait_until(lambda: self.gate().last_ack >= 5, message="the server never acknowledged the client's pings")
    inject.set()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the inconsistent acknowledgement never produced the close-and-recover pair",
    )
    # The replacement stream's SM session restarted with the <enable>: the dead session's
    # last_ack/seq are gone, so its first server acknowledgement is read against a zero base
    # instead of closing the stream as a backward sequence.
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never re-enabled SM")
    self.assertEqual(self.gate().last_ack, 0)
    self.assertEqual(self.gate().seq, 0)
    self.assertEqual(self.gate().handled, 0)
    self.assertEqual(self.gate().pending_tokens(), ())
    # The recovered stream survives a full acknowledgement window (the stale-counter bug closed it
    # at the first <r/> round and looped the recovery forever).
    for _ in range(6):
      rtt = await client.ping(timeout_seconds=2.0)
      self.assertGreaterEqual(rtt, 0.0)
    await asyncio.sleep(0.1)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH],
    )
    self.assertTrue(client.is_connected)


class CondemnedDrainResidueTest(StreamManagementTestCase):
  """A drain that closes the stream leaves no counted residue on the replacement stream (verified:
  the stale entry's acknowledgement reached the wire before SASL authentication)."""

  async def test_condemned_drain_leaves_no_acknowledgement_before_authentication(self) -> None:
    release = asyncio.Event()

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      await release.wait()
      # One transport chunk: a complete ping (internally settled) followed by an unterminated
      # over-allowance stanza. The fatal close latches the stream, so the drain seam never
      # completes the ping's entry and it must not leak onto the replacement stream.
      await peer.send(
        "<iq id='p1' type='get'><ping xmlns='urn:xmpp:ping'/></iq>"
        f"<message to='probe@srv.unit.test' type='chat'><body>{'x' * 2000}"
      )

    server = await self.start_server(post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=500))
    await client.connect()
    release.set()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the allowance close never produced the close-and-recover pair",
    )
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    # The replacement stream authenticated without any stream-management acknowledgement: the dead
    # drain's entry stayed on the dead stream (the stock write put <a h='1'/> before <auth>).
    pre_auth = server.pre_auth_client_bytes
    assert pre_auth is not None
    self.assertNotIn(b"<a xmlns", pre_auth)
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class CondemnedStreamCommitTest(StreamManagementTestCase):
  """A commit landing inside a condemned stream's close window is a typed no-op (issue #16)."""

  async def test_commit_after_the_stream_error_writes_no_acknowledgement(self) -> None:
    peers: list[_ScriptedPeer] = []
    window_open = asyncio.Event()
    token_box: list[InboundStanzaToken] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      peers.append(peer)
      await self.wait_enabled()
      await peer.send(
        "<message from='peer@srv.unit.test/x' to='probe@srv.unit.test' type='chat'><body>one</body></message>"
      )
      await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
      token_box.append(self.gate().pending_tokens()[0])
      # One transport chunk: the unterminated over-allowance stanza triggers the fatal close, whose
      # latch ends the drain before the gate's seam runs.
      await peer.send(f"<message from='peer@srv.unit.test/x' to='probe@srv.unit.test' type='chat'><body>{'x' * 2000}")
      await self.wait_until(lambda: self.inner_client().stream_close_latched, message="the fatal close never latched")
      window_open.set()

    server = await self.start_server(post_bind=scripted, hold_after_footer=True)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=500))
    await client.connect()
    await asyncio.wait_for(window_open.wait(), 5.0)
    # Inside the close window the transport is still up and the latch is set: the commit is a typed
    # no-op, because nothing may follow the stream error on the wire (docs/20).
    self.assertFalse(client.mark_stanza_handled(token_box[0]))
    await self.wait_until(
      lambda: b"</stream:stream>" in bytes(peers[0].raw_received),
      message="the client never wrote its stream footer",
    )
    await asyncio.sleep(0.3)  # a window in which an unsuppressed write would have reached the wire
    raw = bytes(peers[0].raw_received)
    error_at = raw.find(b"<stream:error")
    self.assertGreaterEqual(error_at, 0)
    self.assertEqual(raw.find(b"<a xmlns", error_at), -1)
    # The close still converges on a healthy replacement stream.
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the allowance close never produced the close-and-recover pair",
      timeout_seconds=10.0,
    )
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class CondemnedStreamResumptionTest(StreamManagementTestCase):
  """A condemned stream never resumes: the stock framing close's latch discards the state
  (docs/20, Inbound XML Admission: a condemned stream does not attempt resumption; verified: the
  recovery after a parse-error close re-enables a fresh stream and never sends a ``<resume>``)."""

  async def test_parse_error_close_discards_resumption_and_recovers_fresh(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # One transport chunk: a complete inbound ping (internally settled at a healthy drain's end)
      # followed by malformed framing. The stock ParseError close latches the stream without a
      # wrapper close of its own; the client subclass observes the latch in data_received and
      # discards the resumption state with it, so the recovery re-enables a fresh stream instead of
      # resuming a session the server destroyed together with the stream error.
      await peer.send(
        "<iq id='p1' type='get'><ping xmlns='urn:xmpp:ping'/></iq>"
        "<message type='chat'><body>&undefined;</body></message>"
      )

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the parse-error close never converged on a fresh stream",
    )
    # The condemned stream never resumed, and the suppressed ping entry left no residue: the
    # replacement stream's establishment reset the gate with the entry unresolved.
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    self.assertEqual(self.gate().handled, 0)
    self.assertEqual(self.gate().pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class ResumedPeerAckTest(StreamManagementTestCase):
  """The <resumed> h is validated before the stock handler resends or reports (verified)."""

  async def test_inconsistent_resumed_h_closes_without_reporting_a_resumed_session(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # The recovery's <resume> is answered with an h claiming far more outstanding stanzas than
      # the client tracks; a resumed answer carries the logical stream's server-side count, so an
      # inflated value is exactly the inconsistent shape the close must cover.
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_answer_h=999)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [
          ConnectionState.DISCONNECTED,
          ConnectionState.DISCONNECTED,
          ConnectionState.RECONNECTED_FRESH,
        ]
      ),
      message="the inconsistent resumed acknowledgement never converged on a fresh stream",
    )
    # The transport loss reports its own DISCONNECTED; the resumed stream's close is the second one.
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    # The condemned resumed stream was never reported as a session, and the refusal discarded the
    # resumption identity so the recovery re-enabled SM on a fresh stream.
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_malformed_resumed_h_closes_instead_of_wedging_the_handshake(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # A non-integer h: the library's get_h raises inside the handler where slixmpp swallows it,
      # which left the resumed handshake permanently unresolved and looped the recovery.
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_answer_h="x")
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [
          ConnectionState.DISCONNECTED,
          ConnectionState.DISCONNECTED,
          ConnectionState.RECONNECTED_FRESH,
        ]
      ),
      message="the malformed resumed acknowledgement never converged on a fresh stream",
    )
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    self.assertEqual(len(server.sm_resume_requests), 1)
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_out_of_range_resumed_h_closes_instead_of_aliasing_zero(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_answer_h=_MAX_SEQ)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the out-of-range resumed acknowledgement never converged on a fresh stream",
      )
    # h is a 0..2^32-1 sequence: 2^32 itself is unusable input, not a modular zero, and the stock
    # bookkeeping would have silently accepted it as an empty acknowledgement (verified).
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    self.assertTrue(any("out-of-range h value" in line for line in logs.output))
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_non_canonical_resumed_h_closes_instead_of_int_parsing_it(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_answer_h="1_0")
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the non-canonical resumed acknowledgement never converged on a fresh stream",
      )
    # A bare int() would parse "1_0" as 10; the raw-attribute check rejects it as the same class of
    # unusable bookkeeping instead of letting the modular arithmetic interpret it.
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    self.assertTrue(any("non-integer h value" in line for line in logs.output))
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_resumed_without_h_closes_instead_of_wedging_the_handshake(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_omit_h=True)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the h-less resumed acknowledgement never converged on a fresh stream",
      )
    # A missing h is the same class of unusable input as a malformed one: the library's get_h would
    # return None inside the handler where slixmpp swallows the failure and the handshake waiter
    # resolves without session_resumed (verified); the raw-attribute check closes the stream.
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    self.assertTrue(any("no h value" in line for line in logs.output))
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_oversized_resumed_h_closes_instead_of_hitting_the_int_limit(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_answer_h="9" * 4301)
    client = self.client(server)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs:
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the oversized resumed acknowledgement never converged on a fresh stream",
      )
    # A digit string past the interpreter's integer-string limit would make a plain int() raise
    # inside the handler, wedging the recovery exactly like the malformed h above; the
    # decimal-length bound closes the stream with the same policy-violation close.
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    self.assertTrue(any("out-of-range h value" in line for line in logs.output))
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_zero_padded_resumed_h_closes_instead_of_livelooping_the_recovery(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # One tracked outbound stanza (the client's ping answer) and a zero-padded h whose
      # significant digits fit the outstanding-queue check: only the raw-spelling bound can reject
      # it. Uncaught, the ValueError killed data_received on every retry and looped the recovery
      # forever (verified); the bound closes the stream, the close discards the resumption state,
      # and the recovery converges on a fresh stream.
      await peer.send("<iq id='srv-ping-zp' type='get'><ping xmlns='urn:xmpp:ping'/></iq>")
      await self.wait_until(
        lambda: self.scripted_server().sm_server_inbound >= 1, message="the client's ping answer never arrived"
      )
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, resume_answer_h="0" * 4301 + "1")
    client = self.client(server)
    await client.connect()
    with (
      self.assertNoLogs("asyncio", level="ERROR"),
      self.assertNoLogs("slixmpp.xmlstream.stanzabase", level="ERROR"),
      self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as logs,
    ):
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
        ),
        message="the zero-padded resumed acknowledgement never converged on a fresh stream",
        timeout_seconds=15.0,
      )
    self.assertIn("policy-violation", self.transitions[1].reason or "")
    self.assertTrue(any("out-of-range h value" in line for line in logs.output))
    # The close discarded the resumption state, so the recovery re-enabled a fresh stream instead
    # of resuming into the same rejection (which would have looped by construction).
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class RejectionCountingTest(StreamManagementTestCase):
  """A rejected stanza counts as handled once its reply settled (docs/20, Inbound XML Admission)."""

  async def test_rejected_message_counts_after_the_reply(self) -> None:
    peers: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      peers.append(peer)
      await self.wait_enabled()
      # Far beyond the test's 200-byte budget: the admission layer replies resource-constraint and
      # the vetoed element must still count as handled at the drain's end. The poll keeps the
      # acknowledgement request in its own drain, so the recorded acks are deterministic.
      await peer.send(
        f"<message from='peer@srv.unit.test/x' to='probe@srv.unit.test' type='chat'><body>{'x' * 500}</body></message>"
      )
      await self.wait_until(lambda: self.gate().handled >= 1, message="the rejected stanza was never counted")
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=200))
    await client.connect()
    await self.wait_for_acks([1, 1])
    self.assertEqual(self.gate().handled, 1)
    self.assertEqual(self.gate().pending_tokens(), ())
    # The cumulative acknowledgement is queued behind the rejection reply it settles: the reply's
    # bytes precede the acknowledgement's on the wire (the stock raw write reversed the order, and
    # a crash between the two writes then lost the reply of a stanza the server stops resending).
    raw = bytes(peers[0].raw_received)
    reply_at = raw.find(b"resource-constraint")
    ack_at = raw.find(b"<a xmlns")
    self.assertGreaterEqual(reply_at, 0)
    self.assertLess(reply_at, ack_at)


class ResumptionTest(StreamManagementTestCase):
  """Resumption keeps the epoch and drops old pending work; a failed resume allocates a fresh one."""

  async def _connect_and_lose_stream(
    self, *, resume_failed_after_first: bool = False
  ) -> tuple[FakeXmppServer, XmppClient, SessionInfo, InboundStanzaToken]:
    """Connect, receive one blocked message, and lose the transport; return the scenario's facts.

    The first establishment's facts come from ``connect``'s return value (the wrapper reports the
    first establishment through the return, never through the transition callback); the blocked
    message's token is the pending work the stream loses.
    """
    pending_token: list[InboundStanzaToken] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")
      await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
      pending_token.append(self.gate().pending_tokens()[0])
      # Abrupt transport loss with the message still unpublished (the blocked-work class).
      peer.writer.close()

    server = await self.start_server(resume_failed_after_first=resume_failed_after_first, post_bind=scripted)
    client = self.client(server)
    session = await client.connect()
    await self.wait_until(lambda: len(pending_token) == 1, message="the scenario never captured the pending token")
    return server, client, session, pending_token[0]

  async def test_resume_retains_epoch_and_reports_the_true_durable_prefix(self) -> None:
    server, client, session, token = await self._connect_and_lose_stream()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions] == [ConnectionState.DISCONNECTED, ConnectionState.RESUMED]
      ),
      message="the recovery never resumed the stream",
    )
    resumed = self.transitions[1]
    assert resumed.session is not None
    # Successful resumption retains the logical stream's epoch and its bound identity.
    self.assertEqual(resumed.session.stream_epoch, session.stream_epoch)
    self.assertEqual(resumed.session.bound_jid, session.bound_jid)
    # The resume request reported the true durable prefix: the blocked message stays unacknowledged.
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertIn('h="0"', server.sm_resume_requests[0])
    # The pre-loss pending work was not migrated into the resumed stream's queue.
    self.assertEqual(self.gate().pending_tokens(), ())
    self.assertEqual(self.gate().handled, 0)
    # The same token no longer resolves: its stream ended at the transport loss.
    self.assertFalse(client.mark_stanza_handled(token))
    self.assertEqual(server.sm_client_acks, [])
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_failed_resume_allocates_a_fresh_epoch_with_clean_old_stream_state(self) -> None:
    server, client, session, token = await self._connect_and_lose_stream(resume_failed_after_first=True)
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the failed resumption never re-established a fresh stream",
    )
    fresh = self.transitions[1]
    assert fresh.session is not None
    self.assertNotEqual(fresh.session.stream_epoch, session.stream_epoch)
    # The failed resume consumed the old SM session: a new enable answered with a new identity.
    # The transition can win the race against the server's counter (its increment follows the
    # wire answer the client just processed), so the count is polled, not asserted — and the
    # identity poll must follow the same rule: the counter increments on the server's wire write,
    # while the client's ``_handle_enabled`` sets ``sm_id`` only when the element is processed, so
    # an immediate read raced the wire and returned None (verified flake).
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh stream never recorded its SM id")
    self.assertNotIn(self.gate().sm_id, server.sm_resume_requests[0])
    self.assertEqual(self.gate().handled, 0)
    self.assertEqual(self.gate().pending_tokens(), ())
    # The old stream's token is a typed no-op that never advances the replacement.
    self.assertFalse(client.mark_stanza_handled(token))
    await asyncio.sleep(0.05)
    self.assertEqual(server.sm_client_acks, [])
    self.assertEqual(self.gate().handled, 0)
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_resumed_stream_without_transport_tls_is_refused(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(
      tls="starttls",
      downgrade_second_session=True,
      post_bind=scripted,
    )
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    await client.connect()
    # The recovery lands on the plaintext, unauthenticated second session; the plugin's pre-resume
    # guard withholds the resume round there (stream_management_rounds.py): the resumption identity and
    # the unacknowledged-queue resend never cross the downgraded transport, the state is discarded
    # with the stream-error close, and the recovery converges on the next, valid session, which
    # re-enables stream management and is reported as a fresh stream.
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the refused resumption never converged on a fresh stream",
      timeout_seconds=10.0,
    )
    # The withheld resume: the downgraded plaintext session never received a <resume> request.
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the converged stream never re-enabled SM")
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_resumed_stream_without_authentication_is_refused(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(
      tls="starttls",
      unauthenticated_second_session=True,
      post_bind=scripted,
    )
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    await client.connect()
    # The recovery's second transport never authenticated (no mechanisms were advertised on it): the
    # pre-resume guard withholds the resume round exactly like the transport-TLS refusal and ends the
    # stream with the condemned-stream close, so the unauthenticated transport never receives the
    # resumption token and never reaches a fresh enable; the retry converges on the next, valid
    # session instead of re-resuming into the same refusal.
    await self.wait_until(
      lambda: bool(self.transitions) and self.transitions[-1].state is ConnectionState.RECONNECTED_FRESH,
      message="the refused resumption never converged on a fresh stream",
      timeout_seconds=10.0,
    )
    # The withheld resume: the unauthenticated transport never received a <resume> request.
    self.assertEqual(server.sm_resume_requests, [])
    self.assertEqual(self.transitions[0].state, ConnectionState.DISCONNECTED)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    converged = self.transitions[-1]
    assert converged.session is not None
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class ResumptionWindowCommitTest(StreamManagementTestCase):
  """A commit landing inside the resumption window cannot desync the sequence (issue #16).

  The ``<resume>`` request's h is fixed when the stock feature handler builds the stanza; a
  publication completion that lands after the request reached the wire still advances the counter,
  and the server redelivers exactly the stanzas past that h. The ``<resumed>`` answer therefore
  resyncs the counter to the request's h (stream_management.py), so the redelivered copy re-earns
  the count instead of the stale credit pre-acking stanzas the server has not sent yet.
  """

  async def test_commit_during_the_resume_round_is_resynced_to_the_sent_h(self) -> None:
    pending: list[InboundStanzaToken] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")
      await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
      pending.append(self.gate().pending_tokens()[0])
      # Abrupt transport loss with the stanza unpublished; the recovery's resume round is where the
      # window opens (the fake server holds the <resumed/> answer until the test releases it).
      peer.writer.close()

    async def post_resume(peer: _ScriptedPeer) -> None:
      # The server resends everything after the h of the <resume> (XEP-0198): the committed stanza
      # is among them, because its h was reported before the late commit landed.
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")

    server = await self.start_server(post_bind=scripted, resume_gate=True, post_resume=post_resume)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(pending) == 1, message="the scenario never captured the pending token")
    # The recovery's <resume> is on the wire and the server holds its answer: the publication path
    # completes in this window and commits the stanza (the counter may advance; the dead transport
    # answers no acknowledgement, send_ack's negotiation guard).
    await asyncio.wait_for(server.resume_read.wait(), 5.0)
    self.assertIn('h="0"', server.sm_resume_requests[0])
    self.assertTrue(client.mark_stanza_handled(pending[0]))
    self.assertEqual(self.gate().handled, 1)
    server.release_resume.set()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions] == [ConnectionState.DISCONNECTED, ConnectionState.RESUMED]
      ),
      message="the recovery never resumed the stream",
    )
    # The counter was resynced to the h the <resume> reported: the redelivered stanza's fresh entry
    # re-earns the count, so the sequence can never claim a stanza the server has not sent. (The
    # redelivery itself may already have arrived by the time the test polls: only the counter is
    # asserted here, the entry's own assertions follow its wait below.)
    self.assertEqual(self.gate().handled, 0)
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the stanza was never redelivered")
    redelivered = self.gate().pending_tokens()[0]
    self.assertNotEqual(redelivered.sequence, pending[0].sequence)
    # The pre-window token no longer resolves: its entry was dropped with the resumption's gate reset.
    self.assertFalse(client.mark_stanza_handled(pending[0]))
    self.assertTrue(client.mark_stanza_handled(redelivered))
    self.assertEqual(self.gate().handled, 1)
    await self.wait_for_acks([1])


class DisconnectedCommitTest(StreamManagementTestCase):
  """A commit after the wrapper tore down or replaced its client resolves without effect (issue #16)."""

  async def test_commit_after_disconnect_is_a_typed_no_op(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
    token = self.gate().pending_tokens()[0]
    await client.disconnect()
    self.assertFalse(client.mark_stanza_handled(token))

  async def test_commit_from_a_replaced_client_is_a_typed_no_op(self) -> None:
    # Every wrapper connect builds a fresh slixmpp client and gate whose sequences restart at zero,
    # so a token of the previous client carries the same sequence number as the new gate's first
    # counted stanza. The token's gate identity is the only defense against aliasing: without it a
    # late commit would mark an unpublished stanza of the replacement stream as handled and the
    # server would never redeliver it (docs/10-XMPP-Roadmap.md, Phase 0).
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections == 1:
        await self.wait_enabled()
        await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")
        return
      # The second session waits for its own enable round: the shared enable event was already
      # consumed by the first session, and the enable count only grows after the wire answer.
      await self.wait_until(
        lambda: self.scripted_server().sm_enable_count >= 2,
        message="the second session never enabled stream management",
      )
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>two</body></message>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
    stale_token = self.gate().pending_tokens()[0]
    await client.disconnect()
    await client.connect()
    await self.wait_until(
      lambda: len(self.gate().pending_tokens()) == 1,
      message="the replacement client's message entry never enqueued",
    )
    fresh_token = self.gate().pending_tokens()[0]
    # The aliasing precondition holds: both gates issued sequence zero for their first stanza.
    self.assertEqual(fresh_token.sequence, stale_token.sequence)
    self.assertNotEqual(fresh_token.gate_id, stale_token.gate_id)
    # The stale commit is refused before the sequence lookup and never touches the live counter.
    self.assertFalse(client.mark_stanza_handled(stale_token))
    self.assertEqual(self.gate().handled, 0)
    self.assertEqual(len(self.gate().pending_tokens()), 1)
    # The replacement gate's own token resolves normally.
    self.assertTrue(client.mark_stanza_handled(fresh_token))
    self.assertEqual(self.gate().handled, 1)


class UnsolicitedResumedTest(StreamManagementTestCase):
  """An unsolicited <resumed/> is unusable input in every window and closes the stream (issue #16).

  The resumed handler is registered unconditionally (module docstring), so a server can send a
  ``<resumed/>`` that no ``<resume>`` requested. The gate closes the stream on it wherever it
  arrives: on a negotiated stream the stock path would reset the gate's pending entries and report
  a second resumed session, and in a negotiation window it would mark stream management negotiated
  without an enable round — the bridge then counts inbound stanzas the server does not track while
  ``<enable>`` is never sent (verified on an authenticated TLS transport, where the establishment
  guards pass and cannot catch it). The post-SASL injection (``unsolicited_resumed_after_auth``)
  drives exactly that shape; the pre-SASL scenarios additionally pin that the close does not
  depend on the transport or authentication state at all.
  """

  async def test_unsolicited_resumed_on_a_plaintext_transport_is_refused(self) -> None:
    server = await self.start_server(tls="none", unsolicited_resumed_before_auth=True)
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    with self.assertRaises(XmppConnectionError) as caught:
      await client.connect(timeout_seconds=5.0)
    # The close is the gate's unusable-input rule (stream_management.py, _handle_resumed), not an
    # establishment-guard verdict: it runs wherever the element arrives, and the close latches the
    # negotiation off (admission_client.py, _handle_stream_features), so the attempt fails as a stream
    # that closed before a session was established instead of racing a SASL-layer verdict.
    self.assertIn("stream closed before a session was established", str(caught.exception))
    self.assertEqual(server.connections, 1)
    self.assertEqual(server.sm_enable_count, 0)
    self.assertFalse(client.is_connected)

  async def test_unsolicited_resumed_without_authentication_is_refused(self) -> None:
    server = await self.start_server(tls="starttls", unsolicited_resumed_before_auth=True)
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    with self.assertRaises(XmppConnectionError):
      await client.connect(timeout_seconds=5.0)
    self.assertFalse(client.is_connected)

  async def test_unsolicited_resumed_after_authentication_is_refused(self) -> None:
    server = await self.start_server(tls="starttls", unsolicited_resumed_after_auth=True)
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    with self.assertRaises(XmppConnectionError):
      await client.connect(timeout_seconds=5.0)
    # The authenticated negotiation window is the shape the establishment guards cannot catch
    # (both guards pass there): the gate's close is what keeps the stream from entering the
    # phantom state — stream management never negotiates without an enable round, the bridge
    # counts nothing the server does not track, and no acknowledgement follows onto the wire.
    self.assertEqual(server.connections, 1)
    self.assertEqual(server.sm_enable_count, 0)
    self.assertEqual(server.sm_client_acks, [])
    self.assertFalse(client.is_connected)

  async def test_the_resume_snapshot_dies_with_its_stream(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    gate = self.gate()
    # A resume round that lost its transport before its answer leaves the snapshot behind
    # (stream_management_rounds.py, _run_resume_round); the stock disconnected hook owns its
    # invalidation, so a later negotiation window's unsolicited <resumed/> cannot read it as an
    # outstanding request (stream_management.py, _handle_resumed). The hook runs through the same
    # handler registration the library uses for a real transport loss; a live round's snapshot is
    # exercised end to end by the resumption-window scenarios instead.
    gate._resume_sent_h = 0  # pyright: ignore[reportPrivateUsage] — white-box gate state
    gate.disconnected(object())
    self.assertIsNone(gate._resume_sent_h)  # pyright: ignore[reportPrivateUsage] — white-box gate state
    await client.disconnect()

  async def test_a_mid_round_lost_resume_round_cannot_vouch_for_a_later_window(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # Abrupt transport loss with the SM session alive: the recovery's resume round is the one that
      # loses its transport mid-round (drop_connection_on_resume), so the retry's negotiation window
      # is where the unsolicited element lands.
      peer.writer.close()

    server = await self.start_server(
      post_bind=scripted,
      drop_connection_on_resume=1,
      unsolicited_resumed_on_connection=3,
    )
    client = self.client(server)
    await client.connect()
    # The first recovery's resume round lost its transport (connection 2); the retry's negotiation
    # window (connection 3) carries an unsolicited <resumed/> that no round requested. The lost
    # round's outstanding-request snapshot died with its stream (stream_management.py, the
    # disconnected hook), so the element is refused instead of being vouched for by the stale
    # snapshot — accepting it would report a resumed session for a stream that never resumed.
    with self.assertNoLogs("slixmpp.xmlstream.stanzabase", level="ERROR"), self.assertNoLogs("asyncio", level="ERROR"):
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [
            ConnectionState.DISCONNECTED,
            ConnectionState.DISCONNECTED,
            ConnectionState.DISCONNECTED,
            ConnectionState.RECONNECTED_FRESH,
          ]
        ),
        message="the stale snapshot never refused the unsolicited answer",
        timeout_seconds=15.0,
      )
    self.assertIn("policy-violation", self.transitions[2].reason or "")
    self.assertEqual(len(server.sm_resume_requests), 1)
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_unsolicited_resumed_on_an_established_stream_closes_with_policy_violation(self) -> None:
    first_peer: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      first_peer.append(peer)
      await self.wait_enabled()
      # No <resume/> was ever sent on this negotiated stream: XEP-0198 defines <resumed/> only as
      # the answer to a request, and the stock handler would reset the gate's pending entries and
      # report a second resumed session, so the gate ends the stream instead (stream_management.py,
      # _handle_resumed). The establishment guards (client.py) cannot catch this variant: the
      # transport is already encrypted and authenticated.
      await peer.send(f"<resumed xmlns='{_SM_NAMESPACE}' h='0' />")

    server = await self.start_server(post_bind=scripted, hold_after_stream_error=True)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the unsolicited resumed never produced the close-and-recover pair",
      timeout_seconds=10.0,
    )
    self.assertIn("policy-violation", self.transitions[0].reason or "")
    self.assertFalse(any(transition.state is ConnectionState.RESUMED for transition in self.transitions))
    # Nothing followed the stream error on the wire, and the close discards the resumption state:
    # the recovery re-enabled a fresh stream instead of resuming the destroyed session.
    await asyncio.sleep(0.3)
    self.assertNotIn(b"<a xmlns", bytes(first_peer[0].raw_received))
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class TransportlessPrefixAdvanceTest(StreamManagementTestCase):
  """A durable-prefix move without a transport writes nothing and raises nothing (issue #16)."""

  async def test_commit_with_no_transport_emits_no_acknowledgement(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
    # The (enabled_in, no-transport) state is unreachable through the library: connection_lost
    # clears the transport and disables the counted directions in the same synchronous callback
    # (xmlstream.py). The test constructs it to pin send_ack's stock-mirror guard (module
    # docstring): a prefix move without a transport writes nothing and raises nothing.
    transport = self.inner_client().transport
    self.inner_client().transport = None
    token = self.gate().pending_tokens()[0]
    self.assertTrue(client.mark_stanza_handled(token))
    self.assertEqual(self.gate().handled, 1)
    await asyncio.sleep(0.05)
    self.assertEqual(server.sm_client_acks, [])
    # Restored so the teardown's disconnect follows the normal transport-backed path.
    self.inner_client().transport = transport


class ServerStreamErrorTest(StreamManagementTestCase):
  """A peer-sent <stream:error> is a condemned stream: no resumption attempt (issue #16)."""

  async def test_server_stream_error_discards_resumption_and_recovers_fresh(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # A server-initiated stream error (for example <conflict/> on a concurrent login) followed by
      # the stream footer: the server destroys the SM session together with the stream (XEP-0198),
      # so the recovery must re-enable a fresh stream instead of resuming the dead session (the
      # gate's own stream_error handler, module docstring).
      await peer.send(
        "<stream:error><conflict xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error></stream:stream>"
      )

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the server's stream error never converged on a fresh stream",
    )
    # No resumption attempt for the destroyed session: the gate saw the peer's stream error.
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class PeerStreamErrorAckTest(StreamManagementTestCase):
  """Nothing may follow a peer-sent <stream:error> on the wire (issue #16 review fixes).

  The gate's condemnation flag (stream_management.py, ``_condemned``) covers the peer's stream error
  the same way as the wrapper's own closes: the drain that carried the error completes nothing, a
  commit inside the window is a typed no-op, and no acknowledgement is written. slixmpp keeps the
  stream open after a peer stream error, so the scenarios hold the connection open after the error
  (the fake server's ``hold_after_stream_error``) — a leaked write would reach the wire and land in
  the peer's recorded bytes (verified before the fix).
  """

  async def test_the_condemned_drain_completes_nothing_and_writes_no_acknowledgement(self) -> None:
    peers: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      peers.append(peer)
      await self.wait_enabled()
      # One transport chunk: the ping is internally settled at the drain's end, and the stream error
      # condemns the stream inside the same drain — the drain seam must not complete its entry.
      await peer.send(
        "<iq id='p1' type='get'><ping xmlns='urn:xmpp:ping'/></iq>"
        "<stream:error><conflict xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error>"
      )

    server = await self.start_server(post_bind=scripted, hold_after_stream_error=True)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      # enabled_in guards the pre-negotiation state, where sm_id is None for the wrong reason.
      lambda: self.gate().enabled_in and self.gate().sm_id is None,
      message="the peer's stream error never discarded the resumption state",
    )
    # A window in which an unsuppressed drain-seam write would have reached the wire (the hold keeps
    # the transport open; slixmpp does not close a stream on a peer stream error on its own).
    await asyncio.sleep(0.5)
    self.assertNotIn(b"<a xmlns", bytes(peers[0].raw_received))
    # The condemned stream never resumes; the recovery lands on a fresh stream that works.
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the condemned stream never converged on a fresh stream",
      timeout_seconds=10.0,
    )
    self.assertEqual(server.sm_resume_requests, [])
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_a_commit_inside_the_peer_error_window_is_a_typed_no_op(self) -> None:
    peers: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections > 1:
        return
      peers.append(peer)
      await self.wait_enabled()
      # The message's entry stays pending across the stream error; the publication path's late
      # completion lands inside the condemned window.
      await peer.send(
        "<message from='peer@srv.unit.test/x' to='probe@srv.unit.test' type='chat'><body>one</body></message>"
        "<stream:error><conflict xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error>"
      )

    server = await self.start_server(post_bind=scripted, hold_after_stream_error=True)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      # enabled_in guards the pre-negotiation state, where sm_id is None for the wrong reason.
      lambda: self.gate().enabled_in and self.gate().sm_id is None,
      message="the peer's stream error never discarded the resumption state",
    )
    tokens = self.gate().pending_tokens()
    self.assertEqual(len(tokens), 1)
    self.assertFalse(client.mark_stanza_handled(tokens[0]))
    self.assertEqual(self.gate().handled, 0)
    await asyncio.sleep(0.5)  # a window in which an unsuppressed commit write would have reached the wire
    self.assertNotIn(b"<a xmlns", bytes(peers[0].raw_received))
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the condemned stream never converged on a fresh stream",
      timeout_seconds=10.0,
    )
    self.assertEqual(server.sm_resume_requests, [])
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class PluginLifecycleTest(StreamManagementTestCase):
  """``plugin_end`` removes exactly what ``plugin_init`` registered (the handler-symmetry seam).

  Production never disables the plugin (the wrapper's clients live until they are discarded), so
  this white-box scenario is the hook's only driver: after ``plugin_end``, a ``stream_error`` event
  no longer reaches the gate's handler and the resumption state survives untouched.
  """

  async def test_plugin_end_unregisters_the_peer_stream_error_handler(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    gate = self.gate()
    gate.plugin_end()
    # The handler is gone: the event fires into no gate handler, so the state survives. The sentinel
    # goes through the plugin's config store (the attribute reads resolve through it), because the
    # library's config-backed attributes are typed by their default values. The client is discarded
    # right after (a plugin whose lifecycle ended cannot serve a stream), so the mutation stays
    # confined to this scenario's teardown path.
    gate.config["sm_id"] = "kept"
    self.inner_client().event("stream_error", object())
    self.assertEqual(gate.sm_id, "kept")
    await client.disconnect()


class RejectedElementClassificationTest(StreamManagementTestCase):
  """A rejected element counts only when the wire carried a counted stanza (issue #16 review fixes).

  The gate classifies a rejected element through the admission layer's in-process side channel
  (admission_client.py, ``take_rejected_original_tag``; issue #33): the XEP-0198 sequence may only claim
  stanzas the server itself counts, and a rejected ``<stream:error>`` must reach the gate's
  condemned-stream rule instead of being silently dropped (verified gaps).
  """

  async def test_rejected_non_stanza_element_is_not_counted(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # Far beyond the 200-byte budget, and not a message/presence/iq: the server never counts it,
      # so the gate must not enqueue a handled entry for the vetoed substitute — the sequence would
      # otherwise run ahead of the server's count for the rest of the SM session (verified).
      await peer.send("<foo xmlns='urn:example'>" + "x" * 500 + "</foo>")
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=200))
    await client.connect()
    # The client's only acknowledgement is the answer to the server's request: the durable prefix
    # never moved past zero. (A settle window keeps the assertion from passing on the first ack of
    # a sequence that would have run ahead.)
    await self.wait_for_acks([0])
    await asyncio.sleep(0.05)
    self.assertEqual(self.scripted_server().sm_client_acks, [0])
    self.assertEqual(self.gate().handled, 0)
    self.assertEqual(self.gate().pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_rejected_stream_error_discards_resumption_and_recovers_fresh(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # An oversized <stream:error> followed by the footer: the admission layer vetoes the element,
      # so the library's handler never sees it and the gate's own classification must run the
      # condemned-stream rule (the gate reads the rejection's original tag from the side channel) —
      # otherwise the recovery would try to resume a session the server destroyed with the stream
      # error (docs/20, Inbound XML Admission).
      await peer.send(
        "<stream:error><text xmlns='urn:ietf:params:xml:ns:xmpp-streams'>"
        + "x" * 500
        + "</text></stream:error></stream:stream>"
      )

    server = await self.start_server(post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=200))
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the rejected stream error never converged on a fresh stream",
      timeout_seconds=10.0,
    )
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_rejected_stream_error_in_the_reconnection_window_discards_resumption(self) -> None:
    first_sm_id: list[str] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      await self.wait_until(lambda: self.gate().sm_id is not None, message="the enable never recorded its SM id")
      sm_id = self.gate().sm_id
      assert sm_id is not None
      first_sm_id.append(sm_id)
      # Abrupt transport loss with the SM session alive: sm_id survives the loss exactly while the
      # inbound direction is not negotiated (enabled_in False), which is the window the next
      # phase's element lands in.
      peer.writer.close()

    async def pre_bind(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 2:
        return
      # An oversized <stream:error> in the reconnection negotiation, before SM is negotiated again:
      # the admission layer vetoes it, the library's handler never sees it, and the filter's
      # stream-error rule is the only path that can discard the resumption state here. Without the
      # rule, the recovery sent <resume previd='...'> for the session this error destroyed
      # (verified) instead of re-enabling a fresh one.
      await peer.send(
        "<stream:error><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'>" + "x" * 500 + "</text></stream:error>"
      )

    server = await self.start_server(pre_bind=pre_bind, post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=200))
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the rejected stream error in the reconnection window never converged on a fresh stream",
      timeout_seconds=10.0,
    )
    # The condemned stream never resumed: no <resume> carries the destroyed session's identity.
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    # The enable answer crosses the socket asynchronously: the server-side counter can already count
    # the <enable/> while the client has not processed <enabled/> yet (observed as a suite flake), so
    # wait for the client's own state before reading it.
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the fresh enable never recorded its SM id")
    gate = self.gate()
    self.assertNotEqual(gate.sm_id, first_sm_id[0])
    self.assertEqual(gate.handled, 0)
    self.assertEqual(gate.pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class ForgedMarkerInertTest(StreamManagementTestCase):
  """A peer-forged admission marker element is inert (issue #33).

  The gate classifies rejections through the admission layer's in-process side channel, never
  through peer-visible XML: an admitted element in the marker namespace — with either forged
  ``original-tag`` shape or none at all — pops nothing and changes no gate state.
  """

  # The exact shapes the issue's verified reproduction drives against a negotiated stream: the
  # attribute is present (a real substitute no longer carries it), and the gate must not read it.
  _FORGED_COUNTED = "<vetoed xmlns='urn:xmpp-api-bridge:internal:admission' original-tag='{jabber:client}message'/>"
  _FORGED_STREAM_ERROR = (
    "<vetoed xmlns='urn:xmpp-api-bridge:internal:admission' original-tag='{http://etherx.jabber.org/streams}error'/>"
  )

  async def test_forged_counted_marker_changes_no_gate_state(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # The counted-stanza shape: classified from peer XML, the gate would enqueue a handled entry,
      # advance handled to 1, and emit <a h='1'/> while the server sent no stanza at all (verified).
      await peer.send(self._FORGED_COUNTED)
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    # The client's only acknowledgement is the answer to the server's request: the durable prefix
    # never moved. (A settle window keeps the assertion from passing on the first ack of a sequence
    # that would have run ahead.)
    await self.wait_for_acks([0])
    await asyncio.sleep(0.05)
    self.assertEqual(self.scripted_server().sm_client_acks, [0])
    gate = self.gate()
    self.assertEqual(gate.handled, 0)
    self.assertEqual(gate.pending_tokens(), ())
    self.assertIsNotNone(gate.sm_id)
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_forged_stream_error_marker_changes_no_gate_state(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      await self.wait_until(lambda: self.gate().sm_id is not None, message="the enable never recorded its SM id")
      # The stream-error shape: classified from peer XML, the gate would run the peer-stream-error
      # rule — discard_resumption_state clears sm_id and condemns the gate while the stream stays
      # open, and the wrapper answers no <r/> afterwards (verified).
      await peer.send(self._FORGED_STREAM_ERROR)
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    # The enable round's answer may still be in flight when connect returns; the capture must wait
    # for the client to have processed it, or the identity comparison races its own baseline.
    await self.wait_until(lambda: self.gate().sm_id is not None, message="the enable never recorded its SM id")
    gate = self.gate()
    sm_id = gate.sm_id
    await self.wait_for_acks([0])
    # No state change: the resumption identity is intact, the stream never ended, and the
    # acknowledgement request was answered normally.
    self.assertEqual(gate.sm_id, sm_id)
    # White-box: the condemnation flag is exactly the state the forgery must not set (issue #33).
    self.assertFalse(gate._condemned)  # pyright: ignore[reportPrivateUsage]
    self.assertEqual(self.transitions, [])
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_forged_stream_error_marker_in_the_reconnection_window_keeps_resumption(self) -> None:
    first_sm_id: list[str] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      await self.wait_until(lambda: self.gate().sm_id is not None, message="the enable never recorded its SM id")
      sm_id = self.gate().sm_id
      assert sm_id is not None
      first_sm_id.append(sm_id)
      # Abrupt transport loss with the SM session alive: sm_id survives the loss exactly while the
      # inbound direction is not negotiated, which is the window the forged marker lands in.
      peer.writer.close()

    async def pre_bind(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 2:
        return
      # The forged marker in the reconnection negotiation: the peer-stream-error rule would destroy
      # the resumption identity here and force a fresh enable; the forged element must be admitted
      # garbage instead, so the recovery resumes the live session (verified).
      await peer.send(self._FORGED_STREAM_ERROR)

    server = await self.start_server(pre_bind=pre_bind, post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions] == [ConnectionState.DISCONNECTED, ConnectionState.RESUMED]
      ),
      message="the recovery never resumed past the forged marker",
      timeout_seconds=10.0,
    )
    # The same SM session resumed: the forged marker neither destroyed nor desynced it, and it was
    # never counted (a fresh enable would have restarted both the session and the counters).
    gate = self.gate()
    self.assertEqual(gate.sm_id, first_sm_id[0])
    self.assertEqual(gate.handled, 0)
    self.assertEqual(gate.pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_forged_marker_next_to_a_real_rejection_steals_nothing(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # One drain: the forged marker first, then a genuinely oversized message. A classification
      # that read peer XML would either count the forgery or let it steal the real rejection's tag
      # from the channel; the acknowledgement must say exactly one stanza was handled.
      oversized = (
        f"<message from='peer@srv.unit.test/x' to='probe@srv.unit.test' type='chat'><body>{'x' * 500}</body></message>"
      )
      await peer.send(self._FORGED_COUNTED + oversized)
      await self.wait_until(lambda: self.gate().handled >= 1, message="the rejected stanza was never counted")
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=200))
    await client.connect()
    await self.wait_for_acks([1, 1])
    self.assertEqual(self.gate().handled, 1)
    self.assertEqual(self.gate().pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_attribute_free_forged_marker_changes_no_gate_state(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # The exact shape a real substitute now carries: no attributes at all. There is nothing on
      # the element to classify from, so the marker must be inert through the empty side channel.
      await peer.send("<vetoed xmlns='urn:xmpp-api-bridge:internal:admission'/>")
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    # The client's only acknowledgement is the answer to the server's request: the durable prefix
    # never moved. (A settle window keeps the assertion from passing on the first ack of a sequence
    # that would have run ahead.)
    await self.wait_for_acks([0])
    await asyncio.sleep(0.05)
    self.assertEqual(self.scripted_server().sm_client_acks, [0])
    gate = self.gate()
    self.assertEqual(gate.handled, 0)
    self.assertEqual(gate.pending_tokens(), ())
    # The stream-error rule never ran either: the enable round's resumption identity is intact.
    self.assertIsNotNone(gate.sm_id)
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_forged_marker_after_a_real_rejection_steals_nothing(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      await self.wait_enabled()
      # The mirror order of the theft test above: the genuinely oversized message first, then the
      # forged marker in the same drain. The substitute's own dispatch must already have consumed
      # the rejection's tag, so the marker pops nothing and the acknowledgement still says exactly
      # one stanza was handled.
      oversized = (
        f"<message from='peer@srv.unit.test/x' to='probe@srv.unit.test' type='chat'><body>{'x' * 500}</body></message>"
      )
      await peer.send(oversized + self._FORGED_COUNTED)
      await self.wait_until(lambda: self.gate().handled >= 1, message="the rejected stanza was never counted")
      await peer.send(f"<r xmlns='{_SM_NAMESPACE}' />")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server, budgets=InboundXmlBudgets(max_stanza_bytes=200))
    await client.connect()
    await self.wait_for_acks([1, 1])
    self.assertEqual(self.gate().handled, 1)
    self.assertEqual(self.gate().pending_tokens(), ())
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class UnsolicitedRoundAnswerTest(StreamManagementTestCase):
  """An answer element no outstanding SM round requested is unusable input in every window (issue #16 review fixes).

  ``_handle_enabled``/``_handle_failed`` validate the outstanding-round marker the same way
  ``_handle_resumed`` validates the resume snapshot: an element no round requested would mark stream
  management negotiated (or drop the outbound queue) with state the server does not track, so the
  gate closes the stream wherever it arrives.
  """

  async def test_unsolicited_enabled_on_a_plaintext_transport_is_refused(self) -> None:
    server = await self.start_server(tls="none", unsolicited_enabled_before_auth=True)
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    with self.assertRaises(XmppConnectionError) as caught:
      await client.connect(timeout_seconds=5.0)
    # The close is the gate's outstanding-round rule (stream_management.py, _handle_enabled), not an
    # establishment-guard verdict: it runs wherever the element arrives, and the close latches the
    # negotiation off (admission_client.py, _handle_stream_features), so the attempt fails as a stream that
    # closed before a session was established.
    self.assertIn("stream closed before a session was established", str(caught.exception))
    self.assertEqual(server.connections, 1)
    self.assertEqual(server.sm_enable_count, 0)
    self.assertFalse(client.is_connected)

  async def test_unsolicited_enabled_after_authentication_is_refused(self) -> None:
    server = await self.start_server(tls="starttls", unsolicited_enabled_after_auth=True)
    client = self.client(server, tls_mode=TlsMode.STARTTLS)
    with self.assertRaises(XmppConnectionError):
      await client.connect(timeout_seconds=5.0)
    # The authenticated negotiation window is the shape the establishment guards cannot catch (both
    # pass when the element is dispatched): the gate's outstanding-round rule is what keeps stream
    # management from being marked negotiated without an enable round — the bridge would otherwise
    # acknowledge stanzas the server does not track, and <enable> is never sent.
    self.assertEqual(server.connections, 1)
    self.assertEqual(server.sm_enable_count, 0)
    self.assertEqual(server.sm_client_acks, [])
    self.assertFalse(client.is_connected)

  async def test_duplicate_enabled_on_an_established_stream_closes_with_policy_violation(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # A second <enabled/> on the already negotiated stream: the stock handler would reset the
      # counter and the gate's pending entries to state the server does not share (its inbound
      # count keeps running), so the gate ends the stream instead (stream_management.py,
      # _handle_enabled). No <enable/> round is outstanding, the marker is None.
      await peer.send(f"<enabled xmlns='{_SM_NAMESPACE}' id='second' resume='true'/>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the duplicate enabled never produced the close-and-recover pair",
      timeout_seconds=10.0,
    )
    self.assertIn("policy-violation", self.transitions[0].reason or "")
    # The close discarded the resumption state, so the recovery re-enabled a fresh stream instead of
    # resuming into the same rejection.
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_duplicate_failed_on_an_established_stream_closes_with_policy_violation(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      # A <failed/> that no outstanding round requested would drop the outbound queue while the
      # counters and the resumption identity survive, leaving outbound tracking disabled while the
      # server may still count; the gate ends the stream instead (stream_management.py,
      # _handle_failed).
      await peer.send(f"<failed xmlns='{_SM_NAMESPACE}'/>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the unsolicited failed never produced the close-and-recover pair",
      timeout_seconds=10.0,
    )
    self.assertIn("policy-violation", self.transitions[0].reason or "")
    self.assertEqual(server.sm_resume_requests, [])
    await self.wait_until(lambda: server.sm_enable_count >= 2, message="the fresh stream never re-enabled SM")
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class TeardownLatchTest(StreamManagementTestCase):
  """A commit landing between the disconnect call and the footer task's first step is refused (issue #16 review fixes).

  The teardown's footer is written by a task slixmpp schedules, not synchronously: a latch set only
  at that task's first step would leave a one-turn window in which a commit — an already queued
  PubAck completion at shutdown, for example — enqueued its acknowledgement behind the closing tag.
  The client subclass's ``disconnect`` override latches at the call itself
  (stream_management_client.py).
  """

  async def test_commit_between_the_disconnect_call_and_the_footer_task_is_refused(self) -> None:
    peers: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      peers.append(peer)
      await self.wait_enabled()
      await peer.send("<message to='probe@srv.unit.test' type='chat'><body>one</body></message>")

    server = await self.start_server(post_bind=scripted, hold_after_footer=True)
    client = self.client(server)
    await client.connect()
    await self.wait_until(lambda: len(self.gate().pending_tokens()) == 1, message="the message entry never enqueued")
    token = self.gate().pending_tokens()[0]
    # The commit runs after disconnect() scheduled the footer task but before that task's first
    # step — the loop-turn ordering a queued PubAck callback produces at shutdown.
    self.inner_client().disconnect()
    self.assertFalse(client.mark_stanza_handled(token))
    await self.wait_until(
      lambda: b"</stream:stream>" in bytes(peers[0].raw_received),
      message="the client never wrote its stream footer",
    )
    await asyncio.sleep(0.3)  # a window in which an unsuppressed write would have reached the wire
    raw = bytes(peers[0].raw_received)
    footer_at = raw.find(b"</stream:stream>")
    self.assertGreaterEqual(footer_at, 0)
    self.assertEqual(raw.find(b"<a xmlns", footer_at), -1)
    self.assertEqual(server.sm_client_acks, [])


class CleanStreamEndTest(StreamManagementTestCase):
  """Nothing may follow the stream's closing tag on the wire (issue #16 review fixes).

  The drain that carries the peer's closing footer must latch the gate instead of completing its
  entries: the settled ping's cumulative acknowledgement used to be queued behind the closing tag,
  where the write either landed as a protocol violation or died in the send queue with a
  ``NotConnectedError`` traceback (verified). The serving loop keeps reading the peer after the
  phase returns and records every ``<a/>`` it reads in ``sm_client_acks``, so the assertions see
  both failure shapes deterministically; a phase must never read ``peer.reader`` itself, because
  the managed loop owns that stream reader (fake_xmpp_server, ``_serve_managed_session``).
  """

  async def test_the_closing_footer_writes_no_acknowledgement(self) -> None:
    peers: list[_ScriptedPeer] = []

    async def scripted(peer: _ScriptedPeer) -> None:
      peers.append(peer)
      await self.wait_enabled()
      # One chunk: an internally settled ping and the closing footer.
      await peer.send("<iq id='p1' type='get'><ping xmlns='urn:xmpp:ping'/></iq></stream:stream>")

    server = await self.start_server(post_bind=scripted)
    client = self.client(server)
    await client.connect()
    # The clean end keeps the resumption state (docs/10), so the recovery resumes the stream the
    # fake still holds and the gate works end to end again.
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions] == [ConnectionState.DISCONNECTED, ConnectionState.RESUMED]
      ),
      message="the clean stream end never recovered",
      timeout_seconds=10.0,
    )
    # A settle window in which a leaked post-footer acknowledgement would have been read and
    # recorded: the serving loop owns the peer's reader and appends every <a/> it sees to
    # sm_client_acks, so both failure shapes (wire violation, send-queue drop) show up here.
    await asyncio.sleep(0.3)
    self.assertEqual(server.sm_client_acks, [])
    self.assertNotIn(b"<a xmlns", bytes(peers[0].raw_received))
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)


class MidRoundConnectionLossTest(StreamManagementTestCase):
  """A round whose answer never came cannot wedge the recovery (issue #16 review fixes).

  The stock resume round registers its answer waiter under a fixed name and leaves it registered
  when the transport dies mid-round: the next connection's round died on the registry collision
  before bind could run, and the recovery wedged — no session, no further transition, and the
  probe loop's recovery requests suppressed by the armed flag (verified). The wrapper's round owns
  a unique per-round waiter and a generation guard; the enable round's orphaned waiter is removed
  before the stock branch runs.
  """

  async def test_resume_answer_pending_connection_loss_recovers(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    server = await self.start_server(post_bind=scripted, drop_connection_on_resume=1)
    client = self.client(server)
    await client.connect()
    # The first recovery's resume round lost its transport before the answer; the retry's round is
    # answered and reports the resumed session.
    with self.assertNoLogs("slixmpp.xmlstream.stanzabase", level="ERROR"), self.assertNoLogs("asyncio", level="ERROR"):
      await self.wait_until(
        lambda: (
          [transition.state for transition in self.transitions]
          == [ConnectionState.DISCONNECTED, ConnectionState.DISCONNECTED, ConnectionState.RESUMED]
        ),
        message="the mid-round connection loss never converged on the resumed stream",
        timeout_seconds=15.0,
      )
    self.assertEqual(len(server.sm_resume_requests), 2)
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)

  async def test_enable_answer_pending_connection_loss_re_enables(self) -> None:
    async def scripted(peer: _ScriptedPeer) -> None:
      if self.scripted_server().connections != 1:
        return
      await self.wait_enabled()
      peer.writer.close()

    # The scripted resume failure keeps every recovery on the fresh-enable path, so the retry's
    # enable round is the one whose orphaned-waiter collision the pre-round removal covers.
    server = await self.start_server(post_bind=scripted, resume_failed_after_first=True, drop_connection_on_enable=1)
    client = self.client(server)
    await client.connect()
    with self.assertNoLogs("slixmpp.xmlstream.stanzabase", level="ERROR"), self.assertNoLogs("asyncio", level="ERROR"):
      await self.wait_until(
        lambda: (
          bool(self.transitions)
          and self.transitions[-1].state is ConnectionState.RECONNECTED_FRESH
          and server.sm_enable_count >= 2
        ),
        message="the mid-enable connection loss never converged on a fresh stream",
        timeout_seconds=20.0,
      )
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertGreaterEqual(rtt, 0.0)
