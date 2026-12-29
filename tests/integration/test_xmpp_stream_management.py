"""Integration tests for XEP-0198 stream management and resumption against the real Prosody stack
(issue #16).

These tests exercise what the scripted fake server cannot: the real server's stream-management
negotiation (enable with a resumption grant, both acknowledgement directions), the durable-prefix
rule against a server that tracks the handled count for redelivery, successful resumption after a
transport loss (the same logical stream, retained epoch, no redelivery of acknowledged work), and a
failed resumption after the server lost its session state (fresh stream, fresh epoch, clean old
state). The committed-versus-redelivered observation is the end-to-end proof of the gate: a stanza
whose token was completed before the loss is never redelivered (the cumulative acknowledgement
claimed it), while the blocked one comes back after the resumption.

Every test registers its own ephemeral accounts (test isolation rules in AGENTS.md); the relay is
transparent for TLS, so the bridge's certificate validation sees Prosody's real certificate.
"""

import asyncio
import collections.abc
import unittest
from collections.abc import Callable

from pydantic import SecretStr
from slixmpp import ClientXMPP
from slixmpp.stanza import Message

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.xmpp import InboundStanzaToken, XmppClient
from xmpp_api_bridge.xmpp.stream_management import PublicationAwareStreamManagement, stream_management_gate
from xmpp_api_bridge.xmpp.values import StreamTransition

from .compose_stack import docker_compose_available
from .tcp_relay import TcpRelay
from .xmpp_server import (
  CA_CERT_PATH,
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  build_ssl_context,
  connect_client,
  disconnect_and_wait,
  get_test_server,
  settle_server_caps_verification,
  smacks_hibernation_seconds,
)


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppStreamManagementIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The issue #16 acceptance criteria against the real Prosody test server."""

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._peers: list[ClientXMPP] = []
    self._relays: list[TcpRelay] = []
    self.transitions: list[StreamTransition] = []
    await get_test_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    for peer in self._peers:
      await disconnect_and_wait(peer)
    for relay in self._relays:
      await relay.close()
    await assert_quiescent(self)

  def connect_bridge(
    self,
    user: str,
    password: str,
    *,
    port: int = STARTTLS_PORT,
    on_transition: Callable[[StreamTransition], None] | None = None,
  ) -> XmppClient:
    config = XmppConfig(
      jid=f"{user}@{DOMAIN}",
      password=SecretStr(password),
      tls_mode=TlsMode.STARTTLS,
      tls_ca_file=str(CA_CERT_PATH),
      host=HOST,
      port=port,
    )
    transition_receiver = on_transition if on_transition is not None else self.transitions.append
    self._client = XmppClient(config, inbound_budgets=InboundXmlBudgets(), on_stream_transition=transition_receiver)
    return self._client

  async def connect_peer(self, user: str, password: str) -> ClientXMPP:
    """An independent real slixmpp client: the message counterpart, never the bridge stack."""
    peer = ClientXMPP(f"{user}@{DOMAIN}", password, ssl_context=build_ssl_context())
    peer.enable_starttls = True
    peer.enable_direct_tls = False
    ready = asyncio.Event()

    def on_session_start(_event: object) -> None:
      ready.set()

    peer.add_event_handler("session_start", on_session_start)
    connect_client(peer, STARTTLS_PORT)
    await asyncio.wait_for(ready.wait(), LOGIN_TIMEOUT_SECONDS)
    self._peers.append(peer)
    return peer

  def gate(self) -> PublicationAwareStreamManagement:
    """White-box access to the live gate plugin (AGENTS.md, "Underscore means internal")."""
    wrapper = self._client
    assert wrapper is not None
    inner = wrapper._client  # pyright: ignore[reportPrivateUsage]
    assert inner is not None
    return stream_management_gate(inner)

  def watch_message_bodies(self) -> list[str]:
    """Capture the body text of every inbound message on the live client (white-box seam).

    The wrapper exposes no inbound event seam until Phase 1 (the delivery seam hands out tokens,
    not stanzas), so the redelivery proof hooks slixmpp's own message dispatch directly (AGENTS.md,
    "Underscore means internal"): the library fires ``message`` for every inbound stanza carrying a
    body (basexmpp ``_handle_message``). The recovery of a resumption re-establishes the same client
    object (keepalive.py), so the capture survives the reconnect this suite observes.
    """
    wrapper = self._client
    assert wrapper is not None
    inner = wrapper._client  # pyright: ignore[reportPrivateUsage]
    assert inner is not None
    bodies: list[str] = []

    def record(stanza: Message) -> None:
      bodies.append(str(stanza["body"]))

    inner.add_event_handler("message", record)
    return bodies

  async def wait_until(
    self, predicate: Callable[[], bool], timeout_seconds: float = 15.0, message: str = "condition never held"
  ) -> None:
    """Poll an observation until it holds; a deadline miss fails the test deterministically."""
    assert isinstance(predicate, collections.abc.Callable)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while True:
      if predicate():
        return
      if loop.time() >= deadline:
        self.fail(f"{message} within {timeout_seconds:g}s")
      await asyncio.sleep(0.02)

  async def wait_for_new_pending_token(
    self, gate: PublicationAwareStreamManagement, before: set[int]
  ) -> InboundStanzaToken:
    """Wait for one pending entry whose sequence was not in ``before``; return its token.

    The pending set can carry unrelated publication-backed entries (any inbound presence or
    message), so the scenarios identify their stanza by the sequence delta instead of assuming a
    single-entry queue.
    """
    captured: list[InboundStanzaToken] = []

    def capture() -> bool:
      for token in gate.pending_tokens():
        if token.sequence not in before:
          captured.append(token)
          return True
      return False

    await self.wait_until(capture, message="the stanza never became a pending entry")
    return captured[0]

  async def test_stream_management_negotiates_and_acks_both_directions(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password)
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    # The enable round completed with a resumption grant: the gate is live in both directions.
    gate = self.gate()
    self.assertTrue(gate.enabled_in)
    self.assertTrue(gate.enabled_out)
    self.assertIsNotNone(gate.sm_id)
    self.assertTrue(session.stream_epoch)
    # The bridge answers the server's acknowledgement requests with the durable prefix, and the
    # internally completed IQ handling (this round-trip ping) advances it.
    await client.ping()
    await self.wait_until(lambda: gate.handled >= 1, message="the ping result was never counted as handled")
    # A peer message is publication-backed: it stays pending until the (future) publication path
    # commits it, no matter how often the server asks.
    peer = await self.connect_peer(peer_user, peer_password)
    # The bridge sends no initial presence until the Phase 0.4 bootstrap, so the stanza targets
    # the bound full JID directly instead of the bare-JID availability routing.
    target = session.bound_jid
    before = {token.sequence for token in gate.pending_tokens()}
    peer.send_raw(f"<message to='{target}' type='chat'><body>hello</body></message>")
    token = await self.wait_for_new_pending_token(gate, before)
    # Unrelated publication-backed entries may share the queue (the capture helper's docstring):
    # completing them first pins the assertion to this message's own entry, so the cumulative
    # counter's move is attributable to the typed commit alone.
    for other in gate.pending_tokens():
      if other.sequence != token.sequence:
        self.assertTrue(client.mark_stanza_handled(other))
    handled_before_commit = gate.handled
    # The typed commit resolves the entry and the cumulative counter advances by exactly one.
    self.assertTrue(client.mark_stanza_handled(token))
    self.assertEqual(gate.handled, handled_before_commit + 1)

  async def test_resumption_retains_epoch_and_redelivers_only_unacknowledged_work(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    client = self.connect_bridge(bridge_user, bridge_password, port=port)
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    gate = self.gate()
    # The redelivery proof watches the client's own message dispatch (the wrapper's inbound event
    # seam arrives with Phase 1): bodies are recorded in arrival order, so the assertions below can
    # tell a redelivered copy from the first delivery.
    bodies = self.watch_message_bodies()
    peer = await self.connect_peer(peer_user, peer_password)
    # The same full-JID targeting as the negotiation test (no initial presence yet).
    target = session.bound_jid
    # Two messages: the first is committed (simulating the later publication path's post-PubAck
    # commit), the second stays blocked — the durable prefix must never claim it.
    before = {token.sequence for token in gate.pending_tokens()}
    peer.send_raw(f"<message to='{target}' type='chat'><body>committed</body></message>")
    first_token = await self.wait_for_new_pending_token(gate, before)
    before = {token.sequence for token in gate.pending_tokens()}
    # Complete everything pending except the committed message's own entry, then the entry itself:
    # the durable prefix moves past both, regardless of unrelated pending stanzas.
    for token in gate.pending_tokens():
      if token.sequence != first_token.sequence:
        self.assertTrue(client.mark_stanza_handled(token))
    self.assertTrue(client.mark_stanza_handled(first_token))
    handled_after_first = gate.handled
    peer.send_raw(f"<message to='{target}' type='chat'><body>blocked</body></message>")
    blocked_token = await self.wait_for_new_pending_token(gate, before)
    self.assertEqual(gate.handled, handled_after_first)
    # The identification baseline for the post-resumption capture is taken only now, with the
    # blocked message's entry already pending: taken earlier it would be empty (every entry is
    # committed above), and the helper would then accept any pending token as "the redelivery"
    # instead of one that is genuinely new (verified gap).
    pre_loss_sequences = {token.sequence for token in gate.pending_tokens()}
    # Abrupt transport loss through the relay; the wrapper recovers on the same client and
    # Prosody's hibernated session resumes.
    relay.abort_sessions()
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
    # The committed message was claimed by the cumulative acknowledgement and is not redelivered;
    # the blocked one comes back as a fresh pending entry of the resumed stream. Unrelated
    # publication-backed stanzas may share the queue (the capture helper's docstring), so the
    # scenario identifies its stanza by sequence instead of assuming a single-entry queue.
    redelivered = await self.wait_for_new_pending_token(gate, pre_loss_sequences)
    self.assertNotEqual(redelivered.sequence, blocked_token.sequence)
    # The old tokens no longer resolve: their entries were dropped with the dead transport.
    self.assertFalse(client.mark_stanza_handled(first_token))
    self.assertFalse(client.mark_stanza_handled(blocked_token))
    # The redelivery proof against the real server, on the wire: the blocked message arrives
    # exactly once more, and the committed message — already claimed by the cumulative
    # acknowledgement — never does. A second copy of either would mean the resume h or the prefix
    # advance desynced from the server's own count.
    await self.wait_until(lambda: bodies.count("blocked") == 2, message="the blocked message was never redelivered")
    self.assertEqual(bodies.count("committed"), 1)
    # The gate still works end to end on the resumed stream: completing every pending entry moves
    # the durable prefix across all of them (the queue may also carry internally completed
    # entries behind them, which the prefix covers without being listed as pending).
    pending = gate.pending_tokens()
    self.assertIn(redelivered.sequence, {token.sequence for token in pending})
    for token in pending:
      self.assertTrue(client.mark_stanza_handled(token))
    self.assertGreaterEqual(gate.handled, handled_after_first + len(pending))

  async def test_failed_resumption_allocates_a_fresh_epoch_with_clean_old_stream_state(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    client = self.connect_bridge(bridge_user, bridge_password, port=port)
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    gate = self.gate()
    first_sm_id = gate.sm_id
    assert first_sm_id is not None
    # The recovery must not land while the server's hibernated session is alive: the relay's
    # accepting socket pauses BEFORE the transport loss (the recovery's connect attempts fail at
    # TCP level and back off), and stays paused for twice the stack's hibernation window (read
    # from tests/xmpp_server/prosody.cfg.lua, the server's own configuration), so the expiry is
    # decided by the server's timer and not by scheduling slack: a Prosody that processes the EOF
    # late must not find the hibernated session alive when the recovery's resume lands.
    relay.pause_accepting()
    relay.abort_sessions()
    await asyncio.sleep(2 * smacks_hibernation_seconds())
    await relay.resume_accepting()
    # The recovery's resume request now finds no session and Prosody answers <failed/>: the
    # wrapper re-establishes a fresh stream (a new bound resource, a new epoch, clean gate state).
    await self.wait_until(
      lambda: (
        [transition.state for transition in self.transitions]
        == [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH]
      ),
      message="the failed resumption never re-established a fresh stream"
      f": {[(str(tr.state), tr.reason) for tr in self.transitions]}",
      timeout_seconds=60.0,
    )
    fresh = self.transitions[1]
    assert fresh.session is not None
    self.assertNotEqual(fresh.session.stream_epoch, session.stream_epoch)
    self.assertNotEqual(fresh.session.bound_jid, session.bound_jid)
    await self.wait_until(
      lambda: self.gate().sm_id is not None and self.gate().sm_id != first_sm_id,
      message="the fresh stream never re-enabled stream management",
    )
    self.assertEqual(gate.pending_tokens(), ())
    self.assertEqual(gate.handled, 0)
    # The recovered session works end to end.
    rtt = await client.ping()
    self.assertTrue(rtt >= 0.0)

  async def test_commit_from_a_replaced_client_is_a_typed_no_op(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password)
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    gate = self.gate()
    peer = await self.connect_peer(peer_user, peer_password)
    target = session.bound_jid
    before = {token.sequence for token in gate.pending_tokens()}
    peer.send_raw(f"<message to='{target}' type='chat'><body>one</body></message>")
    stale_token = await self.wait_for_new_pending_token(gate, before)
    # A fresh connect replaces the slixmpp client and its gate: the new gate's sequences restart at
    # zero, so a late commit for the old client's work must be refused by the token's gate identity
    # instead of aliasing the replacement's entries (docs/10-XMPP-Roadmap.md, Phase 0).
    await client.disconnect()
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    gate = self.gate()
    target = session.bound_jid
    before = {token.sequence for token in gate.pending_tokens()}
    peer.send_raw(f"<message to='{target}' type='chat'><body>two</body></message>")
    fresh_token = await self.wait_for_new_pending_token(gate, before)
    self.assertNotEqual(fresh_token.gate_id, stale_token.gate_id)
    # The stale commit is refused and the replacement's unpublished entry stays pending.
    self.assertFalse(client.mark_stanza_handled(stale_token))
    self.assertEqual(len(gate.pending_tokens()), 1)
    # The replacement gate's own token resolves normally against the real server.
    self.assertTrue(client.mark_stanza_handled(fresh_token))
    self.assertEqual(len(gate.pending_tokens()), 0)
