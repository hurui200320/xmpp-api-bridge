"""Unit tests for the typed XEP-0199 ping mapping and the wrapper's keepalive loop (issue #15).

The ping module maps slixmpp's raw request outcomes onto the wrapper's typed errors; the supervisor
(``keepalive.py``) probes the server on the configured cadence and recovers a lost or half-open
stream by re-establishing it on the same slixmpp client (docs/10-XMPP-Roadmap.md, Phase 0). These
tests drive the real slixmpp stack against the scripted fake server: transport, IQ correlation, and
the event dispatch are all real; only the server side is scripted.

Every keepalive scenario runs on shortened cadences (interval below a second), so a full
timeout-recovery-establishment cycle completes in well under the unit suite's budget. The final
per-test ``disconnect`` also proves the recovery bookkeeping tears down cleanly (quiescence check).
"""

import asyncio
import math
import unittest
from collections.abc import Callable, Coroutine
from typing import Any, cast
from unittest import mock

from pydantic import SecretStr
from slixmpp import ClientXMPP
from slixmpp.stanza import Presence

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, KeepaliveConfig, TlsMode, XmppConfig
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.xmpp import (
  XmppClient,
  XmppClientError,
  XmppConnectionError,
  XmppPingError,
  XmppTimeoutError,
  XmppTlsError,
)
from xmpp_api_bridge.xmpp.keepalive import StreamSupervisor
from xmpp_api_bridge.xmpp.ping import ping_once
from xmpp_api_bridge.xmpp.values import StreamTransition

from .fake_xmpp_server import FakeXmppServer, _ScriptedPeer  # pyright: ignore[reportPrivateUsage]

# Shortened cadences shared by the keepalive scenarios: the probe deadline must stay below the
# interval (KeepaliveConfig's own rule), and the error-answer window must span at least two probes.
_CADENCE = KeepaliveConfig(interval_seconds=0.1, timeout_seconds=0.05)
_RECOVERY_CADENCE = KeepaliveConfig(interval_seconds=0.2, timeout_seconds=0.05)


class KeepaliveTestCase(unittest.IsolatedAsyncioTestCase):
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
    drop_pings: bool = False,
    ping_error: bool = False,
    drop_first_pings: int = 0,
    drop_transport_on_first_iq: int = 0,
    unauthenticated_after_first: bool = False,
    resource_per_session: list[str] | None = None,
    post_bind: Callable[[_ScriptedPeer], Coroutine[Any, Any, None]] | None = None,
  ) -> FakeXmppServer:
    server = FakeXmppServer(
      tls=tls,
      drop_pings=drop_pings,
      ping_error=ping_error,
      drop_first_pings=drop_first_pings,
      drop_transport_on_first_iq=drop_transport_on_first_iq,
      unauthenticated_after_first=unauthenticated_after_first,
      resource_per_session=resource_per_session,
      post_bind=post_bind,
    )
    await server.start()
    self._server = server
    return server

  def client(
    self,
    xmpp_config: XmppConfig,
    *,
    observe_transitions: bool = True,
    on_transition: Callable[[StreamTransition], None] | None = None,
  ) -> XmppClient:
    if on_transition is None:
      on_transition = self.transitions.append if observe_transitions else None
    self._client = XmppClient(xmpp_config, inbound_budgets=InboundXmlBudgets(), on_stream_transition=on_transition)
    return self._client

  def slixmpp_client(self) -> ClientXMPP:
    """White-box access to the live slixmpp client (AGENTS.md, "Underscore means internal"): the
    resumed-transition probe needs the event dispatch seam of the wrapper's private client object."""
    wrapper = self._client
    assert wrapper is not None
    inner = wrapper._client  # pyright: ignore[reportPrivateUsage]
    assert inner is not None
    return inner

  def config(
    self,
    server: FakeXmppServer,
    *,
    tls_mode: TlsMode = TlsMode.DISABLED,
    keepalive: KeepaliveConfig | None = None,
  ) -> XmppConfig:
    # Plaintext keeps the keepalive scenarios on the fastest scripted session; transport security
    # is orthogonal here and covered by the connect suites.
    return XmppConfig(
      jid=f"probe@{server.domain}",
      password=SecretStr("secret-pw"),
      tls_mode=tls_mode,
      tls_ca_file=str(server.cert_path) if tls_mode is not TlsMode.DISABLED else None,
      host=server.host,
      port=server.port,
      keepalive=keepalive if keepalive is not None else KeepaliveConfig(),
    )

  async def wait_until(
    self, predicate: Callable[[], bool], timeout_seconds: float = 5.0, message: str = "condition never held"
  ) -> None:
    """Poll a server/wrapper observation until it holds; a deadline miss fails the test deterministically."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while not predicate():
      if loop.time() >= deadline:
        self.fail(f"{message} within {timeout_seconds:g}s")
      await asyncio.sleep(0.005)


class PingRequestTest(KeepaliveTestCase):
  """The typed outcome mapping and the target rules (ping.py)."""

  async def test_answered_server_ping_returns_finite_rtt(self) -> None:
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    rtt = await client.ping(timeout_seconds=2.0)
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_answered_peer_ping_returns_finite_rtt(self) -> None:
    # An explicit full-JID target (here the bridge's own bound JID) is routed through the same
    # blanket responder; the request carries the target instead of the server's domain.
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    session = await client.connect()
    rtt = await client.ping(timeout_seconds=2.0, target=session.bound_jid)
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_peer_ping_requires_a_full_jid(self) -> None:
    # XEP-0199 probes an entity: a bare account JID would let the server answer on the account's
    # behalf, blurring whose responsiveness was measured, so the wrapper refuses it up front.
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    for target in (f"probe@{server.domain}", f"{server.domain}", "not a jid"):
      with self.subTest(target=target):
        with self.assertRaises(XmppClientError) as caught:
          await client.ping(timeout_seconds=2.0, target=target)
        self.assertIn(target, str(caught.exception))
        if target == "not a jid":
          self.assertIn("not a usable XMPP JID", str(caught.exception))
        else:
          self.assertIn("full JID", str(caught.exception))

  async def test_error_answer_carries_target_and_condition(self) -> None:
    server = await self.start_server(tls="direct", ping_error=True)
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    with self.assertRaises(XmppPingError) as caught:
      await client.ping(timeout_seconds=2.0)
    self.assertEqual(caught.exception.target, server.domain)
    self.assertEqual(caught.exception.condition, "feature-not-implemented")

  async def test_unanswered_ping_times_out(self) -> None:
    server = await self.start_server(tls="direct", drop_pings=True)
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    with self.assertRaises(XmppTimeoutError):
      await client.ping(timeout_seconds=0.2)

  async def test_ping_without_a_transport_is_refused_before_registering(self) -> None:
    # White-box (ping_once, package-internal): the transport pre-check turns an already-dead stream
    # into the immediate typed connection error and keeps the doomed request from registering
    # slixmpp's reply handler and deadline schedule at all (ping.py module docstring).
    client = ClientXMPP("probe@srv.unit.test", "pw")
    with self.assertRaises(XmppConnectionError):
      await ping_once(client, 1.0, target="peer@srv.unit.test/r")


class KeepaliveLoopTest(KeepaliveTestCase):
  """The wrapper-owned probe cadence and the same-client recovery paths (issue #15)."""

  async def test_keepalive_probes_on_the_configured_cadence(self) -> None:
    server = await self.start_server()
    client = self.client(self.config(server, keepalive=_CADENCE))
    await client.connect()
    # Two probes answered within a few cadence slots: the interval sleep is the loop's only pacing,
    # so a missing or hoisted sleep would surface as a wildly larger count. The upper bound only
    # exists to catch that; it tolerates a slow event loop stacking several probes past the
    # theoretical count for the observed window.
    await self.wait_until(lambda: server.ping_count >= 2)
    await asyncio.sleep(3 * _CADENCE.interval_seconds)
    self.assertGreaterEqual(server.ping_count, 2)
    self.assertLessEqual(server.ping_count, 8)
    self.assertEqual(server.connections, 1)
    self.assertEqual(self.transitions, [])

  async def test_keepalive_timeout_recovers_the_same_client(self) -> None:
    # The exact-count drop makes the cycle deterministic: probe 1 is consumed, its deadline miss
    # requests the recovery, and every later probe is answered, so exactly one reconnect happens.
    server = await self.start_server(drop_first_pings=1)
    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE))
    session = await client.connect()
    await server.wait_for_connections(2)
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    # The wrapper re-established the stream without any owner-driven connect and stayed connected.
    self.assertTrue(client.is_connected)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH],
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertIsNotNone(lost.reason)
    self.assertIsNotNone(back.session)
    if back.session is not None:
      self.assertEqual(back.session.bound_jid, session.bound_jid)
      self.assertEqual(back.session.resource, session.resource)
    # The recovery re-armed the cadence: the next probe runs against the new stream and succeeds.
    await self.wait_until(lambda: server.ping_count >= 1)
    await asyncio.sleep(2 * _RECOVERY_CADENCE.interval_seconds)
    self.assertEqual(server.connections, 2)
    self.assertEqual(len(self.transitions), 2)

  async def test_recovery_reprepares_discovery_for_a_new_resource(self) -> None:
    # A fresh re-establishment usually lands on a server-assigned resource, and the first
    # connect keyed the disco store entries and the caps verification string on the previous
    # bound JID. The wrapper re-runs the discovery preparation (all-local awaits), so the
    # recovered session keeps its caps stamp on outgoing presence and its disco identity.
    server = await self.start_server(drop_first_pings=1, resource_per_session=["first-r", "second-r"])
    prepared_at_report: list[bool] = []

    def observe(transition: StreamTransition) -> None:
      self.transitions.append(transition)
      if transition.state is ConnectionState.RECONNECTED_FRESH:
        # The fresh-stream transition is reported only after the re-preparation completed
        # (keepalive.py): the static disco store already answers for the new bound JID when the
        # receiver runs, so the owner's bootstrap can stamp its first presence immediately.
        inner = self.slixmpp_client()
        disco = inner.plugin["xep_0030"]  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
        prepared_at_report.append(
          (inner.boundjid.full, "", "") in disco.static.nodes  # pyright: ignore[reportUnknownMemberType]
        )

    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE), on_transition=observe)
    session = await client.connect()
    self.assertEqual(session.resource, "first-r")
    await server.wait_for_connections(2)
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertEqual(prepared_at_report, [True])
    inner = self.slixmpp_client()
    # The re-established session binds the rotated resource: the bound JID the first
    # preparation keyed on is gone.
    self.assertEqual(inner.boundjid.resource, "second-r")
    caps = inner.plugin["xep_0115"]  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    # The verification string is assigned to the new bound JID (queried for the current one).
    verstring = cast("str | None", await caps.get_verstring())  # pyright: ignore[reportUnknownMemberType]
    self.assertIsNotNone(verstring)
    # A presence built for the recovered session carries the caps stamp again.
    stamped = cast(
      "Presence",
      await caps._filter_add_caps(inner.make_presence()),  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
    )
    self.assertIsNotNone(stamped.xml.find("{http://jabber.org/protocol/caps}c"))
    # The static disco store answers for the new bound JID with the configured identity
    # (slixmpp's identity tuples are category/type/lang/name).
    disco = inner.plugin["xep_0030"]
    node = disco.static.nodes[(inner.boundjid.full, "", "")]  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    self.assertEqual(node["info"]["identities"], {("client", "bot", None, "xmpp-api-bridge")})  # pyright: ignore[reportUnknownVariableType]

  async def test_stale_probe_deadline_does_not_kill_a_replaced_session(self) -> None:
    # The epoch rule: a probe whose deadline outlives the stream it probed (the transport died
    # mid-probe and the recovery re-established before the deadline) must not trigger a second
    # recovery against the healthy replacement.
    server = await self.start_server(drop_transport_on_first_iq=1)
    client = self.client(self.config(server, keepalive=KeepaliveConfig(interval_seconds=0.4, timeout_seconds=0.3)))
    await client.connect()
    await server.wait_for_connections(2)
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    # The first probe's deadline is still pending when the replacement session is up; wait it out.
    await asyncio.sleep(2 * 0.4)
    self.assertEqual(server.connections, 2)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH],
    )
    await self.wait_until(lambda: server.ping_count >= 1, message="an answered probe after recovery")

  async def test_keepalive_error_answer_does_not_reconnect(self) -> None:
    # An IQ error answer is a completed exchange: the stream proved responsive, so the keepalive
    # logs it and keeps the cadence without any recovery.
    server = await self.start_server(ping_error=True)
    client = self.client(self.config(server, keepalive=_CADENCE))
    await client.connect()
    await self.wait_until(lambda: server.ping_count >= 2)
    await asyncio.sleep(3 * _CADENCE.interval_seconds)
    self.assertEqual(server.connections, 1)
    self.assertEqual(self.transitions, [])

  async def test_keepalive_disabled_probes_nothing(self) -> None:
    server = await self.start_server()
    client = self.client(
      self.config(
        server,
        keepalive=KeepaliveConfig(enabled=False, interval_seconds=0.05, timeout_seconds=0.02),
      )
    )
    await client.connect()
    await asyncio.sleep(0.3)
    self.assertEqual(server.ping_count, 0)
    self.assertEqual(server.connections, 1)
    self.assertEqual(self.transitions, [])

  async def test_transport_loss_recovers_the_same_client(self) -> None:
    # The transport-death class (EOF without a footer, triggered by the first probe's arrival so it
    # always lands after connect() returned) is recovered by the disconnected handler; the cadence
    # keeps probing and the recovered session answers every later probe.
    server = await self.start_server(drop_transport_on_first_iq=1)
    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE))
    session = await client.connect()
    await server.wait_for_connections(2)
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertTrue(client.is_connected)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH],
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertEqual(lost.reason, "stream lost without a reason")
    self.assertIsNotNone(back.session)
    if back.session is not None:
      self.assertEqual(back.session.bound_jid, session.bound_jid)
    await self.wait_until(lambda: server.ping_count >= 1, message="an answered probe after recovery")
    await asyncio.sleep(2 * _RECOVERY_CADENCE.interval_seconds)
    self.assertEqual(server.connections, 2)
    self.assertEqual(len(self.transitions), 2)

  async def test_transport_loss_recovers_with_keepalive_disabled(self) -> None:
    # docs/00-Intro.md: disabling keepalive leaves transport-loss recovery in place — the
    # disconnected handler owns the recovery and no probe loop participates. No probe IQ exists to
    # trigger ``drop_transport_on_first_iq``, so the fake server drops the transport from a scripted
    # post_bind phase, gated on the owner-visible connect so the loss lands on the established
    # session instead of racing the connect window's stream-ended guard (constructor docstring).
    owner_connected = asyncio.Event()

    async def drop_when_connected(peer: _ScriptedPeer) -> None:
      if owner_connected.is_set():
        # The recovered session: keep it alive for the teardown on a stable stream (the downgrade
        # test's comment).
        return
      await owner_connected.wait()
      peer.writer.close()
      raise ConnectionError("fake server dropped the transport after the owner's connect as scripted")

    server = await self.start_server(post_bind=drop_when_connected)
    client = self.client(self.config(server, keepalive=KeepaliveConfig(enabled=False)))
    session = await client.connect()
    owner_connected.set()
    await server.wait_for_connections(2)
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertTrue(client.is_connected)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH],
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertIsNotNone(back.session)
    if back.session is not None:
      # The fake server assigns one fixed resource, so the recovered bound JID is unchanged.
      self.assertEqual(back.session.bound_jid, session.bound_jid)
    self.assertEqual(server.connections, 2)

  async def test_downgraded_reestablished_stream_is_refused_and_retried(self) -> None:
    # A recovery that comes back without authentication is refused loudly (the wrapper aborts the
    # downgraded stream instead of accepting it), and the refusal is itself a fresh stream end: the
    # wrapper schedules the next recovery and keeps retrying instead of wedging on a dead client.
    # Re-enabling authentication converges the retry cycle back to an accepted session, and the
    # teardown then happens on a stable session: slixmpp leaves an iq reply's coroutine task pending
    # until its reply or default deadline resolves (docs/99-TODO.md, upstream), so disconnecting
    # mid-cycle could strand one and fail the quiescence check.
    server = await self.start_server(drop_transport_on_first_iq=1, unauthenticated_after_first=True)
    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE))
    await client.connect()
    await server.wait_for_connections(3)
    # The wrapper is still in its connected lifecycle and keeps retrying (indefinitely by design;
    # the escalation policy is deferred to the runtime-status slice).
    self.assertTrue(client.is_connected)
    await asyncio.sleep(2 * _RECOVERY_CADENCE.interval_seconds)
    refused = [transition for transition in self.transitions if transition.state is ConnectionState.DISCONNECTED]
    self.assertGreaterEqual(len(refused), 2)
    self.assertTrue(all(transition.recovery_scheduled for transition in refused))
    self.assertTrue(
      all(transition.state is ConnectionState.DISCONNECTED for transition in self.transitions),
      "no refused stream was ever accepted",
    )
    server.unauthenticated_after_first = False
    await self.wait_until(
      lambda: any(transition.state is ConnectionState.RECONNECTED_FRESH for transition in self.transitions),
      message="the converged accepted session",
    )
    await client.disconnect()
    self.assertEqual(
      [transition.state for transition in self.transitions if transition.state is ConnectionState.RECONNECTED_FRESH],
      [ConnectionState.RECONNECTED_FRESH],
    )

  async def test_rejected_sasl_recovery_is_retried(self) -> None:
    # A recovery attempt that dies before its session_start (the server rejects the SASL round)
    # is a stream end of its own: the supervisor must re-request the recovery instead of letting
    # the event go unreported (which would wedge the wrapper on a dead client — the session_start
    # refusal guard only sees post-bind downgrades, and slixmpp retries socket-level failures but
    # not a negotiation death).
    server = await self.start_server(drop_first_pings=1)
    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE))
    await client.connect()
    # The recovery triggered by the dropped ping is rejected by the server's SASL round; every
    # later session is rejected too until the test re-enables authentication.
    server.reject_auth = True
    await server.wait_for_connections(2)
    await self.wait_until(lambda: server.connections >= 3, message="the retry after a rejected recovery")
    # Every stream end outside the owner's teardown reports DISCONNECTED with recovery scheduled,
    # including the deaths of the rejected recovery attempts.
    self.assertTrue(self.transitions)
    self.assertTrue(all(transition.state is ConnectionState.DISCONNECTED for transition in self.transitions))
    self.assertTrue(all(transition.recovery_scheduled for transition in self.transitions))
    # Re-enabling authentication converges the retry cycle to an accepted session; the teardown
    # happens on that stable session (slixmpp strands a pending reply coroutine otherwise,
    # docs/99-TODO.md, upstream).
    server.reject_auth = False
    await self.wait_until(
      lambda: any(transition.state is ConnectionState.RECONNECTED_FRESH for transition in self.transitions),
      message="the converged accepted session",
    )
    await self.wait_until(lambda: server.ping_count >= 1, message="an answered probe on the new session")
    await client.disconnect()
    self.assertEqual(
      [transition.state for transition in self.transitions if transition.state is ConnectionState.RECONNECTED_FRESH],
      [ConnectionState.RECONNECTED_FRESH],
    )

  async def test_faulty_transition_receiver_does_not_break_recovery(self) -> None:
    # A faulty receiver must not break slixmpp's event dispatch (keepalive.py): the failure is
    # logged loudly, and the recovery machinery still re-establishes the session.
    server = await self.start_server(drop_transport_on_first_iq=1)

    def broken_receiver(transition: StreamTransition) -> None:
      raise RuntimeError("receiver is broken")

    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE), on_transition=broken_receiver)
    await client.connect()
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
      await server.wait_for_connections(2)
    self.assertTrue(any("stream transition receiver failed" in line for line in logs.output))
    # The recovery machinery was unaffected by the broken receiver: the second session is up and the
    # wrapper is connected.
    self.assertTrue(client.is_connected)
    await self.wait_until(lambda: server.ping_count >= 1, message="an answered probe on the new session")

  async def test_session_resumed_seam_reports_the_resumed_transition(self) -> None:
    # The typed seam for XEP-0198 (issue #16): slixmpp's session_resumed dispatch lands on the same
    # re-establishment path as a fresh reconnection. Until #16 lands no server fires it, so the
    # probe fires the event on the live client's dispatch directly.
    server = await self.start_server()
    client = self.client(self.config(server, keepalive=KeepaliveConfig(enabled=False)))
    session = await client.connect()
    self.slixmpp_client().event("session_resumed", {})
    self.assertEqual([transition.state for transition in self.transitions], [ConnectionState.RESUMED])
    resumed = self.transitions[0]
    self.assertFalse(resumed.recovery_scheduled)
    self.assertIsNotNone(resumed.session)
    if resumed.session is not None:
      self.assertEqual(resumed.session.bound_jid, session.bound_jid)

  async def test_refused_session_during_a_teardown_reaches_no_supervisor(self) -> None:
    # The ownership guard on refuse_session_setup (client.py): a refused re-established stream
    # whose session_start lands while the wrapper is being torn down is owned by the teardown —
    # the refusal reaches neither the stopping supervisor nor a redundant abort of the stream the
    # teardown is already closing. The recovery-armed flag is the white-box sentinel: the refusal
    # path would clear it (and fire the loud refusal log) if the guard were missing.
    server = await self.start_server()
    client = self.client(self.config(server, keepalive=KeepaliveConfig(enabled=False)))
    await client.connect()
    supervisor = client._supervisor  # pyright: ignore[reportPrivateUsage]
    supervisor._recovery_armed = True  # pyright: ignore[reportPrivateUsage]
    client._disconnecting = True  # pyright: ignore[reportPrivateUsage]
    inner = self.slixmpp_client()
    inner.authenticated = False
    inner.event("session_start", {})
    self.assertTrue(supervisor._recovery_armed)  # pyright: ignore[reportPrivateUsage]
    self.assertEqual(self.transitions, [])
    self.assertTrue(client.is_connected)
    await client.disconnect()

  async def test_wrapper_disconnect_reports_no_transition(self) -> None:
    # The owner called disconnect() and knows: wrapper-initiated teardowns report nothing, and the
    # keepalive task is cancelled and joined before the stream teardown starts.
    server = await self.start_server()
    client = self.client(self.config(server, keepalive=_CADENCE))
    await client.connect()
    await self.wait_until(lambda: server.ping_count >= 1)
    await client.disconnect()
    self.assertEqual(self.transitions, [])

  async def test_transition_callback_is_optional(self) -> None:
    server = await self.start_server(drop_first_pings=1)
    client = self.client(self.config(server, keepalive=_RECOVERY_CADENCE), observe_transitions=False)
    await client.connect()
    await self.wait_until(lambda: server.connections >= 2, message="the recovery session")
    # Disconnect only from the stable recovered session: a teardown racing the next session's bind
    # strands slixmpp's pending reply coroutine past the quiescence window (downgrade-test comment).
    await self.wait_until(lambda: server.ping_count >= 1, message="an answered probe on the new session")
    self.assertTrue(client.is_connected)


class StreamSupervisorWhiteBoxTest(KeepaliveTestCase):
  """White-box tests of the supervisor's stale-preparation rules and bug-escape guards (AGENTS.md,
  "Underscore means internal"). The fresh-stream report and its failure paths are bounded by the
  session they were prepared for, and the guard branches cannot fire from a real stack: the
  preparation is all-local awaits that completes before any scripted stream death could race it,
  and every real probe outcome maps onto a typed error (ping.py), so the scripted collaborators
  below stand in for the failure classes the guards exist for."""

  async def asyncSetUp(self) -> None:
    await super().asyncSetUp()
    self.connect_calls: list[ClientXMPP] = []

  def supervisor(self, gates: list[_ReprepareGate]) -> StreamSupervisor:
    """A supervisor with disabled keepalive (no probe task), a recording connect seam, and the
    scripted re-preparation collaborator (the real one is all-local awaits)."""
    return StreamSupervisor(
      keepalive=KeepaliveConfig(enabled=False),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=self.connect_calls.append,
      reprepare_discovery=_ScriptedReprepare(gates),
    )

  async def test_fresh_report_is_dropped_when_the_stream_died_mid_preparation(self) -> None:
    # The prepared stream ends while the preparation task is still pending (the recovery is
    # armed, no replacement session yet): the fresh-stream report would describe a dead session
    # and is dropped; the recovery's own path delivers the next transition.
    gate = _ReprepareGate()
    supervisor = self.supervisor([gate])
    client = ClientXMPP("probe@srv.unit.test", "pw")
    supervisor.on_stream_reestablished(client, resumed=False)
    supervisor.on_stream_lost(client, "stream lost without a reason")
    self.assertEqual([transition.state for transition in self.transitions], [ConnectionState.DISCONNECTED])
    self.assertEqual(len(self.connect_calls), 1)  # on_stream_lost started the recovery connection
    gate.release()
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="DEBUG") as logs:
      await self.wait_until(lambda: any("dropped the fresh-stream report" in line for line in logs.output))
    self.assertEqual([transition.state for transition in self.transitions], [ConnectionState.DISCONNECTED])
    await supervisor.stop()

  async def test_stale_preparation_failure_does_not_kill_a_replaced_session(self) -> None:
    # The stale preparation fails after a newer session replaced its stream: its failure must not
    # request a recovery against the healthy replacement (the stale-deadline rule), while the
    # replacement's own preparation reports the fresh-stream transition normally.
    stale, current = _ReprepareGate(), _ReprepareGate()
    current.release()  # the replacement session's preparation completes immediately
    supervisor = self.supervisor([stale, current])
    client = ClientXMPP("probe@srv.unit.test", "pw")
    disconnects: list[object] = []
    client.add_event_handler("disconnected", disconnects.append)
    supervisor.on_stream_reestablished(client, resumed=False)  # the stale session, task pending
    supervisor.on_stream_lost(client, "stream lost without a reason")
    supervisor.on_stream_reestablished(client, resumed=False)  # the replacement, reported at once
    await self.wait_until(lambda: current.finished)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RECONNECTED_FRESH],
    )
    stale.fail = True
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="WARNING") as logs:
      stale.release()
      await self.wait_until(lambda: any("replaced session" in line for line in logs.output))
    # The stale failure requested no recovery: the healthy replacement was never torn down (a
    # recovery request ends the stream through client.disconnect, recorded by the event handler),
    # and the recovery connection on_stream_lost started remains the only connect call.
    self.assertEqual(disconnects, [])
    self.assertEqual(len(self.connect_calls), 1)
    await supervisor.stop()

  async def test_live_preparation_failure_requests_recovery(self) -> None:
    # The same failure on the live session is the opposite rule from the stale one: a stream whose
    # discovery advertisement cannot be prepared is unusable rather than degradable, so the failure
    # requests a recovery like any other lost stream (keepalive.py, _reprepare_and_report) instead
    # of leaving the wrapper on a stream it cannot advertise for.
    gate = _ReprepareGate()
    gate.fail = True
    supervisor = self.supervisor([gate])
    client = ClientXMPP("probe@srv.unit.test", "pw")

    def forward_disconnected(event: object) -> None:
      supervisor.on_stream_lost(client, event)

    client.add_event_handler("disconnected", forward_disconnected)
    supervisor.on_stream_reestablished(client, resumed=False)  # the preparation task is pending
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="WARNING") as logs:
      gate.release()
      await self.wait_until(lambda: len(self.connect_calls) >= 1, message="the recovery request")
    self.assertTrue(any("re-preparation failed for" in line for line in logs.output))
    # The recovery arrived through the stream end it caused: one DISCONNECTED transition and one
    # fresh connection start on the same client.
    self.assertEqual([transition.state for transition in self.transitions], [ConnectionState.DISCONNECTED])
    self.assertEqual(self.connect_calls, [client])
    await supervisor.stop()

  async def test_stop_propagates_the_callers_cancellation_after_joining(self) -> None:
    # stop()'s join loop must not swallow the caller's own cancellation (a cancelled disconnect,
    # client.py's teardown contract): the cancellation propagates only after every task has
    # completed. A cancellation that lands inside a join interrupts that await; the join is
    # retried, so the no-abandoned-tasks guarantee survives the propagation. The scripted
    # preparation below finishes its cancellation only after a short delay, which is what keeps
    # the join window open long enough to land the caller cancellation inside it deterministically
    # (stop() cancels its tasks before joining, so an immediate cancellation would close the
    # window first).
    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(enabled=False),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=self.connect_calls.append,
      reprepare_discovery=_SlowToCancelReprepare(),
    )
    client = ClientXMPP("probe@srv.unit.test", "pw")
    supervisor.on_stream_reestablished(client, resumed=False)  # the preparation task is pending
    stopped = asyncio.create_task(supervisor.stop())
    await asyncio.sleep(0.05)  # the stop is parked in its join of the cancelling preparation
    stopped.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await stopped
    # The interrupted join was retried: the preparation task completed its cancellation before the
    # propagation, so nothing but the finished test task remains on the loop.
    self.assertFalse([task for task in asyncio.all_tasks() if task is not asyncio.current_task()])

  async def test_stop_propagates_a_cancellation_landing_with_a_child_completion(self) -> None:
    # The coincidence case of the entry-baseline rule: the caller's cancellation is delivered in
    # the same iteration in which a joined child completes its own cancellation, so the join
    # raises one CancelledError whose source no exception attribute distinguishes — a
    # child-completion check would misattribute it (the child's cancelled() flag is already true)
    # and swallow the caller's cancellation. The cancelling() count grew regardless, so the
    # cancellation still propagates after every task completed (keepalive.py, stop). The scripted
    # preparation below schedules the caller's cancel from inside its own cancellation, which
    # deterministically orders the cancel delivery before the join's wake-up while the child is
    # already finished.
    scripted = _CancelHookReprepare()
    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(enabled=False),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=self.connect_calls.append,
      reprepare_discovery=scripted,
    )
    client = ClientXMPP("probe@srv.unit.test", "pw")
    supervisor.on_stream_reestablished(client, resumed=False)  # the preparation task is pending
    stopped = asyncio.create_task(supervisor.stop())
    scripted.on_cancelled = stopped.cancel
    with self.assertRaises(asyncio.CancelledError):
      await stopped
    # The join was completed despite the interruption: nothing but the finished test task remains
    # on the loop.
    self.assertFalse([task for task in asyncio.all_tasks() if task is not asyncio.current_task()])

  async def test_stop_does_not_misread_a_captured_cancellation(self) -> None:
    # A captured cancellation leaves the caller's cancelling() count positive for the rest of the
    # task, so an absolute count check cannot tell the caller's own cancellation from one the
    # caller had already handled: stop()'s growth check is therefore relative to the baseline
    # captured at entry, and a count the caller already had raises no cancellation that never
    # happened after every child completed its own cancellation normally.
    gate = _ReprepareGate()
    supervisor = self.supervisor([gate])
    client = ClientXMPP("probe@srv.unit.test", "pw")
    supervisor.on_stream_reestablished(client, resumed=False)  # the preparation task is pending
    # Deliver one real cancellation and consume it: the count is positive from here on, which is
    # the precondition an absolute count check would misread as stop()'s own cancellation.
    task = asyncio.current_task()
    assert task is not None
    asyncio.get_running_loop().call_soon(task.cancel)
    try:
      await asyncio.sleep(0.05)
    except asyncio.CancelledError:
      pass  # consumed; the cancelling() count stays positive for the rest of this task
    # Every child completes its own cancellation normally: stop() must not propagate anything.
    await supervisor.stop()
    self.assertEqual(self.transitions, [])

  async def test_stop_joins_and_logs_a_failed_supervision_task(self) -> None:
    # stop()'s join guard (keepalive.py): a supervision task that dies with a non-cancellation
    # exception must be retrieved and logged loudly instead of surfacing as an unretrieved task
    # exception or aborting the wrapper's teardown. Both real task bodies catch Exception by
    # contract, so the subclass below scripts the bug escape the guard exists for.
    async def no_reprepare(_client: ClientXMPP) -> None:
      return None

    supervisor = _ExplodingProbeSupervisor(
      keepalive=KeepaliveConfig(interval_seconds=0.05, timeout_seconds=0.02),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=self.connect_calls.append,
      reprepare_discovery=no_reprepare,
    )
    supervisor.start_session(ClientXMPP("probe@srv.unit.test", "pw"))
    await asyncio.sleep(0)  # let the scripted probe task run to its immediate failure
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
      await supervisor.stop()
    self.assertTrue(any("supervision task failed while stopping" in line for line in logs.output))

  async def test_recovery_start_failure_retries(self) -> None:
    # The guarded connect start (keepalive.py, on_stream_lost): a synchronous failure is a bug
    # escape that must neither escape into slixmpp's event dispatch nor wedge the wrapper — the
    # log is loud, the armed flag goes back down, and the probe loop's no-stream branch
    # re-requests the recovery, so the retry continues instead of stopping after one failure.
    # The bare client needs the wrapper's forwarding seam (client.py's on_disconnected) to drive
    # the supervisor, since the supervisor's handlers are otherwise registered by the wrapper.
    calls: list[ClientXMPP] = []

    def failing_start(client: ClientXMPP) -> None:
      calls.append(client)
      raise RuntimeError("start failed as scripted")

    async def no_reprepare(_client: ClientXMPP) -> None:
      return None

    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(interval_seconds=0.05, timeout_seconds=0.02),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=failing_start,
      reprepare_discovery=no_reprepare,
    )
    client = ClientXMPP("probe@srv.unit.test", "pw")

    def forward_disconnected(event: object) -> None:
      supervisor.on_stream_lost(client, event)

    client.add_event_handler("disconnected", forward_disconnected)
    supervisor.start_session(client)
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
      await self.wait_until(lambda: len(calls) >= 3, message="the retrying recovery start")
    self.assertTrue(any("starting the recovery connection failed" in line for line in logs.output))
    await supervisor.stop()

  async def test_recovery_teardown_failure_retries(self) -> None:
    # The same guard on the teardown side (keepalive.py, _request_recovery): a synchronous failure
    # of the half-stream teardown must not wedge the wrapper silently — the armed flag goes back
    # down and every later probe re-requests the recovery on the configured cadence. The scripted
    # client has no transport, so the guard's no-transport disconnect branch raises.
    started: list[ClientXMPP] = []

    def recording_start(client: ClientXMPP) -> None:
      started.append(client)

    async def no_reprepare(_client: ClientXMPP) -> None:
      return None

    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(interval_seconds=0.05, timeout_seconds=0.02),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=recording_start,
      reprepare_discovery=no_reprepare,
    )
    client = _DisconnectFailsClient("probe@srv.unit.test", "pw")
    supervisor.start_session(client)
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
      await self.wait_until(lambda: len(logs.output) >= 2, message="the repeated teardown failures")
    self.assertTrue(any("ending the half-open stream failed" in line for line in logs.output))
    await supervisor.stop()

  async def test_half_open_teardown_aborts_without_the_closing_stream_tag(self) -> None:
    # The keepalive-driven half-open teardown must not write the closing stream tag: a graceful
    # close revokes the server's XEP-0198 resumption token and turns every keepalive-detected loss
    # into a fresh stream, so keepalive.py aborts the transport instead (issue #16 review fix; the
    # real-server proof is the integration suite's resumed keepalive recovery). The scripted client
    # records which teardown seam ran.
    started: list[ClientXMPP] = []

    def recording_start(client: ClientXMPP) -> None:
      started.append(client)

    async def no_reprepare(_client: ClientXMPP) -> None:
      return None

    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(interval_seconds=0.05, timeout_seconds=0.02),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=recording_start,
      reprepare_discovery=no_reprepare,
    )
    client = _HalfOpenClient()

    def forward_disconnected(event: object) -> None:
      supervisor.on_stream_lost(client, event)

    client.add_event_handler("disconnected", forward_disconnected)
    supervisor.start_session(client)
    await self.wait_until(lambda: bool(started), message="the teardown never handed over to the recovery")
    # The abort branch ran: no zero-wait disconnect (which would write the closing stream tag), and
    # the deadline-miss reason rode on disconnect_reason for `connection_lost` to report.
    self.assertEqual(client.abort_calls, 1)
    self.assertEqual(client.disconnect_calls, [])
    self.assertIn("no ping answer", client.disconnect_reason or "")
    self.assertIn("no ping answer", self.transitions[0].reason or "")
    await supervisor.stop()

  async def test_refused_stream_abort_failure_is_guarded(self) -> None:
    # The refusal's abort is a synchronous teardown like the half-open teardown in
    # _request_recovery: a failure is a bug escape that must neither escape into slixmpp's event
    # dispatch nor wedge the wrapper — the armed flag was already cleared (on_refused_stream), the
    # probe loop's deadline-miss and no-stream branches re-request the recovery, and the log keeps
    # the escape loud.
    supervisor = self.supervisor([])  # keepalive disabled: no probe task to stop
    client = _AbortFailsClient("probe@srv.unit.test", "pw")
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
      supervisor.on_refused_stream(client, XmppTlsError("the downgrade as scripted"))
    self.assertTrue(any("aborting the refused stream failed" in line for line in logs.output))
    await supervisor.stop()

  async def test_unexpected_probe_failure_requests_recovery(self) -> None:
    # The guard against a silent keepalive death (keepalive.py, _watch_keepalive): an unexpected
    # exception from a probe is logged loudly and requested as a recovery, observed here end to end
    # through the forwarding seam and the recorded connect start. The real ping_once maps every
    # real outcome onto a typed error, so the unexpected class cannot be produced hermetically by
    # a real stack; the supervisor's declared probe seam is scripted instead (the mock-hygiene
    # justification for this patch site).
    started: list[ClientXMPP] = []

    def recording_start(client: ClientXMPP) -> None:
      started.append(client)

    async def no_reprepare(_client: ClientXMPP) -> None:
      return None

    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(interval_seconds=0.05, timeout_seconds=0.02),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=recording_start,
      reprepare_discovery=no_reprepare,
    )
    client = ClientXMPP("probe@srv.unit.test", "pw")

    def forward_disconnected(event: object) -> None:
      supervisor.on_stream_lost(client, event)

    client.add_event_handler("disconnected", forward_disconnected)

    async def explode(_client: ClientXMPP, _timeout_seconds: float, _target: str | None = None) -> float:
      raise RuntimeError("probe failed as scripted")

    with mock.patch("xmpp_api_bridge.xmpp.keepalive.ping_once", autospec=True, side_effect=explode):
      supervisor.start_session(client)
      with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
        await self.wait_until(lambda: len(started) >= 1, message="the recovery request")
      await supervisor.stop()
    self.assertTrue(any("failed unexpectedly" in line for line in logs.output))
    # The recovery arrived through the stream end its request caused: one DISCONNECTED transition
    # and one fresh connection start on the same client; later failures re-request nothing (the
    # armed flag holds until a session comes back).
    self.assertEqual([transition.state for transition in self.transitions], [ConnectionState.DISCONNECTED])
    self.assertEqual(started, [client])

  async def test_unexpected_probe_failure_on_a_replaced_session_is_ignored(self) -> None:
    # The epoch rule covers the unexpected-failure class too: a failure that surfaces after the
    # session was replaced belongs to the dead session and must not request a recovery against the
    # healthy replacement (keepalive.py, the mismatch continue; the same rule as the deadline
    # miss). The first scripted probe parks until the test has observed it in flight and replaced
    # the session, so the failure deterministically surfaces on the wrong epoch; later probes park
    # forever so the live-session branch cannot fire before the supervisor stops.
    started: list[ClientXMPP] = []

    def recording_start(client: ClientXMPP) -> None:
      started.append(client)

    async def no_reprepare(_client: ClientXMPP) -> None:
      return None

    supervisor = StreamSupervisor(
      keepalive=KeepaliveConfig(interval_seconds=0.05, timeout_seconds=0.02),
      owner_jid="probe@srv.unit.test",
      on_transition=self.transitions.append,
      start_connect=recording_start,
      reprepare_discovery=no_reprepare,
    )
    client = ClientXMPP("probe@srv.unit.test", "pw")
    release = asyncio.Event()
    park = asyncio.Event()
    probe_calls: list[int] = []

    async def fail_on_the_first_probe_only(
      _client: ClientXMPP, _timeout_seconds: float, _target: str | None = None
    ) -> float:
      probe_calls.append(1)
      await (release if len(probe_calls) == 1 else park).wait()
      raise RuntimeError("probe failed as scripted")

    with mock.patch(
      "xmpp_api_bridge.xmpp.keepalive.ping_once", autospec=True, side_effect=fail_on_the_first_probe_only
    ):
      supervisor.start_session(client)
      # The first probe captured its epoch before parking: replacing the session now makes the
      # parked failure surface on the wrong epoch.
      await self.wait_until(lambda: len(probe_calls) == 1, message="the first probe in flight")
      supervisor.on_stream_reestablished(client, resumed=False)
      release.set()
      with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="DEBUG") as logs:
        await self.wait_until(lambda: any("failed on a replaced session" in line for line in logs.output))
      await supervisor.stop()
    # The stale failure requested nothing: no connection start, and the only transition is the
    # replacement session's fresh-stream report.
    self.assertEqual(started, [])
    self.assertEqual([transition.state for transition in self.transitions], [ConnectionState.RECONNECTED_FRESH])


class _SlowToCancelReprepare:
  """A scripted re-preparation that finishes its cancellation only after a short delay: stop()
  cancels it up front, so the delayed completion is what keeps stop()'s join window open (the
  cancellation-propagation test)."""

  async def __call__(self, _client: ClientXMPP) -> None:
    try:
      await asyncio.Event().wait()
    except asyncio.CancelledError:
      await asyncio.sleep(0.2)
      raise


class _CancelHookReprepare:
  """A scripted re-preparation whose cancellation schedules one loop callback before the child
  completes as cancelled: wired to the stop task's own cancel by the test, the callback fires
  after the child is already finished but before the joined join observes the completion, so the
  caller's cancellation and the child's own cancellation are inseparable at the join — the
  coincidence the entry-baseline rule exists for (the cancellation-coincidence test)."""

  def __init__(self) -> None:
    # Callable[[], object]: the wired callback (Task.cancel) returns bool, which is assignable to
    # the object return type but not to None.
    self.on_cancelled: Callable[[], object] | None = None

  async def __call__(self, _client: ClientXMPP) -> None:
    try:
      await asyncio.Event().wait()
    except asyncio.CancelledError:
      if self.on_cancelled is not None:
        asyncio.get_running_loop().call_soon(self.on_cancelled)
      raise


class _DisconnectFailsClient(ClientXMPP):
  """A slixmpp client whose zero-wait teardown raises synchronously: the scripted bug escape the
  teardown-failure guard test needs (the real client's disconnect only schedules its teardown)."""

  def disconnect(self, *args: object, **kwargs: object) -> asyncio.Future[None]:
    raise RuntimeError("disconnect failed as scripted")


class _HalfOpenClient(ClientXMPP):
  """A slixmpp client with a live half-open transport that records which teardown seam ran.

  The keepalive-driven half-open teardown must take the abort branch (keepalive.py,
  ``_request_recovery``): a graceful zero-wait disconnect writes the closing stream tag, which
  revokes the server's XEP-0198 resumption token, so the transport is ended without one. The
  scripted abort mirrors the real teardown's observable contract for this seam — it records the
  call and fires ``disconnected`` with the recorded reason, exactly what ``connection_lost``
  reports — so the supervisor's recovery handover runs.
  """

  def __init__(self) -> None:
    # slixmpp's ClientXMPP constructor chain is untyped (xmpp wrapper convention: targeted ignores
    # at the seam); the transport stand-in and the recorded calls are this test's scripted state.
    super().__init__("probe@srv.unit.test", "pw")  # pyright: ignore[reportUnknownMemberType]
    # The probe resolves through the xep_0199 plugin (ping.py); the plugin's own keepalive stays
    # pinned off like the wrapper's registration (client.py).
    self.register_plugin("xep_0199", {"keepalive": False})  # pyright: ignore[reportUnknownMemberType]
    # The branch decision reads only the slot's truthiness; the client never connects.
    self.transport = cast("asyncio.Transport", object())
    self.disconnect_calls: list[tuple[object, ...]] = []
    self.abort_calls = 0

  def disconnect(self, *args: object, **kwargs: object) -> asyncio.Future[None]:
    self.disconnect_calls.append(args)
    future: asyncio.Future[None] = asyncio.Future()
    future.set_result(None)
    return future

  def abort(self) -> None:
    self.abort_calls += 1
    self.event("disconnected", self.disconnect_reason)


class _AbortFailsClient(ClientXMPP):
  """A slixmpp client whose abort raises synchronously: the scripted bug escape the
  refusal-abort guard test needs (the real abort closes the transport directly)."""

  def abort(self) -> None:
    raise RuntimeError("abort failed as scripted")


class _ExplodingProbeSupervisor(StreamSupervisor):
  """A scripted supervisor whose probe task dies with a non-cancellation exception on its first
  step: the bug escape the stop() join guard exists for (both real task bodies catch Exception by
  contract, keepalive.py), which no real stack produces."""

  async def _watch_keepalive(self, client: ClientXMPP) -> None:
    raise RuntimeError("probe task failed as scripted")


class _ReprepareGate:
  """One scripted re-preparation call: the test releases it, optionally failing the call.

  ``finished`` flips before the scripted failure raises, so a test can drive the supervisor's
  task deterministically through its own collaborator instead of reaching into the supervisor's
  private task set."""

  def __init__(self) -> None:
    self.fail = False
    self.finished = False
    self._release = asyncio.Event()

  def release(self) -> None:
    self._release.set()

  async def wait_release(self) -> None:
    await self._release.wait()
    self.finished = True
    if self.fail:
      raise XmppClientError("re-preparation failed as scripted")


class _ScriptedReprepare:
  """The supervisor's re-preparation collaborator, scripted by a queue of gates: every call takes
  the next gate and waits for its release."""

  def __init__(self, gates: list[_ReprepareGate]) -> None:
    self._gates = gates

  async def __call__(self, client: ClientXMPP) -> None:
    await self._gates.pop(0).wait_release()


if __name__ == "__main__":
  unittest.main()
