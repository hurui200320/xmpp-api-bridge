"""Unit tests for the thin XMPP client wrapper (src/xmpp_api_bridge/xmpp/).

Drives the real slixmpp client stack against the in-process fake server (fake_xmpp_server.py): no
docker and no mocks, so connect behavior, the transport-TLS and authentication guards, error
mapping, and teardown are exercised for real on real sockets. The JID tests probe slixmpp's
normalization semantics that the bridge relies on (see the xmpp package docstring); they document
library behavior instead of re-implementing it. Every test tears its client and server down and then
requires event-loop quiescence, which is the task-leak criterion of issue #12.
"""

import asyncio
import unittest
from datetime import UTC, datetime
from unittest.mock import create_autospec

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, SaslMechanism, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import (
  SessionInfo,
  XmppAuthenticationError,
  XmppClient,
  XmppClientError,
  XmppConnectionError,
  XmppPingError,
  XmppTimeoutError,
  XmppTlsError,
)

# White-box tests exercise package-internal names (AGENTS.md, "Underscore means internal").
from xmpp_api_bridge.xmpp.client import _ClientState, _ConnectOutcome  # pyright: ignore[reportPrivateUsage]
from xmpp_api_bridge.xmpp.keepalive import StreamSupervisor  # pyright: ignore[reportPrivateUsage]
from xmpp_api_bridge.xmpp.stream_facts import _tls_version, reason_text  # pyright: ignore[reportPrivateUsage]

from .fake_xmpp_server import FakeXmppServer


class JidNormalizationTest(unittest.TestCase):
  """slixmpp JID semantics the bridge relies on; these probe the library instead of re-implementing it."""

  def test_localpart_and_domainpart_lowercase_resourcepart_keeps_case(self) -> None:
    jid = JID("User@XMPP.Test/Resource")
    self.assertEqual(jid.local, "user")
    self.assertEqual(jid.domain, "xmpp.test")
    self.assertEqual(jid.resource, "Resource")
    self.assertEqual(str(jid), "user@xmpp.test/Resource")

  def test_bare_jids_compare_case_insensitively(self) -> None:
    self.assertEqual(JID("User@XMPP.Test"), JID("user@xmpp.test"))
    self.assertNotEqual(JID("User@XMPP.Test"), JID("user@xmpp.test/other"))

  def test_full_jids_compare_resourcepart_exactly(self) -> None:
    self.assertNotEqual(JID("user@xmpp.test/Res"), JID("user@xmpp.test/res"))


class XmppClientTestCase(unittest.IsolatedAsyncioTestCase):
  """Shared fixture: one fake server and one client per test, torn down before the quiescence check."""

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._server: FakeXmppServer | None = None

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
    advertise_mechanisms: bool = True,
    reject_auth: bool = False,
    close_after_header: bool = False,
    drop_pings: bool = False,
    ping_error: bool = False,
  ) -> FakeXmppServer:
    server = FakeXmppServer(
      tls=tls,
      advertise_mechanisms=advertise_mechanisms,
      reject_auth=reject_auth,
      close_after_header=close_after_header,
      drop_pings=drop_pings,
      ping_error=ping_error,
    )
    await server.start()
    self._server = server
    return server

  def client(self, xmpp_config: XmppConfig) -> XmppClient:
    self._client = XmppClient(xmpp_config, inbound_budgets=InboundXmlBudgets())
    return self._client

  def config(
    self,
    server: FakeXmppServer,
    *,
    tls_mode: TlsMode = TlsMode.STARTTLS,
    resource: str | None = None,
    sasl_mechanism: SaslMechanism | None = None,
    trust_server_cert: bool = True,
    explicit_endpoint: bool = True,
  ) -> XmppConfig:
    tls_ca_file = str(server.cert_path) if trust_server_cert and server.tls != "none" else None
    host = server.host if explicit_endpoint else None
    port = server.port if explicit_endpoint else None
    return XmppConfig(
      jid=f"probe@{server.domain}",
      password=SecretStr("secret-pw"),
      tls_mode=tls_mode,
      resource=resource,
      tls_ca_file=tls_ca_file,
      host=host,
      port=port,
      sasl_mechanism=sasl_mechanism,
    )


class ConnectLifecycleTest(XmppClientTestCase):
  async def test_direct_tls_connect_ping_disconnect(self) -> None:
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    session = await client.connect()
    self.assertTrue(client.is_connected)
    self.assertEqual(session.resource, "srv-assigned")
    self.assertEqual(session.bound_jid, f"probe@{server.domain}/srv-assigned")
    self.assertIsNotNone(session.tls_version)
    # The establishment observation time is stamped at the session_start dispatch (values.py,
    # SessionInfo): timezone-aware and not in the future, the boundary event's receivedAt home.
    self.assertIsNotNone(session.received_at.tzinfo)
    self.assertLessEqual(session.received_at, datetime.now(UTC))
    rtt = await client.ping()
    self.assertGreaterEqual(rtt, 0.0)
    await client.disconnect()
    self.assertFalse(client.is_connected)

  async def test_starttls_connect_ping_disconnect(self) -> None:
    server = await self.start_server(tls="starttls")
    client = self.client(self.config(server, tls_mode=TlsMode.STARTTLS))
    session = await client.connect()
    self.assertTrue(client.is_connected)
    self.assertIsNotNone(session.tls_version)
    rtt = await client.ping()
    self.assertGreaterEqual(rtt, 0.0)

  async def test_configured_resource_is_bound(self) -> None:
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS, resource="bridge-1"))
    session = await client.connect()
    self.assertEqual(session.resource, "bridge-1")
    self.assertEqual(session.bound_jid, f"probe@{server.domain}/bridge-1")

  async def test_resource_validity_is_delegated_to_slixmpp(self) -> None:
    # Configuration round-trips a resourcepart the old charset rule would have rejected (module
    # docstring, "Validation layering"): the JID parser and the server decide, and the binding
    # succeeds with the exact resourcepart grammar they accept.
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS, resource="bridge/1"))
    session = await client.connect()
    self.assertEqual(session.resource, "bridge/1")
    self.assertEqual(session.bound_jid, f"probe@{server.domain}/bridge/1")

  async def test_pinned_sasl_mechanism(self) -> None:
    # The fake server advertises PLAIN only, so pinning it exercises the sasl_mechanism passthrough.
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS, sasl_mechanism=SaslMechanism.PLAIN))
    session = await client.connect()
    self.assertTrue(client.is_connected)
    self.assertIsNotNone(session.tls_version)

  async def test_disabled_tls_authenticates_over_plaintext_plain(self) -> None:
    # DISABLED is the documented opt-out (docs/00-Intro.md): the wrapper permits unencrypted PLAIN
    # (slixmpp's SASL security policy refuses every mechanism on a plaintext stream by default) and
    # reports no TLS version for the session.
    server = await self.start_server(tls="none")
    client = self.client(self.config(server, tls_mode=TlsMode.DISABLED))
    session = await client.connect()
    self.assertTrue(client.is_connected)
    self.assertIsNone(session.tls_version)
    rtt = await client.ping()
    self.assertGreaterEqual(rtt, 0.0)
    await client.disconnect()
    self.assertFalse(client.is_connected)

  async def test_disabled_tls_with_pinned_plain_authenticates(self) -> None:
    # PLAIN is the only mechanism permitted on a plaintext stream (SaslMechanism); pinning it must
    # keep the documented DISABLED opt-out operational instead of breaking authentication.
    server = await self.start_server(tls="none")
    client = self.client(self.config(server, tls_mode=TlsMode.DISABLED, sasl_mechanism=SaslMechanism.PLAIN))
    session = await client.connect(timeout_seconds=10.0)
    self.assertTrue(client.is_connected)
    self.assertEqual(session.resource, "srv-assigned")

  async def test_disabled_tls_rejects_an_unauthenticated_bind_only_stream(self) -> None:
    # A bind-only round completes a session without any SASL round. Authentication is mandatory
    # before binding (RFC 6120), so the wrapper refuses the session in every tls_mode — with TLS
    # disabled the refusal is an authentication failure, not a transport-TLS one.
    server = await self.start_server(tls="none", advertise_mechanisms=False)
    client = self.client(self.config(server, tls_mode=TlsMode.DISABLED))
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=10.0)
    self.assertFalse(client.is_connected)

  async def test_ping_requires_connection(self) -> None:
    server = await self.start_server()
    client = self.client(self.config(server))
    with self.assertRaises(XmppClientError):
      await client.ping()

  async def test_connect_while_connected_is_rejected(self) -> None:
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    with self.assertRaises(XmppClientError):
      await client.connect()

  async def test_non_positive_timeouts_are_rejected(self) -> None:
    server = await self.start_server()
    client = self.client(self.config(server))
    with self.assertRaises(ValueError):
      await client.connect(timeout_seconds=0.0)
    with self.assertRaises(ValueError):
      await client.disconnect(timeout_seconds=0.0)
    # ping() validates its argument on a connected client: the lifecycle check precedes the timeout
    # argument (the same precedence as connect), so the argument rule needs the lifecycle state met.
    plain = await self.start_server(tls="none")
    connected = self.client(self.config(plain, tls_mode=TlsMode.DISABLED))
    await connected.connect()
    with self.assertRaises(ValueError):
      await connected.ping(timeout_seconds=0.0)
    await connected.disconnect()
    # An invalid-state call names the lifecycle problem even with an invalid timeout argument.
    with self.assertRaises(XmppClientError):
      await connected.ping(timeout_seconds=0.0)


class PingBehaviorTest(XmppClientTestCase):
  async def test_unanswered_ping_times_out(self) -> None:
    server = await self.start_server(tls="direct", drop_pings=True)
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    with self.assertRaises(XmppTimeoutError):
      await client.ping(timeout_seconds=0.5)

  async def test_ping_error_reply_maps_to_ping_error(self) -> None:
    server = await self.start_server(tls="direct", ping_error=True)
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    with self.assertRaises(XmppPingError) as caught:
      await client.ping()
    self.assertIn("IQ error", str(caught.exception))
    self.assertEqual(caught.exception.target, server.domain)
    self.assertEqual(caught.exception.condition, "feature-not-implemented")


class SettlementWhiteBoxTest(unittest.IsolatedAsyncioTestCase):
  """The connect settlement contract is package-internal; white-box tests may exercise it (AGENTS.md).

  The settlement channel binds to the running event loop like production connect() does, so these run
  under the async runner without touching the network.
  """

  _session = SessionInfo(
    bound_jid="probe@srv.unit.test/r",
    resource="r",
    tls_version=None,
    stream_epoch="00000000-0000-0000-0000-000000000001",
    received_at=datetime.now(UTC),
  )

  async def test_stream_ended_refuses_the_settled_session(self) -> None:
    # The ownership guard turns a stream that died between session_start and connect() resuming into
    # a typed failure instead of a success reporting a dead stream (_ConnectOutcome.stream_ended).
    outcome = _ConnectOutcome()
    outcome.stream_ended = True
    wrapper = XmppClient(
      XmppConfig(jid="probe@srv.unit.test", password=SecretStr("pw")), inbound_budgets=InboundXmlBudgets()
    )
    bare = ClientXMPP("probe@srv.unit.test", "pw")
    wrapper._client = bare  # pyright: ignore[reportPrivateUsage]
    wrapper._outcome = outcome  # pyright: ignore[reportPrivateUsage]
    try:
      with self.assertRaises(XmppConnectionError):
        wrapper._require_connect_owner(bare, outcome)  # pyright: ignore[reportPrivateUsage]
    finally:
      wrapper._client = None  # pyright: ignore[reportPrivateUsage]

  def test_reason_text_renders_strings_and_exceptions(self) -> None:
    # slixmpp delivers either the disconnect reason string or the transport exception (client.py);
    # a missing reason names its absence instead of rendering "None".
    self.assertEqual(reason_text(None), "stream lost without a reason")
    self.assertEqual(reason_text("footer timeout"), "footer timeout")
    self.assertEqual(reason_text(ValueError("boom")), "ValueError: boom")

  async def test_success_is_single_shot(self) -> None:
    outcome = _ConnectOutcome()
    outcome.succeed(self._session)
    outcome.fail(XmppClientError("late failure"))
    outcome.record_transport_failure("late transport failure")
    self.assertTrue(outcome.future.done())
    self.assertIsNone(outcome.future.exception())
    self.assertEqual(outcome.future.result(), self._session)

  async def test_failure_wins_over_late_success(self) -> None:
    outcome = _ConnectOutcome()
    error = XmppClientError("first failure")
    outcome.fail(error)
    outcome.succeed(self._session)
    outcome.record_transport_failure("late transport failure")
    self.assertIs(outcome.future.exception(), error)
    self.assertIsNone(outcome.last_transport_failure)

  async def test_transport_failure_is_recorded_while_unsettled(self) -> None:
    outcome = _ConnectOutcome()
    outcome.record_transport_failure("connection refused")
    self.assertEqual(outcome.last_transport_failure, "connection refused")
    self.assertFalse(outcome.future.done())

  async def test_empty_transport_failure_renders_without_blank_detail(self) -> None:
    outcome = _ConnectOutcome()
    outcome.record_transport_failure(None)
    self.assertEqual(outcome.last_transport_failure, "transport failure without a reason")
    outcome.record_transport_failure("")
    self.assertEqual(outcome.last_transport_failure, "transport failure without a reason")
    outcome.record_transport_failure(ConnectionRefusedError())
    self.assertEqual(outcome.last_transport_failure, "ConnectionRefusedError")

  async def test_tls_version_without_socket_is_none(self) -> None:
    client = create_autospec(ClientXMPP, instance=True)
    client.socket = None
    self.assertIsNone(_tls_version(client))


class _ParkedSupervisor(StreamSupervisor):
  """A scripted supervisor whose ``stop`` parks until released: it opens the join window a
  cancellation needs in order to land inside the supervision stop (disconnect's contract,
  client.py). Only ``stop`` is driven by the teardown; the unused inherited configuration and
  collaborators are never touched."""

  def __init__(self) -> None:
    self.release = asyncio.Event()

  async def stop(self) -> None:
    await self.release.wait()


class TeardownResilienceTest(unittest.IsolatedAsyncioTestCase):
  """White-box teardown tests against a slixmpp client whose close never completes.

  A client whose ``disconnected`` future never resolves stands in for a pathological server that
  accepts the stream footer but never closes the transport — a state no scripted real server can
  hold, because slixmpp's own abort fallback fires after two seconds. Mocking the slixmpp client
  object is the declared seam of this wrapper layer (AGENTS.md, "Mock hygiene"); the real-client
  teardown paths are covered by the suites above.
  """

  def _wedged_client(self, disconnected: asyncio.Future[None] | None = None) -> ClientXMPP:
    inner = create_autospec(ClientXMPP, instance=True)
    inner.transport = None
    # A future that never resolves stands in for the pathological server; a test may hand in its
    # own instance to observe it.
    inner.disconnected = disconnected if disconnected is not None else asyncio.Future()
    inner._run_out_filters = None
    return inner

  def client(self) -> XmppClient:
    return XmppClient(
      XmppConfig(jid="probe@srv.unit.test", password=SecretStr("secret-pw"), tls_mode=TlsMode.STARTTLS),
      inbound_budgets=InboundXmlBudgets(),
    )

  async def test_disconnect_fallback_terminates_when_the_stream_never_confirms(self) -> None:
    # The close window bounds the wait for the server's footer acknowledgement: with a client whose
    # `disconnected` future never resolves, disconnect() must still return through the TimeoutError
    # fallback and leave the wrapper disconnected (module docstring: teardown is bounded).
    client = self.client()
    client._client = self._wedged_client()  # pyright: ignore[reportPrivateUsage]
    await client.disconnect(timeout_seconds=0.2)
    self.assertFalse(client.is_connected)
    self.assertIsNone(client._client)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)

  async def test_cancellation_during_teardown_restores_the_lifecycle_state(self) -> None:
    # A cancellation arriving while the teardown waits must propagate after the lifecycle state is
    # restored (class docstring), leaving the wrapper disconnected instead of wedged in connecting.
    client = self.client()
    inner = self._wedged_client()
    client._client = inner  # pyright: ignore[reportPrivateUsage]
    client._state = _ClientState.CONNECTING  # pyright: ignore[reportPrivateUsage]
    task = asyncio.create_task(client._abandon(inner))  # pyright: ignore[reportPrivateUsage]
    await asyncio.sleep(0.1)
    task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await task
    self.assertIs(client._state, _ClientState.DISCONNECTED)  # pyright: ignore[reportPrivateUsage]
    self.assertIsNone(client._client)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)

  async def test_cancellation_during_disconnect_restores_the_lifecycle_state(self) -> None:
    # disconnect() must hold the same teardown-resilience guarantee as _abandon: a cancellation
    # arriving while the close waits propagates after the lifecycle state is restored (class
    # docstring), leaving the wrapper disconnected instead of wedged in connected.
    client = self.client()
    client._client = self._wedged_client()  # pyright: ignore[reportPrivateUsage]
    client._state = _ClientState.CONNECTED  # pyright: ignore[reportPrivateUsage]
    task = asyncio.create_task(client.disconnect(timeout_seconds=5.0))
    await asyncio.sleep(0.1)
    task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await task
    self.assertIs(client._state, _ClientState.DISCONNECTED)  # pyright: ignore[reportPrivateUsage]
    self.assertIsNone(client._client)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)

  async def test_cancellation_during_supervision_stop_propagates_after_restore(self) -> None:
    # The supervision stop is the only teardown step before the lifecycle-state restore (client.py):
    # a cancellation landing inside it must neither skip the remaining teardown (the stream close
    # would never run) nor be swallowed by the stop's join loop — it propagates after the state is
    # restored, exactly like the close-window cancellation above.
    client = self.client()
    client._client = self._wedged_client()  # pyright: ignore[reportPrivateUsage]
    client._state = _ClientState.CONNECTED  # pyright: ignore[reportPrivateUsage]
    parked = _ParkedSupervisor()
    client._supervisor = parked  # pyright: ignore[reportPrivateUsage]
    task = asyncio.create_task(client.disconnect(timeout_seconds=0.2))
    await asyncio.sleep(0.1)  # park the disconnect inside the supervision stop's join window
    task.cancel()
    parked.release.set()
    with self.assertRaises(asyncio.CancelledError):
      await task
    # The remaining teardown ran and the lifecycle state was restored before the propagation.
    self.assertIs(client._state, _ClientState.DISCONNECTED)  # pyright: ignore[reportPrivateUsage]
    self.assertIsNone(client._client)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)

  async def test_disconnect_settles_an_in_flight_connect_outcome(self) -> None:
    # The deterministic abort (class docstring): disconnect() settles the pending connect's outcome
    # before tearing the client down, so the pending connect fails with XmppConnectionError even
    # when the wedged client's teardown emits no slixmpp event at all.
    client = self.client()
    client._client = self._wedged_client()  # pyright: ignore[reportPrivateUsage]
    client._state = _ClientState.CONNECTING  # pyright: ignore[reportPrivateUsage]
    outcome = _ConnectOutcome()
    client._outcome = outcome  # pyright: ignore[reportPrivateUsage]
    await client.disconnect(timeout_seconds=0.2)
    self.assertTrue(outcome.future.done())
    self.assertIsInstance(outcome.future.exception(), XmppConnectionError)
    # The abort marker is the settlement record the teardown log refines on (see _abandon).
    self.assertTrue(outcome.aborted_by_disconnect)
    self.assertIsNone(client._outcome)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)

  async def test_concurrent_close_waits_do_not_cancel_the_shared_disconnected_future(self) -> None:
    # Regression (shared-future poisoning): an aborting disconnect() and the aborted connect's own
    # teardown may wait on the same `disconnected` future concurrently. One waiter's close-window
    # timeout must never cancel the future out from under the sibling — with a plain wait_for, the
    # first timeout cancelled the shared future and the sibling died with a spurious
    # CancelledError nobody requested.
    client = self.client()
    shared: asyncio.Future[None] = asyncio.Future()  # never resolves
    inner = self._wedged_client(shared)
    short = asyncio.create_task(client._close_client(inner, 0.2))  # pyright: ignore[reportPrivateUsage]
    long = asyncio.create_task(client._close_client(inner, 5.5))  # pyright: ignore[reportPrivateUsage]
    await short
    # The short window elapsed while the sibling's window was still running: the shared future
    # must be untouched (a cancelled future would immediately fail the sibling's wait).
    self.assertFalse(shared.done())
    long.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await long
    await assert_quiescent(self)

  async def test_disconnect_survives_a_concurrent_connect_teardown_close_timeout(self) -> None:
    # Direction A of the poisoning: the aborted connect's teardown uses the fixed 5s close window
    # while the aborting disconnect waits a longer caller-supplied window. The teardown's timeout
    # must not cancel the disconnect's wait: disconnect() returns normally after its own window
    # (nobody cancelled it), and the pending connect keeps its documented XmppConnectionError.
    client = self.client()
    inner = self._wedged_client()
    client._client = inner  # pyright: ignore[reportPrivateUsage]
    client._state = _ClientState.CONNECTING  # pyright: ignore[reportPrivateUsage]
    outcome = _ConnectOutcome()
    client._outcome = outcome  # pyright: ignore[reportPrivateUsage]

    async def connect_except_path() -> None:
      # Mirrors connect()'s cleanup after the abort settlement: `await self._abandon(client)`,
      # then re-raise the typed error exactly as connect() does.
      try:
        await outcome.future
      except BaseException:
        await client._abandon(inner)  # pyright: ignore[reportPrivateUsage]
        raise

    aborted = asyncio.create_task(connect_except_path())
    await asyncio.sleep(0)  # park the aborted connect on its settlement future
    await client.disconnect(timeout_seconds=5.5)
    self.assertFalse(client.is_connected)
    with self.assertRaises(XmppConnectionError):
      await aborted
    await assert_quiescent(self)

  async def test_aborted_connect_reports_the_typed_error_when_the_disconnect_close_window_expires_first(self) -> None:
    # Direction B of the poisoning: the aborting disconnect's close window (0.2s) expires before
    # the aborted connect's fixed teardown window (5s). The pending connect must still surface the
    # documented XmppConnectionError instead of the CancelledError the poisoned shared future
    # produced (class docstring: the abort settles the pending connect's outcome deterministically).
    client = self.client()
    inner = self._wedged_client()
    client._client = inner  # pyright: ignore[reportPrivateUsage]
    client._state = _ClientState.CONNECTING  # pyright: ignore[reportPrivateUsage]
    outcome = _ConnectOutcome()
    client._outcome = outcome  # pyright: ignore[reportPrivateUsage]

    async def connect_except_path() -> None:
      # connect()'s cleanup after the abort settlement: `_abandon`, then re-raise the typed error.
      try:
        await outcome.future
      except BaseException:
        await client._abandon(inner)  # pyright: ignore[reportPrivateUsage]
        raise

    aborted = asyncio.create_task(connect_except_path())
    await client.disconnect(timeout_seconds=0.2)
    with self.assertRaises(XmppConnectionError):
      await aborted
    self.assertFalse(client.is_connected)
    await assert_quiescent(self)


class ConnectFailureTest(XmppClientTestCase):
  async def test_untrusted_certificate_is_rejected(self) -> None:
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS, trust_server_cert=False))
    with self.assertRaises(XmppTlsError):
      await client.connect(timeout_seconds=10.0)
    self.assertFalse(client.is_connected)

  async def test_certificate_hostname_mismatch_is_rejected(self) -> None:
    # slixmpp uses the JID domain as SNI and verification name: a JID domain the certificate does not
    # cover must fail the TLS handshake on both transports (issue #12 negative tests).
    server = await self.start_server(tls="direct")
    client = self.client(
      XmppConfig(
        jid="probe@other.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.DIRECT_TLS,
        tls_ca_file=str(server.cert_path),
        host=server.host,
        port=server.port,
      )
    )
    with self.assertRaises(XmppTlsError):
      await client.connect(timeout_seconds=10.0)

  async def test_starttls_hostname_mismatch_is_rejected(self) -> None:
    server = await self.start_server(tls="starttls")
    client = self.client(
      XmppConfig(
        jid="probe@other.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.STARTTLS,
        tls_ca_file=str(server.cert_path),
        host=server.host,
        port=server.port,
      )
    )
    with self.assertRaises(XmppTlsError):
      await client.connect(timeout_seconds=10.0)

  async def test_rejected_authentication(self) -> None:
    server = await self.start_server(tls="direct", reject_auth=True)
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=10.0)

  async def test_pinned_mechanism_missing_on_server(self) -> None:
    # The server offers PLAIN only; pinning SCRAM-SHA-256 leaves no usable mechanism.
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS, sasl_mechanism=SaslMechanism.SCRAM_SHA_256))
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=10.0)

  async def test_unencrypted_session_is_rejected_by_guard(self) -> None:
    # Bind-only features complete a session without any SASL round, the only way a session can end up
    # unencrypted (slixmpp's SASL layer refuses plaintext on its own); the wrapper must refuse it.
    server = await self.start_server(tls="none", advertise_mechanisms=False)
    client = self.client(self.config(server, tls_mode=TlsMode.STARTTLS))
    with self.assertRaises(XmppTlsError):
      await client.connect(timeout_seconds=10.0)

  async def test_starttls_mode_rejects_a_plaintext_only_server(self) -> None:
    # A server that offers no STARTTLS leaves slixmpp's SASL security policy refusing every
    # mechanism on the plaintext stream, so no authentication is ever attempted; the wrapper
    # classifies the refusal as a transport-TLS failure instead of an authentication error
    # (xmpp package docstring), pointing the operator at the TLS mismatch, not the credentials.
    server = await self.start_server(tls="none")
    client = self.client(self.config(server, tls_mode=TlsMode.STARTTLS))
    with self.assertRaises(XmppTlsError) as caught:
      await client.connect(timeout_seconds=10.0)
    self.assertIn("no transport TLS", str(caught.exception))
    self.assertFalse(client.is_connected)

  async def test_encrypted_session_without_authentication_is_rejected(self) -> None:
    # The authentication refusal is independent of the transport-TLS guard: an encrypted stream
    # whose server skips SASL entirely completes no authentication, and the wrapper must reject the
    # session as an authentication failure rather than accept a bound-but-unauthenticated session.
    server = await self.start_server(tls="direct", advertise_mechanisms=False)
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=10.0)
    self.assertFalse(client.is_connected)

  async def test_stream_closed_before_session(self) -> None:
    server = await self.start_server(tls="none", close_after_header=True)
    client = self.client(self.config(server, tls_mode=TlsMode.STARTTLS))
    with self.assertRaises(XmppConnectionError):
      await client.connect(timeout_seconds=10.0)

  async def test_disconnect_from_another_task_aborts_the_pending_connect(self) -> None:
    # The documented concurrent mode (class docstring): disconnect() while connect() is in
    # progress must abort the attempt and fail the pending connect with XmppConnectionError,
    # leaving the wrapper disconnected and the loop quiescent. The dead endpoint makes the
    # connect run out its whole window unless the abort works.
    dead = await self.start_server(tls="none")
    dead_port = dead.port
    await dead.close()
    client = self.client(
      XmppConfig(
        jid="probe@srv.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.STARTTLS,
        host="127.0.0.1",
        port=dead_port,
      )
    )
    connect_task = asyncio.create_task(client.connect(timeout_seconds=60.0))
    await asyncio.sleep(0.2)
    await client.disconnect()
    with self.assertRaises(XmppConnectionError):
      await connect_task
    self.assertFalse(client.is_connected)
    await assert_quiescent(self)

  async def test_concurrent_disconnect_after_settlement_fails_the_pending_connect(self) -> None:
    # Regression: a session that settles while a concurrent disconnect() tears the attempt down
    # must not be reported as success — the wrapper would be left "connected" with no client and
    # wedged until restart (connect() rejected, disconnect() a silent no-op). White-box simulation
    # of the interleaving: the settlement and the completed teardown are applied synchronously, so
    # the connect task cannot run in between and the outcome is deterministic.
    server = await self.start_server(tls="none")
    client = self.client(self.config(server, tls_mode=TlsMode.DISABLED))
    connect_task = asyncio.create_task(client.connect(timeout_seconds=10.0))
    # Yield until the attempt is suspended on its settlement future; the fake server cannot
    # complete a session within these zero-work slices, so the future is still pending.
    for _ in range(1000):
      if client._outcome is not None:  # pyright: ignore[reportPrivateUsage]
        break
      await asyncio.sleep(0)
    outcome = client._outcome  # pyright: ignore[reportPrivateUsage]
    if outcome is None:
      await connect_task  # surface the unexpected connect failure as the test's failure
      self.fail("connect never reached the settlement wait")
    self.assertFalse(outcome.future.done())
    real_client = client._client  # pyright: ignore[reportPrivateUsage]
    outcome.succeed(
      SessionInfo(
        bound_jid=f"probe@{server.domain}/assigned",
        resource="assigned",
        tls_version=None,
        stream_epoch="00000000-0000-0000-0000-000000000002",
        received_at=datetime.now(UTC),
      )
    )
    # The concurrent disconnect completes: lifecycle state, client, and outcome are all reset.
    client._state = _ClientState.DISCONNECTED  # pyright: ignore[reportPrivateUsage]
    client._client = None  # pyright: ignore[reportPrivateUsage]
    client._outcome = None  # pyright: ignore[reportPrivateUsage]
    with self.assertRaises(XmppConnectionError):
      await connect_task
    self.assertFalse(client.is_connected)
    # The simulated disconnect never tore the real attempt down; restore ownership and tear it
    # down for real before the quiescence check.
    client._client = real_client  # pyright: ignore[reportPrivateUsage]
    await client.disconnect()
    await assert_quiescent(self)

  async def test_unreachable_endpoint_times_out(self) -> None:
    server = await self.start_server(tls="none")
    port = server.port
    await server.close()
    client = self.client(
      XmppConfig(
        jid="probe@srv.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.STARTTLS,
        host="127.0.0.1",
        port=port,
      )
    )
    with self.assertRaises(XmppTimeoutError) as caught:
      await client.connect(timeout_seconds=1.5)
    # The timeout names the configured endpoint: slixmpp's DNS-failure payload reports the JID domain,
    # so the endpoint clause is what makes an unusable host value traceable (config.py, "Validation
    # layering" delegates the endpoint grammar to the resolver).
    self.assertIn("no XMPP session within 1.5s (endpoint 127.0.0.1:", str(caught.exception))

  async def test_missing_ca_file_maps_to_typed_tls_error(self) -> None:
    # The CA bundle is read during client construction, before any network I/O; the failure must
    # surface through the typed error hierarchy (class docstring), not as a raw OSError.
    client = self.client(
      XmppConfig(
        jid="probe@srv.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.DIRECT_TLS,
        tls_ca_file="/nonexistent/ca.pem",
        host="127.0.0.1",
        port=5223,
      )
    )
    with self.assertRaises(XmppTlsError):
      await client.connect(timeout_seconds=10.0)
    self.assertFalse(client.is_connected)
    # A wedged wrapper would reject the retry with the "invalid while connecting" lifecycle error;
    # the typed failure repeating proves the state returned to disconnected.
    with self.assertRaises(XmppTlsError):
      await client.connect(timeout_seconds=10.0)

  async def test_unusable_jid_maps_to_typed_client_error(self) -> None:
    # Value validity is delegated to slixmpp's JID parser (config.py, "Validation layering"): this JID
    # loads without configuration errors and the parser rejects it at connect time, so the wrapper's
    # typed mapping is the only JID validation layer.
    client = self.client(
      XmppConfig(
        jid="probe\x01@srv.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.STARTTLS,
      )
    )
    with self.assertRaises(XmppClientError):
      await client.connect(timeout_seconds=10.0)
    self.assertFalse(client.is_connected)

  async def test_cancelled_connect_is_torn_down_completely(self) -> None:
    # Regression: cancelling the task awaiting connect() must tear the attempt down exactly like a
    # typed failure. Without the BaseException cleanup, the slixmpp retry loop survives, the state
    # stays connecting (wedging follow-up connects), and the loop could later establish a session
    # nobody owns on the exclusively-owned account.
    dead = await self.start_server(tls="none")
    dead_port = dead.port
    await dead.close()
    client = self.client(
      XmppConfig(
        jid="probe@srv.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.STARTTLS,
        host="127.0.0.1",
        port=dead_port,
      )
    )
    task = asyncio.create_task(client.connect(timeout_seconds=60.0))
    await asyncio.sleep(0.5)
    task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await task
    self.assertIs(client._state, _ClientState.DISCONNECTED)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)
    # The wrapper accepts a fresh connect afterwards: it fails with the endpoint's own timeout, not
    # the "connect() is invalid while the client is connecting" lifecycle error of a wedged wrapper.
    with self.assertRaises(XmppTimeoutError) as caught:
      await client.connect(timeout_seconds=1.5)
    self.assertIn("no XMPP session within 1.5s", str(caught.exception))


class AddressSelectionTest(XmppClientTestCase):
  async def test_explicit_endpoint_bypasses_discovery(self) -> None:
    # srv.unit.test has no DNS records: only the explicit host/port pair can reach the fake server,
    # so a successful connect proves discovery was bypassed (issue #12 address-selection cases).
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    session = await client.connect(timeout_seconds=10.0)
    self.assertEqual(session.bound_jid, f"probe@{server.domain}/srv-assigned")

  async def test_production_discovery_delegates_to_slixmpp(self) -> None:
    # Without host/port the wrapper calls connect() bare: address selection is slixmpp's SRV
    # resolution (package docstring). No DNS exists for the .test domain, so the bounded window
    # expires while slixmpp's retry loop keeps failing — and the cleanup must stop it.
    client = self.client(
      XmppConfig(jid="probe@srv.unit.test", password=SecretStr("secret-pw"), tls_mode=TlsMode.STARTTLS)
    )
    with self.assertRaises(XmppTimeoutError) as caught:
      await client.connect(timeout_seconds=2.0)
    # Discovery has no configured endpoint, so the timeout names none (the endpoint clause of the
    # timeout error is reserved for the explicit host/port pair).
    self.assertIn("no XMPP session within 2.0s", str(caught.exception))
    self.assertNotIn("endpoint", str(caught.exception))


class DisconnectCycleTest(XmppClientTestCase):
  async def test_disconnect_is_idempotent_and_the_wrapper_reconnects(self) -> None:
    server = await self.start_server(tls="direct")
    client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
    await client.connect()
    await client.disconnect()
    self.assertFalse(client.is_connected)
    await client.disconnect()
    session = await client.connect()
    self.assertTrue(client.is_connected)
    self.assertEqual(session.resource, "srv-assigned")

  async def test_repeated_cycles_leak_nothing(self) -> None:
    server = await self.start_server(tls="direct")
    for _ in range(3):
      client = self.client(self.config(server, tls_mode=TlsMode.DIRECT_TLS))
      await client.connect()
      await client.ping()
      await client.disconnect()
      await assert_quiescent(self)
