"""Unit tests for the runtime status owner (src/xmpp_api_bridge/runtime_status.py).

Every test drives the real owner in-process: the module owns no I/O and has no collaborators, so no mock is
required (AGENTS.md, "Mock hygiene"). Row references point at the State Transitions table in
docs/40-Health-Probe.md. Row 11 ("process exited or event loop cannot respond") describes the absence of a
running process, so an in-process owner test cannot observe it and no test exists for it here.
"""

import asyncio
import dataclasses
import unittest

from xmpp_api_bridge.runtime_status import (
  BridgeState,
  DegradedReason,
  RuntimeStatus,
  RuntimeStatusProvider,
  RuntimeStatusSnapshot,
  XmppState,
)

# Liveness is DOWN exactly while one of these latches exists (docs/40-Health-Probe.md, Liveness Semantics).
_TERMINAL_SET = frozenset({DegradedReason.INGESTION_DELIVERY_FAILURE, DegradedReason.STARTUP_FAILURE})


def _confirmed_owner() -> RuntimeStatus:
  """Return an owner with every Phase 0 infrastructure condition satisfied and required RPC still absent."""
  owner = RuntimeStatus()
  owner.mark_storage_ready()
  owner.set_nats_transport_available(True)
  owner.set_stream_validated(True)
  owner.mark_first_boundary_confirmed()
  return owner


def _ready_owner() -> RuntimeStatus:
  """Return a fully ready owner: every readiness condition holds."""
  owner = _confirmed_owner()
  owner.set_rpc_subscriptions_installed(True)
  return owner


def _assert_snapshot_invariants(test: unittest.TestCase, snapshot: RuntimeStatusSnapshot) -> None:
  """The derived decisions must always agree with the single degraded_reason source."""
  test.assertEqual(snapshot.is_ready, snapshot.degraded_reason is None)
  test.assertEqual(snapshot.state, BridgeState.READY if snapshot.degraded_reason is None else BridgeState.DEGRADED)
  test.assertEqual(snapshot.is_up, snapshot.degraded_reason not in _TERMINAL_SET)


class EnumContractTest(unittest.TestCase):
  """The enum string values are wire-visible through the future status.get payload (nats-schema.yaml,
  BridgeStatus) and must not drift from the documented names."""

  def test_degraded_reason_values_match_the_documented_base_values(self) -> None:
    self.assertEqual(
      [reason.value for reason in DegradedReason],
      [
        "AWAITING_FIRST_STREAM",
        "NATS_UNAVAILABLE",
        "INGESTION_DELIVERY_FAILURE",
        "STARTUP_FAILURE",
        "SHUTTING_DOWN",
      ],
    )

  def test_xmpp_state_values_match_the_schema(self) -> None:
    self.assertEqual([state.value for state in XmppState], ["CONNECTED", "DISCONNECTED", "RECONNECTING"])

  def test_bridge_state_values_match_the_schema(self) -> None:
    self.assertEqual([state.value for state in BridgeState], ["READY", "DEGRADED"])


class SnapshotTest(unittest.TestCase):
  def test_initial_snapshot_reports_startup_in_progress(self) -> None:
    snapshot = RuntimeStatus().snapshot()
    self.assertIs(snapshot.degraded_reason, DegradedReason.AWAITING_FIRST_STREAM)
    self.assertIs(snapshot.xmpp_state, XmppState.DISCONNECTED)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.state, BridgeState.DEGRADED)
    self.assertTrue(snapshot.is_up)

  def test_snapshot_is_frozen(self) -> None:
    snapshot = _ready_owner().snapshot()
    # The dynamic call form exists only to reach the runtime check: pyright statically rejects the direct
    # assignment to a frozen dataclass field, which is exactly the regression this test guards.
    field = "degraded_reason"
    with self.assertRaises(dataclasses.FrozenInstanceError):
      setattr(snapshot, field, None)

  def test_snapshot_is_isolated_from_later_transitions(self) -> None:
    owner = RuntimeStatus()
    before = owner.snapshot()
    owner.mark_storage_ready()
    owner.set_nats_transport_available(True)
    owner.set_stream_validated(True)
    owner.set_rpc_subscriptions_installed(True)
    owner.mark_first_boundary_confirmed()
    self.assertIs(before.degraded_reason, DegradedReason.AWAITING_FIRST_STREAM)
    self.assertTrue(owner.snapshot().is_ready)

  def test_repeated_reads_without_transitions_are_stable(self) -> None:
    owner = _ready_owner()
    self.assertEqual(owner.snapshot(), owner.snapshot())
    self.assertTrue(owner.snapshot().is_ready)


class StateTableRowTest(unittest.TestCase):
  """One test per row of the State Transitions table (docs/40-Health-Probe.md)."""

  def test_row_1_startup_in_progress(self) -> None:
    snapshot = RuntimeStatus().snapshot()
    self.assertTrue(snapshot.is_up)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.degraded_reason, DegradedReason.AWAITING_FIRST_STREAM)

  def test_row_2_steady_state_ready(self) -> None:
    snapshot = _ready_owner().snapshot()
    self.assertTrue(snapshot.is_up)
    self.assertTrue(snapshot.is_ready)
    self.assertIsNone(snapshot.degraded_reason)

  def test_row_3_outstanding_publication_does_not_flap(self) -> None:
    # The owner deliberately exposes no pending-publication condition (row 3): the publication path reports
    # only a definitive failure, so backpressure never changes a probe decision through this module.
    ready = _ready_owner()
    degraded = _confirmed_owner()
    for _ in range(3):
      self.assertTrue(ready.snapshot().is_ready)
      self.assertFalse(degraded.snapshot().is_ready)

  def test_row_4_nats_transport_unavailable_is_recoverable(self) -> None:
    owner = _ready_owner()
    owner.set_nats_transport_available(False)
    snapshot = owner.snapshot()
    self.assertTrue(snapshot.is_up)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    # Recovery column: reconnection alone is not enough; the stream must be validated again first.
    owner.set_nats_transport_available(True)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_stream_validated(True)
    self.assertTrue(owner.snapshot().is_ready)

  def test_row_5_xmpp_loss_leaves_the_decision_unchanged(self) -> None:
    owner = _ready_owner()
    owner.set_xmpp_state(XmppState.DISCONNECTED)
    snapshot = owner.snapshot()
    self.assertTrue(snapshot.is_ready)
    self.assertIsNone(snapshot.degraded_reason)
    self.assertIs(snapshot.xmpp_state, XmppState.DISCONNECTED)
    owner.set_xmpp_state(XmppState.RECONNECTING)
    self.assertTrue(owner.snapshot().is_ready)
    self.assertIs(owner.snapshot().xmpp_state, XmppState.RECONNECTING)

  def test_row_6_confirmed_boundary_without_bootstrap_gate_stays_ready(self) -> None:
    # The outbound send gate is owned by the XMPP send path (row 6); the owner models no bootstrap condition,
    # so a confirmed boundary leaves the readiness decision alone.
    self.assertTrue(_ready_owner().snapshot().is_ready)

  def test_row_7_downstream_lag_does_not_transition(self) -> None:
    # Retention, consumer progress, and acknowledgement belong to NATS and the downstream (row 7); the owner
    # models no condition for them.
    self.assertTrue(_ready_owner().snapshot().is_ready)

  def test_row_8_ingestion_failure_latches_terminal(self) -> None:
    owner = _ready_owner()
    owner.latch_ingestion_delivery_failure()
    snapshot = owner.snapshot()
    self.assertFalse(snapshot.is_up)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)
    # A late PubAck or any reconnect cannot clear the latch: there is no clearing API, and re-reporting every
    # recoverable condition must leave the terminal reason in place.
    owner.mark_first_boundary_confirmed()
    owner.set_nats_transport_available(True)
    owner.set_stream_validated(True)
    owner.set_rpc_subscriptions_installed(True)
    owner.set_xmpp_state(XmppState.CONNECTED)
    after = owner.snapshot()
    self.assertFalse(after.is_up)
    self.assertFalse(after.is_ready)
    self.assertIs(after.degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)

  def test_row_9_startup_failure_latches_terminal(self) -> None:
    owner = _ready_owner()
    owner.latch_startup_failure()
    snapshot = owner.snapshot()
    self.assertFalse(snapshot.is_up)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.degraded_reason, DegradedReason.STARTUP_FAILURE)
    # Even a full recovery cycle of every transient condition cannot clear the latch.
    owner.set_nats_transport_available(False)
    owner.set_nats_transport_available(True)
    owner.set_stream_validated(True)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.STARTUP_FAILURE)

  def test_row_10_graceful_shutdown_keeps_liveness_up(self) -> None:
    owner = _ready_owner()
    owner.mark_shutting_down()
    snapshot = owner.snapshot()
    self.assertTrue(snapshot.is_up)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.degraded_reason, DegradedReason.SHUTTING_DOWN)


class ReasonPrecedenceTest(unittest.TestCase):
  def test_terminal_reason_beats_transient_and_shutdown(self) -> None:
    owner = _ready_owner()
    owner.latch_ingestion_delivery_failure()
    owner.set_nats_transport_available(False)
    owner.mark_shutting_down()
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)

  def test_ingestion_is_reported_before_startup_when_both_latched(self) -> None:
    owner = _ready_owner()
    owner.latch_startup_failure()
    owner.latch_ingestion_delivery_failure()
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)

  def test_terminal_reason_beats_awaiting_first_stream_before_the_boundary(self) -> None:
    owner = RuntimeStatus()
    owner.latch_startup_failure()
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.STARTUP_FAILURE)

  def test_shutdown_beats_transient_reasons(self) -> None:
    owner = _ready_owner()
    owner.mark_shutting_down()
    owner.set_nats_transport_available(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.SHUTTING_DOWN)

  def test_shutdown_beats_awaiting_first_stream(self) -> None:
    owner = RuntimeStatus()
    owner.mark_shutting_down()
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.SHUTTING_DOWN)

  def test_awaiting_first_stream_beats_nats_unavailable_before_the_boundary(self) -> None:
    owner = RuntimeStatus()
    owner.set_nats_transport_available(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.AWAITING_FIRST_STREAM)

  def test_nats_unavailable_identifies_transient_loss_after_the_boundary(self) -> None:
    owner = _ready_owner()
    owner.set_nats_transport_available(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)

  def test_rpc_installation_gap_reports_nats_unavailable_while_transport_stays_connected(self) -> None:
    # Clarified precedence rule (docs/40-Health-Probe.md, State Transitions): subscription installation belongs
    # to the same readiness condition as transport and stream validation. This is the real Phase 0 composition
    # state, and it must not become READY (issue acceptance criterion).
    snapshot = _confirmed_owner().snapshot()
    self.assertFalse(snapshot.is_ready)
    self.assertTrue(snapshot.is_up)
    self.assertIs(snapshot.degraded_reason, DegradedReason.NATS_UNAVAILABLE)


class FirstBoundaryTest(unittest.TestCase):
  def test_boundary_confirmation_is_sticky_across_xmpp_reconnects(self) -> None:
    owner = _ready_owner()
    owner.set_xmpp_state(XmppState.CONNECTED)
    owner.set_xmpp_state(XmppState.DISCONNECTED)
    owner.set_xmpp_state(XmppState.RECONNECTING)
    # A regression to AWAITING_FIRST_STREAM would surface as NOT_READY; readiness stays instead.
    self.assertTrue(owner.snapshot().is_ready)

  def test_losing_transport_after_the_boundary_reports_nats_unavailable_not_awaiting(self) -> None:
    owner = _ready_owner()
    owner.set_nats_transport_available(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)


class XmppIndependenceTest(unittest.TestCase):
  def test_xmpp_transitions_never_change_readiness_or_liveness(self) -> None:
    for state in XmppState:
      with self.subTest(state=state):
        owner = _confirmed_owner()
        baseline = owner.snapshot()
        owner.set_xmpp_state(state)
        snapshot = owner.snapshot()
        _assert_snapshot_invariants(self, snapshot)
        self.assertIs(snapshot.degraded_reason, baseline.degraded_reason)
        self.assertTrue(snapshot.is_up)
        self.assertFalse(snapshot.is_ready)
        self.assertIs(snapshot.xmpp_state, state)


class StreamValidationTest(unittest.TestCase):
  def test_every_transport_transition_requires_fresh_validation(self) -> None:
    owner = _ready_owner()
    # A validation reported while the transport is down must not survive the transition, in either direction:
    # readiness requires validation for the current connection (row 4 recovery column).
    owner.set_nats_transport_available(False)
    owner.set_stream_validated(True)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_nats_transport_available(True)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_stream_validated(True)
    self.assertTrue(owner.snapshot().is_ready)

  def test_redundant_transport_reports_keep_the_recorded_validation(self) -> None:
    # Only an actual availability transition invalidates validation (module docstring, Transition rules): a
    # reporting layer that re-reports the unchanged value must not knock a ready bridge out of READY.
    owner = _ready_owner()
    owner.set_nats_transport_available(True)
    self.assertTrue(owner.snapshot().is_ready)
    # Each loss and restoration is a real transition and invalidates the previous validation again.
    owner.set_nats_transport_available(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_nats_transport_available(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_nats_transport_available(True)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_stream_validated(True)
    self.assertTrue(owner.snapshot().is_ready)

  def test_explicit_false_validation_report_withdraws_readiness(self) -> None:
    # The validator owns the validation result for the current connection and may withdraw it explicitly;
    # readiness must follow the reported value in both directions.
    owner = _ready_owner()
    owner.set_stream_validated(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_stream_validated(True)
    self.assertTrue(owner.snapshot().is_ready)


class RpcSubscriptionTest(unittest.TestCase):
  def test_subscription_removal_withdraws_readiness_until_reinstalled(self) -> None:
    # The RPC layer owns the installation condition (module docstring) and may retract it, for example to
    # reinstall subscriptions after a reconnect; readiness must drop and return with the installation state.
    owner = _ready_owner()
    owner.set_rpc_subscriptions_installed(False)
    self.assertIs(owner.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
    owner.set_rpc_subscriptions_installed(True)
    self.assertTrue(owner.snapshot().is_ready)


class TerminalLatchTest(unittest.TestCase):
  def test_repeated_latching_is_idempotent(self) -> None:
    owner = _ready_owner()
    owner.latch_ingestion_delivery_failure()
    owner.latch_ingestion_delivery_failure()
    owner.latch_startup_failure()
    owner.latch_startup_failure()
    snapshot = owner.snapshot()
    self.assertIs(snapshot.degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)
    self.assertFalse(snapshot.is_up)


class ProviderInterfaceTest(unittest.TestCase):
  def test_owner_satisfies_the_read_only_provider_protocol(self) -> None:
    # The probe listener receives only the provider interface (AGENTS.md, "Single runtime-status home"); the
    # structural checks prove the owner injects wherever a RuntimeStatusProvider is expected.
    owner = _ready_owner()
    self.assertIsInstance(owner, RuntimeStatusProvider)
    provider: RuntimeStatusProvider = owner
    self.assertTrue(provider.snapshot().is_ready)


class ConcurrencyTest(unittest.IsolatedAsyncioTestCase):
  """Snapshots and transitions must be deterministic under concurrent asyncio access (issue acceptance)."""

  async def test_concurrent_writers_and_readers_keep_decisions_coherent(self) -> None:
    owner = _confirmed_owner()
    stop = asyncio.Event()

    async def toggle_transport() -> None:
      available = True
      while not stop.is_set():
        owner.set_nats_transport_available(available)
        available = not available
        await asyncio.sleep(0)

    async def cycle_xmpp_state() -> None:
      states = (XmppState.CONNECTED, XmppState.DISCONNECTED, XmppState.RECONNECTING)
      index = 0
      while not stop.is_set():
        owner.set_xmpp_state(states[index % len(states)])
        index += 1
        await asyncio.sleep(0)

    async def read_snapshots() -> None:
      while not stop.is_set():
        _assert_snapshot_invariants(self, owner.snapshot())
        await asyncio.sleep(0)

    tasks = [
      asyncio.create_task(toggle_transport()),
      asyncio.create_task(cycle_xmpp_state()),
      asyncio.create_task(read_snapshots()),
      asyncio.create_task(read_snapshots()),
    ]
    for _ in range(100):
      _assert_snapshot_invariants(self, owner.snapshot())
      await asyncio.sleep(0)
    stop.set()
    # Every created task is joined before the test returns (AGENTS.md, "Coverage rules for tests").
    await asyncio.gather(*tasks)
    # Deterministic epilogue: the transport's return reports no transition on top of the churn, which has
    # already invalidated validation, and the required RPC subscriptions stay absent, so every settled state
    # of the Phase 0 composition remains NOT_READY and UP.
    owner.set_nats_transport_available(True)
    snapshot = owner.snapshot()
    self.assertTrue(snapshot.is_up)
    self.assertFalse(snapshot.is_ready)
    self.assertIs(snapshot.degraded_reason, DegradedReason.NATS_UNAVAILABLE)

  async def test_terminal_latch_is_permanent_under_concurrent_reads(self) -> None:
    owner = _ready_owner()
    latched = asyncio.Event()

    async def churn_then_latch() -> None:
      owner.set_nats_transport_available(False)
      await asyncio.sleep(0)
      owner.set_nats_transport_available(True)
      await asyncio.sleep(0)
      owner.set_stream_validated(True)
      owner.latch_ingestion_delivery_failure()
      latched.set()

    async def read_snapshots() -> None:
      while not latched.is_set():
        _assert_snapshot_invariants(self, owner.snapshot())
        await asyncio.sleep(0)
      # The latch has been set; no subsequent read may see the bridge ready or UP again.
      snapshot = owner.snapshot()
      self.assertIs(snapshot.degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)
      self.assertFalse(snapshot.is_ready)
      self.assertFalse(snapshot.is_up)

    reader = asyncio.create_task(read_snapshots())
    await churn_then_latch()
    await asyncio.gather(reader)
