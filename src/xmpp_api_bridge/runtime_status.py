"""Typed runtime status: one owner of the bridge's readiness and liveness decision.

The behavioral contract lives in docs/40-Health-Probe.md (State Transitions) and
docs/20-NATS-Producer.md (Publication Failure, Readiness, and Recovery); this module implements it and the
docs remain the design source of truth.

The owner models every readiness condition independently, and each condition is reported only by the layer that
owns it:

- storage recovery and exclusive lock ownership (``mark_storage_ready``, called once by the application
  coordinator after the staged startup recovered and locked the storage);
- NATS transport availability (``set_nats_transport_available``, called by the NATS wrapper's connection
  observations);
- expected-stream validation for the current connection (``set_stream_validated``, called by the stream
  validator);
- required RPC subscription installation (``set_rpc_subscriptions_installed``, called by the RPC layer once it
  exists; deliberately absent during Phase 0, which is why the real composition cannot become READY);
- the first PubAck for an XMPP stream boundary (``mark_first_boundary_confirmed``, called by the publication
  layer);
- XMPP transport activity (``set_xmpp_state``, called by the composition root's transition callback at
  observation time and by the application coordinator's own lifecycle transitions (the first connection
  attempt's start and its typed outcome included); the wrapper reports no
  transition for a wrapper-initiated teardown); tracked for diagnostics and the
  future ``status.get`` RPC, but never readiness-affecting;
- the process-lifetime terminal latches: ``INGESTION_DELIVERY_FAILURE`` (definitive publication failure) and
  ``STARTUP_FAILURE`` (terminal storage or startup failure after listener startup);
- graceful shutdown (``mark_shutting_down``), which withdraws readiness while liveness stays UP until the event
  loop stops.

Reason precedence (docs/40-Health-Probe.md, State Transitions): ``INGESTION_DELIVERY_FAILURE`` before
``STARTUP_FAILURE``; both terminal latches precede ``SHUTTING_DOWN``; ``SHUTTING_DOWN`` precedes the transient
reasons; before the first confirmed boundary ``AWAITING_FIRST_STREAM`` covers the whole startup phase including
storage recovery; afterwards ``NATS_UNAVAILABLE`` identifies any unsatisfied NATS-group condition, which per the
same precedence paragraph includes a required-RPC installation gap while the transport stays connected.
``degradedReason`` is null exactly in the ready state.

Transition rules: the ``mark_*`` and ``latch_*`` conditions are sticky and idempotent, and no API clears a
latch, so a late PubAck, a NATS reconnect, or an XMPP reconnect cannot clear a terminal failure. Every NATS
transport transition invalidates the previous stream validation, because readiness requires fresh validation for
the current connection (docs/40-Health-Probe.md, NATS_UNAVAILABLE recovery column). A redundant report of an
unchanged value is not a transition and preserves the recorded validation; the reporting discipline this requires
from the transport layer is defined in docs/20-NATS-Producer.md (Publication Failure, Readiness, and Recovery).

Concurrency contract: every method is synchronous and must be called on the bridge's single asyncio event loop
(AGENTS.md, "Single event loop"). A transition completes without yielding, so snapshots and transitions are
deterministic under concurrent asyncio tasks without locks.

Public API: ``DegradedReason``, ``XmppState``, ``BridgeState``, ``RuntimeStatusSnapshot``,
``RuntimeStatusProvider``, and ``RuntimeStatus``. Consumers that must not mutate state, above all the probe
listener, receive a ``RuntimeStatusProvider`` and can only read one snapshot at a time.
"""

import logging
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

_LOGGER = logging.getLogger(__name__)


class DegradedReason(StrEnum):
  """Primary stable cause while the bridge is DEGRADED (docs/40-Health-Probe.md, State Transitions)."""

  AWAITING_FIRST_STREAM = "AWAITING_FIRST_STREAM"
  NATS_UNAVAILABLE = "NATS_UNAVAILABLE"
  INGESTION_DELIVERY_FAILURE = "INGESTION_DELIVERY_FAILURE"
  STARTUP_FAILURE = "STARTUP_FAILURE"
  SHUTTING_DOWN = "SHUTTING_DOWN"


class XmppState(StrEnum):
  """XMPP transport activity, independent of readiness (docs/30-NATS-RPC.md, Runtime Status and Diagnostics)."""

  CONNECTED = "CONNECTED"
  DISCONNECTED = "DISCONNECTED"
  RECONNECTING = "RECONNECTING"


class BridgeState(StrEnum):
  """Readiness decision shared by HTTP /ready and the future status.get RPC (docs/30-NATS-RPC.md)."""

  READY = "READY"
  DEGRADED = "DEGRADED"


# Liveness is DOWN exactly while one of these process-lifetime latches exists (docs/40-Health-Probe.md,
# Liveness Semantics); every other condition, including graceful shutdown, leaves the probe answerable as UP.
_TERMINAL_REASONS = frozenset({DegradedReason.INGESTION_DELIVERY_FAILURE, DegradedReason.STARTUP_FAILURE})


@dataclass(frozen=True, slots=True)
class RuntimeStatusSnapshot:
  """Immutable point-in-time view of the runtime state.

  ``degraded_reason`` is null exactly in the ready state and otherwise names the primary stable cause; the
  derived properties expose the three probe-facing decisions from this one source.
  """

  degraded_reason: DegradedReason | None
  xmpp_state: XmppState

  @property
  def is_ready(self) -> bool:
    """True exactly when every readiness condition holds; HTTP /ready would answer 200."""
    return self.degraded_reason is None

  @property
  def state(self) -> BridgeState:
    """The BridgeStatus.state decision; READY here corresponds to HTTP 200 from /ready."""
    return BridgeState.READY if self.degraded_reason is None else BridgeState.DEGRADED

  @property
  def is_up(self) -> bool:
    """True while liveness is UP; only a latched terminal failure makes /health answer DOWN."""
    return self.degraded_reason not in _TERMINAL_REASONS


@runtime_checkable
class RuntimeStatusProvider(Protocol):
  """Read-only snapshot source for consumers that must not mutate state.

  Neither probe endpoint changes the snapshot or triggers a recovery action (docs/40-Health-Probe.md), so the
  probe listener receives only this interface, never the mutating owner.
  """

  def snapshot(self) -> RuntimeStatusSnapshot:
    """Return one consistent local snapshot."""
    ...


class RuntimeStatus:
  """Single owner of the readiness and liveness decision; the module docstring defines the full contract."""

  def __init__(self) -> None:
    self._storage_ready = False
    self._nats_transport_available = False
    self._stream_validated = False
    self._rpc_subscriptions_installed = False
    self._first_boundary_confirmed = False
    self._xmpp_state = XmppState.DISCONNECTED
    self._ingestion_failure = False
    self._startup_failure = False
    self._shutting_down = False

  # Condition setters: each is called only by the layer that owns the condition (module docstring).

  def mark_storage_ready(self) -> None:
    """Record that local OMEMO storage has recovered and the process holds its exclusive lock (sticky)."""
    self._storage_ready = True

  def set_nats_transport_available(self, available: bool) -> None:
    """Record NATS transport availability; only a real value transition invalidates the previous validation."""
    if self._nats_transport_available != available:
      self._stream_validated = False
    self._nats_transport_available = available

  def set_stream_validated(self, validated: bool) -> None:
    """Record the expected-stream validation result for the current NATS connection."""
    self._stream_validated = validated

  def set_rpc_subscriptions_installed(self, installed: bool) -> None:
    """Record whether the required RPC subscriptions are installed."""
    self._rpc_subscriptions_installed = installed

  def mark_first_boundary_confirmed(self) -> None:
    """Record the process's first PubAck for an XMPP stream boundary (sticky; reconnects never regress it)."""
    self._first_boundary_confirmed = True

  def set_xmpp_state(self, state: XmppState) -> None:
    """Record XMPP transport activity; never affects readiness (docs/40-Health-Probe.md, State Transitions)."""
    self._xmpp_state = state

  def latch_ingestion_delivery_failure(self) -> None:
    """Latch a definitive publication failure for the remaining process lifetime (docs/20-NATS-Producer.md)."""
    if self._ingestion_failure:
      return
    self._ingestion_failure = True
    _LOGGER.error(
      "Ingestion delivery failure latched: readiness is withdrawn and liveness is DOWN for the remaining "
      "process lifetime; a late PubAck or reconnect cannot clear it, and recovery requires a new process."
    )

  def latch_startup_failure(self) -> None:
    """Latch a terminal storage or startup failure after listener startup (docs/40-Health-Probe.md)."""
    if self._startup_failure:
      return
    self._startup_failure = True
    _LOGGER.error(
      "Startup failure latched: readiness is withdrawn and liveness is DOWN for the remaining process "
      "lifetime; recovery requires correcting the cause and a new-process startup."
    )

  def mark_shutting_down(self) -> None:
    """Record that graceful shutdown began: readiness is withdrawn while liveness stays UP until the loop stops."""
    self._shutting_down = True

  # Read side.

  def snapshot(self) -> RuntimeStatusSnapshot:
    """Return one consistent local snapshot; a caller never observes a partially applied transition."""
    return RuntimeStatusSnapshot(degraded_reason=self._degraded_reason(), xmpp_state=self._xmpp_state)

  def _degraded_reason(self) -> DegradedReason | None:
    """Resolve the primary stable cause under the documented precedence (module docstring)."""
    if self._ingestion_failure:
      return DegradedReason.INGESTION_DELIVERY_FAILURE
    if self._startup_failure:
      return DegradedReason.STARTUP_FAILURE
    if self._shutting_down:
      return DegradedReason.SHUTTING_DOWN
    if not (self._storage_ready and self._first_boundary_confirmed):
      # Startup is still in progress (docs/40-Health-Probe.md, State Transitions, first row): storage recovery
      # and the first confirmed boundary are its milestones, folded into one reason until the boundary lands.
      return DegradedReason.AWAITING_FIRST_STREAM
    if not (self._nats_transport_available and self._stream_validated and self._rpc_subscriptions_installed):
      # Any unsatisfied NATS-group condition, including a required-RPC installation gap while the transport
      # stays connected (docs/40-Health-Probe.md, State Transitions, precedence paragraph).
      return DegradedReason.NATS_UNAVAILABLE
    return None
