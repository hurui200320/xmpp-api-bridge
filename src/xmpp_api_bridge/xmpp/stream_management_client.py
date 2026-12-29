"""The slixmpp client subclass driving the XEP-0198 handled gate's client-side seams (issue #16;
docs/20-NATS-Producer.md, Inbound XML Admission).

The gate itself (the publication-aware handled counter) lives in ``stream_management.py``, and the
wrapper's own resume and enable rounds in ``stream_management_rounds.py``; this module holds the
client subclass ``_build_client`` (client.py) always constructs. The extension changes nothing for a
server that never offers stream management: the gate is inert until the feature is negotiated.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.xmpp``.

Package-internal API: ``StreamManagementClientXMPP``.
"""

import asyncio
from typing import cast

from xmpp_api_bridge.xmpp.admission import AdmissionClientXMPP
from xmpp_api_bridge.xmpp.stream_management import stream_management_gate


class StreamManagementClientXMPP(AdmissionClientXMPP):
  """The admission client extended with the gate's drain seam and the condemned-stream rule.

  ``_build_client`` (client.py) always constructs this class: the gate is inert until the server
  negotiates stream management, so the extension changes nothing for a server that never offers the
  feature. The drain seam completes the internally settled entries of each ``data_received`` drain
  (stream_management.py), every stream-error close discards the resumption state — the wrapper's own
  closes through ``close_stream_with_error``, the stock framing-violation close through the
  close latch this subclass observes after the admission layer sets it, and a peer-sent
  ``<stream:error>`` through the gate's own event handler (docs/20, Inbound XML
  Admission: a condemned stream does not attempt resumption) — and a cleanly ended stream latches the
  gate's write paths while the resumption state is kept (stream_management.py, the write latch): the
  wrapper's own teardown at the ``disconnect`` call itself (the override below, because slixmpp
  schedules the footer-writing task and a latch at its first step would leave a one-turn commit
  window), the library seam through the ``_end_stream_wait`` backstop, and the peer's closing footer
  through the drain seam's footer branch.
  """

  def disconnect(
    self, wait: float | int = 2.0, reason: str | None = None, ignore_send_queue: bool = False
  ) -> asyncio.Future[None]:
    # The footer is written by a task slixmpp schedules (``_end_stream_wait``, or the
    # send-queue-draining variant that awaits it), not synchronously: latch at the call itself, so a
    # commit landing before that task's first step — an already queued PubAck completion at shutdown,
    # for example — is refused instead of enqueueing an acknowledgement behind the closing tag
    # (stream_management.py, the write latch; verified). Every transport-backed ``disconnect`` branch
    # writes the footer, so the transport check mirrors exactly the footer-writing paths; the
    # no-transport branch fires ``disconnected`` directly and writes nothing. The latch keeps the
    # resumption state (docs/10), and the gate resets with the establishment that follows.
    if self.transport is not None:
      stream_management_gate(self).note_stream_ended()
    return cast(
      "asyncio.Future[None]",
      super().disconnect(wait, reason, ignore_send_queue),  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType] — slixmpp's disconnect is untyped
    )

  def data_received(self, data: bytes | str) -> None:
    super().data_received(data)
    gate = stream_management_gate(self)
    if self.stream_close_latched:
      # The latch covers every stream-error close of this stream: the wrapper's own closes already
      # condemned the gate in close_stream_with_error (idempotent here), and the stock
      # framing-violation close — which the admission layer surfaces through the same latch without
      # a close of its own — gets the discard (and with it the condemnation) now, so a condemned
      # stream never attempts a resumption whose session the server destroyed with the stream error
      # (docs/20, Inbound XML Admission). Nothing may follow the stream error on the wire, so the
      # drain's entries stay unresolved and the establishment that follows resets the gate (module
      # docstring); the gate's write paths read the condemnation flag, not this latch.
      gate.discard_resumption_state()
      return
    if self.stream_footer_seen:
      # The peer ended the stream cleanly: nothing may follow the closing tag on the wire (docs/20,
      # Inbound XML Admission), so the drain that carried the footer latches the gate's write paths
      # instead of completing its entries — its unresolved work is dropped by the establishment
      # that follows (stream_management.py, the write latch), and the recovery's ``<resume>`` is
      # answered with ``<failed/>`` because the resumption state is kept (docs/10).
      gate.note_stream_ended()
      return
    # The drain's internally settled handling is settled: the admission replies (if any) are
    # issued or dropped, and protocol replies issued inside the drain are on their way. Replies
    # the library issues through scheduled coroutines are only initiated at this point, which the
    # drain seam's blanket completion accepts (complete_internally_settled; docs/99-TODO.md).
    gate.complete_internally_settled()

  async def _end_stream_wait(self, wait: int | float = 2, reason: str | None = None) -> None:
    # The backstop for callers that reach the library seam directly (slixmpp's ``disconnect``
    # schedules this coroutine, and its send-queue-draining variant awaits it): the wrapper's own
    # teardowns already latched at the ``disconnect`` call (the override above), so this latch only
    # covers a footer write no ``disconnect`` call owned. Nothing may follow the footer on the wire
    # (docs/20, Inbound XML Admission; stream_management.py, ``note_stream_ended``). The latch keeps
    # the resumption state (docs/10), and the gate resets with the establishment that follows.
    stream_management_gate(self).note_stream_ended()
    await super()._end_stream_wait(wait, reason)

  def close_stream_with_error(self, condition: str, detail: str) -> None:
    # Discard before the close so the condemned stream's resumption identity is gone regardless of
    # the close's own outcome (stream_management.py).
    stream_management_gate(self).discard_resumption_state()
    super().close_stream_with_error(condition, detail)

  def close_stream_on_inconsistent_ack(self, detail: str) -> None:
    """End the stream after an inconsistent server acknowledgement (stream_management.py).

    The condition names a local-policy violation: the peer's acknowledgement bookkeeping contradicts
    what this client actually has outstanding.
    """
    self.close_stream_with_error("policy-violation", detail)

  def refuse_resumption_transport(self, detail: str) -> None:
    """End the stream whose transport cannot carry the resume round (stream_management.py).

    The wrapper's establishment guards (client.py) would refuse the resumed session after the fact;
    refusing before the resume round keeps the security-sensitive resumption identity and the
    unacknowledged-queue resend off the refused transport. The close discards the resumption state
    (close_stream_with_error), so the recovery re-establishes a fresh stream instead of re-resuming
    into the same refusal (docs/20, Inbound XML Admission).
    """
    self.close_stream_with_error("policy-violation", detail)
