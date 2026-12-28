"""Publication-aware XEP-0198 stream management for the wrapper (issue #16,
docs/10-XMPP-Roadmap.md, Phase 0; docs/20-NATS-Producer.md, Unified Ingestion and Publication Order).

slixmpp 1.18's stock inbound filter (``XEP_0198._handle_incoming``) increments the cumulative
``handled`` counter the moment a stanza parses — before the admission verdicts settle, before any
protocol answer, and long before an event built from the stanza could reach its JetStream ``PubAck``.
That would let the XEP-0198 sequence claim a stanza the bridge cannot yet vouch for, so this module
suppresses the stock advancement and owns the counter through a publication-aware gate: the bridge
marks an inbound stanza handled only after its required outcome is durable (docs/20 step 5).

Gate semantics (docs/10-XMPP-Roadmap.md, Phase 0):

- Every counted stanza enqueues one entry in arrival order. The counter only ever advances to the
  longest completed prefix, so blocked work is never overtaken: an inbound ``<r/>`` is answered with
  the current durable prefix (the wrapper's ``send_ack`` reads the gate-advanced counter), and a
  completion that unblocks the prefix later emits exactly one cumulative acknowledgement. The
  acknowledgement is written only while the inbound direction is negotiated on the current stream
  and the stream is neither condemned nor cleanly ended — a dead stream's counter must never reach a
  replacement
  transport during its feature negotiation, and nothing may follow the end of the stream on the wire
  (docs/20, Inbound XML Admission), so a completion or commit landing inside a condemned or closed stream's
  window is a typed no-op — and the acknowledgement is queued through the client's send path, so
  it reaches the wire after the rejection and protocol replies whose settlement it reports.
  "Counted stanza" is decided by what the wire carried: an admission-rejected element enqueues an
  entry only when its original tag is one of the client-namespace message/presence/iq tags the
  server itself counts (``_COUNTED_STANZA_TAGS``) — any other rejected element (an oversized
  ``<stream:features>``, a non-stanza top-level element) would claim a stanza the server never sent
  and desync the sequence for the rest of the SM session (verified) — and a rejected
  ``<stream:error>`` reaches the gate's peer-stream-error rule through the same tag, because the
  library's handler never sees the vetoed substitute.
- Completion is classified at enqueue time. Handling that completes inside the XMPP layer — protocol
  IQ answers (30-NATS-RPC.md, IQ Handling: internal exchanges never produce NATS events) and rejected
  stanzas (docs/20, Inbound XML Admission: counted as handled only after the rejection reply is
  issued or dropped) — is completed by the drain seam of ``StreamManagementClientXMPP`` at the end of
  the ``data_received`` drain that carried it. Message and presence stanzas are publication-backed:
  only the future event-production path completes them, through ``XmppClient.mark_stanza_handled``
  after the event's ``PubAck``. Until then they stay pending and unacknowledged, which is exactly
  the durability posture of docs/20. The drain seam's blanket IQ completion accepts one bounded gap:
  a reply the library issues through a scheduled coroutine (XEP-0030 disco) is not yet written when
  the seam runs (docs/99-TODO.md, "Publication-Aware Gate Completes Coroutine-Answered IQs Before
  Their Reply Is Queued").
- Inconsistent input closes instead of corrupting: a server acknowledgement claiming more outstanding
  stanzas than the client has in flight, moving the cumulative sequence backward (the modular
  arithmetic surfaces both as the same impossibility), or carrying no usable ``h`` value (missing,
  non-integer, or outside the 0..2^32-1 sequence range, zero-padded spellings past the ten digits a
  32-bit sequence can occupy included) ends the stream with a ``policy-violation``
  stream error. The validation reads the raw attribute instead of the library's ``get_h``, whose
  bare ``int()`` raises inside the stream handler, where slixmpp's ``Callback.prerun`` runs outside
  the ``recv_stanza`` guard, so the exception escapes ``data_received`` into the asyncio transport
  and kills the connection — a malformed ``<a>`` aborted the transport, and a malformed
  ``<resumed>`` wedged the recovery into a reconnect loop (verified); the same bare ``int()`` also
  accepts ``"1_0"``, whitespace, Unicode digits, and values
  at or beyond ``2^32``, whose modular arithmetic silently aliases them onto smaller sequences.
  The validation also runs before the stock ``<resumed>`` handler, whose unconditional
  resend-and-``session_resumed`` path would otherwise report a resumed session the bridge had just
  closed. The stock acknowledgement bookkeeping clamps and continues, which would silently replace
  the bridge's counters with the peer's.
- Stream transitions reset the gate and the SM session state with the library's own changes. A fresh
  ``<enable>`` starts a new SM session on both sides (XEP-0198), so the wrapper resets ``last_ack``,
  ``seq``, and the request window when the stock outbound filter sees the enable: the stock
  implementation clears only the unacknowledged queue, and a replacement stream's first server
  acknowledgement would otherwise be read against the dead session's ``last_ack``, closing every
  recovery after a condemned stream (verified). A fresh ``<enabled>`` then starts both sides at zero
  and drops every entry of the dead stream — including the entries a condemned stream's final drain
  left unresolved: the drain seam completes entries only while the inbound direction is negotiated
  on the current stream and the stream is not condemned, so no drain of the replacement stream
  completes them before the reset, and
  a condemned stream never resumes anyway (its stream-error close discards the resumption state, see
  the client subclass's ``data_received`` seam below). A successful ``<resumed>`` drops the pre-loss
  pending entries (the server redelivers everything after the ``h`` the client reported in
  ``<resume>``, and the redelivered stanzas enqueue fresh entries) and resyncs the cumulative counter
  to the ``h`` the ``<resume>`` actually reported: a ``commit`` landing after the resume request was
  sent has already advanced the counter past it, and the server redelivers exactly the stanzas past
  that ``h``, so the redelivered copies re-earn the count instead of the stale credit pre-acking
  stanzas the server has not sent yet (XEP-0198 sequence accounting); the ``session_end`` a failed
  resumption fires resets everything. Old pending
  work is never migrated into a replacement stream, and a late ``commit`` for a dropped entry is a
  typed ``False`` that never advances the replacement's counter. The same holds across replacement
  wrapper clients: every connect builds a fresh gate whose sequences restart at zero, so each token
  carries its gate instance's identity (``InboundStanzaToken.gate_id``) and a commit against another
  gate is refused before the sequence is ever looked up.

Resumption and the logical stream: the library keeps ``sm_id`` and the counters across a transport
loss (``end_session_on_disconnect`` is False once SM is enabled, so ``session_end`` does not fire),
which is what makes the wrapper's same-client recovery (keepalive.py) able to resume. Three wrapper
decisions bound that state: an admission-owned, inconsistent-acknowledgement, or peer-sent stream
error discards the resumption state (docs/20, Inbound XML Admission: a condemned stream does not
attempt resumption; the stock framing-violation close is covered too, through the client subclass's
``data_received`` seam, and a peer-sent ``<stream:error>`` — the server destroys the SM session
together with the stream, XEP-0198 — through the gate's own ``stream_error`` event handler), the
resume round itself is pre-empted on a transport that cannot pass the
establishment guards (transport TLS when configured, the per-stream authentication fact) so the
security-sensitive ``<resume previd=...>`` token and the unacknowledged-queue resend it triggers
never reach a transport the wrapper would refuse, and a refused establishment discards the state as
well so a rejected stream cannot be re-resumed into the same refusal in a loop. Every discard also
condemns the gate for the current stream (``discard_resumption_state``, ``_condemned``): the drain
that carried the condemnation completes nothing, a late commit is a typed ``False``, and an
acknowledgement request is not answered until the establishment that follows resets the gate
(``_gate_reset``) — a peer that keeps the transport open after its stream error, and the abort
window of a refused establishment, are covered by the same flag (docs/20, Inbound XML Admission).
A clean
server-initiated end of stream involves no stream error, keeps the state, and the server answers the
recovery's ``<resume>`` with ``<failed>`` before the fresh enable (docs/10-XMPP-Roadmap.md, Phase 0).

The write latch (``note_stream_ended``, ``_stream_ended``): a cleanly ended stream — the wrapper's
own teardown footer, or the peer's closing footer — allows nothing after its closing tag on the wire
(docs/20, Inbound XML Admission: when the stream is closed, no further acknowledgement is sent), so
the latch suppresses the gate's write paths exactly as the condemnation does while keeping the
resumption state: the drain that carried the footer completes nothing, a commit is a typed ``False``,
and an acknowledgement request is not answered, until the establishment that follows resets the gate.
Without it, a drain whose stanza completions landed in the same chunk as the footer queued its
cumulative acknowledgement behind the closing tag, where the write is either dropped or reaches the
wire as a protocol violation (verified). The wrapper's own teardowns latch through the client
subclass's ``_end_stream_wait`` override — the one library seam every footer-writing teardown
funnels through, covering both the lifecycle ``disconnect`` and the keepalive half-open close — and
the peer's footer through the drain seam's footer branch (admission.py ``stream_footer_seen``); the
closing-transport guard in ``send_ack`` bounds the sub-window a latch cannot see (a commit landing
between the footer write and the transport's close).

The resume and enable rounds (``_run_resume_round``, ``_run_enable_round``): the wrapper runs both
instead of the stock branches, because the stock feature handler registers its answer waiter under a
fixed name and leaves it registered when the transport dies mid-round — the next connection's round
dies on the registry collision before bind can run, and the recovery wedges: ``_recovery_armed``
suppresses every further request until a session comes back, and none does (verified). The wrapper's
rounds own unique per-round waiters, remove them when the round ends, bound the wait at the library's
own response timeout, and wake the wait when the round's stream ends (the client's ``disconnected``
future). A round whose stream ended mid-wait halts its (now stale) feature task by returning ``True``
instead of continuing it: the stock loop would otherwise run the next feature — bind — on the
replacement transport, establishing a second session on the resumed stream, and the stock resume
branch's unconditional ``session_end`` would reset the live counters of that replacement stream
(both verified). The stock answer semantics are kept exactly: a ``<resumed/>`` reports the resume
round's success, a ``<failed/>`` or a timeout ends the old SM session through ``session_end`` so the
fresh enable that follows starts a new one, and the enable round's result only decides whether
feature processing continues (the instream handlers own the negotiated state).

Verified slixmpp 1.18 behavior this module relies on (probed by tests/unit/test_xmpp_stream_management.py
and the integration suite):

- ``slixmpp.plugins.base.register_plugin`` is the library's documented registry seam: registering the
  subclass under ``xep_0198`` at import time makes every later ``register_plugin("xep_0198")``
  instantiate it. The mutation is process-global and runs once at import; this package is the only
  slixmpp user in the process (AGENTS.md, "XMPP access through the wrapper").
- The stock ``send_ack`` serializes ``<a/>`` cleanly: the serializer defect recorded in
  docs/99-TODO.md doubles only stream-namespace prefixes (``namespace_map`` hits), and the SM
  namespace is not mapped.
- The SM feature is registered at two orders (resume 9000, before bind; enable 10100, after bind);
  the handler branches on the negotiated state, so a fresh stream enables after binding and a stream
  carrying an ``sm_id`` resumes before binding. ``session_start`` does not fire for a resumed
  stream; ``session_resumed`` is the sole re-establishment signal, and slixmpp marks the resumed
  stream's session started through the same housekeeping.
- The stock feature rounds' fixed-name answer waiters survive a mid-round transport loss and collide
  with the next round (verified; the wrapper's own rounds, ``_run_resume_round`` and
  ``_run_enable_round``, exist for them), and the stock wait's default bound is the library's
  30-second response timeout (``Waiter.wait``'s default), which the wrapper passes explicitly. A
  stale feature task survives its transport: the stock loop would run the next feature on the
  replacement transport, so the wrapper's rounds halt it (verified).

Package-internal module: other packages import the public names from ``xmpp_api_bridge.xmpp``.

Package-internal API: ``PublicationAwareStreamManagement``, ``StreamManagementClientXMPP``,
``stream_management_gate``.
"""

import asyncio
import logging
import uuid
from collections import deque
from dataclasses import dataclass
from typing import cast

from slixmpp import ClientXMPP
from slixmpp.plugins import base as plugin_base
from slixmpp.plugins.xep_0198 import stanza as sm_stanza
from slixmpp.plugins.xep_0198.stream_management import MAX_SEQ, XEP_0198
from slixmpp.stanza import Iq, Message, Presence, StreamError, StreamFeatures
from slixmpp.xmlstream import StanzaBase
from slixmpp.xmlstream.handler import Waiter
from slixmpp.xmlstream.matcher import MatchMany, MatchXPath

from xmpp_api_bridge.xmpp.admission import (
  REJECTED_ELEMENT_TAG,
  AdmissionClientXMPP,
)
from xmpp_api_bridge.xmpp.stream_facts import stream_is_encrypted
from xmpp_api_bridge.xmpp.values import InboundStanzaToken

_LOGGER = logging.getLogger(__name__)

# The wire tags the XEP-0198 sequence counts: exactly the stanza classes slixmpp materializes for the
# client namespace (the same match its ``_build_stanza`` makes), so a rejected element whose original
# tag is not in this set was never a counted stanza and must not enqueue a handled entry.
_COUNTED_STANZA_TAGS = frozenset(
  f"{{{stanza_class.namespace}}}{stanza_class.name}" for stanza_class in (Message, Presence, Iq)
)
# The tag of a peer-sent stream error: a rejected one never reaches the library's handler, so the
# gate routes it through its own peer-stream-error rule instead (``_handle_incoming``).
_STREAM_ERROR_TAG = f"{{{StreamError.namespace}}}{StreamError.name}"
# The feature rounds' answer bound (``_await_round_answer``): the library's own response timeout,
# which the stock branches rely on implicitly (``Waiter.wait``'s default); the wrapper's rounds
# pass it explicitly so the bound is a decision of this module, not an accident of the default.
_ROUND_ANSWER_TIMEOUT_SECONDS = 30


@dataclass
class _GateEntry:
  """One counted inbound stanza in the gate's arrival order (module docstring)."""

  sequence: int
  # True exactly for stanzas whose completion belongs to the future event-production path (message
  # and presence): they wait for ``commit`` and are never auto-completed. False entries complete
  # with the drain that carried them (module docstring, completion classification).
  publication_backed: bool
  completed: bool = False


class PublicationAwareStreamManagement(XEP_0198):
  """The library's XEP-0198 plugin with the stock handled advancement replaced by the gate.

  Registered under the stock name (module docstring), so the wrapper's clients instantiate this
  class and every other behavior — the outbound unacknowledged queue, the window-based ``<r/>``
  requests, the enable/resume negotiation — stays the library's. The gate drives the library's
  ``handled`` counter, which keeps the stock ``<r/>`` answer path (``send_ack``) reporting exactly
  the durable prefix without override.
  """

  name = "xep_0198"
  description = "XEP-0198: Stream Management (wrapper-adapted: publication-aware handled gate)"

  # The stock configuration fields plus the wrapper's resume-round guard switch (client.py passes it
  # from the configured tls_mode): BasePlugin's attribute access resolves config fields through
  # ``default_config``, so the key must be declared here for ``self.resume_requires_tls`` to read it.
  default_config = {**XEP_0198.default_config, "resume_requires_tls": False}

  def plugin_init(self) -> None:
    super().plugin_init()
    # A peer-sent <stream:error> destroys the SM session together with the stream (XEP-0198), so the
    # resumption state is dropped with it (module docstring, Resumption and the logical stream) — the
    # wrapper's own stream-error closes discard it through close_stream_with_error, and the stock
    # framing-violation close through the client subclass's data_received seam; this handler covers
    # the one close the library performs on its own, with no wrapper seam in between.
    self.xmpp.add_event_handler("stream_error", self._on_peer_stream_error)
    # The gate instance's identity (values.py, InboundStanzaToken): one per slixmpp client, so a
    # token of a dead client's gate can never resolve against a replacement client's entries whose
    # sequences restarted at zero.
    self._gate_id = str(uuid.uuid4())
    # The ordered pending entries of the enabled inbound direction. ``handled`` itself stays the
    # library's attribute: the gate advances it, the stock send_ack reads it, and the library's own
    # resets (a fresh <enabled>, session_end) keep it in step with the server.
    self._gate_queue: deque[_GateEntry] = deque()
    # The sequence-keyed index of the same entries (commit's O(1) lookup; the queue scan would be
    # quadratic while a blocked prefix accumulates unpublished work). Both structures hold exactly
    # the pending entries and reset together (_gate_reset).
    self._gate_entries: dict[int, _GateEntry] = {}
    self._gate_next_sequence = 0
    # The internally settled entries that are not completed yet (the drain seam's work list): they
    # complete at their own drain's end, so this stays empty between drains and the drain seam never
    # scans the whole queue.
    self._gate_unsettled: deque[_GateEntry] = deque()
    # The h the in-flight ``<resume/>`` actually reported (the resumption window; module docstring):
    # a commit landing after the resume request was sent has already advanced the counter past it,
    # and the server redelivers exactly the stanzas past that h, so ``_handle_resumed`` resyncs the
    # counter to this snapshot and the redelivered copies re-earn the count.
    self._resume_sent_h: int | None = None
    # The condemned-stream flag (module docstring, Resumption and the logical stream): set by
    # ``discard_resumption_state``, cleared by the establishment that resets the gate. While it
    # holds, nothing may follow the stream error on the wire (docs/20, Inbound XML Admission): the
    # drain seam completes nothing, a commit is a typed ``False``, and an acknowledgement request is
    # not answered. The flag is the gate's single source for that rule — every path that latches the
    # admission layer's close (admission.py, ``_closing``) funnels through the same discard, so the
    # gate reads its own flag instead of the layer's latch.
    self._condemned = False
    # The clean-end-of-stream flag (module docstring, the write latch): set by
    # ``note_stream_ended`` when the stream's closing tag went out or the peer's footer arrived,
    # cleared by the same establishment reset as the condemnation. It suppresses exactly the same
    # write paths while keeping the resumption state (docs/10: a cleanly ended stream keeps its
    # ``sm_id`` for the recovery's ``<resume>`` to be answered with ``<failed/>``).
    self._stream_ended = False

  def _handle_incoming(self, stanza: StanzaBase) -> StanzaBase:
    """Replace the stock filter: no automatic advancement, only gate enqueue (module docstring).

    The stock implementation increments ``handled`` here for every parsed stanza; this override
    deliberately does not call it. Counted stanzas enqueue one entry each; the counter moves only
    when a completed prefix unblocks (``_advance_prefix``).
    """
    if not self.enabled_in:
      return stanza
    if isinstance(stanza, (Message, Presence, Iq)):
      # IQ handling completes inside the XMPP layer (module docstring), so only message and
      # presence are publication-backed.
      self._gate_enqueue(publication_backed=not isinstance(stanza, Iq))
    elif stanza.xml.tag == REJECTED_ELEMENT_TAG:
      # A condemned element the admission layer swapped out (admission.py): only an element the
      # server itself counts — a message, presence, or iq in the client namespace — may enqueue a
      # handled entry, because the sequence would otherwise claim a stanza the server never sent
      # and desync against its count for the rest of the SM session (verified). A rejected
      # ``<stream:error>`` is not a counted stanza, but the library's handler never sees the vetoed
      # substitute, so the condemned-stream rule would be silently skipped; the same discard runs
      # here. Its rejection reply is issued or dropped before the drain ends, so the drain seam is
      # the completion point (docs/20, Inbound XML Admission).
      original_tag = stanza.xml.get("original-tag")
      if original_tag in _COUNTED_STANZA_TAGS:
        self._gate_enqueue(publication_backed=False)
      elif original_tag == _STREAM_ERROR_TAG:
        self._on_peer_stream_error(stanza)
    return stanza

  def _gate_enqueue(self, *, publication_backed: bool) -> None:
    entry = _GateEntry(sequence=self._gate_next_sequence, publication_backed=publication_backed)
    self._gate_next_sequence += 1
    self._gate_queue.append(entry)
    self._gate_entries[entry.sequence] = entry
    if not publication_backed:
      self._gate_unsettled.append(entry)

  def _gate_reset(self) -> None:
    """Drop every pending entry with the stream transition that owns the reset (module docstring).

    The establishment that resets the gate also ends the previous stream's condemnation and its
    clean-end latch: a fresh ``<enabled>`` or a successful ``<resumed>`` starts a stream whose
    acknowledgements may flow again, and the ``session_end`` a failed resumption fires precedes the
    fresh enable that follows it on the same stream.
    """
    self._condemned = False
    self._stream_ended = False
    self._gate_queue.clear()
    self._gate_entries.clear()
    self._gate_unsettled.clear()

  def complete_internally_settled(self) -> None:
    """Complete every non-publication-backed entry still pending (the drain seam; module docstring).

    ``StreamManagementClientXMPP.data_received`` calls this at the end of each drain, after the
    admission replies are issued and the drain's stanzas dispatched. A rejected stanza's reply has
    been issued or explicitly dropped by then, and a protocol IQ whose reply was issued inside the
    drain (XEP-0199) is settled. Replies the library issues through scheduled coroutines (XEP-0030
    disco) are only initiated at this point; the drain seam's blanket completion accepts that
    bounded gap and its consequences (docs/99-TODO.md, "Publication-Aware Gate Completes
    Coroutine-Answered IQs Before Their Reply Is Queued"). The prefix advance emits the cumulative
    acknowledgement when it moved. The seam only completes entries while the inbound direction is
    negotiated on the current stream and the stream is neither condemned nor cleanly ended: the
    drains of a replacement
    stream before its ``<enabled>``/``<resumed>`` leave a condemned stream's unresolved entries
    alone, so the establishment's gate reset drops them instead of a later drain completing them
    into the dead session's counter, and a condemned or ended drain — its own stream-error close, the stock
    framing-violation close, a peer-sent ``<stream:error>``, a refused establishment, or the clean
    closing footer (module docstring, the write latch) — completes
    nothing, because nothing may follow the end of the stream on the wire (docs/20, Inbound XML
    Admission; module docstring, Resumption and the logical stream).
    """
    if not self.enabled_in or self._condemned or self._stream_ended:
      return
    while self._gate_unsettled:
      self._gate_unsettled.popleft().completed = True
    self._advance_prefix()

  def commit(self, token: InboundStanzaToken) -> bool:
    """Mark one entry completed through its token; the typed mark-handled operation (issue #16).

    ``True`` when the token's entry is still pending in this gate (completed by this call or already
    marked by an earlier one); ``False`` when it is not — its sequence was already claimed by the
    prefix advance, its stream ended, or the token belongs to another gate instance (a previous
    wrapper client's gate: every connect builds a fresh client whose sequences restarted at zero, so
    the identity check is what keeps a late completion from ever resolving there). The same refusal
    applies while the stream is condemned (``discard_resumption_state``) or cleanly ended
    (``note_stream_ended``): nothing may follow the end of the stream on the wire (docs/20, Inbound
    XML Admission), so a commit landing inside a
    condemned stream's window — its own stream-error close, the framing-violation latch, a
    peer-sent ``<stream:error>``, or a refused establishment — or inside the closed stream's window
    (the closing tag went out, the transport has not finished dying) is a typed no-op that never
    advances
    the dead counter, and it stays refused until the establishment that follows resets the gate. A
    commit landing inside the resumption
    window (after the ``<resume>`` request was sent, before its answer) advances the counter past
    the request's h, and the ``<resumed>`` answer resyncs the counter to that h: the server
    redelivers the covered stanzas and their fresh entries re-earn the count, so the credit can
    never pre-ack stanzas the server has not sent yet (module docstring, the resumption window). A
    ``False`` result never touches the live counter, so a late completion callback cannot
    acknowledge into a replacement stream or client (docs/10-XMPP-Roadmap.md, Phase 0).
    """
    if token.gate_id != self._gate_id or self._condemned or self._stream_ended:
      return False
    entry = self._gate_entries.get(token.sequence)
    if entry is None:
      return False
    if not entry.completed:
      entry.completed = True
      self._advance_prefix()
    return True

  def pending_tokens(self) -> tuple[InboundStanzaToken, ...]:
    """Tokens of every still-uncompleted publication-backed entry (the observation seam).

    The Phase 1 event-production path will receive its tokens through its own delivery seam; this
    inspection surface exists for the tests and diagnostics of the gate itself.
    """
    return tuple(
      InboundStanzaToken(gate_id=self._gate_id, sequence=entry.sequence)
      for entry in self._gate_queue
      if entry.publication_backed and not entry.completed
    )

  def discard_resumption_state(self) -> None:
    """Forget the SM session identity and condemn the current stream (module docstring).

    Every caller owns a condemned stream: the wrapper's stream-error closes (``close_stream_with_error``),
    the stock framing-violation close surfaced through the admission layer's close latch, a
    peer-sent ``<stream:error>`` (the server destroys the SM session together with the stream,
    XEP-0198), and a refused establishment (client.py). The condemnation flag this sets is what
    keeps the rule visible to the gate's own write paths while the state around them winds down:
    the drain seam of the condemned drain completes nothing, a late commit is a typed ``False``, and
    an acknowledgement request is not answered — nothing may follow a stream error on the wire
    (docs/20, Inbound XML Admission), and a stream the wrapper is refusing must not carry the
    counter's acknowledgements either. The flag holds until the establishment that follows resets
    the gate (``_gate_reset``). The pending entries and the counters are left to the library's own
    transition handling: the stream is being condemned, its ``disconnected`` event disables the
    counted directions, and the establishment resets whatever the dead stream left. The resumption
    window's snapshot dies with the state: no ``<resumed>`` can answer a request that was never
    sent.
    """
    self.sm_id = None
    self._resume_sent_h = None
    self._condemned = True

  def note_stream_ended(self) -> None:
    """Latch the clean end of the current stream; nothing may follow its closing tag (module docstring).

    Two callers own a cleanly ended stream: the client subclass's ``_end_stream_wait`` override (the
    wrapper's own teardowns — the lifecycle ``disconnect`` and the keepalive half-open close — write
    the closing footer through exactly this library seam) and the drain seam's footer branch (the
    peer's ``</stream:stream>`` arrived, admission.py ``stream_footer_seen``). While the latch holds,
    the gate's write paths are suppressed exactly as under the condemnation flag — the drain seam
    completes nothing, a commit is a typed ``False``, and an acknowledgement request is not answered
    (docs/20, Inbound XML Admission: when the stream is closed, no further acknowledgement is sent) —
    but the resumption state is kept (docs/10: the recovery's ``<resume>`` is answered with
    ``<failed/>`` and the fresh establishment that follows resets the gate). A write that races the
    teardown's last scheduling turns — a commit landing between the footer write and the transport's
    close — is covered by the closing-transport guard in ``send_ack``; the zero-wait half-open close
    of the keepalive recovery leaves only that bounded window uncovered.
    """
    self._stream_ended = True

  def _on_peer_stream_error(self, event: object) -> None:
    """Drop the resumption state when the peer ends the stream with a stream error (module docstring).

    The library fires ``stream_error`` for a peer-sent ``<stream:error>`` element (slixmpp 1.18,
    basexmpp ``_handle_stream_error``) and touches the xep_0198 state nowhere else on that path, so
    this is the one close seam the plugin owns itself. XEP-0198: a stream terminated by a stream
    error is not resumable, and the same rule as ``close_stream_with_error`` (module docstring,
    Resumption and the logical stream) applies — including the condemnation, so the drain that
    carried the error and any commit landing before the transport dies write nothing.
    """
    _LOGGER.info("discarding XEP-0198 resumption state after the peer's stream error")
    self.discard_resumption_state()

  def plugin_end(self) -> None:
    super().plugin_end()  # pyright: ignore[reportUnknownMemberType] — the library's plugin methods are untyped
    self.xmpp.del_event_handler("stream_error", self._on_peer_stream_error)

  def _advance_prefix(self) -> None:
    """Advance the counter to the longest completed prefix and report the move (module docstring)."""
    advanced = False
    while self._gate_queue and self._gate_queue[0].completed:
      entry = self._gate_queue.popleft()
      del self._gate_entries[entry.sequence]
      self.handled = (self.handled + 1) % MAX_SEQ
      advanced = True
    if advanced:
      # The durable prefix moved: report it proactively so the server stops resending the covered
      # stanzas (docs/10-XMPP-Roadmap.md, Phase 0). The stock send_ack reads the gate-advanced
      # counter and skips itself when no transport is left; the next stream learns the value
      # through the h of a <resume> or starts at zero with a fresh <enabled>.
      self.send_ack()

  def send_ack(self) -> None:
    """Answer an acknowledgement request with the durable prefix, under the wrapper's rules.

    The stock method writes whenever a transport exists; the wrapper only answers while the inbound
    direction is negotiated on the current stream (``enabled_in``): between a transport loss and the
    next ``<enabled>``/``<resumed>`` the gate still holds the dead stream's counter, and the stock
    write would put its acknowledgement onto a replacement transport during feature negotiation —
    before authentication, on a stream that has not negotiated SM at all (verified). The same
    suppression applies while the stream is condemned (``_condemned``) or cleanly ended
    (``_stream_ended``): nothing may follow the end of the stream on the wire (docs/20, Inbound XML
    Admission), so neither the drain seam's prefix advance,
    a commit inside the condemned or closed window, nor an acknowledgement request that arrives after the
    error or the closing footer may write an acknowledgement — the flags cover the wrapper's own closes, the stock
    framing-violation close, a peer-sent ``<stream:error>`` whose transport the server may keep open,
    a refused establishment, and both clean teardowns. The acknowledgement is also queued through the client's send path
    instead of the stock raw write:
    the send queue orders it after the rejection and protocol replies whose settlement it reports,
    where ``send_raw`` let a crash between the two writes lose the reply while the server had
    already stopped redelivering the stanza (docs/20, Inbound XML Admission).
    """
    if not self.enabled_in or self._condemned or self._stream_ended:
      return
    transport = cast(
      "asyncio.BaseTransport | None",
      self.xmpp.transport,  # pyright: ignore[reportUnknownMemberType] — the client seam is untyped
    )
    if transport is None or transport.is_closing():
      # The stock no-transport guard, tightened: a transport that is already closing drops writes
      # or delivers them behind the closing tag, which is the same rule as the latch above for the
      # teardown window the latch cannot see (note_stream_ended).
      return
    ack = sm_stanza.Ack(self.xmpp)
    ack["h"] = self.handled  # pyright: ignore[reportUnknownMemberType] — the library's counters are untyped
    # A str payload bypasses the outgoing filters (xmlstream.run_filters applies them to stanza
    # objects only), so the acknowledgement is never counted as an outbound stanza; the SM namespace
    # is not stream-mapped, so the serializer defect recorded in docs/99-TODO.md does not apply
    # (module docstring).
    self.xmpp.send(str(ack))  # pyright: ignore[reportUnknownMemberType] — slixmpp's send is untyped on the plugin seam

  def _handle_enabled(self, stanza: sm_stanza.Enabled) -> None:
    # The gate resets before the library announces the transition, so every observer of
    # ``sm_enabled`` sees the queue already scoped to the fresh stream (module docstring). A fresh
    # enable also retires the resumption window's snapshot: no ``<resumed>`` can answer a request
    # this stream never sent.
    self._gate_reset()
    self._resume_sent_h = None
    super()._handle_enabled(stanza)  # pyright: ignore[reportUnknownMemberType] — the library's plugin methods are untyped

  def _handle_resumed(self, stanza: sm_stanza.Resumed) -> None:
    # Same rule as _handle_enabled (module docstring): the pre-loss pending entries belong to
    # stanza objects the resumed transport no longer carries; the server redelivers everything
    # after the h of the <resume> and the redelivered stanzas enqueue fresh entries.
    self._gate_reset()
    # The peer's h is validated before the stock handler runs: the stock _handle_resumed resends
    # the unacknowledged queue and fires session_resumed unconditionally, so an unusable or
    # inconsistent h would otherwise resend stanzas onto the stream the bridge is closing and
    # report a resumed session for it (verified).
    verdict = self._peer_ack_verdict(stanza)
    if verdict is not None:
      cast("StreamManagementClientXMPP", self.xmpp).close_stream_on_inconsistent_ack(verdict)
      return
    # The counter resyncs to the h the <resume/> actually reported (module docstring, the
    # resumption window): a commit that landed after the request was sent has already advanced the
    # counter past it, and the server redelivers exactly the stanzas past that h — the redelivered
    # copies re-earn the count, so the stale credit cannot pre-ack stanzas the server has not sent
    # yet (a server that validates acknowledgements closes the stream on the mismatch instead).
    sent_h = self._resume_sent_h
    self._resume_sent_h = None
    if sent_h is not None and sent_h != self.handled:
      self.handled = sent_h
    super()._handle_resumed(stanza)  # pyright: ignore[reportUnknownMemberType] — the library's plugin methods are untyped

  def session_end(self, event: object) -> None:
    # The library's plugin methods are untyped (slixmpp 1.18); targeted ignores at the seam.
    super().session_end(event)  # pyright: ignore[reportUnknownMemberType]
    # The library reset the counters (a failed resumption fires session_end itself); the queue
    # follows, and the resumption window's snapshot dies with the session it belonged to. No
    # reset-before-super rule here: no bridge observer hangs on this event (module docstring).
    self._gate_reset()
    self._resume_sent_h = None

  def _handle_outgoing(self, stanza: StanzaBase) -> StanzaBase:
    """Reset the outbound SM session state when a fresh enable starts (module docstring).

    A fresh ``<enable>`` starts a new SM session on both sides (XEP-0198). The stock filter clears
    the unacknowledged queue but leaves ``last_ack``, ``seq``, and the request window at the dead
    session's values, so the replacement stream's first server acknowledgement is read as a backward
    sequence and closes it — every recovery after a condemned stream looped that way (verified).
    Resetting here, at the enable's own outbound filter run, also covers the window between the
    enable and its ``<enabled>`` answer, where the owner may already send counted stanzas. A
    ``<resume>`` deliberately keeps the counters — the logical stream continues.
    """
    if isinstance(stanza, sm_stanza.Enable):
      # The assignment declares the counters on this subclass for the type checker; the library's
      # own session_end resets the same attributes (module docstring).
      self.last_ack = 0
      self.seq = 0
      self.window_counter = self.window
    if isinstance(stanza, sm_stanza.Resume):
      # Snapshot the h this request actually reports (module docstring, the resumption window): the
      # attribute was fixed when the stock feature handler built the stanza, so a commit landing
      # between the build and this filter run cannot inflate what the server was told.
      self._resume_sent_h = cast("int", stanza["h"])
    return cast("StanzaBase", super()._handle_outgoing(stanza))  # pyright: ignore[reportUnknownMemberType] — the library's plugin methods are untyped

  def _handle_ack(self, ack: sm_stanza.Ack) -> None:
    """Validate the server's acknowledgement before the stock bookkeeping runs (module docstring).

    The shared rule lives in ``_peer_ack_verdict``; a verdict ends the stream instead of the stock
    clamp-and-continue (docs/10-XMPP-Roadmap.md, Phase 0). A ``<resumed>`` skips the re-validation:
    the stock ``_handle_resumed`` routes its answer through this method, and ``_handle_resumed``
    already validated the same element before any bookkeeping ran.
    """
    if not isinstance(ack, sm_stanza.Resumed):
      verdict = self._peer_ack_verdict(ack)
      if verdict is not None:
        # The plugin is registered only on the wrapper's client class (module docstring); the cast
        # pins that contract the registry override already guarantees.
        cast("StreamManagementClientXMPP", self.xmpp).close_stream_on_inconsistent_ack(verdict)
        return
    super()._handle_ack(ack)  # pyright: ignore[reportUnknownMemberType] — the library's plugin methods are untyped

  async def _handle_sm_feature(self, features: StreamFeatures) -> bool:
    """Run the wrapper's own resume and enable rounds (module docstring).

    Both rounds are the wrapper's (``_run_resume_round``, ``_run_enable_round``), because the stock
    feature handler registers its answer waiter under a fixed name and leaves it registered when
    the transport dies mid-round — the next connection's round dies on the registry collision
    before bind can run, wedging the recovery (verified). The branch conditions mirror the stock
    handler's own conditions, which are the authority for when a resume is attempted and when an
    enable follows a failed one. The refusal branch is unchanged: on a transport the establishment
    guards would refuse (client.py checks transport TLS and authentication only on the established
    session), the security-sensitive resumption identity and the unacknowledged-queue resend
    ``_handle_resumed`` triggers must not reach the wire first, so the round stops here with the
    condemned-stream close and the establishment that follows is
    refused like any other unauthenticated or unencrypted stream.
    """
    client = cast("StreamManagementClientXMPP", self.xmpp)
    if "stream_management" in client.features:
      # The stock handler's own already-negotiated check: a later feature round on a stream whose SM
      # is negotiated re-enters nothing (verified stock parity).
      return False
    if self.sm_id and self.allow_resume and "bind" not in client.features:
      if not self._resume_transport_acceptable(client):
        _LOGGER.info("withholding the XEP-0198 resume request: the transport does not satisfy the establishment guards")
        client.refuse_resumption_transport("the resumed stream's transport does not satisfy the establishment guards")
        return True
      return await self._run_resume_round(client)
    if "bind" in client.features:
      return await self._run_enable_round(client)
    return False

  async def _await_round_answer(self, client: StreamManagementClientXMPP, waiter: Waiter) -> StanzaBase | None:
    """Wait for a round's answer element, waking when the round's stream ends (module docstring).

    The answer wait runs beside the client's ``disconnected`` future (slixmpp resolves and replaces
    it per stream, xmlstream.py ``_set_disconnected_future``), so a round whose transport died
    mid-wait wakes immediately instead of lingering for its full timeout — a lingering round would
    keep the dead round's feature task alive past the stream it negotiated. The future is only
    observed, never cancelled (it is the client's own stream-end signal, which the wrapper's
    teardown waits on); only this round's waiter task is cancelled and joined when one side
    completes, and the waiter is removed with the round regardless of how the wait resolved. The
    wait is bounded at the library's own response timeout, so a server that never answers converges
    on the next round instead of hanging the feature round.
    """
    waiter_task: asyncio.Task[StanzaBase | None] = asyncio.ensure_future(waiter.wait(_ROUND_ANSWER_TIMEOUT_SECONDS))
    # slixmpp leaves the stream-end future unparameterized (xmlstream.py); the cast pins it like the
    # other library-boundary reads of this module. The future is only observed, never cancelled: it
    # is the client's own stream-end signal, which the wrapper's teardown waits on.
    stream_end = cast(
      "asyncio.Future[bool]",
      client.disconnected,  # pyright: ignore[reportUnknownMemberType]
    )
    try:
      # Registered before the first await: the request itself is queued behind the send loop's next
      # turn, so the answer cannot overtake the registration (the stock branch's own ordering).
      self.xmpp.register_handler(waiter)
      await asyncio.wait({waiter_task, stream_end}, return_when=asyncio.FIRST_COMPLETED)
    finally:
      if not waiter_task.done():
        waiter_task.cancel()
      await asyncio.gather(waiter_task, return_exceptions=True)
      self.xmpp.remove_handler(waiter.name)
    return waiter_task.result() if waiter_task.done() and not waiter_task.cancelled() else None

  async def _run_resume_round(self, client: StreamManagementClientXMPP) -> bool:
    """Send the ``<resume/>`` and wait for its answer under the wrapper's own waiter (module docstring).

    The stock branch's semantics are kept exactly — the request carries the gate's durable ``h``,
    a ``<resumed/>`` reports the round's success (the instream ``_handle_resumed`` did the
    re-establishment work), and a ``<failed/>`` or a timeout ends the old SM session through
    ``session_end`` exactly like the stock branch, so the fresh enable that follows starts a new
    session — with two wrapper additions. The waiter's name is unique per round, so a round whose
    transport died mid-wait can never collide with the next connection's round (the stock defect,
    verified). And a round whose stream ended while it waited halts its (now stale) feature task by
    returning ``True`` instead of touching any state: the stock loop would otherwise run the next
    feature — bind — on the replacement transport, establishing a second session on the resumed
    stream (verified), and the stock branch's unconditional ``session_end`` would reset the live
    counters of that replacement stream. The stale waiter may still match a later stream's answer
    element — waiters match by element, not by name — which is harmless: the generation guard
    returns before any state is touched.
    """
    transport = client.transport
    waiter = Waiter(
      f"resumed_or_failed-{uuid.uuid4().hex}",
      MatchMany(
        [
          MatchXPath(sm_stanza.Resumed.tag_name()),
          MatchXPath(sm_stanza.Failed.tag_name()),
        ]
      ),
    )
    resume = sm_stanza.Resume(self.xmpp)
    resume["h"] = self.handled
    resume["previd"] = self.sm_id
    resume.send()
    _LOGGER.debug("resuming SM")
    result = await self._await_round_answer(client, waiter)
    if client.transport is not transport:
      _LOGGER.info("the XEP-0198 resume round's transport ended while its answer was pending")
      return True
    if result is not None and result.name == "resumed":
      return True
    self.xmpp.event("session_end")
    return False

  async def _run_enable_round(self, client: StreamManagementClientXMPP) -> bool:
    """Send the ``<enable/>`` and wait for its answer under the wrapper's own waiter (module docstring).

    The stock branch's semantics are kept exactly — the request carries ``allow_resume``, the
    instream ``_handle_enabled``/``_handle_failed`` handlers own the negotiated state, and the
    round's result only decides whether feature processing continues — with the same wrapper
    additions as the resume round (``_run_resume_round``): a unique per-round waiter, a bounded
    wait woken by the stream's end, and a stale round that halts its feature task instead of
    continuing it onto the replacement transport.
    """
    transport = client.transport
    waiter = Waiter(
      f"enabled_or_failed-{uuid.uuid4().hex}",
      MatchMany(
        [
          MatchXPath(sm_stanza.Enabled.tag_name()),
          MatchXPath(sm_stanza.Failed.tag_name()),
        ]
      ),
    )
    enable = sm_stanza.Enable(self.xmpp)
    enable["resume"] = self.allow_resume
    enable.send()
    _LOGGER.debug("enabling SM")
    await self._await_round_answer(client, waiter)
    if client.transport is not transport:
      _LOGGER.info("the XEP-0198 enable round's transport ended while its answer was pending")
      return True
    return False

  def _resume_transport_acceptable(self, client: StreamManagementClientXMPP) -> bool:
    """Whether the current transport may carry the resume round (client.py, establishment guards).

    The facts are the same ones the wrapper's establishment enforcement reads (``stream_facts``
    transport encryption, the client's per-connection authentication fact, which slixmpp resets on
    every new connection and re-runs SASL for before the resume round): a transport that fails them
    would have its resumed session refused after the fact, so the resume round is withheld here
    instead of leaking the resumption identity onto it first.
    """
    if self.resume_requires_tls and not stream_is_encrypted(client):
      return False
    return bool(client.authenticated)

  def _peer_ack_verdict(self, ack: StanzaBase) -> str | None:
    """Return the close detail for an unusable or inconsistent peer acknowledgement, else ``None``.

    ``h`` counts our outbound stanzas the server received. A value that would release more entries
    than the client has outstanding — or, through the same modular arithmetic, one that moves
    backward — means the peer's SM state and ours have diverged beyond repair. A missing value, a
    non-integer one, and a value at or beyond ``MAX_SEQ`` (whose modular arithmetic would silently
    alias it onto a smaller sequence) are the same class of unusable bookkeeping; the raw check
    rejects the ``"1_0"``, signed, whitespace, and Unicode-digit variants a bare ``int()`` would
    still parse, and the length bound rejects oversized digit strings — leading zeros included —
    before ``int()`` runs (see the comment below). The attribute is read from the raw element
    instead of the library's ``get_h``: the library parses it with a bare ``int()`` whose
    ``ValueError`` (and whose ``None`` for a missing attribute) escapes inside the stream handler,
    where slixmpp's ``Callback.prerun`` runs outside the ``recv_stanza`` guard, so the exception
    escapes ``data_received`` into the asyncio transport and kills the connection — a malformed
    ``<a>`` aborted the transport, and a malformed ``<resumed>`` wedged the recovery into a
    reconnect loop (verified against slixmpp 1.18).
    """
    raw = ack.xml.get("h")
    if raw is None:
      return "the peer's acknowledgement element carries no h value"
    if not raw.isascii() or not raw.isdigit():
      return "the peer's acknowledgement element carries a non-integer h value"
    # The bound applies to the raw attribute itself, not to its significant digits: the stock
    # ``get_h`` parses exactly this string with a plain ``int()``, and the interpreter's
    # integer-string conversion limit counts leading zeros too — a zero-padded spelling past the
    # limit would pass a significant-digit check and still raise inside the stream handler, where
    # slixmpp's ``Callback.prerun`` runs outside the ``recv_stanza`` guard, so the ValueError
    # escapes ``data_received`` into the asyncio transport and kills the connection (verified).
    # Ten is the longest legal sequence (MAX_SEQ - 1, 4294967295); a conforming 32-bit sequence
    # never needs more raw digits. The message carries the digit count instead of the raw
    # attribute: an oversized value is attacker-shaped input and must not be echoed into the logs
    # at full width.
    if len(raw) > 10:
      return f"the peer's acknowledgement element carries an out-of-range h value ({len(raw)} digits)"
    reported = int(raw)
    if reported >= MAX_SEQ:
      return f"the peer's acknowledgement element carries an out-of-range h value: {raw.lstrip('0') or '0'}"
    # The plugin's unacknowledged queue is untyped (slixmpp 1.18); the queue is pinned with an
    # explicit cast like the other library-boundary reads of this module.
    unacked_queue = cast(
      "deque[tuple[int, StanzaBase]]",
      self.unacked_queue,  # pyright: ignore[reportUnknownMemberType]
    )
    num_acked = (reported - self.last_ack) % MAX_SEQ
    if num_acked > len(unacked_queue):
      return f"the server acknowledged {num_acked} outstanding stanzas, {len(unacked_queue)} tracked"
    return None


class StreamManagementClientXMPP(AdmissionClientXMPP):
  """The admission client extended with the gate's drain seam and the condemned-stream rule.

  ``_build_client`` (client.py) always constructs this class: the gate is inert until the server
  negotiates stream management, so the extension changes nothing for a server that never offers the
  feature. The drain seam completes the internally settled entries of each ``data_received`` drain
  (module docstring), every stream-error close discards the resumption state — the wrapper's own
  closes through ``close_stream_with_error``, the stock framing-violation close through the
  close latch this subclass observes after the admission layer sets it, and a peer-sent
  ``<stream:error>`` through the gate's own event handler (docs/20, Inbound XML
  Admission: a condemned stream does not attempt resumption) — and a cleanly ended stream (its own
  teardown footer through the ``_end_stream_wait`` seam, the peer's closing footer through the
  drain seam's footer branch) latches the gate's write paths while the resumption state is kept
  (module docstring, the write latch).
  """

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
      # that follows (module docstring, the write latch), and the recovery's ``<resume>`` is
      # answered with ``<failed/>`` because the resumption state is kept (docs/10).
      gate.note_stream_ended()
      return
    # The drain's internally settled handling is settled: the admission replies (if any) are
    # issued or dropped, and protocol replies issued inside the drain are on their way. Replies
    # the library issues through scheduled coroutines are only initiated at this point, which the
    # drain seam's blanket completion accepts (complete_internally_settled; docs/99-TODO.md).
    gate.complete_internally_settled()

  async def _end_stream_wait(self, wait: int | float = 2, reason: str | None = None) -> None:
    # The one library seam every footer-writing teardown funnels through (slixmpp's ``disconnect``
    # schedules it directly, and its send-queue-draining variant awaits it), so the wrapper's own
    # teardowns latch the gate here, before the closing tag is written: nothing may follow the
    # footer on the wire (docs/20, Inbound XML Admission; stream_management.py,
    # ``note_stream_ended``). The latch keeps the resumption state (docs/10), and the gate resets
    # with the establishment that follows.
    stream_management_gate(self).note_stream_ended()
    await super()._end_stream_wait(wait, reason)

  def close_stream_with_error(self, condition: str, detail: str) -> None:
    # Discard before the close so the condemned stream's resumption identity is gone regardless of
    # the close's own outcome (module docstring).
    stream_management_gate(self).discard_resumption_state()
    super().close_stream_with_error(condition, detail)

  def close_stream_on_inconsistent_ack(self, detail: str) -> None:
    """End the stream after an inconsistent server acknowledgement (module docstring).

    The condition names a local-policy violation: the peer's acknowledgement bookkeeping contradicts
    what this client actually has outstanding.
    """
    self.close_stream_with_error("policy-violation", detail)

  def refuse_resumption_transport(self, detail: str) -> None:
    """End the stream whose transport cannot carry the resume round (module docstring).

    The wrapper's establishment guards (client.py) would refuse the resumed session after the fact;
    refusing before the resume round keeps the security-sensitive resumption identity and the
    unacknowledged-queue resend off the refused transport. The close discards the resumption state
    (close_stream_with_error), so the recovery re-establishes a fresh stream instead of re-resuming
    into the same refusal (docs/20, Inbound XML Admission).
    """
    self.close_stream_with_error("policy-violation", detail)


def stream_management_gate(client: ClientXMPP) -> PublicationAwareStreamManagement:
  """Return the client's gate plugin (the wrapper's only plugin seam for xep_0198).

  The registry override (module docstring) makes the plugin manager instantiate the wrapper's
  subclass; slixmpp's plugin registry is a string-keyed mapping whose declared value type is the
  stock plugin class (slixmpp 1.18), so the downcast is confined here like the other
  library-boundary accessors of this package.
  """
  plugin = cast(
    "PublicationAwareStreamManagement",
    client.plugin["xep_0198"],  # pyright: ignore[reportUnknownArgumentType]
  )
  return plugin


def _install_registry_override() -> None:
  """Point slixmpp's plugin registry for ``xep_0198`` at the wrapper's subclass (module docstring).

  Re-registration with the same class is an idempotent overwrite, so an earlier import (or a test
  double-installation) cannot stack the override. slixmpp's ``register_plugin`` is partially untyped
  (slixmpp 1.18); the call is confined here with the package's targeted-ignore convention.
  """
  plugin_base.register_plugin(PublicationAwareStreamManagement)  # pyright: ignore[reportUnknownMemberType]


_install_registry_override()
