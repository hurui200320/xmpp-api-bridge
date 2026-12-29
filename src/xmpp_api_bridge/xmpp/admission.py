"""Secure inbound XML admission on slixmpp's parser seam (docs/20-NATS-Producer.md, Inbound XML Admission).

Every inbound stanza is untrusted input (docs/30-NATS-RPC.md, Shared Raw XML Validation and Security). This
module wraps slixmpp's inbound parser with a defusedxml-backed replacement and enforces the configured
inbound budgets (``InboundXmlBudgets``) before a stanza can materialize into slixmpp's stanza model, run a
protocol side effect, or reach publication: raw-stanza bytes, nesting depth, attribute totals, and extension
counts. All bridge-owned XML parsing happens here on ``defusedxml``; no module under ``src/`` imports
``xml.etree`` (AGENTS.md, "XML parsing"). The element and event construction machinery (``TreeBuilder``,
``XMLPullParser``) is slixmpp's own public ``ET`` export, because slixmpp's stanza model consumes exactly
those objects; no parse call of that module is ever made by bridge code.

Verified mechanics this module relies on (probed by ``_verify_composition`` at import and by
tests/unit/test_xmpp_admission.py):

- ``XMLPullParser(events, _parser=...)`` accepts an injected parser, and the injected ``DefusedXMLParser``
  generates the events. The composition is probed once per process at import, so a CPython or defusedxml
  change fails loudly at startup instead of silently weakening admission.
- defusedxml raises its typed exceptions (``DTDForbidden``, ``EntitiesForbidden``, ...) from ``feed`` when
  a DTD or an entity declaration is parsed; they are ``ValueError``s, so slixmpp's stock ``data_received``
  (which only catches ``ParseError``) would let them escape into the asyncio transport. The client subclass
  below intercepts them and closes the stream with a ``restricted-xml`` stream error instead.
- Undefined entity references and malformed framing raise ``ParseError`` from the pull parser's
  ``read_events``; slixmpp's stock branch answers ``not-well-formed`` and closes the stream without
  resumption, which is exactly the framing-violation behavior the docs require, so the wrapper keeps it.
  Because every DTD is rejected, a non-predefined entity reference is always undefined: no entity is ever
  resolved, no file or network access happens, and XInclude processing does not exist on this path.
- Predefined entities (``&amp;`` and friends) parse normally without any declaration.
- slixmpp dispatches a stanza only at the ``end`` event that closes it (its ``xml_depth == 1``); every
  other event only drives its depth bookkeeping. The wrapper therefore yields the full event sequence even
  for a condemned stanza (keeping slixmpp's bookkeeping exact) and swaps in an inert element at the
  dispatch point: the generic ``StanzaBase`` slixmpp builds for the unknown tag matches no handler and its
  ``unhandled()`` is a no-op, so nothing is dispatched and no side effect runs.
- slixmpp 1.18's serializer doubles the stream-namespace prefix on top-level stream elements (a duplicated
  prefix-mapping block in ``xmlstream/tostring.py``), so even its own stock stream errors reach the wire as
  a malformed ``<stream:stream:error>``. The admission close therefore writes the RFC 6120 element directly
  instead of going through the stanza serializer (``close_stream_with_error``).

Why slixmpp's ``safer-xml-parsing`` extra is not used, recorded for future maintainers: the extra only
declares a defusedxml dependency; the actual switch is the environment variable
``SLIXMPP_ENABLE_DEFUSEDXML=true``, read at ``slixmpp`` import time, which calls
``defusedxml.defuse_stdlib()`` — a process-wide, self-described EXPERIMENTAL monkey patch of the stdlib XML
modules. Its protections do not meet this bridge's documented contract: the patched parser keeps
``forbid_dtd=False``, so a pure DOCTYPE is accepted (violating docs/30); it enforces none of the configured
budgets; and it has no rejection handling — its typed exceptions are not ``ParseError``s, so they escape
slixmpp's stock handling into the transport instead of becoming a ``restricted-xml`` stream error or a
stanza error reply. It is also a second environment-variable home (AGENTS.md, "Single homes") and a global
side effect rather than the wrapper-owned seam AGENTS.md requires. The dependency itself brings nothing
new: the package already depends on ``defusedxml`` directly.

Enforcement shape (decisions recorded here once):

- ``max_stanza_bytes`` is billed byte-exactly per stanza: the secured parser's element builder records
  expat's ``CurrentByteIndex`` for every start/end event, and a stanza's bill is the wire span from its
  own opening tag to its closing tag. Chunk boundaries and coalesced neighbors therefore cannot shift a
  bill onto a clean stanza. One residual corner: the closing tag's namespace prefix is not part of the
  measured span, so a prefixed closing tag under-counts by its prefix length. The slack is bounded but
  not budget-bounded: a prefix declared on the stanza itself pays for its declaration inside the span,
  but the XMPP stream prefix is declared once in the stream header, outside every stanza's span, and is
  bounded only by the parse allowance below (the header rides the framing gap), so an admitted stanza
  can carry up to roughly ``max_stanza_bytes`` plus that prefix length. The verdict must stay
  synchronous at the closing tag's ``<`` — the event slixmpp dispatches on — where the closing tag's
  width is not yet observable and the pinned interpreter's expat exposes no per-event byte count, so
  the bridge accepts the bounded slack; the unaccounted closing-tag tail lands in the framing gap the
  parse allowance bounds.
- The parse allowance bounds the two shapes that could otherwise buffer without bound, and it is evaluated
  on parsed state after each event drain, never on raw chunk sizes: an open stanza may keep consuming for
  at most ``_PARSE_ALLOWANCE`` times ``max_stanza_bytes`` past its own opening tag, and the framing gap
  since the last accounted boundary is bounded by the same amount. Because the gate reads boundaries the
  parser has already produced, a coalesced transport chunk is billed to the stanzas it actually contains —
  a terminated over-budget stanza receives its stanza error reply and the stream survives even when it
  shares a chunk with its neighbors. An open stanza or a framing gap that grows past the allowance (an
  endlessly pumped or unterminated stanza, junk that never forms a boundary) cannot be attributed safely,
  so the bridge abandons framing with a ``resource-constraint`` stream error (docs/20: close the stream
  when safe framing cannot continue) instead of growing memory without bound; from that verdict on, the
  parser is terminal and no later chunk resumes the abandoned parse. A framing-level parse error (an
  undefined entity or malformed framing) takes precedence over the allowance: the stock
  ``not-well-formed`` close owns the stream's end and the allowance verdict for that drain is
  suppressed, so the bridge writes exactly one stream error and one footer.
- ``max_depth`` counts nesting inside the stanza (the stanza root is depth 1); ``max_attributes`` counts
  the total attributes over all elements of the stanza; ``max_extensions`` counts the direct children of
  the stanza root. The first violation wins.
- A budget violation is answered with a stanza error (``resource-constraint``, error type ``cancel``) where
  the protocol permits one: never for a stanza already of type ``error``, never for an IQ of type
  ``result``, and only for IQs of type ``get``/``set`` otherwise. The reply mirrors the original addressing
  and id — a rejected iq that carried no id is answered with an id-less reply (mirroring, not invention) —
  and echoes none of the rejected payload; a stanza without a usable ``from`` cannot be answered
  and is dropped with a log record, and so is a reply before the session started (slixmpp would park it in
  its pre-session send queue until the session starts instead of settling the verdict synchronously;
  ``_deliver_reply``). When a fatal allowance close shares a drain with condemned terminated
  stanzas, those replies are issued before the stream error; when framing is already broken (the stock
  close ran), pending verdicts stand without replies, because nothing may follow a stream error on the
  wire. The reply and log volume this produces under a flood of violating stanzas is recorded in
  docs/99-TODO.md ("Rejection Reply and Log Volume Under Violation Floods").

Stream-management seam: every admission verdict is settled synchronously inside ``data_received`` — an
admitted stanza dispatches, a rejected stanza's reply (if any) is issued or explicitly dropped before
``data_received`` returns, and a fatal framing violation closes the stream. The XEP-0198 acknowledgement
gate (``stream_management.py``) classifies rejected stanzas through the in-process side channel
(``take_rejected_original_tag``): the substitute element this layer swaps in at the dispatch point is
attribute-free and inert, and the original Clark tag the wire actually carried travels only through the
channel, which the gate pops at the substitute's own dispatch — a peer-forged marker element pops
nothing and is inert (issue #33). What the gate counts and when (docs/20, Inbound XML Admission) is
that module's contract, and a rejected ``<stream:error>`` reaches its peer-stream-error rule through
the same channel. The parser's ``footer_seen`` flag (read through ``stream_footer_seen``) reports the
peer's clean closing footer for the gate's write latch (stream_management.py, the write latch).

Public API (package-internal): ``AdmissionClientXMPP``, ``StanzaRejection``, ``StanzaViolationReason``,
``REJECTED_ELEMENT_TAG``, ``AdmissionClientXMPP.close_stream_with_error``, ``AdmissionClientXMPP.stream_close_latched``,
``AdmissionClientXMPP.stream_footer_seen``, ``AdmissionClientXMPP.take_rejected_original_tag``, and
``AdmissionClientXMPP.clear_rejected_original_tags``.
"""

import logging
import ssl
from collections import deque
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, cast

from defusedxml.common import DefusedXmlException
from defusedxml.ElementTree import DefusedXMLParser
from slixmpp import ET, ClientXMPP
from slixmpp.jid import JID, InvalidJID
from slixmpp.stanza import Iq, Message, Presence, StreamFeatures

from xmpp_api_bridge.config import InboundXmlBudgets

_LOGGER = logging.getLogger(__name__)

# The parse allowance (module docstring): an open stanza's span past its own opening tag and the framing
# gap since the last accounted boundary may each grow to this multiple of ``max_stanza_bytes`` before the
# bridge abandons framing. Two budgets keep a terminated over-budget stanza answerable while bounding the
# memory of an unterminated or endlessly pumped one.
_PARSE_ALLOWANCE = 2

# The inert dispatch substitute for condemned stanzas (module docstring): a tag in a namespace slixmpp has
# no stanza for, so the generic StanzaBase it produces matches no handler and dispatches to nothing. The
# element itself carries no information (issue #33); the stream-management gate learns a rejection's
# original tag through ``take_rejected_original_tag`` (docs/20, Inbound XML Admission).
REJECTED_ELEMENT_TAG = "{urn:xmpp-api-bridge:internal:admission}vetoed"


class StanzaViolationReason(StrEnum):
  """Why the admission layer condemned a stanza; the first violation of a stanza wins."""

  SIZE = "size"
  DEPTH = "depth"
  ATTRIBUTES = "attributes"
  EXTENSIONS = "extensions"


@dataclass(frozen=True)
class StanzaRejection:
  """The verdict for a condemned stanza: why it was rejected and the facts a reply needs.

  All fields are captured from the stanza's opening tag before the element is discarded; nothing of the
  rejected payload survives beyond this projection.
  """

  reason: StanzaViolationReason
  name: str
  stanza_type: str | None
  stanza_id: str | None
  from_addr: str | None


class _ExpatByteIndex(Protocol):
  """The one expat parser attribute the byte-exact billing needs (module docstring)."""

  @property
  def CurrentByteIndex(self) -> int: ...


class _IndexTrackingTreeBuilder(ET.TreeBuilder):
  """An element builder that records expat's byte offset of every start/end callback.

  The offsets land in event order, one per (start|end) event, so the secured parser can bill each
  stanza the exact wire span of its own tags (module docstring). Comment and processing-instruction
  callbacks record nothing, matching the events this parser subscribes to.
  """

  def __init__(self) -> None:
    super().__init__()
    self._expat: _ExpatByteIndex | None = None
    self._offsets: deque[int] = deque()

  def attach(self, parser: _ExpatByteIndex) -> None:
    """Hand the builder the underlying expat parser to read byte offsets from."""
    self._expat = parser

  def next_offset(self) -> int:
    """Pop the offset of the next unconsumed event; -1 keeps the accounting conservative on any desync."""
    if self._offsets:
      return self._offsets.popleft()
    return -1

  def start(self, tag: str, attrs: dict[str, str], /) -> ET.Element:
    if self._expat is not None:
      self._offsets.append(self._expat.CurrentByteIndex)
    return super().start(tag, attrs)

  def end(self, tag: str, /) -> ET.Element:
    if self._expat is not None:
      self._offsets.append(self._expat.CurrentByteIndex)
    return super().end(tag)


def _create_underlying_parser() -> tuple[ET.XMLPullParser[ET.Element], _IndexTrackingTreeBuilder]:
  """Build the defused replacement for slixmpp's stock pull parser (module docstring).

  ``forbid_dtd`` rejects every DTD outright (docs/30), ``forbid_entities`` rejects entity declarations
  before any expansion, and ``forbid_external`` rejects external references; none of the three ever
  resolves anything. ``XMLPullParser`` is given the defused parser through its ``_parser`` seam, which
  also provides the queueing of feed-time ``ParseError``s for ``read_events`` that slixmpp's stock branch
  relies on. The byte-tracking builder rides along as the defused parser's element target.
  """
  builder = _IndexTrackingTreeBuilder()
  defused = DefusedXMLParser(
    target=builder,
    forbid_dtd=True,
    forbid_entities=True,
    forbid_external=True,
  )
  # After construction the defused parser owns the expat instance; handing it to the builder lets the
  # start/end callbacks read the byte offset of the token that triggered them.
  builder.attach(defused.parser)  # pyright: ignore[reportArgumentType] — expat's parser is structurally the protocol
  return ET.XMLPullParser(("start", "end"), _parser=defused), builder


@dataclass(frozen=True)
class _StanzaAddressing:
  """The opening-tag facts of the stanza being read, captured for a possible rejection reply."""

  name: str
  # The full Clark tag of the stanza root: recorded on the rejection side channel so the
  # stream-management gate (stream_management.py) can classify the rejection by what the wire
  # actually carried (module docstring, "Stream-management seam").
  raw_tag: str
  stanza_type: str | None
  stanza_id: str | None
  from_addr: str | None

  @classmethod
  def from_element(cls, element: ET.Element) -> _StanzaAddressing:
    # Clark notation ({ns}local) strips to the local stanza name; a namespace-less tag is its own name.
    return cls(
      name=element.tag.rsplit("}", 1)[-1],
      raw_tag=element.tag,
      stanza_type=element.get("type"),
      stanza_id=element.get("id"),
      from_addr=element.get("from"),
    )


class _SecuredStreamParser:
  """The parser object slixmpp drives: defused parsing plus the inbound budget enforcement.

  slixmpp 1.18 touches its parser only through ``init_parser`` (construction), ``feed`` and
  ``read_events`` (xmlstream.py ``data_received``); this class reproduces that surface over the defused
  composition. The per-element gates and the byte-exact stanza bill act on the events themselves, and the
  parse-allowance gate acts on the parsed state after each event drain (the ``finally`` of
  ``read_events``), so a coalesced transport chunk is billed to the stanzas it contains rather than to the
  region as a whole (module docstring for the attribution rules and the allowance semantics).
  """

  def __init__(self, budgets: InboundXmlBudgets) -> None:
    self._budgets = budgets
    self._underlying, self._builder = _create_underlying_parser()
    # Byte accounting (module docstring): _fed_total counts fed bytes, _consumed_through is the offset
    # up to which every fed byte is accounted to completed stanzas and framing, and the open stanza
    # bills from its own opening tag via the recorded offsets.
    self._fed_total = 0
    self._consumed_through = 0
    self._open_stanza_start: int | None = None
    # slixmpp's depth mirrored: 0 before the stream root, 1 with the root open, >= 2 inside a stanza.
    # _stanza_depth is depth - 1 while a stanza is open (1 = stanza root, 2+ = its descendants).
    self._depth = 0
    self._stanza_depth = 0
    # Per-stanza admission state; _violation carries the first reason the stanza was condemned.
    self._violation: StanzaViolationReason | None = None
    self._attribute_total = 0
    self._child_count = 0
    self._addressing = _StanzaAddressing(name="", raw_tag="", stanza_type=None, stanza_id=None, from_addr=None)
    # Every stanza condemned since the last drain; data_received replies to each in order.
    self._pending_rejections: deque[StanzaRejection] = deque()
    # The original Clark tag of every vetoed element not consumed by the gate yet (module docstring,
    # "Stream-management seam"): the stream-management gate pops one tag exactly when it receives the
    # substitute, and slixmpp dispatches a substitute synchronously inside the same ``data_received``
    # drain that produced it, so the channel is empty again at every drain boundary — the boundary
    # enforces this itself, dropping any leftover with a warning
    # (``AdmissionClientXMPP.clear_rejected_original_tags``) — and a fresh stream starts from a fresh
    # parser (``init_parser``). A parser swapped in mid-drain cannot desync the pairing either:
    # slixmpp's only mid-drain replacement (the SASL success handler, slixmpp 1.18 feature_mechanisms)
    # resets the stream-depth bookkeeping in the same call, so the swapped-out parser's next
    # root-level end event aborts the drain before it dispatches. Only the direct children of that
    # first post-swap element reach the stanza pipeline (at the shifted boundary), and a child is
    # never replaced by a substitute (``_track_end`` substitutes only at its own depth 1), so no
    # substitute dispatches after the swap and the pending tag dies with the parser (pinned by
    # DrainParserSwapTest; the dispatch shape itself is recorded in docs/99-TODO.md). A vetoed-tag
    # element with nothing to pop was never substituted: the peer sent the marker shape itself, and
    # it is inert (issue #33).
    self._rejected_original_tags: deque[str] = deque()
    # Set when the stream's closing footer event passed through the parser: the peer ended the
    # stream cleanly, and nothing may follow the closing tag on the wire (docs/20). The
    # stream-management seam (stream_management.py) reads this through the client's
    # ``stream_footer_seen`` property to latch the gate's write paths for the dead stream. A fresh
    # stream gets a fresh parser, so the flag never outlives its stream.
    self._footer_seen = False
    # _fatal is the single-shot verdict data_received pops; _framing_abandoned is terminal: once the
    # allowance is violated, no later chunk resumes the abandoned parse. _framing_broken is the sticky
    # stock-parse-error verdict: a framing-level ParseError surfaced from a drain, slixmpp's stock
    # branch already answered not-well-formed and closed the stream, the allowance verdict is
    # suppressed, and the parse is terminal the same way (module docstring, single-shot close).
    self._fatal = False
    self._framing_abandoned = False
    self._framing_broken = False

  def feed(self, data: bytes | str) -> None:
    """Feed one transport chunk; DTD and entity rejections propagate, budget verdicts accumulate."""
    if self._framing_abandoned or self._framing_broken:
      # The parse was condemned (module docstring): the allowance abandoned it, or a framing-level
      # parse error surfaced and the stock close owns the stream's end. slixmpp still drains the
      # transport until its teardown lands, and none of it may re-enter the condemned parse.
      return
    if isinstance(data, str):
      # The transport normally delivers bytes; a str arrival is encoded so the byte accounting stays
      # exact and the underlying parser always sees bytes.
      data = data.encode()
    self._fed_total += len(data)
    self._underlying.feed(data)

  def read_events(self) -> Iterator[tuple[str, ET.Element]]:
    """Yield the queued events, swapping in the inert substitute at a condemned stanza's dispatch point."""
    # The parser subscribes to "start"/"end" only, so every queued event is a (kind, element) pair; the
    # other members of the stubbed event union belong to comment/PI events this parser never requests.
    events = cast("Iterator[tuple[str, ET.Element]]", self._underlying.read_events())
    try:
      for event, element in events:
        yield (event, self._track(event, element))
    except ET.ParseError:
      # A framing-level parse error (undefined entity, malformed framing) surfaced from the drain;
      # slixmpp's stock branch answers not-well-formed and closes the stream itself (module docstring),
      # so the allowance verdict for this drain is suppressed and the stock close stays the only one.
      self._framing_broken = True
      raise
    finally:
      # Runs on normal exhaustion (slixmpp drains fully in each data_received) and on mid-iteration
      # abandonment (a stream footer aborts slixmpp's loop; the check then runs at generator close,
      # where the terminal parse is already being discarded).
      self._enforce_allowance_after_drain()

  def _enforce_allowance_after_drain(self) -> None:
    """The parse-allowance gate (module docstring), evaluated on parsed state after each event drain.

    Complete stanzas in the fed chunks have advanced the accounting boundary by drain time, so a
    coalesced transport chunk is billed to its own stanzas and framing gaps; the allowance then bounds
    only the shapes without a boundary: an open stanza's growing span, or the gap of bytes that never
    formed one.
    """
    if self._framing_abandoned or self._framing_broken:
      return
    region_start = self._open_stanza_start if self._open_stanza_start is not None else self._consumed_through
    if region_start >= 0 and self._fed_total - region_start > _PARSE_ALLOWANCE * self._budgets.max_stanza_bytes:
      self._fatal = True
      self._framing_abandoned = True

  def take_rejection(self) -> StanzaRejection | None:
    """Pop the verdict of the oldest stanza condemned since the previous call, if any."""
    if not self._pending_rejections:
      return None
    return self._pending_rejections.popleft()

  def take_rejected_original_tag(self) -> str | None:
    """Pop the original Clark tag of the oldest vetoed element not consumed by the gate yet, if any.

    The channel entry is produced together with the substitute element (``_track_end``) and popped by
    the stream-management gate exactly at that substitute's dispatch (stream_management.py,
    ``_handle_incoming``); the balance argument is the ``_rejected_original_tags`` field comment.
    """
    if not self._rejected_original_tags:
      return None
    return self._rejected_original_tags.popleft()

  def clear_rejected_original_tags(self) -> list[str]:
    """Drop every tag still on the channel and return it (the drain boundary's invariant check).

    The balance argument (``_rejected_original_tags`` field comment) keeps the channel empty at every
    drain boundary; a non-empty return means the pairing was violated — a recorded tag whose
    substitute never reached the gate's dispatch — and the caller
    (``AdmissionClientXMPP.data_received``) drops the stale facts before the next drain can
    misclassify a rejection with them.
    """
    if not self._rejected_original_tags:
      return []
    tags = list(self._rejected_original_tags)
    self._rejected_original_tags.clear()
    return tags

  def take_stream_fatal(self) -> bool:
    """Pop the framing-abandoned verdict, if the parse allowance was exceeded since the previous call."""
    fatal, self._fatal = self._fatal, False
    return fatal

  def take_framing_broken(self) -> bool:
    """Report the stock-parse-error verdict, once a framing-level ParseError has surfaced from a drain.

    When True, slixmpp's stock branch already answered ``not-well-formed`` and closed the stream inside
    the same ``data_received`` (module docstring); the caller must not write a second stream error and
    must latch the stream against teardown-window bytes. The verdict is sticky, not single-shot: a
    broken parse never resumes, so the terminal ``feed`` behavior and repeated reads keep reporting it
    until the stream object is discarded (a fresh stream gets a fresh parser).
    """
    return self._framing_broken

  @property
  def footer_seen(self) -> bool:
    """Whether the stream's closing footer event passed through this parser (see ``_footer_seen``)."""
    return self._footer_seen

  def _track(self, event: str, element: ET.Element) -> ET.Element:
    """Account one event and return the element slixmpp should receive for it."""
    if event == "start":
      return self._track_start(element)
    return self._track_end(element)

  def _track_start(self, element: ET.Element) -> ET.Element:
    offset = self._builder.next_offset()
    self._depth += 1
    if self._depth == 1:
      # The stream root opens: slixmpp's header handling consumes this event, and the boundary moves
      # past the prolog so the header bytes never bill the first stanza (module docstring).
      self._consumed_through = offset if offset >= 0 else self._fed_total
      return element
    self._stanza_depth += 1
    if self._stanza_depth == 1:
      # The stanza root opens: bill from its own opening tag (exact billing, module docstring) and
      # start the per-stanza counters. A missing offset (a builder/event desync that cannot happen
      # while the callbacks and events stay 1:1) leaves the start unset, so the closing bill falls
      # back to -1 and the stanza is condemned: an unmeasurable bill must reject, not under-count.
      self._open_stanza_start = offset if offset >= 0 else None
      self._attribute_total = len(element.attrib)
      self._child_count = 0
      self._addressing = _StanzaAddressing.from_element(element)
    else:
      self._attribute_total += len(element.attrib)
    if self._violation is None:
      if self._attribute_total > self._budgets.max_attributes:
        self._violation = StanzaViolationReason.ATTRIBUTES
      elif self._stanza_depth > self._budgets.max_depth:
        self._violation = StanzaViolationReason.DEPTH
    return element

  def _track_end(self, element: ET.Element) -> ET.Element:
    offset = self._builder.next_offset()
    self._depth -= 1
    if self._depth == 0:
      # The stream footer: slixmpp closes the stream on this event itself, and nothing may follow
      # it on the wire (docs/20) — recorded for the stream-management seam's write latch.
      self._footer_seen = True
      return element
    self._stanza_depth -= 1
    if self._depth >= 2:
      if self._stanza_depth == 1:
        # A direct child of the stanza root completed.
        self._child_count += 1
        if self._violation is None and self._child_count > self._budgets.max_extensions:
          self._violation = StanzaViolationReason.EXTENSIONS
      return element
    # depth == 1: the stanza completes, and slixmpp dispatches exactly this element. The byte bill is
    # the exact wire span from the opening tag to the closing tag (module docstring); a missing offset
    # on either end bills -1 and condemns the stanza (see _track_start for the desync rationale).
    open_start = self._open_stanza_start
    self._open_stanza_start = None
    # The closing tag's width in wire bytes: "</" plus the name's UTF-8 bytes plus ">". Characters are
    # not wire bytes (a one-character CJK name carries three bytes), so the bill counts the name's byte
    # length; the closing tag's namespace prefix is not observable at this event and stays the residual
    # corner documented in the module docstring.
    name_bytes = len(self._addressing.name.encode())
    if self._violation is None:
      bill = -1
      if offset >= 0 and open_start is not None and open_start >= 0:
        bill = offset - open_start + name_bytes + 3
      if bill < 0 or bill > self._budgets.max_stanza_bytes:
        self._violation = StanzaViolationReason.SIZE
    violation, self._violation = self._violation, None
    if offset >= 0:
      self._consumed_through = offset + name_bytes + 3
    else:
      self._consumed_through = self._fed_total
    if violation is None:
      return element
    self._pending_rejections.append(
      StanzaRejection(
        reason=violation,
        name=self._addressing.name,
        stanza_type=self._addressing.stanza_type,
        stanza_id=self._addressing.stanza_id,
        from_addr=self._addressing.from_addr,
      )
    )
    # The substitute stays attribute-free and inert; the rejection fact travels in-process: the
    # original Clark tag is recorded on the side channel (``take_rejected_original_tag``), which
    # the stream-management gate pops at this substitute's own dispatch — a peer-forged marker
    # element pops nothing and is inert (issue #33; stream_management.py; docs/20, Inbound XML
    # Admission).
    self._rejected_original_tags.append(self._addressing.raw_tag)
    return ET.Element(REJECTED_ELEMENT_TAG)


class AdmissionClientXMPP(ClientXMPP):
  """The slixmpp client subclass the wrapper builds: secure inbound XML admission on the parser seam.

  The subclass changes nothing about slixmpp's connect, authentication, or dispatch machinery; it replaces
  the inbound parser (``init_parser``) and observes ``data_received`` so the admission verdicts become the
  documented protocol reactions (module docstring). Everything else is inherited unchanged.
  """

  def __init__(
    self,
    jid: str,
    password: str,
    budgets: InboundXmlBudgets,
    *,
    plugin_config: Mapping[str, Mapping[str, object]] | None = None,
    ssl_context: ssl.SSLContext | None = None,
    sasl_mech: str | None = None,
  ) -> None:
    # slixmpp's constructor chain is untyped (xmpp wrapper convention: targeted ignores at the seam);
    # the Mapping types keep the feature-mechanisms relaxation of client.py assignable despite the
    # dict invariance.
    super().__init__(  # pyright: ignore[reportUnknownMemberType]
      jid, password, plugin_config=plugin_config, ssl_context=ssl_context, sasl_mech=sasl_mech
    )
    self._budgets = budgets
    # Installed by init_parser before any data can arrive; asyncio delivers no data callback before
    # connection_made, which is where slixmpp builds its parser.
    self._admission: _SecuredStreamParser | None = None
    # Set by the first stream-error close (admission close or the stock ParseError latch);
    # data_received then drops everything (see init_parser for the per-stream reset).
    self._closing = False

  @property
  def stream_close_latched(self) -> bool:
    """Whether a stream-error close already ran for the current stream (module docstring).

    Package-internal read seam for the stream-management client subclass's ``data_received`` branch:
    after the latch, nothing may follow the stream error on the wire, so the drain's gate completion
    must not run and the resumption state is discarded with the stream (stream_management_client.py). The
    gate's own write paths read the gate's condemnation flag instead, which every latching close
    sets through ``discard_resumption_state``.
    """
    return self._closing

  @property
  def stream_footer_seen(self) -> bool:
    """Whether the peer's closing footer arrived on the current stream (module docstring).

    Package-internal read seam for the stream-management client subclass's ``data_received``
    branch: a clean stream end allows nothing after the closing tag on the wire (docs/20, Inbound
    XML Admission), so the drain that carried the footer latches the gate's write paths instead of
    completing its entries (stream_management.py, ``note_stream_ended``).
    """
    return self._admission is not None and self._admission.footer_seen

  def take_rejected_original_tag(self) -> str | None:
    """Pop the original Clark tag of the oldest vetoed element not consumed by the gate yet, if any.

    Package-internal read seam for the stream-management gate (stream_management.py,
    ``_handle_incoming``): the substitute element is inert, and the classification fact — the original
    tag the wire actually carried — travels only through this channel, so a peer-forged marker element
    pops nothing and changes no gate state (issue #33). ``None`` before the first parser exists.
    """
    if self._admission is None:
      return None
    return self._admission.take_rejected_original_tag()

  def clear_rejected_original_tags(self) -> list[str]:
    """Drop every tag still on the rejection side channel and return it (the drain boundary's check).

    Package-internal seam for ``data_received``'s drain boundary: the channel's balance invariant
    (``_rejected_original_tags`` field comment) keeps it empty across a drain, so a non-empty return
    means the pairing was violated — a recorded tag whose substitute never reached the gate's
    dispatch. The caller logs the leftover and the dropped facts can never misclassify the next
    drain's rejections. Empty before the first parser exists.
    """
    if self._admission is None:
      return []
    return self._admission.clear_rejected_original_tags()

  def init_parser(self) -> None:
    super().init_parser()  # resets slixmpp's xml_depth / xml_root for the fresh stream
    self._admission = _SecuredStreamParser(self._budgets)
    # A fresh stream also clears the close latch: _closing is set only by a stream-error close (an
    # admission close or the stock ParseError latch), a closed stream never restarts, and a reconnect
    # builds a new stream on the same client object.
    self._closing = False
    # The parser slot is duck-typed: slixmpp 1.18 only calls feed/read_events on it (xmlstream.py
    # data_received); the base class annotation names ET.XMLPullParser, which this wrapper is not.
    self.parser = self._admission  # pyright: ignore[reportAttributeAccessIssue]

  async def _handle_stream_features(self, features: StreamFeatures) -> bool | None:
    """Stop the stream-feature negotiation once the stream's error close has run (module docstring).

    A close can land before the negotiation's own task starts: the feature element and the element
    that triggers the close (for example the gate's unusable ``<resumed/>``, stream_management.py)
    can arrive in one transport chunk, and slixmpp dispatches the features through a scheduled
    coroutine while the close runs synchronously inside the same drain. Running the remaining
    features then queues work — a SASL round, a resource bind — onto the closing transport where
    the send loop is torn down and the coroutine's futures can never settle, leaking the
    negotiation task (verified). Returning without processing also keeps the close's own teardown
    as the only wire activity after the stream error (docs/20-NATS-Producer.md, Inbound XML
    Admission).
    """
    if self._closing:
      return None
    return await super()._handle_stream_features(features)  # pyright: ignore[reportUnknownMemberType] — slixmpp's coroutine handler is untyped

  def data_received(self, data: bytes | str) -> None:
    if self._closing:
      # A stream-error close already ran; bytes arriving inside slixmpp's teardown window must not
      # re-enter the abandoned parse or produce a second stream error behind the footer.
      return
    admission = self._admission
    try:
      super().data_received(data)
    except DefusedXmlException as exc:
      # DTD and entity declarations raise their typed exceptions from feed; they are ValueErrors, so
      # slixmpp's stock ParseError branch never runs and the exception would escape into the asyncio
      # transport (module docstring). The bridge closes the stream itself with the condition the RFC
      # names for policy-forbidden XML.
      self.close_stream_with_error("restricted-xml", f"inbound XML carries a forbidden declaration: {exc}")
      return
    if admission is None:  # pragma: no cover
      # Defensive parity with slixmpp's own parser-None branch in data_received: unreachable through
      # asyncio, which delivers no data before connection_made or after connection_lost.
      return
    # The drain boundary enforces the side channel's balance invariant (``_rejected_original_tags``
    # field comment): a recorded tag is always popped at its substitute's own dispatch inside the
    # drain above, so the live parser's channel is empty here. A leftover means the pairing was
    # violated — a substitute never reached the dispatch — and dropping it keeps the stale fact from
    # misclassifying the next drain's rejections. The parser swapped out mid-drain is deliberately
    # not consulted: no substitute of a swapped-out parser dispatches after the swap (the
    # ``_rejected_original_tags`` field comment), so its pending tag can only die with the parser.
    leftover_tags = self.clear_rejected_original_tags()
    if leftover_tags:
      _LOGGER.warning(
        "the admission rejection side channel kept unconsumed tags across a drain boundary; dropped: %s",
        leftover_tags,
      )
    rejections: list[StanzaRejection] = []
    while True:
      rejection = admission.take_rejection()
      if rejection is None:
        break
      rejections.append(rejection)
    if admission.take_framing_broken():
      # slixmpp's stock ParseError branch answered not-well-formed and closed the stream inside
      # super().data_received(); the single-shot close spans both paths (module docstring), so the
      # stream is latched against teardown-window bytes. Nothing may follow the stream error on the
      # wire (docs/20), so the pending verdicts stand without replies.
      for rejection in rejections:
        _LOGGER.warning(
          "rejected inbound %s stanza (%s) from %r; the stream closed before a reply could be issued",
          rejection.name,
          rejection.reason.value,
          rejection.from_addr,
        )
      self._closing = True
      return
    if admission.take_stream_fatal():
      # Framing is still parseable: the terminated violations are answered first (module docstring),
      # then the stream error ends the stream.
      for rejection in rejections:
        self._reply_rejection(rejection)
      self.close_stream_with_error("resource-constraint", "an inbound stanza exceeded the parse allowance")
      return
    for rejection in rejections:
      self._reply_rejection(rejection)

  def close_stream_with_error(self, condition: str, detail: str) -> None:
    """Close the stream with a stream error, without resumption (docs/20, Inbound XML Admission).

    Package-internal public seam: the stream-management client subclass (``stream_management_client.py``)
    overrides this to discard the resumption state of a condemned stream, per the module docstring.

    The element is written raw because slixmpp 1.18's serializer is broken for top-level stream
    elements: a duplicated prefix-mapping block in ``tostring`` (xmlstream/tostring.py) emits every
    StreamError — including its own stock parse errors — as a malformed ``<stream:stream:error>``.
    The bridge writes the RFC 6120 element directly; the condition set is fixed and the detail goes
    to the log only, so no dynamic content is serialized. Once the session started, the raw element
    is queued through the ordinary send queue instead of written immediately, so it stays ordered
    behind any rejection replies queued in the same drain, and ``disconnect`` drains the queue before
    its footer (xmlstream.py ``_consume_send_queue_before_disconnecting``): replies, then the stream
    error, then the footer. Before the session started (a prolog attack) no reply can precede the
    header and a queued element would never flush, so the element is written directly. ``data_received``
    drops every byte after the first close (the ``_closing`` latch): slixmpp's teardown window keeps
    the transport open, and neither a repeated violation nor leftover chunks may write a second stream
    error behind the footer. ``disconnect`` rather than ``abort``: ``transport.write`` buffers, and an
    immediate ``abort`` discards those bytes before they flush; ``disconnect`` flushes them together
    with its footer and bounds the wait with its own abort fallback, the same shape as the stock
    parse-error close.
    """
    _LOGGER.warning("closing the stream with %s: %s", condition, detail)
    # The first stream-error close latches data_received (see the _closing field comment): both
    # admission close paths share this latch with the stock ParseError path's explicit latch there.
    self._closing = True
    error = (
      '<stream:error xmlns:stream="http://etherx.jabber.org/streams">'
      f'<{condition} xmlns="urn:ietf:params:xml:ns:xmpp-streams" />'
      "</stream:error>"
    )
    try:
      if self._session_started:
        self.send(error)  # run_filters writes str payloads verbatim (xmlstream.py run_filters)
      else:
        self.send_raw(error)
    except Exception as exc:  # the transport died concurrently; the disconnect below still ends the stream
      _LOGGER.debug("stream error %s could not be delivered: %s", condition, exc)
    self.disconnect(reason=f"admission: {condition}")  # pyright: ignore[reportUnknownMemberType] — slixmpp's disconnect return is untyped

  def _reply_rejection(self, rejection: StanzaRejection) -> None:
    """Issue the rejection reply where the protocol permits one (module docstring for the rules)."""
    if rejection.from_addr is None:
      # A stanza without a from has no answerable origin; the verdict stands, only the reply is skipped.
      _LOGGER.warning(
        "rejected inbound %s stanza (%s) without a from address; dropped without a reply",
        rejection.name,
        rejection.reason.value,
      )
      return
    try:
      # slixmpp parses JIDs lazily on attribute reads and never on the send path, so an unusable from
      # would otherwise reach the wire verbatim as the reply's to (module docstring: unusable origins).
      JID(rejection.from_addr)
    except InvalidJID:
      _LOGGER.warning(
        "rejected inbound %s stanza (%s) carries an unusable from address %r; dropped without a reply",
        rejection.name,
        rejection.reason.value,
        rejection.from_addr,
      )
      return
    _LOGGER.warning(
      "rejected inbound %s stanza (%s) from %r",
      rejection.name,
      rejection.reason.value,
      rejection.from_addr,
    )
    if rejection.name == "iq":
      if rejection.stanza_type not in ("get", "set"):
        # Only a request may be answered: results and errors are completed exchanges (docs/20: never
        # answer an error with an error).
        return
      # make_iq_error fills the error payload itself; its slixmpp signature is untyped (xmpp wrapper
      # convention: targeted ignores at the seam), so the result is narrowed with an explicit cast.
      iq_reply = cast(
        "Iq",
        self.make_iq_error(  # pyright: ignore[reportUnknownMemberType]
          id=rejection.stanza_id,
          type="cancel",
          condition="resource-constraint",
          ito=rejection.from_addr,
          ifrom=self.boundjid,
        ),
      )
      self._deliver_reply(iq_reply, rejection.from_addr)
    elif rejection.name == "presence":
      if rejection.stanza_type == "error":
        return
      presence_reply = self.make_presence(pto=rejection.from_addr, pfrom=self.boundjid, ptype="error")
      # The reply mirrors the original id and carries the condition only: echoing the rejected payload
      # back would widen the reflection surface the admission layer exists to shrink.
      presence_reply["id"] = rejection.stanza_id
      presence_reply["error"]["type"] = "cancel"
      presence_reply["error"]["condition"] = "resource-constraint"
      self._deliver_reply(presence_reply, rejection.from_addr)
    elif rejection.name == "message":
      if rejection.stanza_type == "error":
        return
      message_reply = self.make_message(mto=rejection.from_addr, mfrom=self.boundjid, mtype="error")
      message_reply["id"] = rejection.stanza_id
      message_reply["error"]["type"] = "cancel"
      message_reply["error"]["condition"] = "resource-constraint"
      self._deliver_reply(message_reply, rejection.from_addr)

  def _deliver_reply(self, reply: Iq | Message | Presence, from_addr: str) -> None:
    """Send a prepared rejection reply; every skip keeps the rejection verdict standing."""
    if not self._session_started:
      # Before the session started slixmpp queues stanza payloads instead of sending them
      # (xmlstream.py ``send``; the queue flushes with the session start), so the reply would be
      # parked — possibly surfacing stale after the bind — instead of settled synchronously inside
      # ``data_received`` (module docstring). The verdict stands; the reply is dropped explicitly.
      _LOGGER.warning(
        "rejection reply for %r cannot be sent before the session started; the verdict stands without a reply",
        from_addr,
      )
      return
    try:
      reply.send()  # pyright: ignore[reportUnknownMemberType] — Iq.send's slixmpp signature is untyped
    except Exception as exc:  # the reply raced a closing transport; the rejection verdict stands
      _LOGGER.warning("rejection reply for %r could not be delivered: %s", from_addr, exc)


def _verify_composition() -> None:
  """Probe the parser composition once per process (module docstring): the seam must hold or startup
  fails loudly instead of silently weakening admission."""
  probe = _SecuredStreamParser(InboundXmlBudgets())
  probe.feed(b"<r><c a='1'/></r>")
  events = [(event, element.tag) for event, element in probe.read_events()]
  expected = [("start", "r"), ("start", "c"), ("end", "c"), ("end", "r")]
  if events != expected:
    raise RuntimeError(f"secure parser composition broke, unexpected events: {events!r}")
  if probe.take_stream_fatal() or probe.take_rejection() is not None:
    raise RuntimeError("secure parser composition produced a verdict for a clean document")
  framing = _SecuredStreamParser(InboundXmlBudgets())
  try:
    framing.feed(b"<r></mess>")
  except Exception as exc:
    raise RuntimeError(
      "framing errors must stay queued for read_events (slixmpp's stock branch consumes them there); "
      "a synchronous feed raise would escape its ParseError-only handling into the transport"
    ) from exc
  raised = False
  try:
    list(framing.read_events())
  except ET.ParseError:
    raised = True
  if not raised or not framing.take_framing_broken():
    raise RuntimeError(
      "malformed framing must surface as a ParseError from read_events and latch the broken-parse "
      "verdict; a swallowed error would let slixmpp keep parsing an unreadable stream"
    )
  attack = _SecuredStreamParser(InboundXmlBudgets())
  try:
    attack.feed(b'<!DOCTYPE r [<!ENTITY e "boom">]><r/>')
  except DefusedXmlException:
    return
  raise RuntimeError("the defused parser accepted a DTD; inbound admission is not secure")


# The composition probe is the module's fail-fast gate: run it once at import so every process that
# loads admission — production startup, tests, tooling — verifies the seam before any network I/O.
_verify_composition()
