"""The secured inbound XML parser of the admission layer (docs/20-NATS-Producer.md, Inbound XML Admission).

Every inbound stanza is untrusted input (docs/30-NATS-RPC.md, Shared Raw XML Validation and Security). This
module wraps slixmpp's inbound parser with a defusedxml-backed replacement and enforces the configured
inbound budgets (``InboundXmlBudgets``) before a stanza can materialize into slixmpp's stanza model, run a
protocol side effect, or reach publication: raw-stanza bytes, nesting depth, attribute totals, and extension
counts. All bridge-owned XML parsing happens here on ``defusedxml``; no module under ``src/`` imports
``xml.etree`` (AGENTS.md, "XML parsing"). The element and event construction machinery (``TreeBuilder``,
``XMLPullParser``) is slixmpp's own public ``ET`` export, because slixmpp's stanza model consumes exactly
those objects; no parse call of that module is ever made by bridge code. The client subclass that turns the
verdicts into the documented protocol reactions lives in ``admission_client.py``.

Verified mechanics this module relies on (probed by ``_verify_composition`` at import and by
tests/unit/test_xmpp_admission.py):

- ``XMLPullParser(events, _parser=...)`` accepts an injected parser, and the injected ``DefusedXMLParser``
  generates the events. The composition is probed once per process at import, so a CPython or defusedxml
  change fails loudly at startup instead of silently weakening admission.
- defusedxml raises its typed exceptions (``DTDForbidden``, ``EntitiesForbidden``, ...) from ``feed`` when
  a DTD or an entity declaration is parsed; they are ``ValueError``s, so slixmpp's stock ``data_received``
  (which only catches ``ParseError``) would let them escape into the asyncio transport. The admission
  client (admission_client.py) intercepts them and closes the stream with a ``restricted-xml`` stream error
  instead.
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
- The reactions to a verdict — which rejection replies are issued, when they are dropped, and their order
  against the fatal-allowance close — are the admission client's contract (admission_client.py, module
  docstring); the parser only records the verdict and swaps in the inert substitute.

Stream-management seam: the XEP-0198 acknowledgement gate (``stream_management.py``) classifies rejected
stanzas through the in-process side channel (``take_rejected_original_tag``): the substitute element this
layer swaps in at the dispatch point is attribute-free and inert, and the original Clark tag the wire
actually carried travels only through the channel, which the gate pops at the substitute's own dispatch — a
peer-forged marker element pops nothing and is inert (issue #33). What the gate counts and when (docs/20,
Inbound XML Admission) is that module's contract, and a rejected ``<stream:error>`` reaches its
peer-stream-error rule through the same channel. The parser's ``footer_seen`` flag (read through the
client's ``stream_footer_seen``, admission_client.py) reports the peer's clean closing footer for the
gate's write latch (stream_management.py, the write latch). The settlement contract — an admitted stanza
dispatches, a rejected stanza's reply (if any) is issued or explicitly dropped before ``data_received``
returns, and a fatal framing violation closes the stream — is the admission client's (admission_client.py,
module docstring).

Public API (package-internal): ``SecuredStreamParser``, ``StanzaRejection``, ``StanzaViolationReason``, and
``REJECTED_ELEMENT_TAG``. The client subclass and its seams live in ``admission_client.py``.
"""

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, cast

from defusedxml.common import DefusedXmlException
from defusedxml.ElementTree import DefusedXMLParser
from slixmpp import ET

from xmpp_api_bridge.config import InboundXmlBudgets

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


class SecuredStreamParser:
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
    # (admission_client.py, ``AdmissionClientXMPP.clear_rejected_original_tags``) — and a fresh stream
    # starts from a fresh parser (admission_client.py, ``init_parser``). The pairing is keyed on the
    # substitute's tag and channel order, not on the element itself, so the gate's filter must be the
    # first inbound filter the substitute reaches and none before it may drop or retag the element: a
    # dropped substitute leaves its tag at the head of the channel for the next substitute of the same
    # drain to pop, misclassifying that rejection (a stale counted tag advances the sequence, a stale
    # stream-error tag condemns a live stream) — a skew the drain-end boundary cannot see. slixmpp 1.18
    # registers no inbound filter besides the gate's own on this client (xep_0077's registration
    # filter is the library's only other one, and the bridge never registers that plugin), so the
    # premise holds today; a future inbound filter ahead of the gate must re-derive the pairing first,
    # like the swap argument below. A parser swapped in mid-drain cannot desync the pairing either:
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
    # ``stream_footer_seen`` property (admission_client.py) to latch the gate's write paths for the
    # dead stream. A fresh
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
    (admission_client.py, ``AdmissionClientXMPP.data_received``) drops the stale facts before the next
    drain can misclassify a rejection with them.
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


def _verify_composition() -> None:
  """Probe the parser composition once per process (module docstring): the seam must hold or startup
  fails loudly instead of silently weakening admission."""
  probe = SecuredStreamParser(InboundXmlBudgets())
  probe.feed(b"<r><c a='1'/></r>")
  events = [(event, element.tag) for event, element in probe.read_events()]
  expected = [("start", "r"), ("start", "c"), ("end", "c"), ("end", "r")]
  if events != expected:
    raise RuntimeError(f"secure parser composition broke, unexpected events: {events!r}")
  if probe.take_stream_fatal() or probe.take_rejection() is not None:
    raise RuntimeError("secure parser composition produced a verdict for a clean document")
  framing = SecuredStreamParser(InboundXmlBudgets())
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
  attack = SecuredStreamParser(InboundXmlBudgets())
  try:
    attack.feed(b'<!DOCTYPE r [<!ENTITY e "boom">]><r/>')
  except DefusedXmlException:
    return
  raise RuntimeError("the defused parser accepted a DTD; inbound admission is not secure")


# The composition probe is the module's fail-fast gate: run it once at import so every process that
# loads admission — production startup, tests, tooling — verifies the seam before any network I/O.
_verify_composition()
