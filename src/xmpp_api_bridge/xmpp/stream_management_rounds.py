"""The wrapper's own XEP-0198 resume and enable rounds (issue #16,
docs/10-XMPP-Roadmap.md, Phase 0).

The stock feature handler (``XEP_0198._handle_sm_feature``) registers its answer waiter under a fixed
name and leaves it registered when the transport dies mid-round — the next connection's round dies on
the registry collision before bind can run, and the recovery wedges: the supervisor's
``_recovery_armed`` suppresses every further request until a session comes back, and none does
(verified). The wrapper's rounds own unique per-round waiters, remove them when the round ends, bound
the wait at the library's own response timeout, and wake the wait when the round's stream ends (the
client's ``disconnected`` future). A round whose stream ended mid-wait halts its (now stale) feature
task by returning ``True`` instead of continuing it: the stock loop would otherwise run the next
feature — bind — on the replacement transport, establishing a second session on the resumed stream,
and the stock resume branch's unconditional ``session_end`` would reset the live counters of that
replacement stream (both verified). The stock answer semantics are kept exactly: a ``<resumed/>``
reports the resume round's success, a ``<failed/>`` or a timeout ends the old SM session through
``session_end`` so the fresh enable that follows starts a new one, and the enable round's result only
decides whether feature processing continues (the instream handlers own the negotiated state).

The rounds run on the gate plugin (``stream_management.py``) and the client subclass
(``stream_management_client.py``): the gate's counters carry the resume request's ``h``, and the
refusal branch ends the stream through the client subclass's condemned-stream close.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.xmpp``.

Package-internal API: ``handle_sm_feature_rounds``.
"""

import asyncio
import logging
import uuid
from typing import TYPE_CHECKING, cast

from slixmpp.plugins.xep_0198 import stanza as sm_stanza
from slixmpp.stanza import StreamFeatures
from slixmpp.xmlstream import StanzaBase
from slixmpp.xmlstream.handler import Waiter
from slixmpp.xmlstream.matcher import MatchMany, MatchXPath

from xmpp_api_bridge.xmpp.stream_facts import stream_is_encrypted

if TYPE_CHECKING:
  from xmpp_api_bridge.xmpp.stream_management import PublicationAwareStreamManagement
  from xmpp_api_bridge.xmpp.stream_management_client import StreamManagementClientXMPP

_LOGGER = logging.getLogger(__name__)

# The rounds' answer bound (``_await_round_answer``): the library's own response timeout, which the
# stock branches rely on implicitly (``Waiter.wait``'s default); the wrapper's rounds pass it
# explicitly so the bound is a decision of this module, not an accident of the default.
_ROUND_ANSWER_TIMEOUT_SECONDS = 30


async def handle_sm_feature_rounds(plugin: PublicationAwareStreamManagement, features: StreamFeatures) -> bool:
  """Run the wrapper's resume and enable rounds for one feature round (module docstring).

  Both rounds are the wrapper's own (``_run_resume_round``, ``_run_enable_round``), because the stock
  feature handler registers its answer waiter under a fixed name and leaves it registered when the
  transport dies mid-round — the next connection's round dies on the registry collision before bind
  can run, wedging the recovery (verified). The branch conditions mirror the stock handler's own
  conditions, which are the authority for when a resume is attempted and when an enable follows a
  failed one. The refusal branch is unchanged: on a transport the establishment guards would refuse
  (client.py checks transport TLS and authentication only on the established session), the
  security-sensitive resumption identity and the unacknowledged-queue resend ``_handle_resumed``
  triggers must not reach the wire first, so the round stops here with the condemned-stream close and
  the establishment that follows is refused like any other unauthenticated or unencrypted stream.
  """
  client = cast("StreamManagementClientXMPP", plugin.xmpp)
  if "stream_management" in client.features:
    # The stock handler's own already-negotiated check: a later feature round on a stream whose SM
    # is negotiated re-enters nothing (verified stock parity).
    return False
  if plugin.sm_id and plugin.allow_resume and "bind" not in client.features:
    if not _resume_transport_acceptable(plugin, client):
      _LOGGER.info("withholding the XEP-0198 resume request: the transport does not satisfy the establishment guards")
      client.refuse_resumption_transport("the resumed stream's transport does not satisfy the establishment guards")
      return True
    return await _run_resume_round(plugin, client)
  if "bind" in client.features:
    return await _run_enable_round(plugin, client)
  return False


async def _await_round_answer(
  plugin: PublicationAwareStreamManagement, client: StreamManagementClientXMPP, waiter: Waiter
) -> StanzaBase | None:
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
    plugin.xmpp.register_handler(waiter)
    await asyncio.wait({waiter_task, stream_end}, return_when=asyncio.FIRST_COMPLETED)
  finally:
    if not waiter_task.done():
      waiter_task.cancel()
    await asyncio.gather(waiter_task, return_exceptions=True)
    plugin.xmpp.remove_handler(waiter.name)
  return waiter_task.result() if waiter_task.done() and not waiter_task.cancelled() else None


async def _run_resume_round(plugin: PublicationAwareStreamManagement, client: StreamManagementClientXMPP) -> bool:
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
  resume = sm_stanza.Resume(plugin.xmpp)
  resume["h"] = plugin.handled
  resume["previd"] = plugin.sm_id
  resume.send()
  _LOGGER.debug("resuming SM")
  result = await _await_round_answer(plugin, client, waiter)
  if client.transport is not transport:
    _LOGGER.info("the XEP-0198 resume round's transport ended while its answer was pending")
    return True
  if result is not None and result.name == "resumed":
    return True
  plugin.xmpp.event("session_end")
  return False


async def _run_enable_round(plugin: PublicationAwareStreamManagement, client: StreamManagementClientXMPP) -> bool:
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
  enable = sm_stanza.Enable(plugin.xmpp)
  enable["resume"] = plugin.allow_resume
  enable.send()
  _LOGGER.debug("enabling SM")
  await _await_round_answer(plugin, client, waiter)
  if client.transport is not transport:
    _LOGGER.info("the XEP-0198 enable round's transport ended while its answer was pending")
    return True
  return False


def _resume_transport_acceptable(plugin: PublicationAwareStreamManagement, client: StreamManagementClientXMPP) -> bool:
  """Whether the current transport may carry the resume round (client.py, establishment guards).

  The facts are the same ones the wrapper's establishment enforcement reads (``stream_facts``
  transport encryption, the client's per-connection authentication fact, which slixmpp resets on
  every new connection and re-runs SASL for before the resume round): a transport that fails them
  would have its resumed session refused after the fact, so the resume round is withheld here
  instead of leaking the resumption identity onto it first.
  """
  if plugin.resume_requires_tls and not stream_is_encrypted(client):
    return False
  return bool(client.authenticated)
