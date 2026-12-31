"""Process composition root: configuration, component construction, signals, and exit codes.

``main`` is the installed command's entry point (pyproject.toml) and the only place that wires
the process (AGENTS.md, "Constructor wiring"): it parses the configuration from the environment
(``config.py`` owns environment access), constructs the runtime-status owner, the probe listener,
the NATS connection and publication wrappers, and the XMPP client wrapper, injects every
collaborator into the application coordinator (``application.py``, which owns the startup order,
the event-production path, and the failure handling), and drives it on the bridge's single
asyncio event loop. ``run_bridge`` is the composed behavior the tests drive in-process, so the
installed command and the suites exercise the same code path without subprocess-only coverage.

Exit codes: 0 after a graceful stop request; 1 for an unusable configuration or a fatal
application failure (a bind failure, or an unexpected supervised-task failure). A terminal
application failure (docs/40-Health-Probe.md, State Transitions) is not an exit: the process
keeps serving probes DOWN until a stop request.

The XMPP transition callback reports the transport activity state at observation time (a
synchronous, non-blocking status setter, ``xmpp_activity_state`` in transitions.py) and enqueues
the observation: the callback contract (``StreamTransition``, values.py) forbids blocking, and the
coordinator's drain task owns the event mapping and the ordered publication; the observation time
and the loss-period coalescing are the intake's own contract (transitions.py, ``TransitionInbox``).
"""

import asyncio
import contextlib
import logging
import signal
from collections.abc import Callable, Generator
from types import FrameType
from typing import Any

from xmpp_api_bridge.application import ApplicationCoordinator, ApplicationFatalError
from xmpp_api_bridge.config import BridgeConfig, ConfigurationError, load_config
from xmpp_api_bridge.nats_io import EventPublisher, NatsConnection
from xmpp_api_bridge.omemo_storage import OmemoStorage
from xmpp_api_bridge.probe import ProbeListener, ProbeListenerError
from xmpp_api_bridge.runtime_status import RuntimeStatus
from xmpp_api_bridge.transitions import TransitionInbox, xmpp_activity_state
from xmpp_api_bridge.xmpp import StreamTransition, XmppClient

_LOGGER = logging.getLogger(__name__)

_EXIT_OK = 0
_EXIT_FAILURE = 1

# The handler shapes ``signal.getsignal`` returns (``None`` only for a handler installed outside
# Python, which cannot be restored) and ``signal.signal`` accepts; the previous handler is
# restored through them when the composition's loop handlers come down.
_SignalHandler = Callable[[int, FrameType | None], Any] | signal.Handlers | int

# Every line names its time, level, and logger, so operators can correlate bridge output with
# the probe answers and the NATS/XMPP servers.
_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def main(argv: list[str] | None = None) -> None:
  """Run the bridge process (the installed ``xmpp-api-bridge`` command's entry point).

  ``argv`` is accepted for entry-point compatibility and deliberately unused: the process reads
  exactly the ``XAB_CONFIG`` environment variable and its TOML file (``config.py``); there are no
  command-line options to parse.
  """
  logging.basicConfig(level=logging.INFO, format=_LOG_FORMAT)
  try:
    config = load_config()
  except ConfigurationError as exc:
    # The message is value-free by construction (config.py); logging it is the operator's only
    # diagnosis path because the process exits without any probe listener to answer.
    _LOGGER.error("%s", exc)
    raise SystemExit(_EXIT_FAILURE) from None
  raise SystemExit(asyncio.run(run_bridge(config)))


def compose(config: BridgeConfig) -> ApplicationCoordinator:
  """Construct every component and inject it into the application coordinator.

  The construction order below is the composition root's contract (module docstring); the startup
  order — which component connects when — is the coordinator's staged startup (application.py).
  ``run_bridge`` drives the returned coordinator; its ``compose`` seam lets a caller substitute
  this construction (the integration tests capture the coordinator there to reach the composed
  XMPP wrapper, for the server-caps settlement the suites must perform).
  """
  status = RuntimeStatus()
  listener = ProbeListener(config.probe, status)
  connection = NatsConnection(config.nats, config.bridge_id, status)
  publisher = EventPublisher(connection, config.bridge_id, config.publication, status)
  transitions = TransitionInbox()

  def on_stream_transition(transition: StreamTransition) -> None:
    # Observation-time reporting: BridgeStatus.xmppState describes the transport as it is
    # (docs/30-NATS-RPC.md), so the setter runs here instead of in the publication-ordered drain
    # (xmpp_activity_state, application.py). Both calls are synchronous and never block.
    status.set_xmpp_state(xmpp_activity_state(transition))
    transitions.enqueue(transition)

  xmpp = XmppClient(config.xmpp, inbound_budgets=config.xml.inbound, on_stream_transition=on_stream_transition)
  return ApplicationCoordinator(
    status=status,
    listener=listener,
    xmpp=xmpp,
    connection=connection,
    publisher=publisher,
    storage_config=config.storage,
    publication=config.publication,
    open_storage=OmemoStorage.open,
    transitions=transitions,
  )


async def run_bridge(
  config: BridgeConfig, *, compose: Callable[[BridgeConfig], ApplicationCoordinator] = compose
) -> int:
  """Compose the process from ``config`` and run it until a stop request or a fatal failure.

  Returns the process exit code. The composition root owns only the wiring, the process-level
  signal handling, and the exit-code mapping.
  """
  coordinator = compose(config)
  with _signal_handlers(coordinator.request_stop):
    try:
      await coordinator.run()
    except ApplicationFatalError, ProbeListenerError:
      # Both fatal classes completed the full shutdown before propagating (application.py), so
      # nothing keeps running beyond this log; the orchestrator restarts on the non-zero exit.
      _LOGGER.exception("fatal application failure; exiting for the orchestrator's restart policy")
      return _EXIT_FAILURE
  return _EXIT_OK


@contextlib.contextmanager
def _signal_handlers(request_stop: Callable[[], None]) -> Generator[None]:
  """Install SIGINT/SIGTERM handlers that request the graceful shutdown, and restore on exit.

  Loop signal handling needs the main thread; where it is unavailable (a non-main-thread caller,
  or a platform without loop signal support) the platform defaults stay and graceful signaling is
  simply absent — the deployment platform is POSIX (the storage lock, the single-loop contract),
  so this is an environment accommodation, not a production path. The handlers that were
  installed before this call are restored on exit: ``loop.remove_signal_handler`` resets a signal
  to its platform default instead of the previous handler, so the previous handler captured from
  ``signal.getsignal`` is re-installed after the loop's bookkeeping is cleared.
  """
  loop = asyncio.get_running_loop()
  installed: list[tuple[signal.Signals, _SignalHandler | None]] = []
  try:
    for sig in (signal.SIGINT, signal.SIGTERM):
      try:
        previous = signal.getsignal(sig)
        loop.add_signal_handler(sig, request_stop)
      except (NotImplementedError, RuntimeError, ValueError) as exc:
        # NotImplementedError: no loop signal support; ValueError/RuntimeError: signal handling
        # outside the main thread. The constants above are valid signals, so nothing else raises.
        _LOGGER.debug("signal %s cannot be handled gracefully (%s); the platform default stays", sig.name, exc)
        continue
      installed.append((sig, previous))
    yield
  finally:
    for sig, previous in installed:
      loop.remove_signal_handler(sig)
      # getsignal returns None only for a handler installed outside Python, which cannot be
      # restored; every other value (a callable, or the SIG_DFL/SIG_IGN constants) is a valid
      # signal.signal handler argument.
      if previous is not None:
        signal.signal(sig, previous)
