"""A loopback TCP relay for the keepalive scenarios: forward bytes to the real server, with controlled
impairment (withhold the server's bytes without closing either connection, or drop the relayed
transport to simulate a connection loss).
"""

import asyncio
import contextlib
import logging

_LOGGER = logging.getLogger(__name__)


class TcpRelay:
  """Forward opaque bytes between one client and the real server, joining every session on close."""

  def __init__(self, host: str, port: int) -> None:
    self._upstream = (host, port)
    self._listener: asyncio.Server | None = None
    self._port: int | None = None
    self._sessions: set[asyncio.Task[None]] = set()
    self._client_writers: list[asyncio.StreamWriter] = []
    self._drop_downstream = False
    # Set by close(): a later accept is closed immediately instead of spawning a relay task the
    # close could no longer cancel and join.
    self._closing = False
    self.accepted = 0

  async def start(self) -> int:
    """Start listening on an ephemeral localhost port and return it."""
    listener = await asyncio.start_server(self._accept, "127.0.0.1", 0)
    self._listener = listener
    assert listener.sockets is not None
    port = listener.sockets[0].getsockname()[1]
    self._port = port
    return port

  def blackhole_replies(self, enabled: bool) -> None:
    """Withhold every server-to-client byte while enabled (both directions otherwise pass through)."""
    self._drop_downstream = enabled

  def abort_sessions(self) -> None:
    """Close every relayed client transport without a stream footer; the listener stays up.

    The client observes an abrupt EOF: the transport-loss class of stream end (no graceful footer
    exchange), after which the wrapper's recovery must re-establish through this same relay.
    """
    for writer in list(self._client_writers):
      writer.close()

  def pause_accepting(self) -> None:
    """Stop accepting: the port refuses new connections until ``resume_accepting`` reopens it.

    The recovery attempts of a relayed client then fail at TCP level with no transport at all,
    which sends slixmpp's attempt loop into its rescheduled backoff — a deterministic no-transport
    window for the keepalive probe scenarios. Only the listening socket closes: the live relayed
    sessions keep running, so this must not wait for ``wait_closed`` (which since Python 3.12
    drains every accepted connection).
    """
    if self._listener is not None:
      self._listener.close()

  async def resume_accepting(self) -> None:
    """Reopen the listener on the same port after ``pause_accepting``."""
    assert self._port is not None
    self._listener = await asyncio.start_server(self._accept, "127.0.0.1", self._port)

  async def close(self) -> None:
    """Stop accepting, abort every live session, and join the relay tasks."""
    self._closing = True
    if self._listener is not None:
      self._listener.close()
      # asyncio.Server.wait_closed waits for accepted transports too. Abort them before joining
      # the listener so this method can model transport loss while the bridge still has an IQ pending.
      self._listener.abort_clients()
      await asyncio.wait_for(self._listener.wait_closed(), 5.0)
      self._listener = None
    # With _closing set, _accept spawns no new tasks, so one cancel/join pass empties the set:
    # every task added before the flag went up is present here, and none can be added after.
    for task in self._sessions:
      task.cancel()
    for task in list(self._sessions):
      try:
        await task
      except asyncio.CancelledError:
        if not task.cancelled():
          raise
      except ConnectionError, TimeoutError, OSError:
        pass
    self._client_writers.clear()

  def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    if self._closing:
      writer.close()
      return
    self.accepted += 1
    self._client_writers.append(writer)
    task = asyncio.create_task(self._relay(reader, writer), name="prosody-relay")
    self._sessions.add(task)
    task.add_done_callback(self._sessions.discard)

  async def _relay(self, client: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
    try:
      try:
        server, to_server = await asyncio.open_connection(*self._upstream)
      except OSError:
        # The upstream is gone (for example the compose stack is already being torn down): end
        # quietly instead of stranding an unretrieved task exception; the tests fail through
        # their own observations, not through the relay's upstream errors.
        return
      try:
        tasks = (
          asyncio.create_task(self._forward(client, to_server, downstream=False)),
          asyncio.create_task(self._forward(server, to_client, downstream=True)),
        )
        try:
          await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
          for task in tasks:
            task.cancel()
          for result in await asyncio.gather(*tasks, return_exceptions=True):
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
              # The relay ends quietly on transport-level errors (the tests fail through their own
              # observations, not through the relay's I/O errors, like the upstream-gone branch
              # above); anything else is logged instead of re-raised, so a relay bug is visible
              # without stranding an unretrieved task exception.
              _LOGGER.warning("relay forward task failed", exc_info=result)
      finally:
        await self._close_writer(to_server)
    finally:
      self._client_writers.remove(to_client)
      await self._close_writer(to_client)

  async def _forward(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, downstream: bool) -> None:
    while data := await reader.read(65_536):
      if downstream and self._drop_downstream:
        continue
      writer.write(data)
      await writer.drain()

  @staticmethod
  async def _close_writer(writer: asyncio.StreamWriter) -> None:
    writer.close()
    # ConnectionError is the expected peer-gone signal; a plain OSError (e.g. a timeout on
    # wait_closed) is equally benign for an already-closing relay direction.
    with contextlib.suppress(OSError):
      await writer.wait_closed()
