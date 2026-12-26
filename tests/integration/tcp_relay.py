"""A loopback TCP relay for the keepalive scenarios: forward bytes to the real server, with controlled
impairment (withhold the server's bytes without closing either connection, or drop the relayed
transport to simulate a connection loss).
"""

import asyncio
import contextlib


class TcpRelay:
  """Forward opaque bytes between one client and the real server, joining every session on close."""

  def __init__(self, host: str, port: int) -> None:
    self._upstream = (host, port)
    self._listener: asyncio.Server | None = None
    self._sessions: list[asyncio.Task[None]] = []
    self._client_writers: list[asyncio.StreamWriter] = []
    self._drop_downstream = False
    self.accepted = 0

  async def start(self) -> int:
    """Start listening on an ephemeral localhost port and return it."""
    self._listener = await asyncio.start_server(self._accept, "127.0.0.1", 0)
    return self._listener.sockets[0].getsockname()[1]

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

  async def close(self) -> None:
    """Stop accepting, abort every live session, and join the relay tasks."""
    if self._listener is not None:
      self._listener.close()
      # asyncio.Server.wait_closed waits for accepted transports too. Abort them before joining
      # the listener so this method can model transport loss while the bridge still has an IQ pending.
      self._listener.abort_clients()
      await asyncio.wait_for(self._listener.wait_closed(), 5.0)
      self._listener = None
    for task in list(self._sessions):
      task.cancel()
    for task in list(self._sessions):
      try:
        await task
      except asyncio.CancelledError:
        if not task.cancelled():
          raise
      except ConnectionError, TimeoutError, OSError:
        pass
    self._sessions.clear()
    self._client_writers.clear()

  def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    self.accepted += 1
    self._client_writers.append(writer)
    task = asyncio.create_task(self._relay(reader, writer), name="prosody-relay")
    self._sessions.append(task)
    task.add_done_callback(self._sessions.remove)

  async def _relay(self, client: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
    try:
      server, to_server = await asyncio.open_connection(*self._upstream)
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
            if isinstance(result, BaseException) and not isinstance(result, (asyncio.CancelledError, ConnectionError)):
              raise result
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
    with contextlib.suppress(ConnectionError):
      await writer.wait_closed()
