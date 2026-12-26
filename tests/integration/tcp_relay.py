"""A loopback TCP relay that can withhold the server's bytes without closing either connection."""

import asyncio
import contextlib


class TcpRelay:
  """Forward opaque bytes to a real server and join every connection on close."""

  def __init__(self, host: str, port: int) -> None:
    self._upstream = (host, port)
    self._listener: asyncio.Server | None = None
    self._sessions: list[asyncio.Task[None]] = []
    self._drop_downstream = False
    self.discarded = asyncio.Event()
    self.session_closed = asyncio.Event()
    self.accepted = 0

  async def start(self) -> int:
    self._listener = await asyncio.start_server(self._accept, "127.0.0.1", 0)
    return self._listener.sockets[0].getsockname()[1]

  def blackhole_replies(self, enabled: bool) -> None:
    self._drop_downstream = enabled

  async def close(self) -> None:
    if self._listener is not None:
      self._listener.close()
      # asyncio.Server.wait_closed waits for accepted transports too. Abort them before joining
      # the listener so this method can model transport loss while the bridge still has an IQ pending.
      self._listener.abort_clients()
      await asyncio.wait_for(self._listener.wait_closed(), 5.0)
    await asyncio.gather(*self._sessions)
    self._sessions.clear()
    self._listener = None

  def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    self.accepted += 1
    self._sessions.append(asyncio.create_task(self._relay(reader, writer), name="prosody-relay"))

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
      await self._close_writer(to_client)
      self.session_closed.set()

  async def _forward(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, downstream: bool) -> None:
    while data := await reader.read(65_536):
      if downstream and self._drop_downstream:
        self.discarded.set()
        continue
      writer.write(data)
      await writer.drain()

  @staticmethod
  async def _close_writer(writer: asyncio.StreamWriter) -> None:
    writer.close()
    with contextlib.suppress(ConnectionError):
      await writer.wait_closed()
