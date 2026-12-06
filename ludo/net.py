"""TCP helpers (spec §4): short request/response exchanges, incoming connections
and the persistent FIFO link to the right neighbour.

Concept (lecture 04): TCP gives a reliable FIFO channel between two live
processes; LCR and the ring protocols assume exactly such channels. Messages of
one link are sent strictly in order by a single writer task. A message that is
lost because the connection broke is dropped: crashes are detected only by
heartbeat timeouts on the receiving side, never by the sender.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from ludo.protocol import MAX_LINE, NodeInfo, ProtocolError, encode, read_message

log = logging.getLogger("ludo.net")

MessageHandler = Callable[[dict[str, Any], str], Awaitable[None]]


async def request(target: NodeInfo, msg: dict[str, Any], timeout: float) -> dict[str, Any] | None:
    """Send one message on a new connection and return the reply (None on any failure)."""
    writer = None
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(target.host, target.port, limit=MAX_LINE)
            writer.write(encode(msg))
            await writer.drain()
            return await read_message(reader)
    except (OSError, TimeoutError, ProtocolError) as exc:
        log.info("request %s to %s failed: %r", msg.get("type"), target.uuid[:8], exc)
        return None
    finally:
        if writer is not None:
            writer.close()


class Connection:
    """An incoming TCP connection (a client, or a server that sends a request).

    `send` writes without waiting and never raises. The `on_close` callbacks run
    once, when the connection is closed by either side. `last_seen` is the loop
    time of the last message received; the owner of the read loop updates it.
    """

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        self.peer: str = writer.get_extra_info("peername")[0]
        self.closed = False
        self.last_seen = asyncio.get_running_loop().time()
        self.on_close: list[Callable[[Connection], None]] = []

    def send(self, msg: dict[str, Any]) -> None:
        if self.closed:
            return
        try:
            self._writer.write(encode(msg))
        except (OSError, RuntimeError, ProtocolError) as exc:
            log.debug("send to %s failed: %r", self.peer, exc)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self._writer.close()
        for callback in self.on_close:
            callback(self)


class Link:
    """Persistent outgoing connection with a FIFO queue and one writer task.

    `send` never blocks and never raises. If the connection breaks, the link
    reconnects and continues with the next queued message. Messages that the
    peer sends back on this connection (replies) go to `on_message`.
    Closing the link discards the queue (spec §4: a new right gets a new link).
    """

    def __init__(
        self,
        target: NodeInfo,
        on_message: MessageHandler,
        on_connected: Callable[[str], None],
        retry_delay: float,
        connect_timeout: float,
    ) -> None:
        self.target = target
        self._on_message = on_message
        self._on_connected = on_connected
        self._retry_delay = retry_delay
        self._connect_timeout = connect_timeout
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._task = asyncio.create_task(self._run())

    def send(self, msg: dict[str, Any]) -> None:
        self._queue.put_nowait(msg)

    def close(self) -> None:
        self._task.cancel()

    async def _run(self) -> None:
        while True:
            try:
                async with asyncio.timeout(self._connect_timeout):
                    reader, writer = await asyncio.open_connection(
                        self.target.host, self.target.port, limit=MAX_LINE)
            except (OSError, TimeoutError) as exc:
                log.debug("connect to %s failed: %r", self.target.uuid[:8], exc)
                await asyncio.sleep(self._retry_delay)
                continue
            self._on_connected(writer.get_extra_info("sockname")[0])
            try:
                await self._pump(reader, writer)
            finally:
                writer.close()
            await asyncio.sleep(self._retry_delay)

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Write queued messages and read replies until the connection breaks."""
        tasks = {asyncio.create_task(self._write(writer)), asyncio.create_task(self._read(reader, writer))}
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()

    async def _write(self, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                msg = await self._queue.get()
                try:
                    data = encode(msg)
                except ProtocolError as exc:
                    log.warning("dropping message %s: %s", msg.get("type"), exc)
                    continue
                writer.write(data)
                await writer.drain()
        except OSError as exc:
            log.debug("link to %s broken: %r", self.target.uuid[:8], exc)

    async def _read(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer_host = writer.get_extra_info("peername")[0]
        try:
            while (msg := await read_message(reader)) is not None:
                await self._on_message(msg, peer_host)
        except (OSError, ProtocolError) as exc:
            log.debug("link to %s: read failed: %r", self.target.uuid[:8], exc)
