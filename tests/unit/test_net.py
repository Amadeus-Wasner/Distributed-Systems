import asyncio
import socket

from ludo.net import Connection, Link, request
from ludo.protocol import MAX_LINE, NodeInfo, encode, read_message


async def echo_server():
    """Loopback server that answers every message with {"type": "ECHO", "seq": ...}."""
    received = []

    async def handle(reader, writer):
        while (msg := await read_message(reader)) is not None:
            received.append(msg)
            writer.write(encode({"type": "ECHO", "seq": msg.get("seq")}))
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0, limit=MAX_LINE)
    port = server.sockets[0].getsockname()[1]
    return server, NodeInfo("peer", "127.0.0.1", port), received


def unused_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_request_returns_reply_and_none_on_failure():
    async def run():
        server, target, received = await echo_server()
        async with server:
            reply = await request(target, {"type": "JOIN", "seq": 7}, timeout=2)
            assert reply == {"type": "ECHO", "seq": 7}
            assert received == [{"type": "JOIN", "seq": 7}]
        nobody = NodeInfo("gone", "127.0.0.1", unused_port())
        assert await request(nobody, {"type": "JOIN"}, timeout=0.5) is None

    asyncio.run(run())


def test_link_delivers_in_fifo_order_and_passes_replies_back():
    async def run():
        server, target, received = await echo_server()
        replies, connected = [], []
        done = asyncio.Event()

        async def on_message(msg, host):
            replies.append((msg["seq"], host))
            if len(replies) == 20:
                done.set()

        async with server:
            link = Link(target, on_message, connected.append, retry_delay=0.05, connect_timeout=2)
            for i in range(20):  # queued before the connection exists
                link.send({"type": "HEARTBEAT", "seq": i})
            await asyncio.wait_for(done.wait(), 5)
            link.close()
        assert [m["seq"] for m in received] == list(range(20))
        assert replies == [(i, "127.0.0.1") for i in range(20)]
        assert connected == ["127.0.0.1"]

    asyncio.run(run())


def test_connection_sends_and_runs_close_callbacks_once():
    async def run():
        closed = []
        accepted = asyncio.Event()
        conns = []

        async def handle(reader, writer):
            conn = Connection(writer)
            conn.on_close.append(closed.append)
            conns.append(conn)
            accepted.set()
            conn.send({"type": "PING"})
            await read_message(reader)  # until the client closes
            conn.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0, limit=MAX_LINE)
        async with server:
            port = server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=MAX_LINE)
            assert await read_message(reader) == {"type": "PING"}
            await accepted.wait()
            writer.close()
            while not closed:
                await asyncio.sleep(0.01)
            conn = conns[0]
            conn.close()
            conn.send({"type": "PING"})  # ignored after close
        assert closed == [conn] and conn.closed and conn.peer == "127.0.0.1"

    asyncio.run(run())
