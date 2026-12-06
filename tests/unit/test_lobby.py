import asyncio
import dataclasses
from types import SimpleNamespace

from ludo.config import FAST
from ludo.server.lobby import Lobbies, Lobby


class FakeConnection:
    def __init__(self, wanted):
        self.sent = []
        self.wanted = wanted
        self.enough = asyncio.Event()

    def send(self, msg):
        self.sent.append(msg)
        if len(self.sent) >= self.wanted:
            self.enough.set()


def test_leader_repeats_the_lobby_status_as_keepalive():
    async def run():
        timings = dataclasses.replace(FAST, client_timeout=0.3)
        lobbies = Lobbies(SimpleNamespace(cluster="c"), None, None, timings, 2, lambda: True)
        conn = FakeConnection(wanted=3)
        lobby = Lobby(seats=[("A", conn)])
        lobbies._status(lobby, "waiting_for_server")
        lobbies.lobbies.add(lobby)
        keepalive = asyncio.create_task(lobbies.keepalive_loop())
        try:
            await asyncio.wait_for(conn.enough.wait(), 5)
        finally:
            keepalive.cancel()
        return conn.sent

    sent = asyncio.run(run())
    assert sent == [{"type": "LOBBY_STATUS", "cluster": "c", "status": "waiting_for_server", "players": ["A"]}] * 3
