import asyncio
import functools
import json

import pytest

from ludo.client import cli
from ludo.client.core import GAME_NOT_FOUND, ClientCore, GameNotFound
from tests.harness import free_udp_port


def token_file(tmp_path):
    path = tmp_path / "token.json"
    path.write_text(json.dumps({"game_id": "lost", "player_id": 0, "color": "red", "token": "t",
                                "gm": {"host": "127.0.0.1", "port": 1}}), encoding="utf-8")
    return path


def lonely_core(tmp_path, **kwargs):
    """A rejoining client without any server: nobody answers FIND_GAME."""
    return functools.partial(ClientCore, discovery_port=free_udp_port(), broadcast=["127.255.255.255"],
                             token_file=token_file(tmp_path), rejoin=True, find_timeout=0.5, **kwargs)


def test_default_find_timeout():
    assert ClientCore("a", client_timeout=2).find_timeout == 30
    assert ClientCore("a", client_timeout=20).find_timeout == 60


def test_rejoin_gives_up_when_no_server_knows_the_game(tmp_path):
    core = lonely_core(tmp_path)("Alice")
    with pytest.raises(GameNotFound):
        asyncio.run(core.run())
    events = [core.events.get_nowait() for _ in range(core.events.qsize())]
    assert [kind for kind, _ in events] == ["assigned", "reconnecting", "error"]
    assert events[-1][1]["error"] == GAME_NOT_FOUND


def test_cli_exits_with_1_when_the_game_is_not_found(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cli, "ClientCore", lonely_core(tmp_path))
    args = cli.parse_args(["--name", "Alice", "--bot", "--rejoin", "--token-file", str(tmp_path / "token.json")])
    assert asyncio.run(cli.play(args)) == 1
    assert f"error: {GAME_NOT_FOUND}" in capsys.readouterr().out
