"""Terminal client (spec §9).

    python -m ludo.client --name Alice [--bot] [--token-file F] [--rejoin]

A thin layer on top of `ClientCore`: it prints the events of the core and
turns keyboard input into `roll()` and `move()`. Enter rolls, 1-4 moves a
piece, q quits. stdin is read in a daemon thread, because Windows cannot wait
for console input in the asyncio event loop. With `--bot` the client plays
its turns itself with the bot strategy. `--token-file` saves the game
assignment; after a crash, `--rejoin` joins the same game again with it.
The exit code is 1 if the game cannot be found (finished or lost), else 0.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
import sys
import threading
from typing import Any

from ludo.client.core import ClientCore, GameNotFound
from ludo.game import rules
from ludo.log import setup_logging


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m ludo.client")
    parser.add_argument("--name", default="player")
    parser.add_argument("--bot", action="store_true", help="play automatically with the bot strategy")
    parser.add_argument("--token-file", default=None, help="save the game assignment here")
    parser.add_argument("--rejoin", action="store_true", help="join the game in the token file again")
    parser.add_argument("--cluster", default="ludo")
    parser.add_argument("--discovery-port", type=int, default=50555)
    parser.add_argument("--broadcast", action="append", default=[], metavar="ADDR")
    parser.add_argument("--client-timeout", type=float, default=10.0)
    parser.add_argument("--bot-delay", type=float, default=1.0, help="seconds before each bot action")
    args = parser.parse_args(argv)
    if args.rejoin and not args.token_file:
        parser.error("--rejoin needs --token-file")
    return args


# ---------------------------------------------------------- piece numbers
# Pieces are 0-3 in the protocol and the rules, 1-4 for the player. These
# functions are the only place in the client that converts between the two.

def piece_number(piece: int) -> int:
    """Rules index (0-3) -> the number the player sees (1-4)."""
    return piece + 1


def piece_index(number: int) -> int:
    """The number the player typed (1-4) -> rules index (0-3)."""
    return number - 1


def user_text(error: str) -> str:
    """An error text from the GM (rule errors name pieces 0-3) as the player should see it."""
    return re.sub(r"\bpiece (\d+)", lambda m: f"piece {piece_number(int(m[1]))}", error)


# ------------------------------------------------------------------ board

def render(view: dict[str, Any], me: int | None) -> str:
    """A compact text board: one line per player, then whose turn it is."""
    players = view["players"]
    lines = []
    if view["last"] is not None:
        lines.append(_describe(view["last"], players))
    for p in players:
        seat = p["player_id"]
        pieces = " ".join(_piece(piece_number(i), progress, seat)
                          for i, progress in enumerate(view["pieces"][seat]))
        tags = [t for t, on in (("you", seat == me), ("bot", not p["human"]),
                                ("absent", p["human"] and not p["present"])) if on]
        arrow = ">" if seat == view["turn"] and view["phase"] != rules.FINISHED else " "
        lines.append(f"{arrow} {p['color']:<6} {p['name']:<10} {pieces}  {' '.join(tags)}".rstrip())
    lines.append(_prompt(view, me))
    return "\n".join(lines)


def _piece(number: int, progress: int, seat: int) -> str:
    if progress == rules.YARD:
        return f"{number}:yard"
    if progress >= rules.TRACK:
        return f"{number}:home{progress - rules.TRACK + 1}"
    return f"{number}:@{rules.field(seat, progress):02d}"


def _describe(last: dict[str, Any], players: list[dict[str, Any]]) -> str:
    name = players[last["player"]]["name"]
    if last["action"] == "roll":
        return f"{name} rolled {last['value']}"
    return f"{name} moved piece {piece_number(last['piece'])}"


def _prompt(view: dict[str, Any], me: int | None) -> str:
    current = view["players"][view["turn"]]
    if view["phase"] == rules.FINISHED:
        winner = view["players"][view["winner"]]
        return f"winner: {winner['color']} {winner['name']}"
    if view["turn"] != me:
        return f"{current['color']} {current['name']} is playing"
    if view["phase"] == rules.AWAIT_ROLL:
        return "your turn: press Enter to roll"
    legal = rules.legal_moves(rules.from_dict(view), view["roll"])
    return f"you rolled {view['roll']}: move piece {' / '.join(str(piece_number(p)) for p in legal)}"


# ------------------------------------------------------------------- loop

async def play(args: argparse.Namespace) -> int:
    core = ClientCore(args.name, cluster=args.cluster, discovery_port=args.discovery_port,
                      broadcast=args.broadcast, client_timeout=args.client_timeout,
                      token_file=args.token_file, rejoin=args.rejoin)
    runner = asyncio.create_task(core.run())
    helpers = [asyncio.create_task(show(core))]
    if args.bot:
        helpers.append(asyncio.create_task(core.autoplay(args.bot_delay)))
    else:
        helpers.append(asyncio.create_task(commands(core, runner)))
    try:
        await runner
    except asyncio.CancelledError:
        print("bye")
        return 0
    except GameNotFound:
        return 1  # the "error" event says why
    finally:
        for task in helpers:
            task.cancel()
        while not core.events.empty():  # print what is left, e.g. the final state
            print_event(core, *core.events.get_nowait())
    return 0


async def show(core: ClientCore) -> None:
    while True:
        print_event(core, *await core.events.get())


def print_event(core: ClientCore, kind: str, msg: dict[str, Any]) -> None:
    if kind == "lobby":
        print(f"lobby {msg['status']}: {', '.join(msg['players'])}")
    elif kind == "assigned":
        print(f"game {msg['game_id']}: you play {msg['color']}")
    elif kind == "state":
        print(f"\n[version {msg['version']}]\n{render(msg['state'], core.player_id)}")
    elif kind == "result" and not msg["ok"]:
        print(f"not possible: {user_text(msg['error'])}")
    elif kind == "error":
        print(f"error: {user_text(str(msg.get('error')))}")
    elif kind == "reconnecting":
        print("looking for the game master ...")
    sys.stdout.flush()


async def commands(core: ClientCore, runner: asyncio.Task[None]) -> None:
    """Keyboard input: Enter rolls, 1-4 moves a piece, q quits."""
    loop = asyncio.get_running_loop()
    lines: asyncio.Queue[str | None] = asyncio.Queue()

    def read() -> None:
        for line in sys.stdin:
            loop.call_soon_threadsafe(lines.put_nowait, line.strip())
        loop.call_soon_threadsafe(lines.put_nowait, None)

    threading.Thread(target=read, daemon=True).start()
    while (line := await lines.get()) is not None:
        if line == "q":
            runner.cancel()
            return
        if line == "":
            sent = core.roll()
        elif line in ("1", "2", "3", "4"):
            sent = core.move(piece_index(int(line)))
        else:
            print("Enter: roll, 1-4: move a piece, q: quit")
            continue
        if not sent:
            print("wait: the previous operation is not confirmed yet")


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    setup_logging(logging.WARNING)
    try:
        sys.exit(asyncio.run(play(args)))
    except KeyboardInterrupt:
        sys.exit(0)
