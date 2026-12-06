"""Configuration of a server process: CLI flags and protocol timings (spec §10).

All timeouts live in one frozen dataclass, `Timings`, so the same code runs with
the slow defaults (demo) and with the short `--fast` preset (tests). Timeouts are
what turns an asynchronous system into one where crashes can be suspected
(lecture 14: a failure detector based on timeouts is unreliable, see §5.5).
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field, replace


@dataclass(frozen=True)
class Timings:
    """All protocol timings in seconds."""

    hb_interval: float = 1.0
    hb_timeout: float = 3.5
    election_timeout: float = 5.0
    client_timeout: float = 10.0
    turn_timeout: float = 30.0
    lobby_timeout: float = 20.0
    offer_timeout: float = 5.0
    backup_timeout: float = 1.0
    bot_delay: float = 1.0
    orphan_timeout: float = 30.0
    discovery_rounds: int = 3
    discovery_interval: float = 0.5

    @property
    def request_timeout(self) -> float:
        """Timeout of one request/response exchange (JOIN, RING_REPAIR) and of a connect."""
        return 2 * self.hb_timeout


FAST = Timings(
    hb_interval=0.2,
    hb_timeout=0.8,
    election_timeout=1.5,
    client_timeout=2.0,
    bot_delay=0.05,
    lobby_timeout=1.0,
    backup_timeout=0.3,
)

# Timings that can be set on the command line, e.g. --hb-timeout 2.0.
TIMING_FLAGS = (
    "hb_interval",
    "hb_timeout",
    "election_timeout",
    "client_timeout",
    "turn_timeout",
    "lobby_timeout",
    "offer_timeout",
    "backup_timeout",
    "bot_delay",
    "orphan_timeout",
)


@dataclass(frozen=True)
class Config:
    """Configuration of one server process."""

    port: int = 0
    discovery_port: int = 50555
    cluster: str = "ludo"
    broadcast: tuple[str, ...] = ()  # empty: default broadcast addresses (§5.1)
    game_size: int = 4
    uuid: str | None = None
    events: bool = False
    timings: Timings = field(default_factory=Timings)


def parse_args(argv: list[str] | None = None) -> Config:
    """Parse the server command line (spec §10)."""
    parser = argparse.ArgumentParser(prog="python -m ludo.server")
    parser.add_argument("--port", type=int, default=0, help="TCP port, 0 = ephemeral")
    parser.add_argument("--discovery-port", type=int, default=50555)
    parser.add_argument("--cluster", default="ludo")
    parser.add_argument(
        "--broadcast", action="append", default=[], metavar="ADDR",
        help="broadcast address (repeatable); replaces the default list",
    )
    parser.add_argument("--game-size", type=int, default=4, choices=(2, 3, 4))
    parser.add_argument("--uuid", default=None, help="fixed node id (tests only)")
    parser.add_argument("--events", action="store_true", help="JSON-lines event log on stdout")
    parser.add_argument("--fast", action="store_true", help="short timings for tests")
    for name in TIMING_FLAGS:
        parser.add_argument("--" + name.replace("_", "-"), type=float, default=None)
    args = parser.parse_args(argv)

    timings = FAST if args.fast else Timings()
    overrides = {name: getattr(args, name) for name in TIMING_FLAGS if getattr(args, name) is not None}
    timings = replace(timings, **overrides)
    return Config(
        port=args.port,
        discovery_port=args.discovery_port,
        cluster=args.cluster,
        broadcast=tuple(args.broadcast),
        game_size=args.game_size,
        uuid=args.uuid,
        events=args.events,
        timings=timings,
    )

