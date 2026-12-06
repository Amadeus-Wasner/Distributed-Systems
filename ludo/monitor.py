"""Live view of the ring for the demo: python -m ludo.monitor (spec §11).

Debug only: it collects STATUS from every server by broadcast and prints the
ring by following the `right` pointers. No algorithm uses this information.
"""

from __future__ import annotations

import argparse
import asyncio
import time
import uuid
from typing import Any

from ludo.server.discovery import Discovery


def render(statuses: dict[str, dict[str, Any]]) -> str:
    """The ring in `right` order, starting at the leader, plus servers outside the ring."""
    if not statuses:
        return "no servers"
    leaders = sorted({s["leader"] for s in statuses.values() if s["leader"]})
    start = leaders[0] if leaders and leaders[0] in statuses else min(statuses)
    lines = [f"{len(statuses)} servers, leader(s): {', '.join(u[:8] for u in leaders) or '-'}"]
    seen: set[str] = set()
    node: str | None = start
    while node in statuses and node not in seen:
        seen.add(node)
        status = statuses[node]
        mark = " (leader)" if node == status["leader"] else ""
        lines.append(f"  {node[:8]}  left={_short(status['left'])} right={_short(status['right'])}"
                     f" port={status['port']} {status['state']}{mark}")
        node = status["right"]
    lines.append(f"  -> back to {_short(node)}")
    for other in sorted(set(statuses) - seen):
        status = statuses[other]
        lines.append(f"  not on this ring: {other[:8]} {status['state']} right={_short(status['right'])}")
    return "\n".join(lines)


def _short(value: str | None) -> str:
    return value[:8] if value else "-"


async def watch(args: argparse.Namespace) -> None:
    discovery = Discovery(args.cluster, "monitor-" + uuid.uuid4().hex[:8], args.discovery_port,
                          args.broadcast, listen=False)
    await discovery.start()
    request = {"type": "STATUS_REQUEST", "cluster": args.cluster, "from": discovery.uuid}
    try:
        while True:
            replies = await discovery.collect(request, "STATUS", rounds=1, interval=args.interval)
            statuses = {msg["uuid"]: msg for msg, _ in replies}
            print(f"\n{time.strftime('%H:%M:%S')}  " + render(statuses), flush=True)
    finally:
        discovery.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m ludo.monitor")
    parser.add_argument("--discovery-port", type=int, default=50555)
    parser.add_argument("--cluster", default="ludo")
    parser.add_argument("--broadcast", action="append", default=[], metavar="ADDR")
    parser.add_argument("--interval", type=float, default=1.0)
    try:
        asyncio.run(watch(parser.parse_args()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
