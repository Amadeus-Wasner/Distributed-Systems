"""Server start-up decision of the dynamic discovery (R-1, spec §5.1 steps 3-5).

A starting server broadcasts DISCOVER (see `ludo.discovery`) and decides from
the HERE replies whether it joins the ring, waits for a server with a higher
UUID to found it, or founds a ring itself. Assumption: all servers are in one
broadcast domain, so every live server answers.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Here:
    """A HERE reply: a server that answered our DISCOVER."""

    uuid: str
    host: str
    port: int
    state: str  # "in_ring" or "discovering"
    leader: str | None
    role: str  # "server" or "leader"

    @classmethod
    def from_message(cls, msg: dict[str, Any], host: str) -> Here:
        return cls(msg["from"], host, int(msg["port"]), msg["state"], msg.get("leader"), msg["role"])


def decide(replies: Sequence[Here], my_uuid: str) -> tuple[str, Here | None]:
    """Spec §5.1 steps 3-5, given the latest HERE of every replier.

    Returns ("join", target) if a server is in the ring (the leader preferred),
    ("wait", None) if a discovering server with a higher UUID will found the
    ring, otherwise ("found", None).
    """
    in_ring = [r for r in replies if r.state == "in_ring"]
    if in_ring:
        leaders = [r for r in in_ring if r.role == "leader"]
        return "join", max(leaders or in_ring, key=lambda r: r.uuid)
    if any(r.uuid > my_uuid for r in replies):
        return "wait", None
    return "found", None
