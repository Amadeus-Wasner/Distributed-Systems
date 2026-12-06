"""Ring membership of one server (spec §3, §5.1).

Concept (lecture 12): a logical unidirectional ring. Each server knows only
itself, its `left` (predecessor) and `right` (successor), `left2` (its left's
left) and the leader. There is no list of servers anywhere. Ring messages
always travel to the right.
"""

from __future__ import annotations

from typing import Any

from ludo.config import Timings
from ludo.log import EventLog
from ludo.protocol import NodeInfo

IN_RING = "in_ring"
DISCOVERING = "discovering"


class Ring:
    """The neighbour state of this server and the protocols that change it."""

    def __init__(self, uuid: str, cluster: str, timings: Timings, events: EventLog) -> None:
        self.uuid = uuid
        self.cluster = cluster
        self.timings = timings
        self.events = events
        self.port = 0  # TCP listening port, set when the server has started
        self.my_host: str | None = None  # our address as seen by others, once learned
        self.state = DISCOVERING
        self.left: NodeInfo | None = None
        self.right: NodeInfo | None = None
        self.left2: NodeInfo | None = None

    @property
    def in_ring(self) -> bool:
        return self.state == IN_RING

    def me(self) -> NodeInfo:
        return NodeInfo(self.uuid, self.my_host, self.port)

    def msg(self, type_: str, **fields: Any) -> dict[str, Any]:
        """A server message with type, cluster and sender."""
        return {"type": type_, "cluster": self.cluster, "from": self.uuid, **fields}

    def found(self) -> None:
        """Found a one-node ring: left = right = me (spec §5.1 step 5)."""
        self.left = self.right = self.me()
        self.left2 = None
        self.state = IN_RING
        self.events.emit("ring_founded")
