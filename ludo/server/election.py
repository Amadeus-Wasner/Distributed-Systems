"""LeLann-Chang-Roberts (LCR) leader election (R-3, lecture 12, spec §5.6).

Assumptions of the algorithm: a unidirectional ring, unique and totally ordered
IDs (UUID strings), FIFO channels, no crash during the election. Crashes and
joins during an election are handled outside the algorithm: the node restarts
the election when no LEADER arrives within `election_timeout`.

The class is a pure state machine without I/O: every method returns the
messages to send to the right neighbour, as (kind, uid) pairs with kind
"ELECTION" or "LEADER". Message complexity: O(n^2) in the worst case,
O(n log n) on average.
"""

from __future__ import annotations

from dataclasses import dataclass

Message = tuple[str, str]  # ("ELECTION" | "LEADER", uid)


@dataclass
class LcrElection:
    my_id: str
    participant: bool = False
    leader: str | None = None

    def start(self) -> list[Message]:
        """Initiate an election."""
        self.participant = True
        return [("ELECTION", self.my_id)]

    def on_election(self, uid: str) -> list[Message]:
        if uid > self.my_id:
            self.participant = True
            return [("ELECTION", uid)]  # forward the higher ID
        if uid < self.my_id and not self.participant:
            self.participant = True
            return [("ELECTION", self.my_id)]  # replace with our own, higher ID
        if uid < self.my_id:
            return []  # participant: our own ID is already travelling, discard
        self.leader = self.my_id  # our own ID came around the ring: we have the highest ID
        self.participant = False
        return [("LEADER", self.my_id)]

    def on_leader(self, uid: str) -> list[Message]:
        self.leader = uid
        self.participant = False
        return [] if uid == self.my_id else [("LEADER", uid)]
