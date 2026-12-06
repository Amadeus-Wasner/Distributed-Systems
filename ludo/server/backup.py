"""Backups of the games of our left neighbour (spec §7.2, §7.3).

Concept (lecture 13): passive (primary-backup) replication. The game master
(the primary) sends the full state of a game after every change to its right
neighbour, the backup holder, and confirms the change to its clients only
after the backup holder has acknowledged it. If the GM crashes, its right
neighbour detects the crash (the GM is its left), repairs the ring and
continues the game from the latest snapshot.

Assumptions: a GM and its backup holder do not crash in the same detection
window. A server accepts backups only from its current left (checked by the
node), so a GM that was excluded from the ring can never get a change
confirmed (§5.5).

`BackupStore` is the pure bookkeeping; the node does the messaging.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Backup:
    gm: str  # UUID of the GM that sent the snapshot
    version: int
    snapshot: dict[str, Any]


class BackupStore:
    def __init__(self) -> None:
        self.backups: dict[str, Backup] = {}  # game_id -> latest backup

    def store(self, game_id: str, gm: str, version: int, snapshot: dict[str, Any]) -> int:
        """Keep the snapshot unless we already hold a newer one. Returns the stored version."""
        old = self.backups.get(game_id)
        if old is None or version >= old.version:
            self.backups[game_id] = Backup(gm, version, snapshot)
        return self.backups[game_id].version

    def drop(self, game_id: str, gm: str) -> None:
        """The game ended (GAME_ENDED from its GM)."""
        if game_id in self.backups and self.backups[game_id].gm == gm:
            del self.backups[game_id]

    def retain(self, left: str) -> None:
        """Our left changed: backups of any other GM are stale (that GM replicates to its new right)."""
        self.backups = {g: b for g, b in self.backups.items() if b.gm == left}

    def take(self, dead: list[str]) -> list[Backup]:
        """Remove and return the backups of crashed GMs, for the takeover."""
        taken = [b for b in self.backups.values() if b.gm in dead]
        self.backups = {g: b for g, b in self.backups.items() if b.gm not in dead}
        return taken

    def clear(self) -> None:
        self.backups.clear()
