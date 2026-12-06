"""Observability (spec §11, debug only): human-readable logs and the event log.

Human-readable log lines go to stderr. With `--events` every significant state
transition is also printed as one JSON line to stdout:
`{"ts": ..., "node": ..., "event": ..., <fields>}`. Tests synchronise on these
events instead of sleeping. No algorithm reads the event log.
Events that happen on every game change are logged to stderr at DEBUG level
only, so the human-readable log stays readable; the JSON stream has them all.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from typing import Any, TextIO

FREQUENT_EVENTS = frozenset({"replicated", "backup_stored"})  # one per game change


def setup_logging(level: int = logging.INFO) -> None:
    """Send human-readable log lines to stderr."""
    logging.basicConfig(
        stream=sys.stderr,
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


class EventLog:
    """Emits named events of one node: always to the logger, as JSON to stdout if enabled."""

    def __init__(self, node: str, enabled: bool, stream: TextIO | None = None) -> None:
        self.node = node
        self.enabled = enabled
        self.stream = stream
        self.log = logging.getLogger(f"ludo.{node[:8]}")

    def emit(self, event: str, **fields: Any) -> None:
        level = logging.DEBUG if event in FREQUENT_EVENTS else logging.INFO
        self.log.log(level, "%s %s", event, fields)
        if self.enabled:
            line = json.dumps({"ts": time.time(), "node": self.node, "event": event, **fields})
            print(line, file=self.stream or sys.stdout, flush=True)
