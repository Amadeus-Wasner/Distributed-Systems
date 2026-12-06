"""Wire format and node identities (spec §4).

Messages are UTF-8 JSON objects. On TCP, one object per line (`\\n`-delimited,
at most 1 MiB per line), which frames a byte stream into messages (lecture 04:
TCP is a reliable FIFO byte stream without message boundaries). On UDP, one
object per datagram. Every message has a "type" and a "cluster".

Hosts are never self-reported: a node replaces the host of the NodeInfo of the
peer it talks to with the address it observes (`observe_hosts`).
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any

MAX_LINE = 1 << 20  # 1 MiB

# Message fields that carry a NodeInfo dict.
NODE_FIELDS = ("node", "left", "right", "leader", "gm")


class ProtocolError(Exception):
    """A message could not be framed or parsed."""


def encode(msg: dict[str, Any]) -> bytes:
    """Encode one message as a JSON line."""
    data = json.dumps(msg, separators=(",", ":")).encode("utf-8") + b"\n"
    if len(data) > MAX_LINE:
        raise ProtocolError(f"message too long ({len(data)} bytes)")
    return data


def decode(data: bytes) -> dict[str, Any]:
    """Decode one JSON line or datagram; it must be an object with a string "type"."""
    try:
        msg = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"invalid JSON: {exc}") from exc
    if not isinstance(msg, dict) or not isinstance(msg.get("type"), str):
        raise ProtocolError("message must be a JSON object with a string 'type'")
    return msg


async def read_message(reader: asyncio.StreamReader) -> dict[str, Any] | None:
    """Read the next message from a TCP stream; None at end of stream.

    The reader must be created with `limit=MAX_LINE`, so a longer line raises.
    """
    try:
        line = await reader.readline()
    except ValueError as exc:  # StreamReader limit exceeded
        raise ProtocolError("line too long") from exc
    if not line.endswith(b"\n"):  # end of stream, possibly after a partial line
        return None
    return decode(line)


@dataclass(frozen=True)
class NodeInfo:
    """Identity and TCP address of a server. host None means "the address you reached me by"."""

    uuid: str
    host: str | None
    port: int

    def to_dict(self) -> dict[str, Any]:
        return {"uuid": self.uuid, "host": self.host, "port": self.port}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NodeInfo:
        return cls(uuid=str(data["uuid"]), host=data.get("host"), port=int(data["port"]))


def observe_hosts(msg: dict[str, Any], peer_host: str | None) -> None:
    """Replace the host of every NodeInfo in `msg` that describes the sender itself
    with the address the receiver observed (peername or datagram source)."""
    if peer_host is None:
        return
    sender = msg.get("from")
    for name in NODE_FIELDS:
        value = msg.get(name)
        if isinstance(value, dict) and value.get("uuid") == sender:
            value["host"] = peer_host
