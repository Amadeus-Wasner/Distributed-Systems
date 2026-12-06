import asyncio

import pytest

from ludo.protocol import (
    MAX_LINE,
    NodeInfo,
    ProtocolError,
    decode,
    encode,
    observe_hosts,
    read_message,
)


def read_all(data: bytes) -> list:
    """Feed `data` into a StreamReader and read messages until end of stream."""

    async def run():
        reader = asyncio.StreamReader(limit=MAX_LINE)
        reader.feed_data(data)
        reader.feed_eof()
        messages = []
        while (msg := await read_message(reader)) is not None:
            messages.append(msg)
        return messages

    return asyncio.run(run())


def test_encode_decode_roundtrip():
    msg = {"type": "HEARTBEAT", "cluster": "ludo", "from": "a", "text": "Mensch ärgere dich nicht"}
    data = encode(msg)
    assert data.endswith(b"\n") and data.count(b"\n") == 1
    assert decode(data) == msg


@pytest.mark.parametrize("data", [b"not json", b"[1, 2]", b'{"no": "type"}', b'{"type": 3}', b"\xff\xfe"])
def test_decode_rejects_invalid_messages(data):
    with pytest.raises(ProtocolError):
        decode(data)


def test_stream_framing_keeps_order_and_message_boundaries():
    msgs = [{"type": "T", "seq": i} for i in range(5)]
    data = b"".join(encode(m) for m in msgs)
    # A TCP stream has no boundaries: the reader must split lines itself.
    assert read_all(data) == msgs


def test_partial_last_line_counts_as_end_of_stream():
    data = encode({"type": "A"}) + b'{"type": "B"'
    assert read_all(data) == [{"type": "A"}]


def test_line_longer_than_limit_is_rejected():
    with pytest.raises(ProtocolError):
        read_all(b'{"type": "X", "pad": "' + b"x" * MAX_LINE + b'"}\n')
    with pytest.raises(ProtocolError):
        encode({"type": "X", "pad": "x" * MAX_LINE})


def test_nodeinfo_roundtrip():
    info = NodeInfo("abc", "10.0.0.5", 4711)
    assert NodeInfo.from_dict(info.to_dict()) == info
    assert NodeInfo.from_dict({"uuid": "abc", "host": None, "port": "1"}) == NodeInfo("abc", None, 1)


def test_observe_hosts_replaces_only_the_senders_own_host():
    msg = {
        "type": "JOIN_ACK",
        "from": "p",
        "left": {"uuid": "p", "host": None, "port": 1},
        "right": {"uuid": "r", "host": "10.0.0.9", "port": 2},
    }
    observe_hosts(msg, "10.0.0.7")
    assert msg["left"]["host"] == "10.0.0.7"
    assert msg["right"]["host"] == "10.0.0.9"
