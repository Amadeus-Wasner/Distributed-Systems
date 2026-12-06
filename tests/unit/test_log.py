import io
import json
import logging

from ludo.log import EventLog


def test_event_log_writes_one_json_line_per_event():
    out = io.StringIO()
    EventLog("abc", enabled=True, stream=out).emit("leader_elected", leader="xyz")
    EventLog("abc", enabled=False, stream=out).emit("ignored")
    lines = out.getvalue().splitlines()
    assert len(lines) == 1
    event = json.loads(lines[0])
    assert event["node"] == "abc"
    assert event["event"] == "leader_elected"
    assert event["leader"] == "xyz"
    assert isinstance(event["ts"], float)


def test_frequent_events_are_logged_at_debug_but_always_printed(caplog):
    out = io.StringIO()
    events = EventLog("abc", enabled=True, stream=out)
    with caplog.at_level(logging.DEBUG, logger="ludo.abc"):
        events.emit("replicated", game_id="g", version=3)
        events.emit("game_takeover", game_id="g")
    assert [(r.levelno, r.getMessage().split()[0]) for r in caplog.records] == [
        (logging.DEBUG, "replicated"), (logging.INFO, "game_takeover")]
    assert [json.loads(line)["event"] for line in out.getvalue().splitlines()] == ["replicated", "game_takeover"]
