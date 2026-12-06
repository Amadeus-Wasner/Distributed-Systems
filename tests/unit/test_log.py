import io
import json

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
