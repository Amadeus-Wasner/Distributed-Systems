"""Test harness: real server processes on the loopback interface.

Every `Cluster` gets a random discovery port and a unique cluster name, so tests
never see each other's servers. Servers run with `--events --fast --broadcast
127.255.255.255`. A background thread per process reads the JSON event lines
from stdout; tests synchronise on events (`wait_for`) or on the ring state
reported by STATUS (`wait_ring`), never on fixed sleeps. Human-readable server
logs go to one file per server in the test's temporary directory.
`close()` kills every process, also when the test failed.
"""

from __future__ import annotations

import json
import os
import random
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psutil

REPO = Path(__file__).resolve().parent.parent
BROADCAST = "127.255.255.255"

Event = dict[str, Any]
Status = dict[str, dict[str, Any]]


def free_udp_port() -> int:
    """A UDP port outside the ephemeral range that is currently free."""
    while True:
        port = random.randint(20000, 40000)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            try:
                sock.bind(("0.0.0.0", port))
            except OSError:
                continue
            return port


def ring_problem(status: Status, members: set[str], leader: str | None) -> str | None:
    """None if `status` shows exactly `members` in one consistent ring, with `left2` learned
    from heartbeats (and agreeing on `leader`, if given, with no election running);
    otherwise a description of the problem."""
    if set(status) != members:
        return f"servers {sorted(u[:8] for u in status)} != expected {sorted(u[:8] for u in members)}"
    for node, s in status.items():
        if s["state"] != "in_ring":
            return f"{node[:8]} is {s['state']}"
    start = min(members)
    visited, node = [], start
    for _ in members:
        visited.append(node)
        node = status[node]["right"]
        if node not in status:
            return f"right pointer to unknown server {node}"
    if node != start or set(visited) != members:
        return f"following right pointers visits {[v[:8] for v in visited]}"
    for node, s in status.items():
        if status[s["right"]]["left"] != node:
            return f"left of {s['right'][:8]} is not {node[:8]}"
        if len(members) > 1 and s["left2"] != status[s["left"]]["left"]:
            return f"left2 of {node[:8]} is {s['left2']}, not yet learned from heartbeats"
    if leader is not None:
        for node, s in status.items():
            if s["leader"] != leader:
                return f"{node[:8]} has leader {s['leader']}, expected {leader[:8]}"
            if s.get("participant"):
                return f"{node[:8]} still takes part in an election"
    return None


class Cluster:
    def __init__(self, log_dir: Path) -> None:
        self.log_dir = log_dir
        self.port = free_udp_port()
        self.name = "test-" + uuid.uuid4().hex[:8]
        self.procs: dict[str, subprocess.Popen[bytes]] = {}
        self.events: list[Event] = []
        self._cond = threading.Condition()
        self._logs: list[Any] = []

    # ------------------------------------------------------------- processes

    def start(self, node_uuid: str | None = None, *args: str) -> str:
        """Start a server process and return its UUID."""
        node_uuid = node_uuid or uuid.uuid4().hex
        cmd = [sys.executable, "-m", "ludo.server", "--events", "--fast",
               "--broadcast", BROADCAST, "--discovery-port", str(self.port),
               "--cluster", self.name, "--uuid", node_uuid, *args]
        log_file = open(self.log_dir / f"server-{node_uuid[:8]}.log", "wb")  # noqa: SIM115
        self._logs.append(log_file)
        env = {**os.environ, "PYTHONUNBUFFERED": "1"}
        proc = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.PIPE, stderr=log_file, env=env)
        self.procs[node_uuid] = proc
        threading.Thread(target=self._read_events, args=(proc,), daemon=True).start()
        return node_uuid

    def _read_events(self, proc: subprocess.Popen[bytes]) -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            try:
                event = json.loads(line)
            except ValueError:
                continue
            with self._cond:
                self.events.append(event)
                self._cond.notify_all()

    def _processes(self, node_uuid: str) -> list[psutil.Process]:
        # On Windows a venv's python.exe is a launcher that runs the interpreter as a child.
        try:
            proc = psutil.Process(self.procs[node_uuid].pid)
            return [proc, *proc.children(recursive=True)]
        except psutil.NoSuchProcess:
            return []

    def kill(self, node_uuid: str) -> None:
        """Crash the server: kill its process (tree) without any clean-up."""
        for proc in self._processes(node_uuid):
            try:
                proc.kill()
            except psutil.NoSuchProcess:
                pass
        self.procs[node_uuid].wait(10)

    def suspend(self, node_uuid: str) -> None:
        for proc in self._processes(node_uuid):
            proc.suspend()

    def resume(self, node_uuid: str) -> None:
        for proc in self._processes(node_uuid):
            proc.resume()

    def close(self) -> None:
        for node_uuid, proc in self.procs.items():
            if proc.poll() is None:
                try:
                    self.kill(node_uuid)
                except subprocess.TimeoutExpired:
                    pass
        for log_file in self._logs:
            log_file.close()

    # ---------------------------------------------------------------- events

    def mark(self) -> int:
        """Position in the event list; pass it as `since` to look only at later events."""
        with self._cond:
            return len(self.events)

    def find(self, event: str, node: str | None = None, since: int = 0,
             where: Callable[[Event], bool] | None = None) -> list[Event]:
        with self._cond:
            return [e for e in self.events[since:]
                    if e["event"] == event and (node is None or e["node"] == node)
                    and (where is None or where(e))]

    def wait_for(self, event: str, node: str | None = None, since: int = 0,
                 where: Callable[[Event], bool] | None = None, timeout: float = 20) -> Event:
        """Wait until a matching event has been emitted and return the first one."""
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                found = self.find(event, node, since, where)
                if found:
                    return found[0]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    tail = [(e["node"][:8], e["event"]) for e in self.events[-15:]]
                    raise AssertionError(f"timeout waiting for {event} from {node}; last events: {tail}")
                self._cond.wait(remaining)

    # ---------------------------------------------------------------- status

    def status(self, wait: float = 0.5) -> Status:
        """STATUS of every server that answers a broadcast STATUS_REQUEST within `wait` seconds."""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            if hasattr(socket, "SIO_UDP_CONNRESET"):
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            sock.bind(("0.0.0.0", 0))
            request = {"type": "STATUS_REQUEST", "cluster": self.name, "from": "harness"}
            sock.sendto(json.dumps(request).encode(), (BROADCAST, self.port))
            replies: Status = {}
            deadline = time.monotonic() + wait
            while (remaining := deadline - time.monotonic()) > 0:
                sock.settimeout(remaining)
                try:
                    data, _ = sock.recvfrom(65536)
                except TimeoutError:
                    break
                msg = json.loads(data)
                if msg.get("type") == "STATUS":
                    replies[msg["uuid"]] = msg
            return replies

    def wait_ring(self, members: set[str], leader: str | None = None, timeout: float = 20) -> Status:
        """Wait until exactly `members` form one consistent ring (agreeing on `leader`, if given)."""
        deadline = time.monotonic() + timeout
        while True:
            status = self.status()
            problem = ring_problem(status, members, leader)
            if problem is None:
                return status
            if time.monotonic() > deadline:
                raise AssertionError(f"ring not consistent after {timeout} s: {problem}")
