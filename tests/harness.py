"""Test harness: real server processes on the loopback interface.

Every `Cluster` gets a random discovery port and a unique cluster name, so tests
never see each other's servers. Servers run with `--events --fast --broadcast
127.255.255.255`. A background thread per process reads the JSON event lines
from stdout; tests synchronise on events (`wait_for`) or on the ring state
reported by STATUS (`wait_ring`), never on fixed sleeps. Human-readable server
logs go to one file per server in the test's temporary directory.
`close()` kills every process, also when the test failed.

Clients run in the test process: `Clients` runs `ClientCore` instances on an
asyncio event loop in a background thread, so tests can inspect everything a
client saw (e.g. its sequence of STATE messages, see `check_history`).
"""

from __future__ import annotations

import asyncio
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

from ludo.client.core import ClientCore
from ludo.config import FAST
from ludo.game import rules

REPO = Path(__file__).resolve().parent.parent
BROADCAST = "127.255.255.255"
CLIENT_TIMEOUT = FAST.client_timeout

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

    def start_client(self, name: str, *args: str) -> subprocess.Popen[bytes]:
        """Start a terminal client process `python -m ludo.client`; kill it with kill(f"client-{name}").
        Its output goes to a log file, see client_output."""
        cmd = [sys.executable, "-m", "ludo.client", "--name", name, "--broadcast", BROADCAST,
               "--discovery-port", str(self.port), "--cluster", self.name,
               "--client-timeout", str(CLIENT_TIMEOUT), *args]
        log_file = open(self.log_dir / f"client-{name}-{len(self._logs)}.log", "wb")  # noqa: SIM115
        self._logs.append(log_file)
        env = {**os.environ, "PYTHONUNBUFFERED": "1"}
        proc = subprocess.Popen(cmd, cwd=REPO, stdin=subprocess.DEVNULL, stdout=log_file,
                                stderr=subprocess.STDOUT, env=env)
        self.procs[f"client-{name}"] = proc
        return proc

    def client_output(self, name: str) -> str:
        """Everything the client processes called `name` printed so far."""
        return "".join(path.read_text(encoding="utf-8", errors="replace")
                       for path in sorted(self.log_dir.glob(f"client-{name}-*.log")))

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

    def events_of(self, node: str, since: int = 0) -> list[Event]:
        """All events of one server in the order it emitted them (one process: no clock comparison)."""
        with self._cond:
            return [e for e in self.events[since:] if e["node"] == node]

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


# --------------------------------------------------------------------- clients

ClientEvent = tuple[str, dict[str, Any]]


class TestClient:
    """A `ClientCore` running in the clients' event loop thread. Records every event;
    with `bot=True` it plays its own turns like `--bot` after `delay` seconds."""

    __test__ = False  # not a pytest test class

    def __init__(self, clients: Clients, name: str, bot: bool, delay: float, **core_args: Any) -> None:
        core_args.setdefault("client_timeout", CLIENT_TIMEOUT)
        self.core = ClientCore(name, cluster=clients.cluster.name, discovery_port=clients.cluster.port,
                               broadcast=[BROADCAST], **core_args)
        self.bot = bot
        self.delay = delay
        self.events: list[ClientEvent] = []
        self._cond = threading.Condition()
        self._loop = clients.loop

        async def spawn() -> asyncio.Task[None]:
            return asyncio.create_task(self._main())

        self._task = asyncio.run_coroutine_threadsafe(spawn(), self._loop).result(10)

    async def _main(self) -> None:
        tasks = [asyncio.create_task(self._record())]
        if self.bot:
            tasks.append(asyncio.create_task(self.core.autoplay(self.delay)))
        try:
            await self.core.run()
            while not self.core.events.empty():  # events the recorder has not taken yet
                self._add(self.core.events.get_nowait())
            self._add(("done", {}))
        except Exception as exc:
            self._add(("crashed", {"error": repr(exc)}))
            raise
        finally:
            for task in tasks:
                task.cancel()

    async def _record(self) -> None:
        while True:
            self._add(await self.core.events.get())

    def _add(self, event: ClientEvent) -> None:
        with self._cond:
            self.events.append(event)
            self._cond.notify_all()

    def find(self, kind: str, where: Callable[[dict[str, Any]], bool] | None = None) -> list[dict[str, Any]]:
        with self._cond:
            return [m for k, m in self.events if k == kind and (where is None or where(m))]

    def wait_for(self, kind: str, where: Callable[[dict[str, Any]], bool] | None = None,
                 timeout: float = 20) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                found = self.find(kind, where)
                if found:
                    return found[0]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    tail = [k for k, _ in self.events[-10:]]
                    raise AssertionError(f"{self.core.name}: timeout waiting for {kind}; last events: {tail}")
                self._cond.wait(remaining)

    def wait_any(self, kinds: tuple[str, ...], timeout: float = 20) -> ClientEvent:
        """Wait for the first event of one of `kinds` and return it as (kind, message)."""
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                found = [(k, m) for k, m in self.events if k in kinds]
                if found:
                    return found[0]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(f"{self.core.name}: timeout waiting for one of {kinds}")
                self._cond.wait(remaining)

    def states(self) -> list[dict[str, Any]]:
        """Every STATE message this client received, in order."""
        return self.find("state")

    def call(self, fn: Callable[..., Any], *args: Any) -> Any:
        """Run `fn(*args)` on the clients' event loop (ClientCore is not thread-safe) and return its result."""
        async def run() -> Any:
            return fn(*args)

        return asyncio.run_coroutine_threadsafe(run(), self._loop).result(10)

    def stop(self) -> None:
        """Stop the client abruptly: its connections are closed, like a crash."""
        async def cancel() -> None:
            self._task.cancel()
            await asyncio.wait([self._task])

        asyncio.run_coroutine_threadsafe(cancel(), self._loop).result(10)


class Clients:
    """In-process clients of one cluster, on one asyncio event loop in a background thread."""

    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster
        self.loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self._thread.start()
        self.started: list[TestClient] = []

    def start(self, name: str, bot: bool = True, delay: float = 0.05, **core_args: Any) -> TestClient:
        """Start a client; `core_args` go to ClientCore (e.g. token_file, rejoin)."""
        client = TestClient(self, name, bot, delay, **core_args)
        self.started.append(client)
        return client

    def close(self) -> None:
        for client in self.started:
            client.stop()
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(10)
        self.loop.close()


def check_history(clients: list[TestClient]) -> None:
    """Assert what the clients saw is one consistent game history (spec §13):
    - every client saw non-decreasing versions,
    - all STATEs with the same version are equal,
    - from version v to v+1 the state changed by exactly the action in `last`,
    - every client operation (player, seq) was executed at most once."""
    by_version: dict[int, dict[str, Any]] = {}
    for client in clients:
        versions = [s["version"] for s in client.states()]
        assert versions == sorted(versions), f"{client.core.name} saw a version decrease: {versions}"
        for s in client.states():
            game = {k: v for k, v in s["state"].items() if k != "players"}
            assert by_version.setdefault(s["version"], game) == game, f"two different states at version {s['version']}"
    executed = set()
    for version in sorted(by_version):
        last = by_version[version]["last"]
        if last is not None and last["seq"] is not None:
            key = (last["player"], last["seq"])
            assert key not in executed, f"operation {key} executed twice"
            executed.add(key)
        before = by_version.get(version - 1)
        if before is None:
            continue
        state = rules.from_dict(before)
        if last["action"] == "roll":
            state = rules.apply_roll(state, last["value"])
        else:
            state = rules.apply_move(state, last["piece"])
        expected = rules.to_dict(state)
        assert {k: by_version[version][k] for k in expected} == expected, f"invalid step to version {version}"