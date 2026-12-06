# Distributed "Mensch ärgere dich nicht" (Ludo)

Project for the course Distributed Systems (Master DBE, HHZ), Group 2: Amadeus Wasner, Finn-Lukas Bāz, Dilara Akdeniz.

Several players play Ludo against each other, and several games run at the same time. The game is served by **identical server processes** that form a logical unidirectional ring. The servers find each other by **UDP broadcast**, elect a leader with the **LeLann–Chang–Roberts (LCR)** algorithm, detect crashes with **heartbeats**, repair the ring around a crashed server, and replicate every game to the right neighbour (**primary-backup**), so a game survives the crash of its game master. Clients (humans in the terminal, or bots) find the leader by broadcast and play against the game master server of their game.

Requirements of the course (HHZ) and where they are implemented:

| Requirement | Implementation |
|---|---|
| Dynamic discovery of hosts | UDP broadcast: `ludo/discovery.py`, `ludo/server/discovery.py` |
| Crash fault tolerance | heartbeats and ring repair: `ludo/server/ring.py`; primary-backup replication and takeover: `ludo/server/gamemaster.py`, `ludo/server/backup.py` |
| Leader election in a ring, left/right communication only, no list of servers | LCR as a pure state machine: `ludo/server/election.py` |

Architecture: client/server. There is no list of servers anywhere: every server knows only its left and right neighbour (and its left's left, from heartbeats).

## Requirements
Python 3.11 or newer. The system itself has no dependencies (standard library only, `asyncio`). The tests need `pytest` and `psutil`.

```
pip install pytest psutil
```

## Quick start (one machine)
Run each command in its own terminal, from the repository root. Start the server command three times.

```
python -m ludo.server --game-size 2 --broadcast 127.255.255.255
python -m ludo.monitor --broadcast 127.255.255.255
python -m ludo.client --name Alice --broadcast 127.255.255.255 --token-file alice.json
python -m ludo.client --name Bob --bot --broadcast 127.255.255.255
```

In the client, Enter rolls the dice, `1`–`4` moves a piece and `q` quits. The monitor shows the ring live. Close a server window to see ring repair, re-election and takeover in the monitor. Restart a closed client with `--rejoin` and the same token file: a bot has played for it meanwhile, and it continues its game.

`--broadcast 127.255.255.255` keeps all traffic on the machine. For two or more machines in the same network, leave `--broadcast` out. The servers then use the broadcast addresses of all local networks. Notes for a multi-machine setup:
- All machines must be in one local network with working broadcast. Many university networks (eduroam) block broadcast, so use a private Wi-Fi, a hotspot or a router.
- On Windows, allow Python through the firewall for private networks.
- Servers and clients use UDP port 50555 for discovery (`--discovery-port`).

## Overview

```
 client (terminal / bot)                      servers (identical processes)
 +-------------+  UDP broadcast: find leader   +-----+    +-----+    +-----+
 | ClientCore  |------------------------------>|  S1 |--->|  S2 |--->|  S3 |---+
 |   + CLI     |  TCP: lobby, then game        +-----+    +-----+    +-----+   |
 +-------------+                                  ^                            |
                                                  +----------------------------+
                          ring: heartbeats, election, game offers, state backups
```

| Role | Who | Responsibility |
|---|---|---|
| Server | every server process | ring member, heartbeats, can host a game, holds backups |
| Leader | highest UUID, elected with LCR | answers client discovery, runs the lobby, offers a new game along the ring |
| Game master | the server that accepted a game | rolls the dice, validates moves, replicates, serves its clients |
| Backup holder | right neighbour of a game master | stores the latest game state, takes over if the game master crashes |
| Client | player process (`--bot` for a bot) | finds the leader, joins a lobby, plays, reconnects |

How it works:
- **Discovery:** a new server broadcasts `DISCOVER`, the servers in the ring answer, and the new server joins between two neighbours. If nobody answers, it founds a one-node ring.
- **Election:** a new server and a repaired ring trigger an LCR election. The server with the highest UUID becomes leader.
- **Games:** a client broadcasts to find the leader and joins its lobby. When the lobby is full (or after a timeout, with bots filling the seats), the leader offers the game along the ring. The first server without a game accepts it and becomes the game master.
- **Moves:** the game master applies a move, sends the new state to its right neighbour, and tells the clients only after the neighbour has acknowledged it. Every operation carries a sequence number, so a resent operation is executed at most once.
- **Crashes:** the right neighbour of a crashed server notices the missing heartbeats and closes the ring around the dead server. If the leader crashed, a new election starts. If a game master crashed, its right neighbour takes the game over from the backup, and the clients find it again by broadcast. If a client crashes, a bot plays for it until it reconnects with its token.
- **Assumptions:** crash (fail-stop) failures, no network partitions, a single local network with working broadcast, at most one server crash per detection window (about 3.5 s). A game is lost only if its game master and its backup holder crash together.

Default timings: heartbeat every 1 s, a neighbour is suspected after 3.5 s without heartbeat, a client after 10 s without answer, election restart after 5 s, lobby timeout 20 s. All can be set with command-line flags.

## Tests

```
python -m pytest -q                       # everything except the slow tests (about 10 minutes)
python -m pytest -q tests/unit            # unit tests only (seconds)
python -m pytest -q tests/integration     # real server processes (about 4 minutes)
python -m pytest -q tests/chaos           # failure scenarios (about 5 minutes)
python -m pytest -q -m slow               # the long chaos runs
```

- **Unit tests** cover the game rules, the bot, the LCR state machine (simulated rings with random message order and concurrent initiators), the protocol, the network helpers and the game session.
- **Integration tests** start real server processes on the loopback interface and check discovery, ring formation, the election, ring repair, full games with bots, replication and takeover.
- **Chaos tests** kill and suspend servers and clients while games run (leader, game master, backup holder, several at once, during an election) and check the safety properties: one leader per ring, a consistent ring, no confirmed move lost, no move executed twice, no state version that goes backwards.

## Repository layout

```
ludo/
  server/    node, discovery, ring, election, lobby, gamemaster, backup
  client/    core (no terminal I/O), cli
  game/      rules and bot (pure game logic)
  discovery.py  net.py  protocol.py  config.py  log.py  monitor.py
tests/       unit, integration, chaos
scripts/     PowerShell helpers to start servers, clients and the monitor
```

Branches and pull requests follow the milestones: `m0-setup` (skeleton) through `m10-docs`, each branch based on the previous one. Commit messages follow the Conventional Commits style.
