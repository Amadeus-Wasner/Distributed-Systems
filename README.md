# Distributed "Mensch ärgere dich nicht" (Ludo)

Distributed Systems project, Master DBE (HHZ), Group 2: Amadeus Wasner, Finn-Lukas Bāz, Dilara Akdeniz.

Identical servers form a logical unidirectional ring. They find each other by UDP broadcast, elect a leader with the LeLann–Chang–Roberts algorithm, and tolerate crashes through heartbeats, ring repair and primary-backup replication of every game to the right neighbour. Clients (humans in the terminal, or bots) find the leader by broadcast and play against the game master server of their game.

Requires Python 3.11 or newer. No runtime dependencies (tests: `pytest`, `psutil`).

## Quick start (one machine)
Run each command in its own terminal, from the repository root. Start the server command three times.
```
python -m ludo.server --game-size 2 --broadcast 127.255.255.255
python -m ludo.monitor --broadcast 127.255.255.255
python -m ludo.client --name Alice --broadcast 127.255.255.255 --token-file alice.json
python -m ludo.client --name Bob --bot --broadcast 127.255.255.255
```
In the client, Enter rolls, `1`–`4` moves a piece and `q` quits. Close a server window to see ring repair, re-election and takeover in the monitor. Restart a closed client with `--rejoin` and the same token file.


