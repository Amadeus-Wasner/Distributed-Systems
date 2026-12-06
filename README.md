# Distributed "Mensch ärgere dich nicht" (Ludo)

Distributed Systems project, Master DBE (HHZ), Group 2: Amadeus Wasner, Finn-Lukas Bāz, Dilara Akdeniz.

Identical servers form a logical unidirectional ring. They find each other by UDP broadcast, elect a leader with the LeLann–Chang–Roberts algorithm, and tolerate crashes through heartbeats, ring repair and primary-backup replication of every game to the right neighbour. Clients (humans in the terminal, or bots) find the leader by broadcast and play against the game master server of their game.


Requires Python 3.11 or newer. No runtime dependencies.
