# Graft

[Raft](raft.pdf) consensus in Go: makes any state machine distributed and fault-tolerant.
I/O-free core: the caller drives `Node` (Tick/Step/Propose) and handles `Ready`. Dev: `make lint test`.
