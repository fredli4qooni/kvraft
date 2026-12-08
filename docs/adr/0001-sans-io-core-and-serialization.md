# ADR-0001: Sans-I/O Core, Serialization, and Deterministic Simulation

- **Status:** Accepted
- **Date:** 2026-12-08
- **Milestone:** M0

## Context

KVRaft prioritizes deep understanding and verifiable correctness under network partitions, message reordering/duplication, and crash-restart faults. Testing concurrent distributed consensus with real clocks, sockets, and goroutines produces flaky tests and non-reproducible failures.

Additionally, we need a clear boundary between consensus state transitions, disk persistence (WAL/snapshots), and network transport so each milestone (M0–M9) builds cleanly without rewriting lower layers.

## Decisions

1. **Sans-I/O Synchronous Core (`raft.Peer`) vs Async Driver (`raft.Node`):**
   - The Raft consensus core implements `raft.Peer` as a pure, synchronous state machine (`Tick()`, `Step(msg)`, `Ready()`, `Advance(rd)`). It performs zero disk or network I/O and spawns no goroutines.
   - `raft.Node` provides the channel-based async driver contract used by the production gRPC server layer (M4+).
   - The deterministic simulator (`sim.Cluster`) drives `raft.Peer` instances directly inside a single-threaded event loop.

2. **Serialization Strategy Across Boundaries:**
   - **Internal Raft (`internal/raft`):** Pure Go structs for M0–M3 to keep the consensus core free of code-generation dependencies.
   - **Persistence / WAL (M3+):** Custom binary framing (`[len][crc32c][payload]`) with strict bounds checks, easy to fuzz with `go test -fuzz`.
   - **External & Peer RPC (M4+):** Protocol Buffers (`google.golang.org/protobuf`) at the gRPC boundary.

3. **Single-Threaded Seeded Simulation (`sim/`):**
   - All sources of nondeterminism (virtual time, PRNG, network scheduling, storage faults) are controlled via explicit interfaces and a single explicit `int64` seed using `math/rand/v2` PCG.
   - Simulation loops sort node IDs and tie-break scheduled deliveries deterministically (`(deliverAt, monotonicSeq)`), guaranteeing identical execution traces for a given seed.

## Consequences

- Reproducing any failure found in simulation requires only re-running with the logged seed.
- `Storage` and `Transport` contracts include `ConfState`, `SnapshotMetadata`, `TruncateAndSave`, and `ConflictTerm`/`ConflictIndex` fields upfront so M1–M7 can evolve without breaking core interfaces.
- Production concurrency concerns (goroutine lifecycle, channel backpressure, disk fsync group commit) are isolated to the driver, WAL, and transport layers rather than tangled into Raft consensus rules.
