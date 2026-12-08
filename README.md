# KVRaft

A strongly consistent distributed key-value store implemented from scratch in Go, featuring a sans-I/O Raft consensus core, deterministic simulation harness, WAL/snapshot persistence, MVCC state machine, and gRPC APIs.

## Repository Layout

- `internal/raft/` — Pure sans-I/O Raft core types, interfaces (`Storage`, `Transport`, `Peer`, `Node`), `MemoryStorage`, and entry binary codec.
- `sim/` — Single-threaded deterministic simulator (`SimClock`, `SimNet`, `Cluster`) driven by an explicit seed.
- `docs/adr/` — Architecture Decision Records.

## Development & Verification

Run from inside `kvraft/`:

```sh
go vet ./...
go test -v -count=1 ./...
go test -fuzz=FuzzDecodeEntry -fuzztime=5s ./internal/raft
```

On Windows without CGO, run the race detector inside a Linux container:

```powershell
docker run --rm -v "${PWD}:/app" -w /app golang:1.24 go test -race -count=1 ./...
```
