# oxide-kv

[![Rust](https://img.shields.io/badge/Rust-1.75+-orange.svg?style=flat-square&logo=rust)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](LICENSE)
[![Tokio](https://img.shields.io/badge/Runtime-Tokio-brightgreen.svg?style=flat-square)](https://tokio.rs/)
[![Protocol](https://img.shields.io/badge/Protocol-RESP-red.svg?style=flat-square)](https://redis.io/docs/reference/protocol-spec/)

In-memory key-value data store implementing the Redis Serialization Protocol (RESP), built from scratch in Rust using Tokio.

---

## Overview

`oxide-kv` is an asynchronous key-value storage engine built to study networking, protocol parsing, and storage persistence in Rust. It implements a core subset of Redis commands with non-blocking I/O, concurrent read access via `tokio::sync::RwLock`, atomic arithmetic, active/passive key expiration, and Append-Only File (AOF) persistence.

---

## Features

- **Asynchronous TCP Server:** Non-blocking connection handling with Tokio tasks.
- **Streaming RESP Parser:** Byte-buffer framing using `BytesMut` supporting pipelined requests, inline strings, bulk strings, integers, arrays, and error frames.
- **Concurrent Storage Engine:** Thread-safe state backed by `tokio::sync::RwLock<HashMap<String, Entry>>` for parallel reads and serialized writes.
- **Atomic Operations:** 64-bit signed integer arithmetic supporting unit and custom deltas via `INCR`, `DECR`, `INCRBY`, and `DECRBY`.
- **Key Expiration & Active Reaper:** Lazy expiration on read access combined with a periodic background task (500ms interval) to sweep expired keys.
- **AOF Persistence:** Mutation logging to `appendonly.aof` with automatic state replay during startup.
- **Multi-Key Operations:** Batch operations (`MGET`, `MSET`), pattern matching (`KEYS *`), and administrative commands (`DBSIZE`, `FLUSHDB`).
- **Redis Client Interoperability:** Compatible with `redis-cli`, standard Redis client libraries, and plain TCP sockets (`nc`, `telnet`).

---

## Architecture

```text
+-----------------------+
|  Client (redis-cli)   |
+-----------+-----------+
            | (TCP Port 6379)
            v
+-----------------------+
|   tokio::net::Tcp     |  <-- Asynchronous Connection Listener
+-----------+-----------+
            | (Raw Stream)
            v
+-----------------------+
|     RESP Parser       |  <-- Deserializes Bytes into RESP Frames
+-----------+-----------+
            | (Command Dispatch)
            v
+-----------------------+         +-----------------------+
|  Storage Engine (Db)  | <-----> | Active Reaper Task    |
|  - In-Memory State    |         | (Periodic 500ms Tick) |
+-----------+-----------+         +-----------------------+
            |
            | (Mutations logged)
            v
+-----------------------+
|    AOF Persistence    |  <-- appendonly.aof (Startup Replay & Sync)
+-----------+-----------+
            | (Execution Result)
            v
+-----------------------+
|    RESP Serializer    |  <-- Encodes to RESP Frame (+OK, :Int, $Bulk, *Arr)
+-----------------------+
```

---

## Supported Commands

| Command | Syntax | Description |
|---|---|---|
| **PING** | `PING [message]` | Checks server health or echoes back text. |
| **ECHO** | `ECHO <message>` | Echoes given message argument back to client. |
| **SET** | `SET <key> <value> [EX seconds]` | Sets string value for a key with optional TTL. |
| **GET** | `GET <key>` | Retrieves key value, returning nil if missing or expired. |
| **STRLEN** | `STRLEN <key>` | Returns byte length of the value stored at key (0 if missing/expired). |
| **APPEND** | `APPEND <key> <value>` | Appends string bytes to key; enforces `MAX_VALUE_LEN` and capacity limits. |
| **DEL** | `DEL <key> ...` | Deletes specified keys; returns count of active keys removed. |
| **EXISTS** | `EXISTS <key> ...` | Returns count of existing, active keys. |
| **INCR** | `INCR <key>` | Atomically increments 64-bit signed integer value by 1. |
| **INCRBY** | `INCRBY <key> <increment>` | Atomically increments 64-bit integer by specified signed delta. |
| **DECR** | `DECR <key>` | Atomically decrements 64-bit signed integer value by 1. |
| **DECRBY** | `DECRBY <key> <decrement>` | Atomically decrements 64-bit integer by specified signed delta. |
| **EXPIRE** | `EXPIRE <key> <seconds>` | Sets timeout on key in seconds (persisted as absolute deadline). |
| **PERSIST** | `PERSIST <key>` | Removes TTL timeout from key. |
| **TTL** | `TTL <key>` | Returns remaining seconds (-1: persistent, -2: not found). |
| **KEYS** | `KEYS <pattern>` | Matches active keys using glob syntax (`*`, `?`). |
| **MSET** | `MSET <k1> <v1> ...` | Atomically sets multiple key-value pairs (last-write-wins for duplicates). |
| **MGET** | `MGET <k1> <k2> ...` | Retrieves values for multiple keys in an array. |
| **DBSIZE** | `DBSIZE` | Returns total number of active keys. |
| **BGSAVE** | `BGSAVE` | Triggers a non-blocking point-in-time RDB v2 snapshot (`dump.rdb`). |
| **FLUSHDB** | `FLUSHDB` | Removes all keys from storage. |

---

## Configuration

| Environment Variable | Default | Description |
|---|---|---|
| `OXIDE_ADDR` | `127.0.0.1:6379` | TCP bind address. |
| `OXIDE_RDB_PATH` | `dump.rdb` | Target path for background RDB v2 snapshots. |
| `OXIDE_AOF_PATH` | `appendonly.aof` | Path for the framed AOF v2 mutation log. |
| `OXIDE_MAX_MEMORY` | *(unlimited)* | Maximum **logical dataset memory** in bytes (keys + values + per-entry metadata struct; distinct from OS process RSS). |
| `OXIDE_MAX_KEYS` | *(unlimited)* | Maximum number of live keys admitted. |
| `OXIDE_EVICTION_POLICY` | `volatile-ttl` | Eviction strategy: `volatile-ttl`, `volatile-lru`, or `allkeys-lru`. |

---

## Persistence, Recovery & Capacity Guarantees

### Mutation Linearization & Persistence-Before-ACK

- **Concurrent Reads:** Read commands (`GET`, `MGET`, `EXISTS`, `TTL`, `STRLEN`, `KEYS`, `DBSIZE`) acquire only `Db`'s shared `RwLock::read()` and never block on AOF disk I/O. LRU access timestamps are updated monotonically via `AtomicU64::fetch_max`.
- **Serialized Mutations:** Mutating commands acquire a single `mutation_gate` and execute a strict 3-phase protocol:
  1. **Plan & Admit:** Validates `MAX_VALUE_LEN` (16 MiB), integer bounds, and pre-commit capacity admission (`OXIDE_MAX_MEMORY` / `OXIDE_MAX_KEYS`), computing exact eviction victims and absolute Unix millisecond expiration deadlines before mutating any state.
  2. **Persist (`OXAOF2`):** Appends a single CRC-32 checksummed framed line containing the monotonic sequence number `seq`, exact evicted keys, and mutation tokens (with absolute `PXAT`/`PEXPIREAT` timestamps), followed by `flush()` and `sync_data()` (`fdatasync`). On write/sync failure, `oxide-kv` attempts to truncate back to the pre-write offset and returns an error without mutating memory; if rollback fails, the AOF enters a fail-closed faulted state.
  3. **Commit:** Applies the validated mutation and eviction victims under a brief `RwLock::write()` and advances `applied_seq = seq`.
- **Trade-off & Durability Caveat:** Calling `sync_data()` per mutation prioritizes strict persistence-before-acknowledgment and memory/log order equivalence over raw write throughput (analogous to Redis `appendfsync always`). Hardware or OS write-back caches that ignore `fdatasync` can still affect power-loss durability.

### Combined RDB + AOF Recovery Policy

- **Snapshot Format (`OXRDB002`):** `BGSAVE` captures `(snapshot_seq, active_entries_with_abs_deadlines)` under a brief read lock and writes `dump.rdb.tmp` + `sync_all()` + atomic `rename()` + parent directory sync on Tokio's blocking pool. A trailing CRC-32 covers the entire file.
- **No Double Replay:** On startup, `oxide-kv` loads `OXRDB002` at `snapshot_seq` (if present), validates the entire `OXAOF2` log (CRC-32 + contiguous sequences), skips all AOF records with `seq <= snapshot_seq`, and replays only `seq > snapshot_seq` with their recorded eviction outcomes (without independently re-running LRU/TTL policy eviction).
- **Fail-Closed Startup:** Missing persistence files start a fresh empty database. Corrupted, truncated, unreadable, sequence-gapped, stale-AOF, legacy-unframed (`OXRDB001` or unframed AOF v1), or over-capacity recovery states terminate startup with a diagnostic error without overwriting or truncating persistence files.

### Capacity & Protocol Limits

- **Strict Capacity Admission:** Impossible writes (oversized values, `OXIDE_MAX_KEYS=0`, `volatile-*` policies with no volatile keys, oversized `APPEND`, or impossible `MSET`) fail with `-ERR OOM ...` before evicting unrelated keys or modifying existing values.
- **Consistent Value Size Invariant:** `MAX_VALUE_LEN` (16 MiB) is enforced uniformly across RESP bulk parsing, `SET`/`MSET`/`APPEND`, and RDB serialization/recovery.
- **RESP Aggregate Frame Budget:** `MAX_FRAME_BYTES` (16 MiB + 64 KiB) is enforced both during incremental decoding and via bounded socket reads; oversized or malformed frames are rejected before execution and the connection is cleanly half-closed.

---

## Getting Started

### Prerequisites

- Rust toolchain (`cargo` & `rustc` 1.75+)
- (Optional) `redis-cli` for testing client interactions

### Building and Running

1. Clone the repository:
   ```bash
   git clone https://github.com/yudhapakel/oxide-kv.git
   cd oxide-kv
   ```

2. Compile and run the server:
   ```bash
   cargo run --release
   ```
   The server binds to `127.0.0.1:6379`.

3. Test with `redis-cli`:
   ```bash
   # Ping
   redis-cli -p 6379 PING
   # Output: PONG

   # Key-Value
   redis-cli -p 6379 SET user:1 "yudha"
   redis-cli -p 6379 GET user:1
   # Output: "yudha"

   # Atomic Counter & Delta Arithmetic
   redis-cli -p 6379 SET counter 10
   redis-cli -p 6379 INCR counter
   # Output: (integer) 11
   redis-cli -p 6379 INCRBY counter 5
   # Output: (integer) 16
   redis-cli -p 6379 DECRBY counter 6
   # Output: (integer) 10

   # Expiration & Inspection
   redis-cli -p 6379 SET session:abc "active" EX 60
   redis-cli -p 6379 TTL session:abc
   redis-cli -p 6379 PERSIST session:abc
   redis-cli -p 6379 KEYS "session:*"

   # Batch Operations
   redis-cli -p 6379 MSET a 1 b 2 c 3
   redis-cli -p 6379 MGET a b c
   redis-cli -p 6379 DBSIZE
   ```

---

## Roadmap

- [x] In-memory thread-safe state storage (`tokio::sync::RwLock<HashMap<String, Entry>>`)
- [x] Atomic integer operations (`INCR`, `DECR`, `INCRBY`, `DECRBY`)
- [x] Key expiration and TTL with passive/lazy cleanup
- [x] Active background TTL cleaner task for stale keys
- [x] Append-Only File (AOF) persistence logging and startup replay
- [x] Bulk operations (`MSET`, `MGET`) and administrative commands (`DBSIZE`, `FLUSHDB`)
- [x] Streaming RESP framing (`BytesMut`), bugfixes, and unit test suite (`cargo test`)
- [x] `SET ... EX`, `PERSIST`, and glob `KEYS` support
- [ ] Active key eviction policies (LRU/LFU memory limits)
- [ ] Benchmark suite with `redis-benchmark`

---

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
