# memdb

A high-performance, embedded Go database library built on SQLite. All reads and writes operate against an in-memory SQLite instance. Persistence is handled via the SQLite Online Backup API, an optional write-ahead log (WAL), and pluggable storage backends.

Think Redis RDB+AOF semantics with full SQL query power — in a single Go import.

**~3× faster writes than file SQLite. ~37% faster concurrent reads than file SQLite with `ReadPoolSize > 0`. v1.9.1 shared-READONLY refresh buffer: ~3× mixed-RW writes/s vs v1.8.0.** See [BENCHMARKS.md](./BENCHMARKS.md) for the current report.

---

## Features

- **Full SQL** — joins, indexes, transactions, aggregates via SQLite
- **~3× faster writes** — all writes hit memory; no VFS, no page-cache overhead
- **Sub-millisecond reads** — all queries hit memory, no disk I/O on the hot path
- **Concurrent reads** — channel-based replica pool (`ReadPoolSize`) is ~37% faster than file SQLite at 4 goroutines (and 2.13× faster than memdb without the pool)
- **Prepared-statement cache** — repeated parameterised `Exec`/`Query` calls skip per-call Prepare/Close on the writer *and* on every read replica (v1.10.0); +23 % replica-read and +41 % mixed-read throughput vs the uncached replica path. Zero-argument SQL (values inlined into the string, as wire-protocol simple-query clients emit) deliberately bypasses the cache — such strings never repeat, and caching them only grows memory
- **Configurable durability** — periodic snapshot only, WAL-backed near-zero loss, or fully synchronous
- **Atomic snapshots** — write-then-rename prevents corrupt state on crash
- **Pluggable backends** — local disk or any custom `Backend` implementation; AEAD backends opt out of the redundant SHA-256 snapshot header via `AuthenticatedBackend`
- **Snapshot compression** — zstd at `SpeedFastest` built in, ~50-60% size reduction on typical schemas, ~2× faster encode than the default level
- **Change notifications** — `OnChange` hook via SQLite update hook for cache invalidation and audit
- **Panic-safe callbacks** — `OnChange`, `OnFlushError`, `OnFlushComplete`, and background goroutines recover panics so a misbehaving callback cannot crash the process.
- **Raft replication** — strong-consistency multi-node replication via `hashicorp/raft` over mutual TLS; any node accepts writes and transparently forwards to the leader
- **PostgreSQL Extended Query protocol** — `Parse`/`Bind`/`Describe`/`Execute` with server-side prepared statements, parameterised queries (`$1`, `$2`, ...), and binary result format for the common scalar types. Compatible with `pgx`, `lib/pq`, `sqlx`, GORM, and other `database/sql`-based ORMs.
- **Structured logging** — `log/slog` throughout with syslog, JSON, and text handlers; `hclog` bridge routes Raft internals through the same pipeline
- **PostgreSQL wire protocol** — optional server mode accepts any Postgres client or ORM; SSL negotiation, correct `ErrorResponse` severity field
- **ORM compatible** — exposes `*sql.DB` for use with `sqlx`, `bun`, `ent`, `sqlc`, GORM, and others

---

## Installation

### As a library

```bash
go get github.com/voicetel/memdb
```

memdb uses `mattn/go-sqlite3` under the hood, which requires CGo. A C compiler
must be present at build time:

```bash
# Linux (Debian/Ubuntu)
apt install gcc

# Linux (Alpine / musl)
apk add gcc musl-dev

# macOS
xcode-select --install

# Windows
# Install MinGW-w64, e.g. via MSYS2: pacman -S mingw-w64-x86_64-gcc
```

`CGO_ENABLED=1` is the Go default on Linux and macOS for native builds, so no
extra environment variable is required unless you have explicitly disabled it.
Cross-compiling to a different OS/arch requires a matching C toolchain — see
the [Cross-Compilation](#cross-compilation) section below.

### As a CLI binary (from source)

A `Makefile` is provided for common development and build tasks.

```bash
git clone https://github.com/voicetel/memdb
cd memdb

make build          # build ./build/memdb
make install        # install to /usr/local/bin
```

For all supported platforms at once:

```bash
make build-all      # linux/amd64, linux/arm64, darwin/amd64, darwin/arm64
```

Run `make help` to see every available target.

---

## Quick Start

```go
package main

import (
	"context"
	"database/sql"
	"log"
	"time"

	"github.com/voicetel/memdb"
)

func main() {
	db, err := memdb.Open(memdb.Config{
		FilePath:      "/var/lib/myapp/data.db",
		FlushInterval: 10 * time.Second,
		Durability:    memdb.DurabilityWAL,
		OnFlushError: func(err error) {
			log.Printf("flush error: %v", err)
		},
		InitSchema: func(db *memdb.DB) error {
			_, err := db.Exec(`
				CREATE TABLE IF NOT EXISTS sessions (
					id    TEXT PRIMARY KEY,
					data  BLOB NOT NULL,
					ts    INTEGER NOT NULL
				)
			`)
			return err
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// All writes hit memory — microsecond latency
	_, err = db.Exec(
		`INSERT OR REPLACE INTO sessions (id, data, ts) VALUES (?, ?, ?)`,
		"abc123", []byte(`{"user":1}`), time.Now().Unix(),
	)
	if err != nil {
		log.Fatal(err)
	}

	// Reads are equally fast
	var data []byte
	err = db.QueryRow(
		`SELECT data FROM sessions WHERE id = ?`, "abc123",
	).Scan(&data)
	if err == sql.ErrNoRows {
		log.Println("not found")
	} else if err != nil {
		log.Fatal(err)
	}
	log.Printf("session: %s", data)

	// Force a flush when you need guaranteed durability
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.Flush(ctx); err != nil {
		log.Fatal(err)
	}
}
```

---

## Configuration

```go
type Config struct {
	// Path to the SQLite file on disk. Required.
	FilePath string

	// Background flush interval. Default: 30s.
	// Set to 0 to disable background flushing (manual Flush() only).
	FlushInterval time.Duration

	// Durability mode. Default: DurabilityNone.
	Durability DurabilityMode

	// SQLite busy timeout in milliseconds for the file DB during flush.
	// Default: 5000.
	BusyTimeout int

	// SQLite page cache size for the in-memory DB. Negative = kibibytes.
	// Default: -64000 (64MB).
	CacheSize int

	// Pages to copy per backup step. -1 = all at once.
	// Tune for large DBs to reduce latency spikes. Default: -1.
	BackupStepPages int

	// Maximum bytes the in-memory database (writer + replicas) is
	// allowed to grow to after Restore. Enforced via PRAGMA max_page_count
	// on every copy. Default: host-aware (GOMEMLIMIT/2 or host RAM/2,
	// divided by 1+ReadPoolSize, clamped to [256 MiB, 16 GiB]).
	// See v1.9.0 release notes for the SQLITE_FULL bug this fixes.
	RestoreMaxBytes int64

	// Set true to disable SQLite foreign-key enforcement.
	// The zero value (false) means enforcement is ON.
	DisableForeignKeys bool

	// Number of independent in-memory read replicas to maintain.
	// When > 0, Query and QueryRow are load-balanced across replicas,
	// allowing concurrent reads without contending on the writer connection.
	// Reads may be at most ReplicaRefreshInterval stale.
	// Writes always go to the single writer connection.
	// Recommended: 0 (default) or runtime.GOMAXPROCS(0).
	ReadPoolSize int

	// How often the background goroutine refreshes replicas from the writer
	// via sqlite3_serialize / sqlite3_deserialize. Shorter intervals yield
	// fresher reads but copy the entire database into every replica on
	// every tick — the cost scales with database size × ReadPoolSize.
	//
	// Write-generation short-circuit: each refresh tick first checks a
	// monotonic write counter that bumps on every successful Exec /
	// ExecContext / execDirect and on every Begin / BeginTx. When the
	// counter has not advanced since the last successful refresh, the
	// tick returns immediately without serialising or deserialising
	// anything — so a read-only workload imposes no per-tick CPU cost
	// regardless of how short this interval is. Measured in pprof on
	// the v1.4.0 reference run, two successive optimisations took
	// read-only throughput from 519k → 727k → 812k ops/s (+56% total):
	// first the write-generation short-circuit in replicaPool.refresh
	// (+40%), then the fast-path tick in replicaRefreshLoop that skips
	// the per-tick goroutine/channel/context allocation when the
	// short-circuit fires (+16% on top). replicaRefreshLoop now drops
	// below the top-10 CPU sampling threshold entirely for read-only
	// workloads. See BENCHMARKS.md for the full before/after profiles.
	//
	// Empirical sweep (1 000-row dataset, 8 concurrent readers with a
	// continuously active writer, BenchmarkReplicaRefreshInterval on a
	// 20-thread x86_64 box — the writer-active case that the
	// short-circuit cannot help; v1.4.0 reference run, see
	// BENCHMARKS.md):
	//
	//   refresh=250µs  ~90 µs/write  34 KB/op  (refresh dominates CPU)
	//   refresh=1ms    ~84 µs/write  29 KB/op  (previous default — 8× slower than 100ms)
	//   refresh=5ms    ~79 µs/write  27 KB/op  (marginal improvement)
	//   refresh=25ms   ~53 µs/write  20 KB/op  (knee of the curve)
	//   refresh=100ms  ~11 µs/write  3.8 KB/op (writes at full speed)
	//
	// Only used when ReadPoolSize > 0. Default: 50ms. Values below 5ms
	// emit a warning at Open time because pprof traces attribute the
	// majority of CPU to the refresh loop at those intervals when the
	// writer is active.
	ReplicaRefreshInterval time.Duration

	// Called when a background flush fails.
	// If nil, errors are silently dropped.
	OnFlushError FlushErrorHandler

	// Called on every INSERT, UPDATE, or DELETE against the memory DB.
	OnChange ChangeHandler

	// Called after each completed flush.
	OnFlushComplete MetricsHandler

	// Executed once after restore on startup.
	// Use for CREATE TABLE IF NOT EXISTS statements.
	InitSchema func(db *DB) error

	// Storage backend. Default: LocalBackend{Path: FilePath}.
	Backend Backend

	// Called after every successful Exec with the SQL and its arguments,
	// returning the committed statement's rows-affected count. When set,
	// Exec no longer writes locally — the write only happens when the
	// Raft FSM calls ExecDirectResult after consensus, and Exec's
	// sql.Result reports the returned count. Wire it to
	// raft.Node.ExecResult for cluster replication.
	// If nil (and OnExec is nil), Exec operates locally (standalone mode).
	OnExecResult func(sql string, args []any) (int64, error)

	// OnExecResult with the caller's context: the context given to
	// ExecContext bounds the consensus round trip, and its cancellation
	// reaches the forward to the leader. Wire it to
	// raft.Node.ExecResultContext. A write whose context ends first may
	// still commit, since Raft cannot recall an entry it has taken.
	OnExecContext func(ctx context.Context, sql string, args []any) (int64, error)

	// Legacy variant of OnExecResult without the count — still supported,
	// but Exec then reports 0 rows affected for every statement. Clients
	// that gate on the count (e.g. OpenSIPS msilo over the pg-wire
	// server) need OnExecResult. Set at most one of the three hooks.
	OnExec func(sql string, args []any) error
}
```

---

## Durability Modes

```go
const (
	// DurabilityNone — periodic snapshot only.
	// Fastest writes. Loss window = FlushInterval.
	DurabilityNone DurabilityMode = iota

	// DurabilityWAL — writes appended to an on-disk WAL after each Exec.
	// Near-zero loss window. Small per-write latency cost.
	// On startup: snapshot is loaded, then WAL is replayed.
	DurabilityWAL

	// DurabilitySync — every write appended to the WAL AND a full
	// backend snapshot is flushed before Exec returns. Slowest mode;
	// provides zero-loss durability equivalent to a regular file-backed
	// SQLite configured with synchronous=FULL.
	DurabilitySync
)
```

| Mode | Loss Window | Write Latency | Use Case |
|---|---|---|---|
| `DurabilityNone` | Up to `FlushInterval` | Lowest | Caches, rate limiters, ephemeral state |
| `DurabilityWAL` | Milliseconds (fsync per write, WAL replay on restart) | Low | Session stores, feature flags, analytics |
| `DurabilitySync` | None (WAL append + full backend flush per write) | Highest | Audit logs, financial state |

Context-aware variants are available for all three modes: `ExecContext`,
`QueryContext`, and `QueryRowContext` thread a `context.Context` into the
underlying `database/sql` call and — for `DurabilitySync` — bound the
worst-case latency of the synchronous backend flush. Prefer the context
variants in any code path where a caller-supplied deadline should be
honoured.

---

## Storage Backends

Third-party backends (`CompressedBackend`, `EncryptedBackend`, and custom
implementations) implement `memdb.ExternalBackend` — the public stream-oriented
interface — and must be wrapped with `memdb.WrapBackend` before being assigned to
`Config.Backend`. This keeps the backup-API internals private while still allowing
arbitrary backend composition.

### Local (default)

```go
cfg.Backend = &memdb.LocalBackend{
	Path: "/var/lib/myapp/data.db",
}
```

Snapshots are written atomically via a temp file + `rename(2)`. The file on disk is
always a valid, complete SQLite database. `LocalBackend` implements `memdb.Backend`
directly and does not need `WrapBackend`.

### Compressed (wraps any backend)

```go
import "github.com/voicetel/memdb/backends"

cfg.Backend = memdb.WrapBackend(&backends.CompressedBackend{
    Inner: &backends.LocalBackend{Path: "/var/lib/myapp/data.db.zst"},
})
```

Uses zstd compression at `SpeedFastest` — pprof showed the default level
dominating CPU on a frequently-flushed hot path; `SpeedFastest` halves
encoder CPU for ~10% larger snapshots, the right trade for snapshots that
get rewritten often. Typical SQLite files still compress 50–60%.

### Encrypted (wraps any backend)

```go
var key [32]byte
copy(key[:], os.Getenv("MEMDB_KEY"))

cfg.Backend = memdb.WrapBackend(&backends.EncryptedBackend{
    Inner: &backends.LocalBackend{Path: "/var/lib/myapp/data.db.enc"},
    Key:   key,
})
```

AES-256-GCM encryption. The nonce is prepended to the ciphertext; each flush
generates a fresh random nonce. `EncryptedBackend` implements
`memdb.AuthenticatedBackend`, so the adapter skips its 40-byte SHA-256
snapshot header — the GCM tag already provides authenticated integrity, and
SHA-256 was measured at ~17% of the encrypted-flush CPU profile.

Backends compose freely — compression and encryption are independent layers that
stack in any order:

```go
// Compress then encrypt to local disk
cfg.Backend = memdb.WrapBackend(&backends.CompressedBackend{
    Inner: &backends.EncryptedBackend{
        Inner: &backends.LocalBackend{Path: "/var/lib/myapp/data.db.zst.enc"},
        Key:   encKey,
    },
})
```

### Custom Backend

Implement `memdb.ExternalBackend` and pass it to `memdb.WrapBackend`:

```go
type ExternalBackend interface {
    Exists(ctx context.Context) (bool, error)
    Write(ctx context.Context, r io.Reader) error
    Read(ctx context.Context) (io.ReadCloser, error)
}

cfg.Backend = memdb.WrapBackend(myCustomBackend)
```

`Write` receives a stream of the raw SQLite database bytes. `Read` must return
those exact bytes. `Exists` should return `false, nil` (not an error) when no
snapshot has been written yet.

A custom backend that already authenticates its payload (AEAD encryption,
HMAC, signed object stores, etc.) can opt out of the adapter's redundant
SHA-256 snapshot header by additionally implementing
`memdb.AuthenticatedBackend`:

```go
type AuthenticatedBackend interface {
    Authenticated() bool
}
```

Returning `true` causes the adapter to write the SQLite payload behind a
16-byte `MDBC` checkpoint prefix instead of the SHA-256 envelope, and to
suppress the legacy-snapshot warning on restore when the bytes
do not start with the `MDBK` header.

---

## ORM Integration

The `DB()` method returns the underlying `*sql.DB`:

```go
// sqlx
sqlxDB := sqlx.NewDb(db.DB(), "sqlite3")

// bun
bunDB := bun.NewDB(db.DB(), sqlitedialect.New())

// sqlc — pass db.DB() wherever a *sql.DB querier is accepted

// ent
client, err := ent.NewClient(ent.Driver(sql.OpenDB(db.DB())))
```

---

## Change Notifications

```go
cfg.OnChange = func(e memdb.ChangeEvent) {
	// e.Op    → "INSERT", "UPDATE", "DELETE"
	// e.Table → table name
	// e.RowID → SQLite rowid of affected row
	if e.Table == "sessions" {
		sessionCache.Invalidate(e.RowID)
	}
}
```

Powered by `sqlite3_update_hook`. Fires synchronously in the calling goroutine before `Exec` returns.

---

## Metrics

```go
cfg.OnFlushComplete = func(m memdb.FlushMetrics) {
	// Prometheus example
	flushDuration.Observe(m.Duration.Seconds())
	if m.Error != nil {
		flushErrors.Inc()
	}
}
```

`FlushMetrics` contains `Duration time.Duration` and `Error error`.

---

## Logging

memdb uses [`log/slog`](https://pkg.go.dev/log/slog) as its single structured
logging interface. All components — the core DB, WAL, replica pool, Raft node,
and CLI — write through the same pipeline. Three handler constructors are
provided in the `logging` sub-package; no new dependencies are required.

### Handlers

```go
import (
    "log/slog"
    "os"
    "github.com/voicetel/memdb/logging"
)

// Human-readable key=value output — good for development
logger := logging.NewTextHandler(os.Stderr, slog.LevelDebug)

// Structured JSON — good for log aggregators (Datadog, Splunk, Loki)
logger := logging.NewJSONHandler(os.Stderr, slog.LevelInfo)

// Syslog via /dev/log — recommended for production Linux deployments.
// Falls back gracefully if syslogd is unavailable (macOS, containers).
logger, err := logging.NewSyslogHandler("memdb", slog.LevelInfo)
if err != nil {
    logger = logging.NewTextHandler(os.Stderr, slog.LevelInfo)
}
```

### Levels

| `slog` level | When it fires | Syslog priority |
|---|---|---|
| `Debug` | Forwarded writes | `LOG_DEBUG` |
| `Info` | Flush complete, WAL replay, restore, leader election, bootstrap | `LOG_INFO` |
| `Warn` | Single-node cluster warning | `LOG_WARNING` |
| `Error` | Flush failure, replica refresh error, FSM apply error | `LOG_ERR` |

### Wiring the logger

Pass the logger in `Config` for the core DB and in `NodeConfig` for the Raft
node. Both default to `slog.Default()` when nil.

```go
logger, _ := logging.NewSyslogHandler("memdb", slog.LevelInfo)

db, err := memdb.Open(memdb.Config{
    FilePath: "/var/lib/myapp/data.db",
    Logger:   logger,
    // ...
})

node, err := mraft.NewNode(adapter, mraft.NodeConfig{
    Logger: logger, // bridges to hclog internally for hashicorp/raft
    // ...
})
```

### Application-wide default

Set `slog.Default` once at startup and all memdb components that receive a nil
`Logger` will automatically use it:

```go
slog.SetDefault(logging.NewJSONHandler(os.Stderr, slog.LevelInfo))

// Now Open with Logger: nil — uses slog.Default() automatically
db, err := memdb.Open(memdb.Config{FilePath: "..."})
```

### hclog bridge

`hashicorp/raft` uses its own `hclog.Logger` interface internally. The
`logging.NewHCLogAdapter` function wraps any `*slog.Logger` as an `hclog.Logger`
so Raft's internal events (elections, heartbeats, log compaction, snapshot
installs) flow through the same slog pipeline:

```go
// Used automatically by NodeConfig — no manual wiring needed.
// Available for custom integrations:
hclogLogger := logging.NewHCLogAdapter(logger, "raft")
```

Level mapping: `hclog.Trace` → `slog.Debug`, `hclog.Debug` → `slog.Debug`,
`hclog.Info` → `slog.Info`, `hclog.Warn` → `slog.Warn`,
`hclog.Error` → `slog.Error`.

---

## Replication

memdb uses **Raft consensus** (`hashicorp/raft`) for multi-node replication. All
nodes are peers — there is no separate leader/follower configuration. Any node
accepts writes and transparently forwards them to the current leader over a
dedicated TLS RPC connection backed by a channel-based connection pool. Once the
leader commits the entry through Raft, every node's FSM applies it locally.

### Cluster sizing

Raft requires an **odd** number of nodes. Quorum is `⌊N/2⌋ + 1`.

| Nodes | Quorum | Survives |
|---|---|---|
| 1 | 1 | No failures (development only) |
| 3 | 2 | 1 failure |
| 5 | 3 | 2 failures |
| 7 | 4 | 3 failures |

Even-sized clusters are rejected at startup — they offer no fault-tolerance
advantage over the next smaller odd size.

### Network ports

Each node uses **two TLS ports**:

| Port | Purpose |
|---|---|
| `BindAddr` | Raft consensus RPCs (AppendEntries, RequestVote, InstallSnapshot) |
| `ForwardAddr` | Write-forwarding RPC — followers dial the leader here |

### Wiring a node to a memdb.DB

The `replication/raft` package's `Node` is decoupled from `memdb.DB` via the
`DB` interface (`ExecLocal`, `Serialize`, `Restore`) and its optional
`ResultDB` extension (`ExecLocalResult`), which carries the rows-affected
count of each committed statement back through the consensus response. Wire
them together with a thin adapter and the `OnExecResult` hook:

```go
import (
    "crypto/tls"

    memdb  "github.com/voicetel/memdb"
    mraft  "github.com/voicetel/memdb/replication/raft"
)

// adapter bridges memdb.DB to the raft.DB + raft.ResultDB interfaces.
type adapter struct{ db *memdb.DB }

func (a *adapter) ExecLocal(sql string, args ...any) error {
    return a.db.ExecDirect(sql, args...)   // bypasses the hook — no Raft loop
}
func (a *adapter) ExecLocalResult(sql string, args ...any) (int64, error) {
    return a.db.ExecDirectResult(sql, args...)   // same, with rows affected
}
func (a *adapter) Serialize() ([]byte, error) { return a.db.Serialize() }
func (a *adapter) Restore(data []byte) error  { return a.db.Restore(data) }

// openClusterNode opens a memdb.DB and a Raft node together.
// OnExecResult is set in Config so that every db.Exec routes through Raft
// consensus and reports the real rows-affected count. ExecDirect /
// ExecDirectResult (called by the FSM on every node after commit) bypass
// the hook to avoid an infinite Raft → Exec → Raft loop.
func openClusterNode(tlsCfg *tls.Config, nodeID string) (*memdb.DB, *mraft.Node, error) {
    peers := []string{
        "node-1=10.0.0.1:7000",
        "node-2=10.0.0.2:7000",
        "node-3=10.0.0.3:7000",
    }
    fwdPeers := []string{
        "node-1=10.0.0.1:7001",
        "node-2=10.0.0.2:7001",
        "node-3=10.0.0.3:7001",
    }

    // node is captured in the OnExecResult closure below; declare it first.
    var node *mraft.Node

    db, err := memdb.Open(memdb.Config{
        FilePath:      "/var/lib/myapp/data.db",
        FlushInterval: 30 * time.Second,
        InitSchema: func(db *memdb.DB) error {
            _, err := db.ExecDirect(`CREATE TABLE IF NOT EXISTS kv (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )`)
            return err
        },
        // Route every Exec through Raft. ExecDirectResult (the FSM path)
        // bypasses this hook so committed entries are applied without
        // looping back. The returned count surfaces through
        // sql.Result.RowsAffected on the caller's side.
        OnExecResult: func(sql string, args []any) (int64, error) {
            return node.ExecResult(sql, args...)
        },
    })
    if err != nil {
        return nil, nil, err
    }

    node, err = mraft.NewNode(&adapter{db}, mraft.NodeConfig{
        NodeID:        nodeID,
        BindAddr:      "0.0.0.0:7000",    // Raft consensus port
        AdvertiseAddr: "10.0.0.1:7000",   // address announced to peers
        ForwardAddr:   "0.0.0.0:7001",    // write-forwarding port
        Peers:         peers,
        ForwardPeers:  fwdPeers,
        DataDir:       "/var/lib/myapp/raft",
        TLSConfig:     tlsCfg,            // mutual TLS — required
        OnLeaderChange: func(isLeader bool) {
            log.Printf("leadership changed: isLeader=%v", isLeader)
        },
    })
    if err != nil {
        db.Close()
        return nil, nil, err
    }

    return db, node, nil
}
```

> **Note:** When `OnExecResult` (or the legacy `OnExec`) is set, `db.Exec`
> no longer writes locally — the write only happens when the Raft FSM calls
> `ExecDirect` after consensus is reached. Transactions (`Begin`, `BeginTx`,
> `WithTx`) return `ErrTransactionNotSupported` when replication is enabled;
> use `node.Exec` (or `db.Exec` which routes through it via the hook) for
> all writes. Use `db.ExecDirect` / `db.ExecDirectResult` only inside
> `InitSchema` and the FSM adapter, never in application code.
>
> The legacy `OnExec` hook (error-only signature) still works but reports
> `RowsAffected() == 0` for every statement — clients that gate on the
> affected-row count (e.g. OpenSIPS msilo over the pg-wire server) need
> `OnExecResult`. Setting more than one of `OnExec`, `OnExecResult`, and
> `OnExecContext` is a configuration error.
>
> `OnExecContext`, wired to `node.ExecResultContext`, also carries the
> context given to `db.ExecContext`: once it ends, the leader stops waiting
> for the commit and a follower ends its forward, each returning an error
> that wraps the context's. Such a write may still commit.

### Write flow

```
Any node receives db.Exec(sql)
  → OnExecResult fires → node.ExecResult(sql)
  → IsLeader?
      Yes → hraft.Apply → consensus → FSM.Apply on all nodes → ExecDirectResult
            → leader FSM's rows-affected count returned as the future response
      No  → dial leader ForwardAddr (TLS) → ForwardRequest
           → leader: hraft.Apply → consensus → FSM.Apply on all nodes
           → ForwardResponse{RowsAffected} → return to caller
```

Writes block until a quorum of nodes commits the entry. The caller always
gets a consistent result regardless of which node it called.

### Connection pool

Forwarded writes reuse TLS connections from a per-leader channel-based
connection pool, eliminating the TLS handshake cost on every write when
the leader is stable.

The pool bounds the connections kept idle, not the writes in flight: a
forward that finds no idle connection dials one of its own, and the pool
closes it afterwards if it is already full. `NodeConfig.ForwardPoolSize`
sets the capacity (default 8); raise it toward a follower's usual number of
concurrent writes so they stop paying for handshakes.

```
pool (buffered channel of idle *tls.Conn, capacity ForwardPoolSize, default 8)

Get()  → non-blocking receive from channel
             hit  → return warm connection (no handshake)
             miss → TLS dial (new handshake; ends with the caller's context, 2 s at most)

Put()  → non-blocking send to channel
             channel not full → connection returned for reuse
             channel full     → connection closed (pool bounded)

Close() → drain channel, close every idle connection
```

The pool is keyed to the current leader. When the leader changes, the
`LeaderObservation` goroutine atomically swaps the pool pointer and closes
the old pool — idle connections to the previous leader are discarded and
new connections are dialled to the new leader on the next write.

### Leadership changes and consistency

When the leader changes mid-write, one of two outcomes is possible:

| Situation | Raft's guarantee | Result |
|---|---|---|
| Entry committed before leader stepped down | Entry in all quorum logs | Applied on every node — not lost |
| Entry not committed before leader stepped down | Entry rolled back | Not applied anywhere — not lost |

In both cases the cluster is consistent. The caller receives an error
(`ErrLeadershipLost` or a forwarding error) and can retry safely.

**Raft guarantees the cluster is always consistent.** A caller that retries
on error may send the same write twice — the cluster will apply it twice
unless the SQL is idempotent. Use retry-safe SQL patterns:

```sql
-- Safe to retry: duplicate key is a no-op
INSERT OR REPLACE INTO sessions (id, data, ts) VALUES (?, ?, ?)

-- Safe to retry: conflict is silently ignored
INSERT INTO events (id, payload) VALUES (?, ?)
ON CONFLICT (id) DO NOTHING
```

This is the standard recommendation for all distributed databases that
use Raft (etcd, CockroachDB, rqlite, Consul) — push idempotency into the
data model rather than building a distributed deduplication layer.

### Leadership transfer

`node.TransferLeadership()` hands leadership to the voter with the most of
the log, and `node.TransferLeadershipTo(id)` to a named one. Each returns
once this node has stepped down, and fails after about the election timeout
if no voter answers. While a transfer runs, writes on the leader are
refused with an error that matches `mraft.ErrNotLeader`, whether made on
the leader or forwarded to it: the write was not made, and can be retried
once there is a leader. Calls only the leader can serve
(`TransferLeadership`, `AddVoter`, `RemoveServer`) fail with the same
`ErrNotLeader` on any other node.

`node.Shutdown()` on a leader transfers first, so the cluster has a new
leader at once instead of after an election timeout with none. Raft's own
choice of target takes no account of whether that voter is alive, so if it
fails, `Shutdown` asks each other voter by name. The whole handover is
bounded by three election timeouts (1.5 s with the default); when that is
spent or no voter takes over, it logs a warning and stops anyway. A
single-voter cluster has nobody to hand over to and skips it silently.
`NodeConfig.DisableShutdownHandover` skips it always, so that `Shutdown`
looks like a crash to the other nodes — useful for rehearsing one.

### Membership changes

A node that joins a running cluster, to grow it or to replace a lost
member, starts with `NodeConfig.Join` set. It then waits, holding no
configuration and starting no election, until the leader adds it.
Without `Join`, a node with an empty `DataDir` bootstraps a cluster of its
own from `Peers`: it writes a first configuration at index 1, term 1, which
is the same index and term as the running cluster's first entry, so the
leader never sends its own and Raft's log matching does not hold there.
`Join` is ignored once the node has state, so it can stay set across
restarts. Give a replacement a new node ID, never the lost one's.

`Peers` is not read in join mode and may be left out: the node takes its
membership from the leader that adds it. Until then it is idle — no data,
no votes, writes refused — and logs that at `Warn` on startup, because a
node left in join mode by mistake looks no different from one waiting.

Three things to get right when membership changes:

- **Every existing node needs the joiner's forward address.**
  `ForwardPeers` is read once, at startup, so a node that was already
  running has no entry for a node added later. As soon as the new node
  becomes leader — which any handover, including a routine `Shutdown` of
  the old leader, can bring about — writes on such a node fail with
  `ErrNotLeader` ("leader is node-4, and this node has no forward address
  for it"). After `AddVoter`, call `node.SetForwardPeer("node-4",
  "10.0.0.4:7001")` on every running node; it takes effect on the next
  write. Also add the entry to each node's `ForwardPeers` configuration,
  so it survives a restart (configuration plus a restart alone works too).
- **Remove a dead member before adding its replacement.** Adding first
  grows the cluster and raises the quorum while the dead node still counts:
  three voters with one dead need 2 of 3, but add a fourth and they need
  3 of 4, with only three alive — one more failure, or a joiner slow to
  catch up, and the cluster cannot commit. `RemoveServer` first, then
  `AddVoter`.
- **Pair `RemoveServer` with `RemoveForwardPeer`** on every remaining
  node, so none keeps an address for a node that has left.

`memdb serve` does not expose any of this: it has no join mode and no way
to call `AddVoter`, `RemoveServer`, or `SetForwardPeer`. Membership changes
are a library feature, for applications that embed `replication/raft`; a
`memdb serve` cluster keeps the membership it was bootstrapped with.

```go
// On the new node: start it in join mode
node, err := mraft.NewNode(adapter, mraft.NodeConfig{
    NodeID:   "node-4",
    BindAddr: "10.0.0.4:7000",
    Join:     true,
    ForwardAddr:  "10.0.0.4:7001",
    ForwardPeers: fwdPeers, // every node's forward address, including this node's
    // ...
})

// Remove a dead node first (call on the leader), and forget its forward
// address (call on every remaining node)
if err := node.RemoveServer("node-2", 10*time.Second); err != nil {
    log.Fatal(err)
}
node.RemoveForwardPeer("node-2")

// Then add the new node (call on the leader) ...
if err := node.AddVoter("node-4", "10.0.0.4:7000", 10*time.Second); err != nil {
    log.Fatal(err)
}
// ... and tell every node already running where it takes forwarded writes
if err := node.SetForwardPeer("node-4", "10.0.0.4:7001"); err != nil {
    log.Fatal(err)
}

// Check leadership and stats
log.Printf("leader: %v  addr: %s", node.IsLeader(), node.LeaderAddr())
log.Printf("stats: %v", node.Stats())
```

### Backup and restore of a running cluster

`node.Snapshot(w)` takes a Raft snapshot on this node and writes it to `w`:
the state machine as of the last entry the node applied, as the DB's
`Serialize` produced it. It works on any voter, so a backup can come from a
follower while the cluster keeps writing; Raft keeps the snapshot as one of
its own, so it also compacts that node's log. The snapshot store checks the
snapshot's checksum as it opens it. A node that has applied nothing returns
`raft.ErrNothingToSnapshot`.

`node.Restore(r, timeout)` loads such a snapshot on the leader and replicates
it: every voter's state becomes the snapshot's, replacing whatever the cluster
held, and the cluster carries on from it. It keeps the cluster's current
membership, so a new cluster can load an old one's backup. Called elsewhere it
fails with `raft.ErrNotLeader`.

```go
// On any node, while the cluster runs
var buf bytes.Buffer
info, err := node.Snapshot(&buf) // info: Index, Term, Size
if err != nil {
    log.Fatal(err)
}

// Later, on the leader of a cluster that should hold it
if err := leader.Restore(bytes.NewReader(buf.Bytes()), 10*time.Second); err != nil {
    log.Fatal(err)
}
```

### Shutdown

```go
if err := node.Shutdown(); err != nil {
    log.Printf("raft shutdown: %v", err)
}
```

### Example: 3-node cluster + PG wire

[`examples/cluster`](examples/cluster) brings up three Raft nodes in a
single process, each serving the PostgreSQL wire protocol on its own
port. Connect any standard PG client to any node — writes are
forwarded to the leader, replicated under consensus, and applied on
every node before the response returns. Self-generates a TLS cert at
startup so there's no setup.

```bash
go run ./examples/cluster
psql -h 127.0.0.1 -p 5433 -U memdb -d memdb -c 'CREATE TABLE kv(k TEXT, v TEXT)'
psql -h 127.0.0.1 -p 5434 -U memdb -d memdb -c "INSERT INTO kv VALUES ('a','1')"
psql -h 127.0.0.1 -p 5435 -U memdb -d memdb -c 'SELECT * FROM kv'
```

### Replication Testing

The `replication/raft` package ships with an extensive end-to-end integrity
suite (`replication_integrity_test.go`) that brings up a real three-node
cluster on loopback ports for every test. Each test asserts byte-level
equality of every node's FSM log — the same property Raft guarantees on
paper — so any corruption, duplication, or reordering in the wire, log
store, or FSM path is caught immediately.

| Test | What it verifies |
|---|---|
| `TestReplication_AllNodesConverge` | Every committed entry is applied on every node in the same order |
| `TestReplication_WriteThroughFollower` | Follower-submitted writes are forwarded and preserve global log order |
| `TestReplication_ConcurrentWriters` | 8 goroutines × 25 writes produce identical FSM state on every node with no duplicates or drops |
| `TestReplication_LeaderRestart` | Cluster re-elects and keeps replicating after the leader is shut down |
| `TestReplication_HighVolume_NoCorruption` | 500-entry soak with 6 argument types exercising every binary-codec scalar |
| `TestReplication_Snapshot_RestoresCleanly` | 10 000 entries force multiple snapshot cycles without divergence |
| `TestReplication_NotLeader_Returned` | Writes fail cleanly with `ErrNotLeader` when forwarding is unavailable |
| `TestReplication_StateAPIs` | `Stats`, `IsLeader`, `LeaderAddr` remain safe and consistent |
| `TestReplication_Shutdown_Ordering` | Reverse-order cluster shutdown is idempotent and does not deadlock |
| `TestReplication_ForwardingReconnect` | Follower's forwarding pool recovers across a leadership change |
| `TestReplication_AtomicCommit` | Post-`Exec` convergence window is bounded and logged |

Run them with the race detector:

```bash
make test-replication-integrity   # full suite (~10 s with -race)
make test-replication-soak        # high-volume soak + 10k-entry snapshot
```

---

## Server Mode (PostgreSQL Wire Protocol)

Run memdb as a standalone server that any PostgreSQL client can connect to:

```go
import "github.com/voicetel/memdb/server"

// Recommended: SCRAM-SHA-256, what modern PG drivers prefer.
srv := server.New(db, server.Config{
	ListenAddr: "127.0.0.1:5433",
	TLSConfig:  tlsCfg,
	Auth:       server.NewScramAuth("memdb", os.Getenv("MEMDB_PASSWORD")),
})

// Cleartext fallback for older clients (still constant-time compared).
// srv := server.New(db, server.Config{
//     Auth: server.BasicAuth{Username: "memdb", Password: os.Getenv("MEMDB_PASSWORD")},
// })

srv.ListenAndServe()
```

Connect with any standard client:

```bash
psql -h 127.0.0.1 -p 5433 -U memdb
```

```python
import psycopg2
conn = psycopg2.connect(host="127.0.0.1", port=5433, user="memdb", password="...")
```

```javascript
const { Pool } = require('pg')
const pool = new Pool({ host: '127.0.0.1', port: 5433, user: 'memdb' })
```

For same-host multi-process access with minimal overhead, use a Unix domain socket:

```go
srv := server.New(db, server.Config{
	ListenAddr: "unix:///var/run/memdb/memdb.sock",
})
```

`Config.Logger` accepts a `*slog.Logger` for structured logging from the server, including panics recovered from connection handlers (logged at `ERROR` level).

`BasicAuth` uses constant-time comparison (`crypto/subtle.ConstantTimeCompare`) to prevent timing attacks.

`NewScramAuth` implements SCRAM-SHA-256 (RFC 5802) — what psql ≥ 10 and pgx prefer. PBKDF2 runs once at construction; per-connection auth then only does HMAC-SHA-256 + SHA-256, which are microsecond-scale. The plaintext password is never retained, only the SCRAM-derived `StoredKey` and `ServerKey`.

From the CLI:

```bash
# SCRAM (recommended)
memdb serve --auth-user alice --auth-method scram \
            --auth-password "$(cat /etc/memdb/password)"

# Or pass the password via env so it does not appear in `ps` output
MEMDB_AUTH_PASSWORD=hunter2 memdb serve --auth-user alice --auth-method scram

# Cleartext (only over TLS, please)
memdb serve --auth-user alice --auth-method cleartext --auth-password ...
```

### Shutdown

`Stop` closes the listener and then **terminates every live client
connection**, returning once all handler goroutines have exited.
`ListenAndServe` returns `nil` on the way out. `Stop` is idempotent and safe
to call concurrently — every caller blocks until the handlers have drained.

```go
stopped := make(chan struct{})
go func() {
	<-ctx.Done()   // or a SIGTERM channel
	srv.Stop()     // refuses new connections, terminates existing sessions
	close(stopped)
}()

if err := srv.ListenAndServe(); err != nil {
	log.Fatalf("memdb server: %v", err)
}

// ListenAndServe returns as soon as the listener is closed, which can be
// before the last handler has unwound — wait on Stop, not on
// ListenAndServe, if you are about to tear the DB down underneath them.
<-stopped

if err := db.Close(); err != nil {   // Close flushes to the backend
	log.Printf("close: %v", err)
}
```

This matches `pg_ctl stop -m fast`: sessions the server owns are terminated,
not waited on. Only the listener-level courtesy is kept — connections that
arrive after `Stop` are refused rather than served.

> **Why not wait for clients to disconnect?** Handlers sit in a read with an
> idle timeout of 5 minutes. If `Stop` waited for the client to hang up, a
> single connected-but-idle session could hold shutdown open for that full
> window — long enough that an embedding daemon under `systemd`'s
> `TimeoutStopSec` gets `SIGKILL`ed on every restart. A client whose session
> is terminated mid-query sees its connection close rather than a completed
> response; treat a truncated reply during shutdown the way you would treat
> one from a real PostgreSQL fast shutdown, and retry on reconnect.

Durability is not tied to the connection lifecycle: rows committed before
`Stop` are in the in-memory DB regardless of how their session ended. Call
`db.Flush(ctx)` or `db.Close()` **after** `Stop` returns to get them to the
backend; `memdb serve` waits on `Stop` after `ListenAndServe` returns and
then flushes via a deferred `db.Close()`.

### Protocol compatibility

The server implements the PostgreSQL Simple Query protocol **and** the Extended Query protocol (Parse / Bind / Describe / Execute / Sync / Close / Flush). Parameterised queries with `$1`-style placeholders, server-side prepared statements, and binary result-format codes for the basic scalar types are all supported, so `pgx` (default `QueryExecModeCacheStatement` with binary format), `lib/pq` (extended query, prepared statements), and any ORM that builds on `database/sql` work without configuration.

| Statement | Supported |
|---|---|
| `SELECT` / `WITH` / `EXPLAIN` | ✅ |
| `INSERT` / `UPDATE` / `DELETE` | ✅ |
| `CREATE TABLE` / `CREATE INDEX` / `DROP` | ✅ |
| `BEGIN` / `COMMIT` / `ROLLBACK` | ✅ via the underlying SQLite connection |
| `PRAGMA` | ✅ |
| Parameterised queries (`$1`, `$2`, ...) | ✅ extended query |
| Server-side prepared statements | ✅ extended query |
| Binary result format (int4 / int8 / float4 / float8 / bool / bytea) | ✅ |
| `bytea` text I/O (hex `\x…` in, hex out; legacy escape format in) | ✅ |

**Startup parameters.** After authentication the server advertises the
standard `ParameterStatus` set (`server_version 16.0`,
`standard_conforming_strings on`, `client_encoding`/`server_encoding UTF8`,
…). This is load-bearing for libpq clients: a server version ≥ 9.0 makes
`PQescapeByteaConn` emit hex-format bytea literals, and
`standard_conforming_strings on` stops libpq doubling backslashes — both
required for binary payloads and backslash-containing strings to be stored
byte-exactly by SQLite.

**bytea handling.** BLOB result cells are sent in PostgreSQL's hex output
format (`\x…`) on the text protocol and raw on the binary protocol.
Extended-query parameters declared `bytea` (OID 17) are decoded from hex or
legacy-escape text input to raw bytes before binding. Hex-format string
literals in simple-query SQL (what libpq emits) are stored as text verbatim
and returned verbatim — libpq clients decode them transparently via
`PQunescapeBytea`, so bytea round-trips exactly through e.g. OpenSIPS
`db_postgres` without server-side SQL rewriting.

**Affected-row counts.** Command tags report the real SQLite rows-affected
count (`INSERT 0 1`, `UPDATE 3`, `DELETE 1`) in standalone **and** Raft
mode — in a cluster the count travels from the leader's FSM apply back
through the consensus (or write-forwarding) response. Clusters wired with
the legacy `OnExec` hook report 0; wire `OnExecResult` (see the replication
section).

**Administrator schema-browsing commands are not supported.** When an
operator connects with `psql` and types `\d tablename`, psql internally
generates a sequence of `pg_catalog` queries that contain PostgreSQL-specific
syntax (`OPERATOR(pg_catalog.~)`, `::regtype::text` casts) that SQLite cannot
parse. These are issued by the `psql` client itself, not by application code,
and the server returns an error for them.

**For administrator introspection use `memdb-cli` instead:**

```bash
# Inspect the snapshot file directly (works while the server is
# running — the snapshot is replaced atomically via rename, so the
# inode opened by memdb-cli is a stable point-in-time view; data may
# lag the live in-memory state by up to one flush interval).
memdb-cli -file /var/lib/myapp/data.db -c ".tables"
memdb-cli -file /var/lib/myapp/data.db -c ".schema users"
memdb-cli -file /var/lib/myapp/data.db                # interactive REPL

# Query live (up-to-the-second) data via the wire protocol
psql -h 127.0.0.1 -p 5433 -U memdb -c "SELECT * FROM users LIMIT 10"
psql -h 127.0.0.1 -p 5433 -U memdb -c "SELECT name FROM sqlite_master WHERE type='table'"
```

`memdb-cli` is read-only — INSERT/UPDATE/DELETE/CREATE/DROP are
rejected with a clear "inspection only" message. To write, use psql
against the running server.

`SELECT name FROM sqlite_master WHERE type='table'` is the portable
alternative to `\dt` and works correctly through the memdb server because it
is plain SQL, not a psql client command.

> **Caveats on the wire layer:** channel-binding (`SCRAM-SHA-256-PLUS`),
> `LISTEN`/`NOTIFY`, `COPY`, and binary parameter format are not implemented —
> the server accepts only text-format parameters in `Bind`. Result rows come
> back in whatever format the client requested (text or binary) for the
> common scalar types; everything else falls through to text. Drivers that
> assume binary format for an exotic type may need their text-format mode
> enabled (`pgx.QueryExecModeExec`, lib/pq's default).

### Example: REST + PG-wire over one DB

[`examples/restapi`](examples/restapi) is a self-contained demo of the
library shape memdb is designed for: a single Go process embeds the
database (no out-of-process server, no extra hop) and exposes the same
data over **both** an HTTP/JSON CRUD API and the PostgreSQL wire protocol.
A row written via `curl -X POST /todos` is immediately visible to
`psql ... SELECT *`, and vice versa. The point is to show that
embedding doesn't have to mean giving up the Postgres tooling ecosystem
(psql, pgx, lib/pq, BI tools) for ad-hoc operator queries.

```bash
go run ./examples/restapi -file /tmp/todos.db

# REST
curl -X POST localhost:8080/todos -d '{"title":"buy milk"}'

# Same data via psql
psql -h 127.0.0.1 -p 5433 -U memdb -d memdb -c 'SELECT * FROM todos'
```

See [`examples/restapi/README.md`](examples/restapi/README.md) for the
full walkthrough including pgx and lib/pq usage.

---

## Profiling (pprof)

memdb ships with a small `profiling` package that wraps `net/http/pprof` and
provides helpers for capturing CPU, heap, mutex, and block profiles from
inside tests or benchmarks.

### HTTP endpoint from the CLI

The `serve` sub-command exposes all standard pprof endpoints when started
with the `--pprof` flag:

```bash
memdb serve \
  --file /var/lib/myapp/data.db \
  --addr 127.0.0.1:5433 \
  --pprof 127.0.0.1:6060 \
  --pprof-mutex-fraction 100 \
  --pprof-block-rate 10000
```

Then point `go tool pprof` at the server:

```bash
go tool pprof -http=: http://127.0.0.1:6060/debug/pprof/heap
go tool pprof -http=: http://127.0.0.1:6060/debug/pprof/profile?seconds=30
go tool pprof -http=: http://127.0.0.1:6060/debug/pprof/mutex
go tool pprof -http=: http://127.0.0.1:6060/debug/pprof/block
```

The listener defaults to **loopback only** — pprof exposes full heap contents
and should never be bound to a public address without an explicit threat
model.

### Programmatic use

```go
import "github.com/voicetel/memdb/profiling"

srv, err := profiling.StartServer(profiling.Config{
    Addr:                 "127.0.0.1:6060",
    MutexProfileFraction: 100,   // sample ~1% of mutex contention
    BlockProfileRate:     10000, // 10 µs blocking threshold
})
if err != nil { log.Fatal(err) }
defer srv.Close()
```

`profiling.CaptureCPUProfile`, `profiling.CaptureHeapProfile`, and
`profiling.CaptureNamedProfile` write profiles to disk for the duration of a
single function call — intended for use in integration tests and long-running
benchmarks.

### Capture targets

A set of `make` targets runs representative workloads and writes profiles to
`./coverage/pprof/`:

```bash
make pprof              # run all pprof-capturing scenarios in package memdb
make pprof-writes       # single-writer INSERT workload
make pprof-reads        # concurrent read workload (replica pool)
make pprof-mixed        # mixed read/write workload (2 ms and default refresh)
make pprof-flush        # flush path at 50 000 rows (bare; compressed and
                        # encrypted variants run via the full pprof target)
make pprof-wal          # DurabilityWAL writes
make pprof-server       # PostgreSQL wire-protocol server scenarios
make pprof-raft         # Raft Apply on a 3-node cluster
make bench-pprof        # benchmarks with -cpuprofile / -memprofile / -mutex / -block
make pprof-view PROF=./coverage/pprof/pprof_writes.cpu.prof
```

The underlying tests live in `memdb_pprof_test.go`, `server/server_pprof_test.go`,
and `replication/raft/raft_pprof_test.go`, all gated behind the `MEMDB_PPROF=1`
environment variable so the default `go test ./...` run never writes profile
artefacts. Coverage includes Raft FSM Apply, writer-pool contention (mutex +
block), WAL cold-start replay, compressed and encrypted flush paths, TLS
handshake cost, and a Postgres-wire allocations diff.

---

## CLI

Build and install the CLI with `make install`, then:

```bash
# Start the PostgreSQL wire-protocol server
memdb serve --file /var/lib/myapp/data.db --addr 127.0.0.1:5433 --flush 30s

# Standalone with explicit durability (default: wal). none|wal|sync.
memdb serve --file /var/lib/myapp/data.db --durability sync

# Start the server with pprof on loopback (:6060)
memdb serve --file /var/lib/myapp/data.db --pprof 127.0.0.1:6060

# Force a snapshot flush to disk
memdb snapshot --file /var/lib/myapp/data.db

# Restore a snapshot file to a new location
memdb restore --from /var/lib/myapp/data.db --to /var/lib/myapp/data-copy.db
```

### Clustered serve (Raft replication)

Pass `-raft-node-id` to enable replication; the remaining `-raft-*` flags
configure cluster membership and inter-node mutual TLS. Each node runs the
same binary with its own identity. Cluster size must be odd (1, 3, 5, 7) —
even sizes are rejected at first bootstrap.

```bash
# Three-node cluster — run this on node-1, vary -raft-node-id and -raft-bind on the others.
memdb serve \
  --file /var/lib/memdb/data.db --addr 0.0.0.0:5433 \
  --raft-node-id node-1 \
  --raft-bind 10.0.0.1:7000 --raft-forward-bind 10.0.0.1:7001 \
  --raft-peers 'node-1=10.0.0.1:7000,node-2=10.0.0.2:7000,node-3=10.0.0.3:7000' \
  --raft-forward-peers 'node-1=10.0.0.1:7001,node-2=10.0.0.2:7001,node-3=10.0.0.3:7001' \
  --raft-data-dir /var/lib/memdb/raft \
  --raft-tls-cert /etc/memdb/tls/cert.pem \
  --raft-tls-key  /etc/memdb/tls/key.pem \
  --raft-tls-ca   /etc/memdb/tls/ca.pem
```

When `-raft-node-id` is set, `-durability` defaults to `none` because Raft's
log is already the durability layer — keeping memdb's WAL on top would be a
redundant per-write fsync. Override with `--durability wal` to opt in.

Followers transparently forward writes to the leader over the
`-raft-forward-bind` port; clients can connect to any node.
`-raft-forward-pool-size` sets how many idle connections to the leader a
node keeps warm for that (default 8; it requires `-raft-forward-peers`) —
raise it toward the node's usual number of concurrent writes, since a
forward that finds no idle connection pays for a TLS handshake. Outbound
inter-node TLS dials reuse session tickets, so handshakes after a leader
change or idle drop are 1-RTT PSK rather than full asymmetric.

The cluster's membership is fixed at bootstrap: `memdb serve` has no join
mode and no way to add or remove a node (see
[Membership changes](#membership-changes), a library feature).

Each sub-command accepts `-h` for flag details:

```bash
memdb serve -h
memdb snapshot -h
memdb restore -h
```

### `memdb-cli` — inspection and live client

`memdb-cli` is a sqlite3 / psql hybrid that operates in either of two
mutually exclusive modes:

- **Snapshot mode (`-file PATH`)** — opens a snapshot file directly,
  unwraps the `MDBK` envelope, opens the payload with
  `mode=ro&immutable=1`, and presents a sqlite3-style REPL. Read-only:
  any `INSERT`/`UPDATE`/`DELETE`/`CREATE`/`DROP` is rejected with a clear
  "inspection only" message. Works whether the daemon is running or
  not — the daemon writes via atomic rename, so the inode the CLI
  opens is a stable point-in-time view (data may lag the live state
  by up to one flush interval).
- **Wire mode (`-addr HOST:PORT`)** — connects to a running `memdb
  serve` over the PostgreSQL wire protocol via `lib/pq`. Behaves like
  a small `psql`: full read+write access (subject to server auth),
  point-in-time-correct, with the same REPL/history/completion as
  snapshot mode.

```bash
# Snapshot (read-only) — works whether the server is running or not
memdb-cli -file /var/lib/myapp/data.db -c ".tables"
memdb-cli -file /var/lib/myapp/data.db -c "SELECT COUNT(*) FROM sessions"
memdb-cli -file /var/lib/myapp/data.db                # interactive REPL

# Wire (read+write) — connect to a live server
memdb-cli -addr 127.0.0.1:5433 -user memdb -c "SELECT * FROM sessions LIMIT 10"
memdb-cli -addr 127.0.0.1:5433 -user memdb           # interactive REPL
echo "INSERT INTO sessions(...) VALUES(...);" | memdb-cli -addr 127.0.0.1:5433 -user memdb

# Auth — password also reads the MEMDB_PASSWORD env var (avoids ps leak)
MEMDB_PASSWORD=secret memdb-cli -addr 127.0.0.1:5433 -user memdb

# TLS — required, with optional skip-verify for self-signed
memdb-cli -addr edge.internal:5433 -tls -user memdb
memdb-cli -addr edge.internal:5433 -tls -tls-skip-verify -user memdb
```

The interactive REPL supports:

- Line editing, history (up/down arrows, ctrl-r reverse search),
  persistent at `$XDG_STATE_HOME/memdb-cli/history` (override with
  `-history PATH`, disable with `-no-history`).
- Tab completion: meta-commands, table names after
  `FROM`/`JOIN`/`INTO`/`UPDATE`/`.schema`/`.indexes`, and SQL keywords.
- sqlite3-style meta-commands: `.help`, `.tables`, `.schema [name]`,
  `.indexes [table]`, `.databases`, `.mode column|list|line|csv`,
  `.separator STR`, `.headers on|off`, `.timer on|off`, `.echo on|off`,
  `.show`, `.read FILE`, `.quit` / `.exit`.
- Output modes: `column` (buffered, fixed-width), `list` (streaming,
  `|` separated), `line` (one column per line), `csv` (RFC 4180).

Use `psql` against the wire port if you prefer it — `memdb-cli`
wire mode is a convenience for users who already have `memdb-cli`
installed for snapshot inspection.

See the [Snapshot integrity](#snapshot-integrity) section for a full
explanation of the `MDBK` envelope format.

### Makefile reference

```bash
make help               # list all targets

# Build
make build              # memdb binary → ./build/memdb
make build-prod         # optimised production binary (stripped)
make build-all          # all platforms (linux/darwin × amd64/arm64)

# Test
make test               # run all tests
make test-race          # run all tests with race detector
make test-coverage      # generate HTML coverage report → ./coverage/coverage.html
make test-ci            # vet + lint + race + coverage threshold (CI pipeline)
make test-smoke         # quick open/write/flush/restore sanity check
make test-specific TEST=TestFlushAndRestore  # run one test

# Replication integrity & profiling
make test-replication-integrity  # 3-node end-to-end Raft convergence/failover
make test-replication-soak       # high-volume soak + 10k-entry snapshot
make test-profiling              # profiling package unit tests

# Benchmarks
make bench              # all benchmarks, 5 s each
make bench-compare      # memdb vs file SQLite comparison
make bench-concurrency  # concurrent reads at -cpu=1,4,8
make bench-pprof        # benchmarks with CPU/mem/mutex/block pprof capture

# Profiling — see the Profiling (pprof) section above for the full list
# of per-scenario capture targets (pprof-writes / pprof-reads /
# pprof-mixed / pprof-flush / pprof-wal) and the pprof-view entry point.
make pprof              # capture all pprof scenarios → ./coverage/pprof
make pprof-view PROF=<file>  # open a profile in the pprof web UI

# Code quality
make check              # fmt-check + vet + lint
make lint               # golangci-lint
make fmt                # gofmt all files
make security           # gosec scan

# Release
make release            # clean → check → test → build-all → tarballs
make tag VERSION_TAG=v1.2.0
```

---

## Compatibility

### Go

| Version | Status |
|---|---|
| 1.25 | Minimum (required by dependency graph) |
| 1.25+ | Fully supported |

The floor moved from 1.24 to 1.25 when `klauspost/compress` v1.20.0 raised its
own `go` directive to 1.25 — `go.mod` declares `go 1.25` and the module will
not build against an older language version.

### Operating Systems

| OS | Status |
|---|---|
| Linux (glibc) | ✅ |
| Linux (musl/Alpine) | ✅ — needs `gcc musl-dev` |
| macOS | ✅ |
| Windows | ✅ — needs MinGW-w64 |
| FreeBSD | ✅ |
| WASM / wasip1 | ❌ — CGo and `mattn/go-sqlite3` are not available on `wasip1` |

### Architectures

`amd64`, `arm64`, `arm/v7`, `386` — all fully supported. `riscv64`, `s390x`, `ppc64` build but have limited CI coverage.

### Cross-Compilation

CGo requires a cross C toolchain that matches the target OS/arch. The
recommended approach for CI is Docker with `tonistiigi/xx`, which installs
the correct cross toolchain automatically:

```dockerfile
FROM --platform=$BUILDPLATFORM golang:1.25 AS builder
COPY --from=tonistiigi/xx / /
ARG TARGETPLATFORM
RUN xx-apt install -y gcc libc6-dev
RUN CGO_ENABLED=1 xx-go build -o /app ./...
```

For local development across architectures, native builds on the target host
are simplest. `make build-all` already covers the four most common targets
(linux/amd64, linux/arm64, darwin/amd64, darwin/arm64) and expects the
matching C toolchain to be available on the build host.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                          Caller                               │
│                 Exec / Query / Begin / WithTx                 │
└───────┬──────────────────────────────┬────────────────────────┘
        │ writes (hook set)            │ reads (ReadPoolSize > 0)
        ▼                              ▼
  ┌─────────────────┐        ┌──────────────────────────────────┐
  │ OnExecResult()  │        │        replicaPool (×N)          │
  │ node.ExecResult │        │  channel-based exclusive checkout│
  └─────┬───────────┘        │  per-replica stmt cache          │
        │                    │  sqlite3_serialize/deserialize   │
        │ IsLeader?          │  N independent :memory: DBs      │
        │                    │  refreshed every 50 ms (default) │
        │                    └──────────────────────────────────┘
        ├─ Yes ──────────────────────────────────────┐
        │                                            │
        │  No: dial leader ForwardAddr (TLS)         │
        │  → ForwardRequest{SQL, Args}               │
        │  ← ForwardResponse{Err, RowsAffected}      │
        │                                            │
        └────────────────────────────────────────────┤
                                                     ▼
                                           hraft.Apply (consensus)
                                                     │
                                    quorum of nodes commit
                                                     │
                                           FSM.Apply on ALL nodes
                                                     │
                                                     ▼
                                    ┌────────────────────────────┐
                                    │   Writer (×1) per node     │
                                    │   SQLite :memory:          │
                                    │   ExecDirectResult (no     │
                                    │   replication hook)        │
                                    └──────────┬─────────────────┘
                                               │
                           ┌───────────────────┤
                           │                   │
                    OnChange hook        DurabilityWAL path
                    (UPDATE/INSERT/      ┌─────────────┐
                     DELETE)            │  WAL Writer │ fsync/write
                                        └──────┬──────┘
                                               │
                                    Periodic snapshot (Backup API)
                                               │
                                        ┌──────▼──────┐
                                        │   Backend   │
                                        │ Local / Enc │
                                        │ / Compr /   │
                                        │ Custom      │
                                        └─────────────┘

┌─────────────────────┐   ┌────────────────────────────────────┐
│  server/            │   │  replication/raft/                 │
│  Postgres wire      │   │  Node — Raft consensus over TLS    │
│  Unix socket        │   │  BindAddr: Raft RPCs               │
└─────────────────────┘   │  ForwardAddr: write forwarding RPC │
                          └────────────────────────────────────┘
```

---

## Benchmarks

> **For the current v1.10.0 report see [BENCHMARKS.md](./BENCHMARKS.md).**
> It contains the full throughput table (core DB + Postgres wire server),
> the `ReplicaRefreshInterval` parameter sweep, the side-by-side vs
> file-SQLite comparison, and a section-by-section pprof analysis of
> where the remaining CPU is spent. Its headline tables are a fresh
> v1.10.0 capture; the microbenchmarks reproduced below are the v1.8.0
> capture and remain representative for the paths v1.9.x/v1.10.0 did not
> touch. Re-run locally with `make bench`, `make pprof`, and
> `make pprof-server`.

The section below is a short summary of the most frequently-cited
microbenchmarks for quick reference.

Benchmarks run on a 12th Gen Intel Core i7-1280P (20 threads), Linux, Go 1.24,
`github.com/mattn/go-sqlite3`. All file-SQLite numbers use WAL journal mode and
`cache_size=-64000` (64 MB), identical to memdb's in-memory configuration. Run
with `-benchtime=5s -benchmem`. Numbers below are from a fresh v1.8.0
reference run — see [BENCHMARKS.md](./BENCHMARKS.md) for the full table
and the raw `coverage/bench.txt` output.

### Single-goroutine throughput vs file SQLite

| Operation | memdb | memdb + WAL | file/sync=off | file/sync=full | vs file/off |
|---|---|---|---|---|---|
| INSERT | **2,451 ns** | 3,144 ns | 7,338 ns | 7,480 ns | **2.99× faster** |
| UPDATE | **1,356 ns** | — | 4,119 ns | 4,153 ns | **3.04× faster** |
| QueryRow | **2,078 ns** | — | 4,357 ns | 4,395 ns | **2.10× faster** |
| RangeScan (100 rows) | **34,548 ns** | — | 39,114 ns | 38,179 ns | **1.13× faster** |
| BatchInsert (50 rows/tx) | **164,347 ns** | — | 172,379 ns | 171,021 ns | **1.05× faster** |

memdb's advantage is proportional to how much time each operation spends in I/O vs pure SQL
work. Single-row writes spend most of their time flushing pages through the OS VFS stack —
memdb skips all of that, giving a **2.1–3.0× edge**. Point reads see a smaller gain because
both backends serve hot pages from RAM; the difference is the VFS abstraction cost alone.
For bulk operations and range scans the bottleneck shifts to SQLite's B-tree and cursor
machinery, which is identical for both backends, so the gap narrows to **~5–13%**.

`memdb + WAL` appends a binary-encoded entry and calls `fsync` after every `Exec`. The
WAL hot path uses a hand-rolled binary wire format (defined in package `replication`
as `EncodeEntry` / `DecodeEntry`, shared with the Raft FSM) in place of `encoding/gob`,
which previously accounted for ~25% of total CPU under `DurabilityWAL` in pprof traces.
A zero-alloc optimisation pre-reserves the 4-byte length prefix in the pool buffer,
eliminating a `make+copy` per write. `BenchmarkWAL_Append` measures **~568 ns/op,
0 B/op, 0 allocs/op** (down from 2,809 ns/op, 1,602 B/op, 20 allocs/op pre-binary-codec).
End-to-end WAL-durability insert throughput in `TestPProf_Writes_WAL` reaches ~364k
writes/s (v1.10.0 capture). Even with the per-write `fsync` included, `DurabilityWAL` (3,144 ns/op) remains
**2.33× faster than `file/sync=off`** (7,338 ns/op) on INSERT — you get near-zero data
loss durability while still beating an unprotected file database.

The `synchronous` pragma barely matters on fast NVMe storage (`off` vs `full` is only 5%).
On spinning disk or network-attached storage the gap would be many milliseconds per commit,
making memdb's advantage even larger in practice.

### Concurrent read throughput (`-cpu=1,4,8`)

By default memdb pins all operations to a single connection. When `ReadPoolSize > 0`, `Query`
and `QueryRow` are served from a channel-based pool of N independent in-memory replica
databases, each refreshed via `sqlite3_serialize`/`sqlite3_deserialize` on a background
ticker (`ReplicaRefreshInterval`, default **50 ms** — see the pprof-derived guidance in the
`Config.ReplicaRefreshInterval` field doc; values below 5 ms emit a warning at Open time).
Each replica is checked out exclusively for the duration of a query — `refresh()` blocks
until all checked-out replicas are returned before calling `sqlite3_deserialize`,
eliminating the open-cursor race. Reads may be at most one interval stale; writes and
transactions always use the writer connection.

From `BenchmarkCompare_ConcurrentRead` at parallelism=4:

| Backend | ns/op | vs `memdb/pool` |
|---|---:|---:|
| **memdb + ReadPoolSize=4** | **1,821** | **1.00×** |
| file SQLite (sync=off, WAL) | 2,488 | 1.37× |
| file SQLite (sync=normal, WAL) | 2,468 | 1.36× |
| file SQLite (sync=full, WAL) | 2,511 | 1.38× |
| memdb (default, 1 connection) | 3,887 | 2.13× |

Without the pool, memdb serialises all readers through one connection and degrades under
concurrency while file SQLite fans out across independent connections. With
`ReadPoolSize=4` and the channel-based pool, memdb is **~37% faster than file SQLite at
4 goroutines** (1,821 ns vs 2,488 ns) and **2.13× faster than memdb without the pool**,
while retaining the full ~3× write-speed advantage over file SQLite. At higher goroutine
counts, any goroutine that cannot immediately check out a replica falls back to the writer
connection; raise `ReadPoolSize` to match the goroutine count to recover the throughput.
See the [Tuning](#tuning) section for a closed-form recommender.

### Flush cost vs table size

| Rows | Flush latency | B/op | Allocs |
|---|---|---|---|
| 100 | ~108 µs | ~37 KB | 90 |
| 1,000 | ~172 µs | ~37 KB | 90 |
| 10,000 | ~741 µs | ~37 KB | 90 |

Since v1.6.2 the flush path streams the SQLite snapshot through an incremental SHA-256
hasher and writes the integrity check as a `[payloadLen][sha256]` footer instead of a
buffered header. Memory is now **constant ~37 KB regardless of payload size** (down from
~2.1 MB at 10k rows in v1.6.1) and flush latency scales sub-linearly: 100× more rows
takes ~6.9× longer because the per-flush fixed cost dominates at small sizes. The
default 30 s flush interval is appropriate for most workloads.

### WAL primitives

| Operation | Latency | Allocs |
|---|---|---|
| WAL append (binary encode + fsync) | ~568 ns | 0 |
| WAL replay — 100 entries | ~83 µs | 609 |
| WAL replay — 1,000 entries | ~751 µs | 6,012 |
| WAL replay — 10,000 entries | ~8,912 µs | 60,024 |

WAL append costs ~568 ns including `fsync` on a warm buffer (benchmarked on a 20-thread
x86_64 box; dominated by the `write(2)` + `fsync` syscall pair, not the encoder itself —
see the WAL on-disk format section below for the binary v1 layout), making
`DurabilityWAL` practical for most workloads. Replay is perfectly linear (10× entries
= ~10× time). A 10,000-entry WAL replays in ~9 ms; the prepared-statement cache on the
writer brings end-to-end replay throughput on `TestPProf_WAL_Replay` to ~331k entries/s
(v1.10.0 capture) by reusing one `*sql.Stmt` per distinct SQL string instead of
preparing on every entry.

## WAL on-disk format

The WAL file is a simple append-only sequence of length-prefixed records:

```
[4-byte big-endian length][record body]
```

Each record body is the binary v1 format defined in package `replication`: it
begins with the 4-byte magic `"MDBW"` followed by a 1-byte version tag, then
`uint64 seq`, `int64 timestamp`, a length-prefixed SQL string, and a
length-prefixed tagged argument list. The same codec is used by the Raft FSM
apply path so a single hand-rolled encoder serves both the WAL hot path and
inter-node replication. `encoding/gob` was measured at ~25% of total CPU on
the WAL hot path and ~31% on the FSM apply path before the swap.

Supported argument types: `nil`, all signed integers (widened to `int64` on
decode), all unsigned integers (widened to `uint64`), `float32`/`float64`
(widened to `float64`), `bool`, `string`, `[]byte`, and `time.Time` (stored
as `UnixNano` when the instant fits in an `int64` of nanoseconds, roughly
1677–2262, and otherwise as Unix seconds + nanoseconds under a separate
tag, so the zero `time.Time{}` and far-future dates round-trip exactly;
decoded in UTC). Arguments of any other Go type are
rejected with `memdb.ErrWALUnsupportedArgType` (aliased to
`replication.ErrUnsupportedArgType`) so callers see the failure at `Exec`
time rather than losing the entry silently.

`Replay` tells a torn tail from corruption:

- **Torn tail** — a partial length prefix, a body that runs past the end
  of the file, or a zero-filled tail. This is what an unclean shutdown
  leaves behind; the tail is cut off silently so later appends land right
  after the last valid record.
- **Corruption** — a bad length or an undecodable record with data after
  it. The valid prefix is replayed, and everything from the bad record on
  is first copied to a sidecar file `<wal>.corrupt-<UTC timestamp>` (mode
  0600, fsynced) and then cut from the WAL. `Open` logs this at Error
  level with the sidecar path, offset and byte count, and
  `(*WAL).Quarantine()` reports it. Nothing removes sidecar files; they
  are there for salvage. If the sidecar cannot be written, `Open` fails
  and the WAL is left untouched.
- **Read errors** other than end-of-file are returned as errors and
  nothing is truncated.

### Snapshot integrity

Snapshots are wrapped with a 16-byte header and a 40-byte
footer; the writer streams the SQLite payload through an incremental
`sha256.New()` so memory cost is O(1) regardless of payload size:

```
Offset            Length  Content
     0                4   "MDBK" magic
     4                4   version = 2 (uint32 big-endian)
     8                8   walSeq — highest WAL sequence number the snapshot includes (uint64 big-endian)
    16                ∞   Raw SQLite database bytes
   end-40             8   payloadLen (uint64 big-endian)
   end-32            32   SHA-256 of the raw SQLite payload (the header is not covered)
```

`walSeq` is the checkpoint that lets WAL replay skip entries the snapshot
already holds, which is what makes recovery correct after a crash between
writing a snapshot and truncating the WAL. Version 1 snapshots (v1.6.2 –
v1.16.0: an 8-byte prefix with no `walSeq`) are still read, with a
checkpoint of 0. A version newer than this build understands is refused
with `ErrSnapshotVersion` rather than misparsed.

On restore the reader uses a 40-byte sliding window via
`bufio.Reader.Peek(64 KiB)` and verifies the footer at EOF; a mismatch
returns `ErrSnapshotCorrupt`. Legacy snapshots without the `MDBK`
prefix are accepted with a warning unless the inner backend is
authenticated (see below).

**AEAD backends skip the SHA-256 wrap.** External backends that implement
`memdb.AuthenticatedBackend` with a `true` return advertise that they
already authenticate their payload (e.g. `backends.EncryptedBackend`'s
AES-256-GCM tag). For these the adapter writes only a 16-byte checkpoint
prefix — `"MDBC"`, `version = 1` (uint32 big-endian), `walSeq` (uint64
big-endian) — followed by the raw SQLite bytes, with no footer: the
redundant SHA-256 pass would double the integrity work without adding
security, but the checkpoint is still needed for WAL replay. On restore,
a stream from an authenticated backend that starts with neither magic is
a snapshot written before the prefix existed; it loads without a warning
and with a checkpoint of 0.

> **Downgrade note:** encrypted snapshots written with the `MDBC` prefix
> cannot be read by earlier versions, which expect the stream to begin
> with the SQLite magic.

> **Wire-format break (v1.6.2):** v1.6.1 snapshots use a 40-byte
> *header* (`magic | version | sha256` at offsets 0–40); v1.6.2+ uses
> a prefix + 40-byte footer as above. Flush before upgrading
> across that boundary; v1.6.1 snapshots cannot be read by v1.6.2+ and
> vice versa.

#### Direct access with the sqlite3 CLI

Because snapshot files start with `MDBK` rather than the SQLite magic bytes
(`SQLite format 3\0`), the `sqlite3` command-line tool cannot open them
directly:

```bash
$ sqlite3 /var/lib/myapp/data.db ".tables"
Error: file is not a database
```

To inspect a snapshot, use `memdb-cli` — it transparently unwraps
the MDBK envelope and exposes a sqlite3-style REPL in read-only mode:

```bash
memdb-cli -file /var/lib/myapp/data.db -c ".tables"
memdb-cli -file /var/lib/myapp/data.db -c "SELECT * FROM your_table LIMIT 10"
memdb-cli -file /var/lib/myapp/data.db                # interactive REPL
```

> **Note:** `memdb-cli` enforces read-only access at the SQLite layer
> (`mode=ro&immutable=1`). Writes are rejected with a clear "inspection
> only" message. For live (up-to-the-second) data, connect via the
> PostgreSQL wire protocol instead (`psql -h 127.0.0.1 -p 5433`),
> which always reads the in-memory state rather than the on-disk
> snapshot.

The `memdb restore` subcommand copies a snapshot file to a new location
preserving the wrap. To produce a vanilla SQLite file for archiving or
third-party tooling, pipe the raw payload out of the snapshot via
`memdb.UnwrapSnapshot` from a small Go program — the wrap format is
described in the [Snapshot integrity](#snapshot-integrity) section.

### Lifecycle

| Operation | Latency |
|---|---|
| Open (fresh, no snapshot) | ~82 µs |
| Open + restore (1,000-row snapshot) | ~204 µs |

Open cost covers driver registration, pragma application via the connect hook, and
`InitSchema` execution. Restore adds a full SQLite backup-API round-trip (file → temp →
memory) plus streaming SHA-256 verification of the snapshot payload on top. Since v1.6.2
the verifier uses a 40-byte sliding window over the payload (`bufio.Reader.Peek(64 KiB)`)
instead of buffering the whole snapshot, so restore memory cost is now constant rather
than scaling with snapshot size.

### Reproduce

```bash
# All benchmarks
go test -bench=. -benchtime=5s -benchmem .

# memdb vs file SQLite comparison only
go test -bench='^BenchmarkCompare' -benchtime=5s -benchmem .

# Concurrency curve (vary goroutine count)
go test -bench='^BenchmarkCompare_ConcurrentRead$' -benchtime=5s -cpu=1,4,8 .
```

---

## Comparison

|  | memdb | Raw SQLite `:memory:` | BoltDB | BadgerDB | Redis | rqlite |
|---|---|---|---|---|---|---|
| Full SQL | ✅ | ✅ | ❌ | ❌ | ❌ | ✅ |
| In-process | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ |
| In-memory primary | ✅ | ✅ | ❌ | Partial | ✅ | ❌ |
| WAL durability | ✅ | ❌ | ✅ | ✅ | ✅ AOF | ✅ |
| Atomic snapshots | ✅ | ❌ | ✅ | ✅ | ✅ RDB | ✅ |
| Pluggable backends | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |
| Change notifications | ✅ | ❌ | ❌ | ❌ | ✅ | ❌ |
| Replication | ✅ Raft | ❌ | ❌ | ❌ | ✅ | ✅ Raft |
| Postgres wire | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |

---

## Tuning

The two knobs most directly controlling concurrent-read scaling —
`Config.ReadPoolSize` and `Config.ReplicaRefreshInterval` — trade off read
throughput against memory cost, refresh CPU, and read staleness. The
`memdb/tuning` sub-package turns the v1.5 benchmark sweep (see
[BENCHMARKS.md](./BENCHMARKS.md)) into a closed-form recommender so you do
not have to rediscover the knee of the curve on your own hardware.

### Model

Given your workload characteristics:

```
N         = ReadPoolSize (replicas)
S         = database size in bytes
T         = refresh interval (seconds)
P         = GOMAXPROCS
M_max     = memory budget for replicas (bytes)
tau_max   = staleness tolerance (seconds)
f_write   = expected fraction of refresh ticks that do work
```

The recommender maximises `min(N, P)` subject to:

```
N × S                           ≤ M_max             (memory budget)
f_write × N × S / bw_deserial   ≤ 1 core            (refresh CPU)
T                               ∈ [5ms, 500ms]      (staleness band)
N                               ≤ P                 (diminishing returns)
```

Expected throughput follows `speedup ≈ α_read × min(N, P)` where
`α_read ≈ 0.65` on the reference run, matching the measured 2.74× at 4
replicas.

### Usage

```go
import (
    "time"
    "github.com/voicetel/memdb"
    "github.com/voicetel/memdb/tuning"
)

rec := tuning.Recommend(tuning.Workload{
    DatabaseSize:       50 << 20,           // 50 MiB in-memory DB
    MemoryBudget:       512 << 20,          // 512 MiB for the replica pool
    StalenessTolerance: 100 * time.Millisecond,
    Workload:           tuning.WorkloadReadHeavy,
})

log.Printf("memdb tuning: %s", rec.Rationale)

db, err := memdb.Open(memdb.Config{
    FilePath:               "/var/lib/app/data.db",
    ReadPoolSize:           rec.ReadPoolSize,
    ReplicaRefreshInterval: rec.ReplicaRefreshInterval,
    // ... other fields
})
```

The returned `Recommendation` includes:

| Field | Meaning |
|---|---|
| `ReadPoolSize` | drops into `Config.ReadPoolSize` |
| `ReplicaRefreshInterval` | drops into `Config.ReplicaRefreshInterval` |
| `EstimatedReplicaBytes` | memory the pool will consume (`N × DatabaseSize`) |
| `EstimatedRefreshCPU` | expected fraction of one core the refresh loop will burn |
| `EstimatedReadSpeedup` | multiplier vs the single-connection baseline |
| `Rationale` | one-line human-readable explanation of the binding constraint |

`Recommend` never fails. Invalid or zero inputs (e.g. `MemoryBudget <
DatabaseSize`, or `DatabaseSize == 0`) collapse to the safe
`ReadPoolSize=0` fallback with a `Rationale` explaining why — drop the
struct straight into `memdb.Config` and you get the single-connection
default without a broken pool configuration.

### Workload hints

| Hint | Meaning | Effect |
|---|---|---|
| `WorkloadReadHeavy` | reads dominate, writes infrequent | aggressive N, refresh fast-path common |
| `WorkloadBalanced` / `WorkloadUnknown` | roughly 50/50 | default recommendation |
| `WorkloadWriteHeavy` | writes dominate | N halved to leave CPU headroom — every tick does real work |

### Example output (read-heavy, 10 MiB DB, 200 MiB budget, 4 cores)

```
ReadPoolSize=4; ReplicaRefreshInterval=50ms; workload=read-heavy;
est-mem=40.0MiB; est-refresh-cpu=0.1%; est-read-speedup=2.60x
```

### When to recalibrate

The tuning constants (`BWDeserialize`, `AlphaRead`, floor/ceiling/default
intervals) are calibrated against the v1.4.0 reference run. If you re-run
`make bench` on different hardware and the headline numbers shift
materially, update the constants in `tuning/tuning.go` — every constant
has a doc comment citing its source so the audit trail stays clear. The
`TestRecommend_Calibration_*` tests guard against silent drift.

---

## Good Fit / Bad Fit

**Good fit:**
- Session and token stores
- Rate limiters and quota tracking
- Feature flag state
- Local analytics and aggregation scratch space
- Multi-service shared state on the same host (Unix socket)
- Test infrastructure replacing go-sqlmock or dockertest
- Read replicas for a primary relational database
- Any workload where writes are 2× faster than file SQLite matters

**Bad fit:**
- Datasets that do not fit in RAM
- Multi-process write-heavy workloads without the replication layer
- Serverless or ephemeral container environments without persistent volume mounts
- Workflows that require opening the database file directly with the
  `sqlite3` CLI or other SQLite tooling — snapshot files are wrapped with
  a 16-byte `MDBK` header and a 40-byte length+SHA-256 footer that
  third-party tools do not understand. Use the bundled `memdb-cli` for
  inspection (see [Inspecting snapshots with memdb-cli](#inspecting-snapshots-with-memdb-cli))
- Administrator schema-browsing via `psql` backslash commands (`\d`, `\dt`,
  `\di`) — these generate `pg_catalog` queries with PostgreSQL-specific syntax
  that SQLite cannot execute; use `memdb-cli` against the snapshot or
  `SELECT name FROM sqlite_master` over the wire instead (see
  [Protocol compatibility](#protocol-compatibility))

---

## Project Structure

```
memdb/
├── memdb.go                # Public API: Open, Exec, Query, Flush, Close, ExecDirect
├── backend.go              # Backend interface + LocalBackend + WrapBackend adapter
├── backup.go               # SQLite Online Backup API; Serialize/Restore
├── replica.go              # Channel-based read replica pool
├── driver.go               # mattn/go-sqlite3 driver registration + raw conn access
├── driver_shared.go        # fnv32 hash used for driver-registration keys
├── config.go               # Config struct, defaults, validation
├── errors.go               # Sentinel errors
├── wal.go                  # Write-ahead log: binary v1 format, replay, truncate
├── memdb_test.go           # Unit and integration tests
├── memdb_extra_test.go     # Additional unit tests
├── memdb_bench_test.go     # Throughput benchmarks
├── memdb_compare_test.go   # memdb vs file SQLite comparison benchmarks
├── memdb_pprof_test.go     # pprof-capturing scenarios (MEMDB_PPROF=1 gated)
├── wal_binary_test.go      # Binary WAL format: round-trip, backwards-compat, corruption
├── logging/
│   ├── logging.go          # NewTextHandler, NewJSONHandler
│   ├── syslog.go           # NewSyslogHandler (Linux/macOS)
│   ├── syslog_stub.go      # NewSyslogHandler stub (Windows/Plan9)
│   └── hclog.go            # NewHCLogAdapter — hclog.Logger → *slog.Logger bridge
├── profiling/
│   ├── profiling.go        # net/http/pprof wrapper + Capture* helpers
│   └── profiling_test.go   # Unit tests for StartServer and capture helpers
├── tuning/
│   ├── tuning.go           # Closed-form Recommend() for ReadPoolSize + interval
│   ├── tuning_test.go      # Boundary, monotonicity, calibration-drift tests
│   └── example_test.go     # Runnable doc examples with golden output
├── server/
│   ├── server.go           # PostgreSQL wire protocol server (TLS, BasicAuth, Unix socket)
│   ├── handler.go          # Simple Query, DML dispatch, SSL negotiation, wire helpers
│   └── server_pprof_test.go # Server pprof-capture scenarios (MEMDB_PPROF=1 gated)
├── replication/
│   ├── replication.go      # WALEntry type (shared between packages)
│   ├── codec.go            # Binary v1 EncodeEntry/DecodeEntry; shared by WAL + Raft FSM
│   └── raft/
│       ├── raft.go         # FSM: Apply (binary v1 decode), Snapshot, Restore; Apply submitter
│       ├── node.go         # Node: NewNode, Exec, forward, AddVoter, Shutdown
│       ├── tls.go          # tlsStreamLayer — TLS StreamLayer for hashicorp/raft
│       ├── forwarder.go    # Write-forwarding RPC server (leader side, WaitGroup tracked)
│       ├── rpc.go          # ForwardRequest/Response wire protocol; channel-based ConnPool
│       ├── store.go        # Crash-safe fileLogStore + fileStableStore
│       ├── raft_pprof_test.go # Raft Apply pprof scenario (MEMDB_PPROF=1 gated)
│       └── replication_integrity_test.go # 3-node end-to-end convergence / failover
├── backends/
│   ├── local.go            # Atomic local file backend
│   ├── compressed.go       # zstd compression wrapper (fixed at SpeedFastest)
│   └── encrypted.go        # AES-256-GCM encryption wrapper (implements AuthenticatedBackend)
├── stmt_cache.go           # Prepared-statement cache (writer + one per replica); multi-statement bypass
├── BENCHMARKS.md           # v1.10.0 benchmark report with pprof analysis
├── Makefile                # Build, test, lint, benchmark, profiling, release
└── cmd/
    ├── memdb/              # Server CLI: serve [--pprof], snapshot, restore
    └── memdb-cli/          # Read-only inspection shell (sqlite3-style REPL on snapshot files)
```

---

## 🙌 Contributors

We welcome contributions! Thanks to these awesome people:

- [Michael Mavroudis](https://github.com/mavroudis) - Lead Developer & Architect

## 💖 Sponsors

Proudly supported by:

| Sponsor | Contribution |
|---------|--------------|
| [VoiceTel Communications](http://www.voicetel.com) | Primary development and testing infrastructure |

## 📄 License

This project is licensed under the MIT License with the Commons Clause - see the [LICENSE](LICENSE) file for details.

The Commons Clause restricts selling the Software (including hosted or paid support services whose value derives substantially from memdb's functionality). All other MIT rights — use, modify, distribute, embed in your own products — are unaffected.
