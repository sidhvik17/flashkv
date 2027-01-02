# FlashKV

[![CI](https://github.com/sidhvik17/flashkv/actions/workflows/ci.yml/badge.svg)](https://github.com/sidhvik17/flashkv/actions/workflows/ci.yml)

**An embedded, persistent key-value storage engine built from first principles in pure Java — zero dependencies.**

FlashKV is a from-scratch implementation of the **Log-Structured Merge-tree (LSM-tree)** — the storage architecture that powers RocksDB, LevelDB, Apache Cassandra, ScyllaDB, HBase, and InfluxDB. The core data structures are hand-rolled: no `TreeMap`, no `LinkedHashMap`, no libraries. Just the algorithms, implemented carefully, tested, and benchmarked.

```
writes       :  ~40,000 ops/s   p50 9.1 µs    p99 56.8 µs
random reads :  ~44,000 ops/s   p50 18.4 µs   p99 75.4 µs
read misses  : ~200,000 ops/s   (bloom filters reject absent keys without touching disk)
```
*(100,000 ops, 100-byte values, WAL flushed to the OS on every write, single thread, consumer laptop)*

---

## The real-world problem

Databases face a fundamental tension: **disks are fast at sequential writes and slow at random writes**. A B-tree (classic SQL storage) updates pages in place — random I/O on every insert. Write-heavy workloads (event logs, message queues, IoT telemetry, session stores, metrics) crumble under that.

The LSM-tree resolves the tension by **never modifying data in place**:

1. Writes go to an append-only log (sequential) and a sorted in-memory buffer.
2. The buffer periodically flushes to disk as an immutable sorted file.
3. A merge process compacts files, discarding overwritten and deleted data.

Every write the engine ever performs is sequential. That is why Cassandra can ingest millions of events per second, and it is exactly what FlashKV implements end to end.

## Architecture

```
                     WRITE PATH                                READ PATH
                     ──────────                                ─────────
 put(k,v) ──► ① Write-Ahead Log (CRC32 records)       get(k) ──► ① LRU cache ── hit? return
                     │  (crash recovery)                            │ miss
                     ▼                                              ▼
              ② Skip-list memtable  ◄───────────────────── ② active, then pending memtable
                     │  (sorted, O(log n))                          │ miss
                     │ memtable or WAL full?                        ▼
                     ▼                                     ③ SSTables, newest → oldest:
              ③ background flush: immutable SSTable             bloom filter  ── "definitely absent"? skip file
                 [data | sparse index | bloom | footer]          sparse index ── binary search
                     │ ≥ 4 tables?                               block scan   ── ≤ 16 entries
                     ▼
              ④ background compaction: k-way heap merge
                 (newest wins, tombstones dropped)
```

**Deletes** write a *tombstone* — a marker that shadows older versions of the key across every layer until compaction physically removes both.

## Data structures & algorithms implemented from scratch

| Component | Structure / algorithm | Complexity | Why it exists |
|---|---|---|---|
| Memtable | **Skip list** (probabilistic, 16 levels, P=0.5) | O(log n) insert/lookup, sorted iteration for free | Writes buffer in sorted order so a flush is a single sequential stream |
| Per-table membership | **Bloom filter** (Murmur3 + Kirsch-Mitzenmacher double hashing, 10 bits/key, k=7) | O(k), <1% false positives, zero false negatives | A read skips entire files without any I/O — the 5× speedup on misses in the benchmark |
| Hashing | **MurmurHash3 (x86_32)** | O(len) | Uniform bit distribution for the bloom filter |
| SSTable lookup | **Sparse index + binary search** | O(log blocks) + ≤16-entry scan | Index one key per block: tiny memory footprint, near-direct disk access |
| Compaction & scans | **K-way merge with min-heap** | O(N log k) | Merges k sorted runs; recency ordering makes newest version win and lets tombstones shadow older data |
| Read cache | **Hand-rolled LRU** (HashMap + intrusive doubly linked list, sentinels) | O(1) get/put/evict | Hot keys never touch the memtable or disk |
| Durability | **Write-ahead log** with CRC32-framed records | O(1) append | Crash mid-write? Replay restores every record before the torn one and stops there |
| Range scans | **Merge iterators** across all layers | O(result · log k) | One sorted, deduplicated view over both memtables and every SSTable |

## Crash safety

- Every mutation hits the WAL **before** the memtable; the test suite simulates a crash (handles dropped, no flush) and verifies puts *and* deletes survive reopen via WAL replay.
- WAL records are CRC32-framed. Recovery stops at the first damaged or incomplete record, which can happen after a power cut. Later changes can be missing.
- Before trimming `wal.log`, FlashKV saves the entire original file as `wal.log.damaged-1` (or the first free number) for inspection. If the copy fails, the store does not open and the log stays intact. The store does not need these copies to run.
- SSTables are fsync'd before the WAL covering them is discarded; the ordering is what makes the handoff safe.
- A LevelDB-style `LOCK` file (OS-level exclusive lock) prevents two engine instances from corrupting one directory.

Known limits:

- By default each WAL write is flushed to the OS. A killed process keeps its writes, but a power cut can lose recent changes. Set `config.syncOnWrite = true` before opening the store to wait for `FileDescriptor.sync()` on each `put` and `delete`. In this mode FlashKV syncs the store directory once per WAL open, including creation, rotation and reopening an existing log that may have been created with sync disabled. Windows skips directory sync, as for SSTables.
- For power-loss durability, use an existing, durable store directory. FlashKV does not sync ancestors of a newly created store directory.
- In either mode, a failed WAL write or sync can leave the last mutation on disk and block further writes. Resolve the storage error and call `engine.flush()` to resume writing. This replaces the failed log even if the first write failed and the memtable is empty. Verify the data before retrying a failed operation.
- Open crash-recovery bugs are listed under the [bug label](https://github.com/sidhvik17/flashkv/issues?q=is%3Aissue+is%3Aopen+label%3Abug). Do not store data here that you cannot lose.

## SSTable file format

```
┌────────────────────────────────────────────┐
│ data block:   [keyLen][key][valLen][val]…  │  valLen == -1 → tombstone
│ index block:  first key + offset per block │
│ bloom block:  serialized filter            │
│ footer:       indexOffset · bloomOffset ·  │
│               entryCount · magic           │
└────────────────────────────────────────────┘
```

A reader loads only the sparse index (one key per block) and the bloom filter into memory; data stays on disk until a lookup proves it is needed.

## Build & run

Requires JDK 21+. No dependencies, no build tool needed:

```bash
# compile
javac -d out $(find src -name '*.java')

# compile in Windows PowerShell
javac -d out (Get-ChildItem src -Recurse -Filter *.java).FullName

# run the test suite (skip list, bloom filter, LRU, WAL, SSTable, engine + crash recovery + locking, benchmark arguments, REPL)
java -cp out com.sidhvik.flashkv.test.TestRunner

# reproduce the workload shown at the top
java -cp out com.sidhvik.flashkv.bench.Benchmark 100000

# compare the same workload with and without WAL sync
java -cp out com.sidhvik.flashkv.bench.Benchmark 1000
java -cp out com.sidhvik.flashkv.bench.Benchmark 1000 --sync

# print command-line usage without opening a store
java -cp out com.sidhvik.flashkv.cli.FlashKV --help

# interactive REPL
java -cp out com.sidhvik.flashkv.cli.FlashKV mydata
```

In a new data directory, the CLI shows each answer below the command you type.

```text
put user:1 Sidhvik
ok
get user:1
Sidhvik
scan a z
user:1 = Sidhvik
(1 entries)
stats
memtable: 1 entries / 77 bytes | sstables: 0 (0 entries) / 0 bytes | wal: 29 bytes | cache: 1 entries / 163 bytes
exit
bye
```

The CLI exits with code 0 if all commands succeed or 1 if any command fails, even when later commands succeed.

Maven users: `mvn package` runs the same `TestRunner` in its own JVM during the `test` phase (via `exec-maven-plugin`). If a test fails, the build fails and no jar is produced. When the tests pass, it produces a runnable jar. The plugin is a build-time dependency only; FlashKV has no runtime dependency.

## WAL sync benchmark

Run `Benchmark [numOps] [--sync]`. With no count, the default is 100,000 operations or 1,000 with `--sync` because each write waits for storage.

Write results on a Linux VM (ext4, OpenJDK 21, 100-byte values). Each column shows the median of three runs of 1,000 writes per mode in fresh JVMs. These short runs include startup effects and depend on the storage device.

| Mode | Writes/s | p50 | p99 |
|---|---:|---:|---:|
| Default | 7,753 | 64 µs | 818 µs |
| `--sync` | 99 | 8.84 ms | 42.53 ms |

## Engine configuration

`LSMEngine.open(dir)` uses the defaults below. To change them, pass an `LSMEngine.Config` to `LSMEngine.open(dir, config)`. A null config or any setting below its minimum value causes `open` to throw `IllegalArgumentException` before creating the store directory. Numeric settings must be at least 1, except `walFlushBytes`, which also accepts 0.

| Setting | Default | Unit | Larger values or enabled | Smaller values or disabled |
|---|---:|---|---|---|
| `memtableFlushBytes` | 1,048,576 (1 MiB) | bytes | Buffer more data in memory and flush less often | Use less memory and flush more often |
| `compactionThreshold` | 4 | SSTables | Merge less often, leaving more tables for reads to check | Merge more often. At 1, each flush makes the store eligible for compaction |
| `cacheMaxBytes` | 4,194,304 (4 MiB) | bytes | Keep more data in memory and reduce cache misses | Use less memory and evict entries sooner |
| `walFlushBytes` | 0 (uses 4 × `memtableFlushBytes`) | bytes | Allow a larger WAL before flushing | Trigger earlier flushes, limiting WAL growth and recovery work |
| `syncOnWrite` | `false` | boolean | Sync the WAL to disk on each put and delete | Flush to the OS only |

A value of 0 for `walFlushBytes` uses four times the configured `memtableFlushBytes` as the WAL flush threshold. When either threshold is reached, the full memtable and its WAL are handed to a flush worker as soon as the previous flush is done. Writes wait for space if the active memtable fills during a flush.

For large byte counts, use a `long` literal. For example, `4L << 30` gives 4 GiB, while `4 << 30` overflows to zero before assignment.

## Design decisions & trade-offs

- **Durability vs. throughput** — enabling `syncOnWrite` adds a disk sync to every write. Group commit could share that cost across several writes.
- **Size-tiered, full compaction** — merging *all* tables at once is when dropping tombstones is provably safe (no older layer can resurrect a deleted key). Leveled compaction (RocksDB-style) trades this simplicity for lower space amplification.
- **Background maintenance** — reads check the active and pending memtables before SSTables. Separate workers flush and compact concurrently. Both publish under the engine lock, with newer flushes taking precedence over a concurrent merge.
- **WAL recovery** — an old store with a single `wal.log` still opens. During handoff, FlashKV can have two WALs and recovers them in generation order. The WAL record format is unchanged. Older binaries only replay `wal.log`, so close the store cleanly before downgrading.
- **Sparse index granularity** — start a new block after 16 entries or once the block reaches 4 KiB, whichever comes first. A record stays whole, so it may push its block past 4 KiB. Large values use more index entries to reduce read amplification. Old tables remain readable.

## Roadmap

- Group-commit WAL batching (amortize the flush)
- Leveled compaction with overlapping-range selection
- Snapshots / MVCC via sequence-number versioning
- Block compression (LZ4) and block-level CRC
- TCP server speaking a Redis-like protocol

## Project layout

```
src/main/java/com/sidhvik/flashkv/
  core/        Entry, SearchResult, KVStore API
  memtable/    SkipListMemtable
  filter/      BloomFilter, MurmurHash3
  cache/       LRUCache
  wal/         WriteAheadLog
  sstable/     SSTableWriter, SSTableReader
  compaction/  MergedIterator (k-way heap merge), Compactor
  engine/      LSMEngine — ties every layer together
  cli/         interactive REPL
  bench/       throughput/latency benchmark
src/test/java/ zero-dependency test suite
```

## Contributing

New contributors are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup and the rules, and the [open issues](https://github.com/sidhvik17/flashkv/issues) are marked by level. FlashKV takes part in [Social Winter of Code](https://www.swoc.in/) Season 7, from 1 January to 30 March 2027.

## License

[MIT](LICENSE)
