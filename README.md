# redis-lab

A server written from scratch in Rust that speaks the Redis protocol (RESP2).
The real `redis-cli`, `redis-benchmark` and even `redis-server` (as a replica)
work against it.

It is a learning project. I studied Redis's open-source code and protocol
documentation, then wrote every line here myself. It is not affiliated with
Redis.

## What it does

- **Protocol:** RESP2 parsing and encoding, pipelining, and plain-text
  "inline" commands, as typed into telnet.
- **Commands:**
  - `PING`, `ECHO`
  - `GET`, `SET` with `EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`
  - `DEL`, `UNLINK`, `EXISTS`, `INCR`, `DBSIZE`, `SELECT 0`
  - `INFO replication`, `REPLICAOF`, `BGREWRITEAOF`
- **Key expiry:** keys are removed lazily, when read, and by a sweep every
  100 ms. The sweep keeps keys in order of expiry time, so it only looks at
  the ones that are due.
- **Persistence:** an append-only file (AOF).
  - Every change is written to the file before the client gets its reply,
    and the file is synced to disk once a second.
  - On start the server replays the file. If a crash cut off the last
    command half-way, that command is dropped and the server starts anyway.
  - `BGREWRITEAOF` shrinks the file.
- **Replication:** run a second server as a live copy.
  - It uses the same handshake as Redis: `PING`, `REPLCONF`, `PSYNC`.
  - A new replica gets a full copy as an RDB snapshot. A replica that
    reconnects gets only what it missed, from a 1 MB backlog.
  - It works both ways with Redis 7: Redis can be a replica of redis-lab,
    and redis-lab can be a replica of Redis.

## Try it

Needs Rust (1.85 or later, for the 2024 edition). `redis-cli` is handy but
not required.

```sh
cargo run --release                     # listens on 127.0.0.1:6380
redis-cli -p 6380 SET greeting hello EX 60
redis-cli -p 6380 GET greeting
```

A replica, in a second terminal:

```sh
cargo run --release -- --port 6381 --aof replica.aof --replicaof 127.0.0.1 6380
redis-cli -p 6380 SET k v
redis-cli -p 6381 GET k                 # "v"
redis-cli -p 6381 SET k x               # READONLY You can't write against a read only replica.
redis-cli -p 6381 INFO replication
```

| Option | Meaning |
|---|---|
| `--port N` | Port to listen on (default 6380) |
| `--aof PATH` | Append-only file (default `appendonly.aof`) |
| `--no-aof` | Keep data in memory only |
| `--replicaof HOST PORT` | Start as a replica of another server |

## How it is built

| File | What it does |
|---|---|
| [src/resp.rs](src/resp.rs) | Reads and writes RESP. Handles commands split across network reads, and several commands in one read. |
| [src/commands.rs](src/commands.rs) | Runs each command, with Redis's error messages. |
| [src/db.rs](src/db.rs) | The key-value store, expiry, and the log of changes. |
| [src/aof.rs](src/aof.rs) | Replays the AOF at startup, and syncs it to disk once a second. |
| [src/rdb.rs](src/rdb.rs) | Reads and writes RDB snapshots, including Redis's compressed strings (LZF). |
| [src/replication.rs](src/replication.rs) | Both sides of replication: serving replicas, and following a master. |
| [src/main.rs](src/main.rs) | The TCP server (tokio) and the command-line options. |

Some design choices:

- **One log of changes feeds both the AOF and the replicas.** Commands that
  changed data are recorded once, in RESP form, while the store is locked.
  The same bytes go to the file and to every replica, in the same order.
- **Expiry times are fixed moments.** `SET ... EX 10` is logged as
  `SET ... PXAT <Unix ms>`, and keys that expire are logged as `DEL`. While
  the AOF is replayed, and on a replica, keys never expire on their own; the
  log says when each one went. Replaying therefore gives the same data, even
  for an `INCR` on a key that has expired since.
- **Replicas hide expired keys but don't delete them.** Only the master
  decides when a key is deleted, as in Redis, so the two can't drift apart.

## Benchmarks

`scripts/bench.sh` runs `redis-benchmark` against redis-lab and Redis 7.0.15:

- **Load:** 50 connections and 200,000 requests per test.
- **Pipeline:** 1 or 16 commands sent before waiting for the replies.
- **Saving:** none, or the AOF synced every second. Both servers use the same
  setting.
- **Runs:** each test ran 3 times; the tables show the median.

Machine: a laptop with an Intel i7-1165G7 (4 cores, 8 threads) and 16 GB of
RAM, on Linux 7.0. The benchmark client and both servers share it. Its CPU
speed changes with load and temperature, so repeated runs vary by about 10%.
Read differences smaller than that as a tie.

| Saving | Pipeline | Command | redis-lab (req/s) | Redis (req/s) | redis-lab / Redis | p50 redis-lab | p50 Redis |
|---|---|---|---:|---:|---:|---:|---:|
| none | 1 | PING | 138,696 | 147,819 | 0.94 | 0.159 ms | 0.167 ms |
| none | 1 | SET | 137,174 | 143,988 | 0.95 | 0.167 ms | 0.167 ms |
| none | 1 | GET | 143,472 | 137,174 | 1.05 | 0.167 ms | 0.167 ms |
| none | 1 | INCR | 132,802 | 148,920 | 0.89 | 0.175 ms | 0.159 ms |
| none | 16 | PING | 1,212,121 | 1,739,130 | 0.70 | 0.495 ms | 0.383 ms |
| none | 16 | SET | 1,081,081 | 1,234,567 | 0.88 | 0.679 ms | 0.583 ms |
| none | 16 | GET | 1,315,789 | 1,438,848 | 0.91 | 0.599 ms | 0.487 ms |
| none | 16 | INCR | 1,069,518 | 1,438,848 | 0.74 | 0.663 ms | 0.487 ms |
| AOF, everysec | 1 | PING | 148,698 | 150,150 | 0.99 | 0.167 ms | 0.167 ms |
| AOF, everysec | 1 | SET | 152,555 | 148,588 | 1.03 | 0.167 ms | 0.223 ms |
| AOF, everysec | 1 | GET | 149,700 | 153,609 | 0.97 | 0.167 ms | 0.167 ms |
| AOF, everysec | 1 | INCR | 147,167 | 149,925 | 0.98 | 0.167 ms | 0.199 ms |
| AOF, everysec | 16 | PING | 1,709,401 | 1,785,714 | 0.96 | 0.455 ms | 0.375 ms |
| AOF, everysec | 16 | SET | 888,888 | 766,283 | 1.16 | 0.863 ms | 1.015 ms |
| AOF, everysec | 16 | GET | 1,351,351 | 1,481,481 | 0.91 | 0.559 ms | 0.471 ms |
| AOF, everysec | 16 | INCR | 961,538 | 854,700 | 1.12 | 0.791 ms | 0.863 ms |

What the numbers say:

- **One command at a time:** redis-lab and Redis are about even. Here the
  cost is mostly the network round trip, not the server.
- **Pipelined, without saving:** Redis is ahead by 10–30%. My guess is that
  redis-lab copies more: each command's words become separate memory
  allocations, and each reply is built in a new buffer. I haven't profiled
  this.
- **Pipelined, with the AOF:** both slow down for writes. redis-lab came out
  ahead on `SET` and `INCR` in this run, but the noise between runs is about
  as large as the gap. Redis also does work redis-lab skips, such as keeping
  statistics for every command. I wouldn't claim
  redis-lab is faster.
- **PING with a pipeline:** the result for redis-lab without saving (0.70) is
  out of line with the same test with saving (0.96). Saving doesn't change
  PING, so this is likely noise.

### One thread beat eight

The first version ran on tokio's default runtime, with one thread per CPU
core. The store sits behind one lock, so only one command can run at a time
anyway. With 8 threads, they mostly took turns waiting for that lock, and
moving the lock between cores has a cost. Running every client on a single
thread, as Redis does, made pipelined commands 16–25% faster. Same benchmark,
no saving:

| Pipeline | Command | 8 threads (req/s) | 1 thread (req/s) | Change |
|---|---|---:|---:|---:|
| 1 | SET | 127,388 | 137,174 | +8% |
| 1 | GET | 116,822 | 143,472 | +23% |
| 16 | SET | 869,565 | 1,081,081 | +24% |
| 16 | GET | 1,136,363 | 1,315,789 | +16% |
| 16 | INCR | 854,700 | 1,069,518 | +25% |

To use more cores, the store would have to be split into parts with
separate locks (sharding). For a server like this, a single thread is the
simpler choice.

### Run it yourself

```sh
scripts/bench.sh                  # needs redis-server and redis-benchmark on PATH
N=500000 RUNS=5 scripts/bench.sh  # more requests, more runs
```

## Tests

```sh
cargo test
```

- **Unit tests (57):** the parser, every command and its errors, expiry, AOF
  replay (including a half-written last command and a damaged file), RDB
  reading and writing, and the replication backlog.
- **End-to-end tests (4):** these start the real server binary.
  - Data survives `kill -9` and a restart.
  - A replica copies its master, refuses writes, and accepts them again
    after `REPLICAOF NO ONE`.
  - A replica whose connection is cut catches up with only what it missed.
    The test runs the link through a small relay it can break.
  - A restarted replica keeps its data from its own AOF while the master is
    down.

## What is missing

- **Data types:** strings only; no lists, hashes or sets. Only database 0.
- **Commands:** no `MULTI`/`EXEC`, pub/sub, `WAIT` or `AUTH`.
- **Rewriting the AOF:** `BGREWRITEAOF` runs right away and blocks other
  clients while it works. Redis does it in the background.
- **Slow replicas:** if a replica falls behind, the master queues its
  changes in memory with no limit. Redis disconnects such a replica.
- **Chained replicas:** a replica cannot have replicas of its own.
- **Network:** it listens on 127.0.0.1 only.

## License

MIT. See [LICENSE](LICENSE).
