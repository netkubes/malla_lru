# Comparison and Benchmarks

How `MallaLru` compares with [Cachex](https://hexdocs.pm/cachex) 4.1.1,
[Nebulex](https://hexdocs.pm/nebulex) 3.1 with its local adapter,
[ConCache](https://hexdocs.pm/con_cache) 1.1.1 and a bare ETS table. We wrote this library and this
page, so run the [benchmarks](#run-them-yourself) before you trust it.

## In short

- With `telemetry: false`, `MallaLru` was the fastest cache here at reading, at overwriting from many
  processes, and at any mix of both. With telemetry on, its default, Cachex reads faster.
- Cachex was the fastest at writing from a single process, about twice as fast.
- `MallaLru` was the only one that kept to its limit while 12 processes wrote without a pause.
- Deleting a group did not depend on the size of the cache; in the others it scans the table.
- `MallaLru` uses more memory per entry than Cachex.

## Features

| | MallaLru | Cachex | Nebulex (local) | ConCache |
|---|---|---|---|---|
| Limit by entries | Yes | Yes | Yes | No |
| Limit by memory | Yes, with large binaries | No | Yes, without large binaries | No |
| Who goes first | Least recently used | Least recently written, or used with a hook | The older of two generations | - |
| When limits act | Sweeps and writers | Sweeps, or after writes | Sweeps | - |
| Ignore keys seen once | Yes | No | No | No |
| TTL | Yes | Yes | Yes | Yes |
| Sliding TTL | Yes | No | No | Yes |
| Serve stale while refreshing | Yes | No | No | No |
| One load for many callers | Yes, `coalesce: true` | Yes, always | With a transaction | Yes, always |
| Groups | Several per entry, indexed | By query | One tag per entry, by query | No |
| Compression per value | Yes | No | No | No |
| Transactions, locks | No | Yes | Yes | Yes, per key |
| Save to disk | No | Yes | No | No |
| Several nodes | Sends deletes | Shares out the keys | Adapters: coherent, shared out, replicated, multilevel, Redis | No |
| Decorators for functions | No | No | Yes | No |
| Warming on a timer | No | Yes | No | No |

## Benchmarks

One Mac (M2 Max, 12 cores, Erlang/OTP 29, Elixir 1.20.4). A laptop chip with fast and slow cores is not
a server: take the proportions as a guide and the figures as an example. Each cache runs alone in a new
VM, with its default options unless the name says otherwise. The time of a run includes emptying the
queues of messages it leaves, because work put off is not work done.

### Operations

Thousands of operations per second. Median of three windows of 0.6 seconds over 10,000 keys with a small
map as value. ×12 means 12 processes. "New keys" inserts keys that were not there.

| | get ×1 | put ×1 | get ×12 | 95 % get ×12 | 50 % get ×12 | put ×12 | new keys ×1 | new keys ×12 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| MallaLru | 2,317 | 1,566 | 13,661 | 14,601 | 9,092 | 6,350 | 845 | 1,520 |
| MallaLru, `telemetry: false` | 3,952 | 1,624 | 21,725 | 18,245 | 9,749 | 6,619 | 840 | 1,467 |
| MallaLru, `touch_interval: 0` | 2,393 | 1,560 | 11,814 | 11,047 | 8,222 | 6,473 | 812 | 1,436 |
| MallaLru, `:sampled_lru` | 2,276 | 1,564 | 13,326 | 13,963 | 8,840 | 6,355 | 1,099 | 4,411 |
| Cachex | 3,430 | 3,008 | 17,455 | 13,925 | 6,148 | 5,182 | 1,493 | 2,841 |
| Cachex, statistics | 1,008 | 1,098 | 1,004 | 1,154 | 1,187 | 1,341 | 844 | 1,373 |
| Cachex, LRU | 322 | 2,691 | 219 | 246 | 466 | 5,875 | 1,318 | 2,939 |
| Nebulex | 1,103 | 937 | 3,561 | 3,514 | 3,397 | 3,319 | 660 | 1,953 |
| Nebulex, `telemetry: false` | 2,056 | 1,574 | 8,445 | 8,300 | 5,499 | 4,626 | 1,026 | 2,011 |
| ConCache | 2,854 | 310 | 4,947 | 731 | 184 | 141 | 219 | 140 |
| ETS | 9,174 | 7,034 | 37,340 | 30,507 | 25,844 | 23,477 | 2,491 | 6,034 |

What is behind the figures:

- They do not do the same work. Cachex, Nebulex and ConCache run here without any limit, and Cachex
  emits no telemetry and counts nothing unless asked. `MallaLru` always keeps the LRU order, its budget
  and its counters. That is why the rows "statistics" and "LRU" of Cachex are there.
- `Cachex.Limit.Accessed`, its LRU, records each read through one process. That process sets the pace.
- Nebulex runs with its default `:ets` backend (`backend: :shards` reduces contention on many cores), and ConCache runs with its default ETS options and locked `put` (`ets_options` and `dirty_put` are faster).
- `put` in `MallaLru` returns the previous value, which has to be read first. That is much of its
  distance from Cachex with one process.
- New keys are the weak point of `:lru`, which also has to queue them. If you mostly insert, use
  `:sampled_lru`.

### Writing without a pause

12 processes insert new keys as fast as they can for six seconds, with a limit of 10,000 entries checked
every second. `MallaLru` uses `:max_entries`, Cachex `Cachex.Limit.Scheduled`, Nebulex `:max_size`.

| | Entries after 1, 2 and 6 seconds | Writes per second |
|---|---:|---:|
| MallaLru | 11,018 · 11,002 · 10,882 | 384,758 |
| MallaLru, `:sampled_lru` | 11,083 · 11,062 · 11,010 | 245,993 |
| Cachex | 3,391,865 · 5,714,310 · 15,689,489 | 2,614,915 |
| Nebulex | 2,705,485 · 4,425,444 · 5,616,839 | 1,880,181 |

The two columns go together: holding the limit costs writing speed, and the other caches write faster
because they let the table grow. An application seldom writes like this for long; it is what happens
when something goes wrong.

### Hit rate

10,000 requests per second for 20 seconds over 100,000 keys, some much more popular than others (Zipf
0.9), with a limit of 5,000 entries. In the second column, one request in five asks for a key that is never
asked for again. "Ideal" is an LRU of exactly 5,000 entries.

| | Hits | Entries, mean | Hits with one-off keys | Entries, mean |
|---|---:|---:|---:|---:|
| Ideal | 51.5 % | 5,000 | 38.0 % | 5,000 |
| MallaLru | 51.4 % | 5,464 | 37.9 % | 5,478 |
| MallaLru, `:sampled_lru` | 52.2 % | 5,479 | 38.5 % | 5,482 |
| MallaLru, `:two_hit` | 58.9 % | 5,055 | 45.9 % | 4,627 |
| Cachex | 51.9 % | 7,112 | 38.2 % | 7,818 |
| Cachex, LRU | 55.2 % | 6,873 | 41.5 % | 7,580 |
| Nebulex | 57.1 % | 8,000 | 43.9 % | 9,667 |

Look at both figures: Cachex and Nebulex hit more in part because they hold more than the limit. `:two_hit`
hits the most with the fewest entries, on a load with many keys that do not come back; if yours does not
have them, it only adds a miss per key.

### Groups

Milliseconds to delete 5 groups of 100 entries. `MallaLru` uses an index, Nebulex a tag, Cachex a query that
picks the keys inside ETS and then deletes them, and ETS one `:ets.select_delete/2`.

| | 50,000 entries | 500,000 entries |
|---|---:|---:|
| MallaLru | 0.94 | 0.94 |
| Cachex | 4.37 | 85.03 |
| Nebulex | 7.62 | 124.12 |
| ETS | 4.21 | 50.70 |

The index is paid for when writing. For each new entry, key and value included:

| | Microseconds | Bytes |
|---|---:|---:|
| No index | 1.14 | 392 |
| One index | 1.98 | 560 |
| Two indexes | 2.83 | 728 |
| `:sampled_lru`, no index | 0.84 | 304 |

The same entry takes 264 bytes in Cachex.

### Many callers, one missing key

100 processes ask at once for a key whose loader takes 20 milliseconds.

| | Milliseconds | Loads |
|---|---:|---:|
| MallaLru, `coalesce: true` | 22.8 | 1 |
| Cachex | 25.8 | 1 |
| ConCache | 24.1 | 1 |
| Nebulex, `fetch_or_store` | 22.9 | 100 |

The times are a tie. Nebulex needs a transaction to load only once.

## Run them yourself

```bash
cd bench
mix deps.get
./run.sh
```

It takes about six minutes; leave the machine alone meanwhile. `./run.sh limit groups` runs only those.
The scenarios are in [`bench/lib/scenarios.ex`](https://github.com/netkubes/malla_lru/blob/main/bench/lib/scenarios.ex), the options of each cache in [`bench/lib/caches.ex`](https://github.com/netkubes/malla_lru/blob/main/bench/lib/caches.ex) and the output
behind these tables in [`bench/results`](https://github.com/netkubes/malla_lru/tree/main/bench/results).

## Which one

- **MallaLru** if you use Malla services, if memory has to stay within a budget whatever happens, or if you
  delete by groups.
- **Cachex** if you want a general cache with transactions, warmers and snapshots, or if you mostly write
  from few processes and an approximate limit will do.
- **Nebulex** if you want one API over local, distributed and Redis caches, or caching by decorators.
- **ConCache** if you need little more than ETS with TTL and a lock per key.
- **ETS** if the data has a natural limit and you manage its life yourself.
