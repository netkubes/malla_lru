# MallaLru

An in-memory cache for Elixir with real limits. `MallaLru` keeps the most recently used entries
of an ETS table within a budget of bytes or entries. It runs as a plugin of a
[Malla](https://hexdocs.pm/malla) service, or alone under any supervisor.

- **Limits that hold.** The budget counts the ETS tables and the large binaries that ETS leaves
  out. Sweeps evict every second, and writers that outrun them evict too, so a burst cannot fill
  the memory of the node.
- **Fast.** Reads and writes run in the calling process. See the
  [benchmarks](guides/07-benchmarks.md), including where other caches win.
- **Exact LRU, or sampled.** `:lru` evicts in order of last use; `:sampled_lru` uses less memory
  and inserts faster. Either can ignore keys asked for only once (`admission: :two_hit`).
- **Groups.** Tag entries with an index and delete the whole group without scanning the cache.
- **Read-through.** `fetch` loads what is missing, once for all the callers that wait for it, and
  can serve a stale value while it refreshes it.
- **Expiration** per cache or per entry, optionally sliding or with jitter.
- **Cluster.** `MallaLru.Cluster` sends deletes to the other nodes.

It has no transactions, does not save to disk and does not partition data between nodes.

## Installation

```elixir
def deps do
  [
    {:malla_lru, "~> 0.1.0"}
  ]
end
```

## Quick start

```elixir
defmodule MyApp.Catalog do
  use Malla.Service,
    plugins: [MallaLru],
    malla_lru: [name: :default, memory: 16 * 1024 * 1024, ttl: 60_000]

  def item(id) do
    lru_fetch({:item, id}, [index: :items, coalesce: true], fn ->
      case load_from_db(id) do
        {:ok, item} -> {:commit, item}
        # Returned to the caller, but not cached
        {:error, _} = error -> {:ignore, error}
      end
    end)
  end

  def catalog_changed, do: lru_del_index(:items)

  defp load_from_db(id) when is_integer(id), do: {:ok, %{id: id}}
  defp load_from_db(_id), do: {:error, :not_found}
end
```

From outside the service, call `MyApp.Catalog.lru_get({:item, 1})`, or
`MallaLru.Cache.get({:item, 1}, service_id: MyApp.Catalog)`.

Without Malla services:

```elixir
children = [
  {MallaLru.Cache, service_id: MyApp.Cache, memory: 16 * 1024 * 1024}
]

Supervisor.start_link(children, strategy: :one_for_one)

MallaLru.Cache.put(:key, :value, service_id: MyApp.Cache)
```

## Configuration

A service can have several caches: repeat `:malla_lru` with different names. The options that
matter most:

| Option | Default | |
|---|---|---|
| `:name` | `:default` | Name of the cache in the service |
| `:memory` | 1 MiB | Budget in bytes. Evictions start at `:factor` (`0.8`) of it |
| `:max_entries` | none | Limit of entries |
| `:ttl` | none | Milliseconds an entry lives |
| `:stale_ttl` | none | Milliseconds more in which `fetch` serves the old value while it refreshes it |
| `:eviction_policy` | `:lru` | `:lru` or `:sampled_lru` |
| `:admission` | `:always` | `:two_hit` stores a key the second time it is written |
| `:compress_threshold` | none | Compress values from this size in bytes |
| `:telemetry` | `true` | `false` emits no event per operation, which makes reads about 1.5 times faster |

The default budget is small on purpose: set `:memory`. All the options are in the documentation of
`MallaLru`.

## Performance and trade-offs

You do not have to choose between multi-core speed and real limits. `MallaLru` keeps exact LRU
ordering, active budgets, and live counters without sending reads or writes through a single
process, so throughput scales across cores. Measured on a 12-core Apple M2 Max (OTP 29, Elixir
1.20.4) against Cachex 4.1.1, Nebulex 3.1 (local adapter), ConCache 1.1.1, and raw ETS:

**Where `MallaLru` stands out**

- **Concurrent reads and mixed loads (12 cores):** `14.6M` ops/s (95/5) and `9.1M` ops/s (50/50)
  out of the box. With `telemetry: false`, reads reach `21.7M`/s while `MallaLru.info/1` keeps
  counting. Even with `touch_interval: 0` (recording every read), it runs at `11.8M` reads/s.
- **Limits that hold under bursts:** with 12 continuous writers against a `10,000`-entry limit,
  `MallaLru` stays around `~11,000` entries instead of growing to millions between sweeps.
- **Group deletes in `O(k)`:** deleting 5 groups of 100 entries takes `0.94 ms` whether the cache
  holds 50,000 or 500,000 entries, instead of scanning the whole table.
- **Hit rate on skewed traffic:** under Zipf requests with a `5,000`-entry limit, `:lru` and
  `:sampled_lru` match an ideal LRU (`51.4%` / `52.2%` vs `51.5%`). With `admission: :two_hit`,
  hit rate rises to `58.9%` (`45.9%` vs `38.0%` when one request in five is a one-off key) while
  holding fewer entries.

**Where other caches win**

- **Single-process writes:** Cachex is about twice as fast (`MallaLru.Cache.put/3` reads and
  returns the previous value and checks for large off-heap binaries).
- **Heavy concurrent inserts of new keys under `:lru`:** queuing new keys in `:ordered_set` shards
  is slower than Cachex (`1.5M` vs `2.8M`/s on 12 cores). `eviction_policy: :sampled_lru` drops
  the queue and inserts nearly 3× faster (`4.4M`/s) with the same hit rate.
- **Memory per entry:** `392` bytes (`:lru`) or `304` bytes (`:sampled_lru`) vs `264` bytes in
  Cachex, plus `168` bytes per index.
- **Per-operation telemetry cost:** emitting two `:telemetry` events per read takes about 40 % of
  read time. On busy caches, set `telemetry: false` and poll `MallaLru.info/1` (periodic `:memory`
  and `:cache_warm` events still run).

**Quick option guide**

- **Default (`:lru`):** general workloads where exact eviction order matters.
- **`eviction_policy: :sampled_lru`:** many new keys from many processes, or tighter RAM.
- **`admission: :two_hit`:** traffic with many keys requested only once (scans, crawlers).
- **`telemetry: false`:** read-critical hot caches where per-op event overhead matters.

See [Comparison and benchmarks](guides/07-benchmarks.md) for full tables, methodology, and scripts.

## Guides

1. [Quick start](guides/01-quick-start.md)
2. [Architecture and concurrency](guides/02-architecture-and-concurrency.md)
3. [Eviction and expiration](guides/03-eviction-and-ttl.md)
4. [Indexes, fetch, batches and counters](guides/04-indexes-and-fetch.md)
5. [Telemetry, warming and testing](guides/05-telemetry-and-testing.md)
6. [Building plugins](guides/06-building-plugins.md)
7. [Comparison and benchmarks](guides/07-benchmarks.md)
8. [Cluster invalidation](guides/08-cluster-invalidation.md)

`priv/ai/AGENTS.md` has instructions for coding assistants.

## License

Apache License 2.0.
