# Telemetry, Warming and Testing

## Telemetry Events

`MallaLru` and `MallaLru.Cluster` emit events directly via `:telemetry.execute/3` using precomputed service metadata (`:cluster`, `:node`, `:host`, `:service`) from `Malla.get_service_meta/1` merged with `%{name: instance_name}` (plus `:reason` or `:op` where applicable).

Each `get` that hits emits two events (`:cache_hit` and `:cache_total`), and even with nobody listening that is some 40 % of the time of the read. With `telemetry: false` the cache emits none of the events per operation, from `:cache_hit` to `:cache_rejected` in this table; the counters of `MallaLru.info/1` go on, and polling them is the cheaper way to watch a busy cache.

| Event | Measurements | When |
|---|---|---|
| `[:malla_lru, :cache_hit]` | `%{counter: 1}` | Unexpired hit (including SWR stale hits) in `MallaLru.Cache.get/2`, `MallaLru.Cache.lookup/2`, `MallaLru.Cache.fetch/3`, or batch lookups |
| `[:malla_lru, :cache_miss]` | `%{counter: 1}` | Missing or hard-expired lookup |
| `[:malla_lru, :cache_total]` | `%{counter: 1}` | Every completed lookup (`hit + miss == total`) |
| `[:malla_lru, :cache_put]` | `%{counter: 1}` | When an entry is persisted by `MallaLru.Cache.put/3`, `MallaLru.Cache.put_new/3`, `MallaLru.Cache.put_many/2`, `MallaLru.Cache.incr/3`, or `MallaLru.Cache.decr/3` |
| `[:malla_lru, :cache_del]` | `%{counter: 1}` | When a live entry is removed by `MallaLru.Cache.del/2`, `MallaLru.Cache.del_many/2`, `MallaLru.Cache.take/2`, or `MallaLru.Cache.del_index/2` |
| `[:malla_lru, :cache_removal]` | `%{counter: 1}` | Each entry evicted due to `:memory` or `:max_entries`, by a sweep or by a writer |
| `[:malla_lru, :cache_expired]` | `%{counter: 1}` | Each entry expired due to `:ttl` (lazy or active sweep) |
| `[:malla_lru, :cache_swr_refresh]` | `%{counter: 1}` | When a stale hit schedules a background SWR refresh |
| `[:malla_lru, :cache_rejected]` | `%{counter: 1}` | Write rejected by `:max_entry_bytes` or `:admission` (metadata carries `:reason`) |
| `[:malla_lru, :cache_warm]` | `%{entries: n, duration_ms: ms}` | When a warming run finishes |
| `[:malla_lru, :memory]` | `%{bytes: n, used: pct}` | Each periodic `check_interval` tick |
| `[:malla_lru, :cluster_broadcast]` | `%{nodes: n}` | Outgoing `MallaLru.Cluster` broadcast (metadata carries `:op`) |
| `[:malla_lru, :cluster_receive]` | `%{counter: 1}` | Incoming remote invalidation applied via `MallaLru.Cluster.apply_remote/3` |

### `Telemetry.Metrics` Integration

When the optional `:telemetry_metrics` dependency is installed, `MallaLru.Telemetry.metrics/1` returns ready-to-use metric definitions tagged by `:service`, `:name` (plus `:reason` / `:op` where applicable). Pass `extra_tags: [...]` to append additional metadata tag atoms:

```elixir
children = [
  {TelemetryMetricsPrometheus, metrics: MallaLru.Telemetry.metrics()}
]
```

## Runtime Inspection (`MallaLru.info/1`)

`MallaLru.info/1` returns the state of a cache and its counters since it started:

```elixir
MallaLru.info(service_id: MyApp.CatalogService, name: :default)
# => %{
#   service_id: MyApp.CatalogService,
#   name: :default,
#   pid: #PID<0.245.0>,
#   memory_bytes: 1_245_184,
#   ets_bytes: 196_608,
#   binary_bytes: 1_048_576,
#   memory_limit: 10_485_760,
#   factor: 0.8,
#   threshold_bytes: 8_388_608,
#   used_percent: 12,
#   entries: 128,
#   max_entries: nil,
#   time_entries: 128,
#   index_entries: 128,
#   ttl: 60_000,
#   stale_ttl: nil,
#   sliding_ttl: false,
#   ttl_jitter: 0.0,
#   check_interval: 1_000,
#   eviction_policy: :lru,
#   eviction_samples: 5,
#   max_entry_bytes: nil,
#   admission: :always,
#   compress_threshold: nil,
#   track_binaries: true,
#   index_concurrency: false,
#   time_shards: 16,
#   touch_interval: :auto,
#   telemetry: true,
#   hits: 940,
#   misses: 60,
#   hit_ratio: 0.94,
#   puts: 190,
#   dels: 12,
#   evictions: 0,
#   expirations: 48,
#   coalesced: 15,
#   swr_refreshes: 0,
#   rejected: 0,
#   warmed: true
# }
```

## Cache Warming (`warm_on_start` & `warm/1`)

Configure `warm_on_start: true` alongside either a `:warm_fn` (`fun/0`, `fun/1`, or `{mod, fun, args}`) or `c:MallaLru.lru_warm/1` callback on the service/plugin:

```elixir
defmodule MyApp.CatalogService do
  use Malla.Service,
    plugins: [MallaLru],
    malla_lru: [name: :default, memory: 16 * 1024 * 1024, warm_on_start: true]

  defcb lru_warm(_opts) do
    for item <- MyApp.Store.list_hot_items() do
      {item.id, item, index: {:category, item.category}}
    end
  end
end
```

Warmed entries pass `admit: true` (so `:two_hit` admission filters never reject startup preloads) and mark `warmed: true` when complete. Call `MallaLru.wait_ready(MyApp.CatalogService, warmed: true)` to block until initial warming finishes, or trigger/await a refresh manually via `MallaLru.warm/1` (`MallaLru.Cache.warm/1`).

## Deterministic Testing

Avoid `Process.sleep/1` polling loops in tests:

1. **Wait for startup (and optional warming)**: Call `MallaLru.wait_ready/2` (`warmed: true` if `warm_on_start: true` is set) right after `start_supervised!/1`.
2. **Trigger sweeps synchronously**: Call `MallaLru.Cache.clean/1` to expire and evict right away.
3. **Check what was evicted**: set `touch_interval: 0`, so that every read counts, and a long `:check_interval`, so that only your calls to `MallaLru.Cache.clean/1` evict. Writers can still evict when the cache goes over its limits by more than the [margin](03-eviction-and-ttl.md#limits).
4. **Run standalone caches in unit tests**: `start_supervised!({MallaLru.Cache, service_id: :test_cache, memory: 2 * 1024 * 1024})` cleans up `:persistent_term` automatically on test teardown.
