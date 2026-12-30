# MallaLru — AI Coding Assistant Instructions

`MallaLru` is an in-memory, ETS-backed LRU cache `Malla.Plugin` for `Malla.Service` with dual `:lru` / `:sampled_lru` eviction, memory/entry/entry-size bounds, transparent compression, `:two_hit` admission filtering, hard/SWR/sliding TTLs, secondary indexes, batch/counter APIs, warming, single-flight fetch coalescing, and optional cluster invalidation (`MallaLru.Cluster`).

## Mounting Pattern

```elixir
defmodule MyApp.Catalog do
  use Malla.Service,
    plugins: [MallaLru, MallaLru.Cluster],
    malla_lru: [name: :default, memory: 10 * 1024 * 1024, factor: 0.8, stale_ttl: 60_000, ttl: 15_000],
    malla_lru: [name: :sessions, memory: 4 * 1024 * 1024, ttl: 300_000, eviction_policy: :sampled_lru],
    malla_lru_cluster: [instances: [:default], on_put: :invalidate]
end
```

## Critical Rules

- **Use `lookup/2` or `peek_lookup/2` when `nil` is a valid cached value**: `MallaLru.Cache.get/2` and `MallaLru.Cache.peek/2` return `nil` (or `:default`) on misses, whereas `MallaLru.Cache.lookup/2` and `MallaLru.Cache.peek_lookup/2` return `{:ok, value} | :error`. `MallaLru.Cache.fetch/3` caches `nil` accurately without recomputing.
- **Control caching in `fetch/3` & `fetch_many/3` via `:commit` and `:ignore`**: `fun.()` can return `{:commit, value}`, `{:commit, value, put_opts}`, `{:ignore, value}` (returns `value` without storing), or any plain value. Pass `coalesce: true` for single-flight loading under concurrent cold misses, and `:stale_ttl` (requires finite `:ttl`) for instant stale reads with single-flight background refresh.
- **Secondary index immutability by default**: Updating an existing unexpired key with different `:index` or `:indexes` raises `MallaLru.Cache.IndexCannotBeUpdated` unless `replace_index: true` is passed (or the key is deleted/expired first). `index: nil` is ignored; `index: false` is valid.
- **Choosing `:lru` vs `:sampled_lru` and `:touch_interval`**: Default `eviction_policy: :lru` evicts in exact order of last use. `:sampled_lru` uses less memory per entry and inserts new keys faster from many processes, with practically the same hit rate; reads and overwrites cost the same. Reads record their use once per sweep (`touch_interval: :auto`, or `0` with `sliding_ttl: true`); set `0` for strict per-read order, for example in tests that check which key is evicted.
- **Limits**: sweeps (every `check_interval`) take the cache down to `memory * factor` and `max_entries`; between sweeps, writers evict once the cache is about 10 % over. Implementing `lru_on_evict/4` leaves evictions to the cache process only, so bursts may exceed the limits meanwhile.
- **`telemetry: false`** drops the events per operation and makes reads faster; `MallaLru.info/1` keeps counting.
- **Do not return a bare `{:error, _}` from a `fetch/3` loader**: it is cached like any value. Return `{:ignore, {:error, reason}}`.
- **`put/3` returns the previous value**, not `:ok`.
- **Entry size, admission & compression**: `:max_entry_bytes` rejects oversized values (checked after optional `:compress_threshold` compression) and deletes any stale entry at that key. `admission: :two_hit` requires two insert sightings for unseen keys; counters (`incr/3` / `decr/3`) and `warm/1` bypass it automatically (`admit: true`).
- **Refc binaries (> 64 bytes)**: They count under `:memory` by default. Store `:binary.copy/1` of a small slice of a large binary, or the entry keeps (and counts) the whole parent.
- **Counters cannot target non-integers or compressed blobs**: `MallaLru.Cache.incr/3` and `MallaLru.Cache.decr/3` raise `ArgumentError` if the target key holds a non-integer or compressed entry.
- **Instance lookup errors vs restart degradation**: Calling an unknown or stopped instance raises `MallaLru.InstanceNotFound`. When an active instance's `MallaLru.Cache` worker is restarting after a crash, operations degrade gracefully (`nil` / `:error` / `false` / `:ok`).
- **Wait for startup and warming in async setups**: Call `MallaLru.wait_ready/2` (with `warmed: true` if `warm_on_start: true` is set) instead of `Process.sleep/1`, and use `MallaLru.Cache.clean/1` in tests for deterministic sweeps.
- **Cluster invalidation & plugin stacking (`plugin_deps: [MallaLru]`)**: Low-arity callbacks (`lru_get/1`, `lru_put/2`, `lru_incr/1`, etc.) delegate via `Malla.local/3` to full-arity callbacks (`lru_get/2`, `lru_put/3`, `lru_incr/3`, etc.). Never call `MyService.lru_del/2` from `MallaLru.Cluster.apply_remote/3` without bypassing cluster broadcast (`apply_remote/3` calls `MallaLru.Cache` directly to prevent broadcast loops).
