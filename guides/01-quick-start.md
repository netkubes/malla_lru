# Quick Start

`MallaLru` gives a `Malla.Service` one or more in-memory caches with limits. It can also run alone, without a service.

## 1. Installation

Add `:malla_lru` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:malla_lru, "~> 0.1.0"}
  ]
end
```

## 2. Mounting on a `Malla.Service`

Include `MallaLru` in `plugins:` and add one or more `:malla_lru` configuration blocks. Each block must have a distinct `:name` (defaulting to `:default`).

```elixir
defmodule MyApp.DirectoryService do
  use Malla.Service,
    plugins: [MallaLru],
    malla_lru: [name: :default, memory: 16 * 1024 * 1024, factor: 0.8],
    malla_lru: [name: :tokens, memory: 4 * 1024 * 1024, ttl: 60_000, max_entries: 10_000]

  def get_node(id) do
    lru_fetch({:node, id}, [index: {:parent, id}, coalesce: true], fn ->
      case MyApp.Store.fetch_node(id) do
        {:ok, node} -> {:commit, node}
        {:error, :not_found} -> {:commit, nil, ttl: 5_000}
        {:error, _} = err -> {:ignore, err}
      end
    end)
  end

  def invalidate_node(id) do
    lru_del({:node, id})
  end
end
```

A service starts its plugins in the background. If you need the cache right after the start, wait for it:

```elixir
{:ok, _pid} = MyApp.DirectoryService.start_link()
:ok = MallaLru.wait_ready(MyApp.DirectoryService)

# When warm_on_start: true is configured, pass warmed: true to wait for warming:
:ok = MallaLru.wait_ready(MyApp.DirectoryService, warmed: true)
```

## 3. Calling from Outside the Service

The functions of the service (`lru_get`, `lru_put`...) are also in `MallaLru.Cache`, with the service in `:service_id`:

```elixir
MallaLru.Cache.put(:k1, :v1, service_id: MyApp.DirectoryService, name: :tokens, ttl: 15_000)
{:ok, :v1} = MallaLru.Cache.lookup(:k1, service_id: MyApp.DirectoryService, name: :tokens)
```

These calls go straight to the cache and skip the plugins of the service, `MallaLru.Cluster` among them. Use `MyApp.DirectoryService.lru_put(...)` when they matter.

## 4. Standalone Usage (Without `Malla.Service`)

`MallaLru.Cache` implements `MallaLru.Cache.child_spec/1`, so it can run directly under any standard Elixir `Supervisor`:

```elixir
children = [
  {MallaLru.Cache, service_id: MyApp.Cache, name: :default, memory: 8 * 1024 * 1024, ttl: 60_000}
]

Supervisor.start_link(children, strategy: :one_for_one)

nil = MallaLru.Cache.put(:user_1, %{role: :admin}, service_id: MyApp.Cache)
%{role: :admin} = MallaLru.Cache.get(:user_1, service_id: MyApp.Cache)
```

`MallaLru.Cache.put/3` returns the previous value of the key, or `nil`.

## 5. Choosing Between Read/Write Primitives

| Need | Function | Updates LRU? | Telemetry |
|---|---|---|---|
| Read (`nil` on miss) | `MallaLru.Cache.get/2` | Yes | Yes |
| Unambiguous read (`{:ok, v} \| :error`) | `MallaLru.Cache.lookup/2` | Yes | Yes |
| Read without affecting eviction | `MallaLru.Cache.peek/2` / `MallaLru.Cache.peek_lookup/2` | No | No |
| Presence check without copying value | `MallaLru.Cache.exists?/2` | No | No |
| Remaining TTL (`{:ok, ms \| :infinity} \| :error`) | `MallaLru.Cache.ttl/2` | No | No |
| Refresh LRU / TTL without reading value | `MallaLru.Cache.touch/2` | Yes | No |
| Insert or overwrite | `MallaLru.Cache.put/3` | Yes | `cache_put` |
| Insert only if absent or expired | `MallaLru.Cache.put_new/3` | If inserted | `cache_put` |
| Read-or-load (`coalesce: true` & SWR) | `MallaLru.Cache.fetch/3` | Yes | Yes |
| Batch read / lookup | `MallaLru.Cache.get_many/2` / `MallaLru.Cache.lookup_many/2` | Per hit | Yes |
| Batch write / delete | `MallaLru.Cache.put_many/2` / `MallaLru.Cache.del_many/2` | On write | `cache_put` / `cache_del` |
| Batch read-or-load (SWR & dedup misses) | `MallaLru.Cache.fetch_many/3` | Yes | Yes |
| Atomic integer counters | `MallaLru.Cache.incr/3` / `MallaLru.Cache.decr/3` | Yes | `cache_put` |
| Atomic read-and-delete | `MallaLru.Cache.take/2` | — | `cache_del` |
| Delete key | `MallaLru.Cache.del/2` | — | `cache_del` |
| Lazy cursor iteration | `MallaLru.Cache.stream/1` | No | No |

## 6. Next Steps

- [Architecture and Concurrency](02-architecture-and-concurrency.md): how it works inside.
- [Eviction and Expiration](03-eviction-and-ttl.md): limits, policies, TTL and stale values.
- [Indexes, Fetch, Batches and Counters](04-indexes-and-fetch.md)
- [Comparison and Benchmarks](07-benchmarks.md): against Cachex, Nebulex and ConCache.
- [Cluster Invalidation](08-cluster-invalidation.md): deletes that reach the other nodes.
