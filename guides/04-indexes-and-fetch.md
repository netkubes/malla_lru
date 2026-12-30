# Indexes, Fetch, Batches and Counters

## Secondary Indexes

An index groups entries, to list them or delete them together. The cost depends on the size of the group and hardly on that of the cache. In exchange, each index of an entry adds a row to a table: writes with an index take longer and use more memory (see the [figures](07-benchmarks.md#groups)), so use them for groups that you do delete or list.

### Single and Multiple Indexes

Pass `:index` for a single index term or `:indexes` for a list of index terms:

```elixir
MyService.lru_put({:profile, user_id}, profile, index: {:tenant, tenant_id})
MyService.lru_put({:perms, user_id}, perms, indexes: [{:tenant, tenant_id}, {:user, user_id}])
```

- `index: nil` (and `nil` elements inside `indexes:`) are ignored as absent.
- `index: false` is preserved as a valid index term.

### Index Immutability & `replace_index: true`

By default, updating an existing, unexpired key with a different set of indexes raises `MallaLru.Cache.IndexCannotBeUpdated` without mutating the cache or emitting `[:malla_lru, :cache_put]`. When moving a key to new indexes intentionally, pass `replace_index: true`:

```elixir
MyService.lru_put({:doc, doc_id}, doc, index: {:folder, :new_folder}, replace_index: true)
```

### Safe Lookup, Entries, & Bulk Invalidation

- `MallaLru.Cache.get_index_keys/2` filters out expired keys and verifies live `ets_store` membership before returning keys.
- `MallaLru.Cache.get_index_entries/2` returns decoded `{key, value}` pairs in a single pass.
- `MallaLru.Cache.del_index/2` deletes only keys whose live `ets_store` record still includes that index, removes their remaining index/time rows and tracked binary accounting, and cleans up any stale `ets_index` rows.

## Fetch, Coalescing & Stale-While-Revalidate

`MallaLru.Cache.fetch/3` (and `c:MallaLru.lru_fetch/3`) implements read-through caching using `MallaLru.Cache.lookup/2` semantics internally, so `nil` return values cache accurately without triggering repeated loader runs.

### Loader Return Contract

`fun.()` can return:

- `{:commit, value}` — stores `value` using `opts` and returns `value`.
- `{:commit, value, extra_opts}` — merges `extra_opts` on top of `opts` (for dynamic `:ttl`, `:stale_ttl`, or `:index`) and stores `value`.
- `{:ignore, value}` — skips caching and returns `value` directly (ideal for transient `{:error, reason}` responses).
- `value` (any other term, including `nil` or `{:ok, term}`) — stores `value` using `opts` and returns `value`.

> #### Errors are values {: .warning}
>
> A loader that returns `{:error, reason}` as it is gets the error cached for the whole TTL. Return
> `{:ignore, {:error, reason}}` so that the next call tries again.

### Single-Flight Coalescing (`coalesce: true`)

On cold misses under high concurrency, pass `coalesce: true` to coordinate misses through the `MallaLru.Cache` `GenServer`:

```elixir
MyService.lru_fetch({:report, id}, [ttl: 60_000, stale_ttl: 300_000, coalesce: true], fn ->
  case MyApp.Reports.build(id) do
    {:ok, data} -> {:commit, data, index: {:org, data.org_id}}
    {:error, :unavailable} = err -> {:ignore, err}
  end
end)
```

1. **Hits do not wait**: `fetch/3` first looks in ETS from the calling process.
2. **Stale hits serve instantly (`:stale_ttl`)**: When an entry is in its stale grace window, callers immediately receive the cached value while at most one background task per key runs the loader to refresh it.
3. **One load per key (`coalesce: true`)**: one of the callers runs the loader and the others wait for its result, or its exception. If that caller dies, the next one takes over. Those waiting give up after `:coalesce_timeout` (30 seconds by default). It works within a node: each node of a cluster loads its own.

If the key, one of its indexes, or the whole cache is deleted while the loader runs, the value is returned to the callers but not stored: it may predate the change that caused the delete.

## Batch Operations & Lazy Streaming

Several keys in one call:

- `MallaLru.Cache.get_many/2` — returns `%{key => value}` for present, unexpired keys.
- `MallaLru.Cache.lookup_many/2` — returns `%{key => {:ok, value} | :error}` for all requested keys.
- `MallaLru.Cache.put_many/2` — accepts any enumerable of `{key, value}` or `{key, value, entry_opts}` tuples (including maps and keyword lists).
- `MallaLru.Cache.del_many/2` — removes multiple keys and emits `:cache_del` for each live deleted key.
- `MallaLru.Cache.fetch_many/3` — looks up `keys` in one pass, deduplicates misses, triggers SWR background refreshes for stale entries, and invokes `fun.(missing_keys)` once only if `missing_keys != []`. `fun.()` may return `{:commit, %{key => value}}`, `{:commit, %{key => value}, extra_opts}`, `{:ignore, result}` (skips writes and returns `result`), or a plain `%{key => value}` map (omitted keys are not stored):

```elixir
users =
  MyService.lru_fetch_many(user_ids, [ttl: 60_000], fn missing_ids ->
    loaded = MyApp.Users.load_map(missing_ids)
    {:commit, loaded}
  end)
```

For full-cache inspection or offline export, `MallaLru.Cache.stream/1` returns a lazy `Stream` over unexpired entries (`batch_size: 200`, `keys_only: false`) without modifying LRU order or hit/miss metrics:

```elixir
active_sessions =
  MyService.lru_stream(name: :sessions, keys_only: true, batch_size: 500)
  |> Enum.take(1_000)
```

## Atomic Integer Counters

Use `MallaLru.Cache.incr/3` and `MallaLru.Cache.decr/3` for counters and quotas:

```elixir
# Increment by 1 (initializes missing or expired key to initial + amount = 1)
count = MyService.lru_incr({:rate, ip}, 1, initial: 0, ttl: 60_000)

# Decrement by 2
remaining = MyService.lru_decr({:quota, tenant_id}, 2)
```

Counters default to `admit: true` (bypassing `:two_hit` admission filters unless `admit: false` is passed) and raise `ArgumentError` if the key holds a non-integer or compressed value. Any `:ttl`, `:stale_ttl`, `:ttl_jitter`, `:index`, or `:indexes` options apply when initializing a missing or expired counter; increments on an existing counter preserve its indexes and expiration (or refresh its remaining TTL when `sliding_ttl: true`).
