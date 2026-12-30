# Building Plugins

Every operation of `MallaLru` in a service is a callback (`lru_get/2`, `lru_put/3`...), so another
plugin can change what it does: declare `plugin_deps: [MallaLru]` and implement the ones you need.
`{:cont, args}` goes on with other arguments, `:cont` with the same ones, and anything else is the
result.

## Example: a cache for each tenant

This plugin adds a `:tenant` option that keeps the keys and indexes of each tenant apart:

```elixir
defmodule MyApp.TenantCache do
  use Malla.Plugin, plugin_deps: [MallaLru]

  defcb lru_get(key, opts), do: on_key(key, opts, &[&1, &2])
  defcb lru_lookup(key, opts), do: on_key(key, opts, &[&1, &2])
  defcb lru_put(key, value, opts), do: on_key(key, opts, &[&1, value, &2])
  defcb lru_del(key, opts), do: on_key(key, opts, &[&1, &2])
  defcb lru_del_index(index, opts), do: on_key(index, opts, &[&1, &2])
  defcb lru_fetch(key, opts, fun), do: on_key(key, opts, &[&1, &2, scope_result(fun, opts)])

  defcb lru_fetch_many(keys, opts, fun) do
    case Keyword.pop(opts, :tenant) do
      {nil, _} ->
        :cont

      {tenant, rest} ->
        load = fn missing -> scope_map(fun.(unscope(missing)), tenant) end

        keys
        |> Enum.map(&{:tenant, tenant, &1})
        |> MallaLru.lru_fetch_many(scope_indexes(rest, tenant), load)
        |> Map.new(fn {{:tenant, _, key}, value} -> {key, value} end)
    end
  end

  # The option goes away, so that the operations that `fetch` calls do not scope the key again
  defp on_key(key, opts, args) do
    case Keyword.pop(opts, :tenant) do
      {nil, _} -> :cont
      {tenant, rest} -> {:cont, args.({:tenant, tenant, key}, scope_indexes(rest, tenant))}
    end
  end

  defp scope_indexes(opts, tenant) do
    Enum.map(opts, fn
      {:index, index} when index != nil -> {:index, {:tenant, tenant, index}}
      {:indexes, list} when is_list(list) -> {:indexes, for(i <- list, i != nil, do: {:tenant, tenant, i})}
      other -> other
    end)
  end

  # The loader can add indexes too
  defp scope_result(fun, opts) do
    fn ->
      case {fun.(), opts[:tenant]} do
        {{:commit, value, extra}, tenant} when tenant != nil ->
          {:commit, value, scope_indexes(extra, tenant)}

        {result, _} ->
          result
      end
    end
  end

  defp unscope(keys), do: for({:tenant, _, key} <- keys, do: key)

  defp scope_map({:commit, entries, extra}, tenant),
    do: {:commit, scope_entries(entries, tenant), scope_indexes(extra, tenant)}

  defp scope_map({:commit, entries}, tenant), do: {:commit, scope_entries(entries, tenant)}
  defp scope_map({:ignore, entries}, tenant), do: {:ignore, scope_entries(entries, tenant)}
  defp scope_map(entries, tenant), do: scope_entries(entries, tenant)

  defp scope_entries(entries, tenant) do
    Enum.map(entries, fn
      {k, v, entry_opts} -> {{:tenant, tenant, k}, v, scope_indexes(entry_opts, tenant)}
      {k, v} -> {{:tenant, tenant, k}, v}
    end)
  end
end
```

```elixir
defmodule MyApp.Tenants do
  use Malla.Service, plugins: [MyApp.TenantCache], malla_lru: [name: :default]
end

MyApp.Tenants.lru_put(:logo, "a.png", tenant: :a)
nil = MyApp.Tenants.lru_get(:logo, tenant: :b)
```

What to know when writing one:

1. **Implement the callbacks with all the arguments.** `lru_get(:k)` calls `lru_get/2`,
   `lru_put(:k, :v)` calls `lru_put/3`, and so on.
2. **Cover every operation that your service uses**, also `lru_take/2`, `lru_touch/2`, `lru_incr/3`,
   `lru_get_many/2`, `lru_put_many/2` or `lru_get_index_keys/2`. The one you forget goes to the bare key.
3. **`lru_fetch/3` calls `lru_lookup/2` and `lru_put/3`** of the service, with the key it got. Change the
   key in `lru_fetch/3` itself, as above: `coalesce: true` joins the callers by that key, and
   without it two tenants would share a load.
4. **Put plugins that change keys before `MallaLru.Cluster`** in `plugins:`, or declare
   `plugin_deps: [MallaLru, {MallaLru.Cluster, optional: true}]`, so that the other nodes get the final keys.

## Observing Evictions and Expirations (`c:MallaLru.lru_on_evict/4`)

Implement `c:MallaLru.lru_on_evict/4` on a service or dependent plugin to react whenever entries leave the cache due to `:memory`, `:max_entries`, or `:expired` (note that explicit deletes via `MallaLru.Cache.del/2`, `MallaLru.Cache.del_many/2`, `MallaLru.Cache.take/2`, `MallaLru.Cache.del_index/2`, or `MallaLru.delete_all/1` do not trigger `lru_on_evict/4`):

```elixir
defmodule MyApp.CacheAuditPlugin do
  use Malla.Plugin, plugin_deps: [MallaLru]
  require Logger

  defcb lru_on_evict(key, _value, reason, opts) do
    Logger.info("Evicted #{inspect(key)} from #{inspect(opts[:name])} (#{reason})")
    :cont
  end
end
```

The callback runs in the process of the cache, so keep it short: hand slow work to another process. While it is implemented, writers do not evict and only ask for a sweep, so a long burst can take the cache over its [limits](03-eviction-and-ttl.md#limits). Exceptions inside it are ignored.

## Custom Warmers (`c:MallaLru.lru_warm/1`)

Services or plugins can implement `c:MallaLru.lru_warm/1` to preload entries when `warm_on_start: true` or `MallaLru.warm/1` runs:

```elixir
defcb lru_warm(opts) do
  case opts[:name] do
    :default -> {:ok, load_initial_entries()}
    _other -> :ok
  end
end
```

See [Cluster Invalidation](08-cluster-invalidation.md) for the built-in `MallaLru.Cluster` plugin built using `plugin_deps: [MallaLru]`.
