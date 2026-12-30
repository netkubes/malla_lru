defmodule MallaLru.Telemetry do
  @moduledoc """
  `:telemetry` event reference and optional `Telemetry.Metrics` definitions for `MallaLru`.

  Events are emitted directly via `:telemetry.execute/3` using precomputed service metadata
  (`:cluster`, `:node`, `:host`, `:service`) from `Malla.get_service_meta/1` merged with
  instance-specific fields such as `:name`.

  ## Events

  | Event | Measurements | Metadata | When |
  |---|---|---|---|
  | `[:malla_lru, :cache_hit]` | `%{counter: 1}` | `:name`, `:service`, ... | On each `get`/`lookup`/`fetch` cache hit |
  | `[:malla_lru, :cache_miss]` | `%{counter: 1}` | `:name`, `:service`, ... | On each `get`/`lookup`/`fetch` cache miss |
  | `[:malla_lru, :cache_total]` | `%{counter: 1}` | `:name`, `:service`, ... | On each `get`/`lookup`/`fetch` lookup |
  | `[:malla_lru, :cache_put]` | `%{counter: 1}` | `:name`, `:service`, ... | When an entry is persisted via `put`, `put_new`, `put_many`, `incr`, or `decr` |
  | `[:malla_lru, :cache_del]` | `%{counter: 1}` | `:name`, `:service`, ... | When an existing entry is removed via `del`, `del_many`, `take`, or `del_index` |
  | `[:malla_lru, :cache_removal]` | `%{counter: 1}` | `:name`, `:service`, ... | On each entry evicted for `:memory` or `:max_entries` |
  | `[:malla_lru, :cache_expired]` | `%{counter: 1}` | `:name`, `:service`, ... | On each entry expired by TTL (lazy or active sweep) |
  | `[:malla_lru, :cache_swr_refresh]` | `%{counter: 1}` | `:name`, `:service`, ... | When a stale hit schedules a background SWR refresh |
  | `[:malla_lru, :cache_rejected]` | `%{counter: 1}` | `:name`, `:service`, `:reason`, ... | When an insert is rejected by `:max_entry_bytes` or `:admission` |
  | `[:malla_lru, :cache_warm]` | `%{entries: n, duration_ms: ms}` | `:name`, `:service`, ... | When an instance warming run finishes |
  | `[:malla_lru, :memory]` | `%{bytes: n, used: pct}` | `:name`, `:service`, ... | Periodically every `check_interval` ms |
  | `[:malla_lru, :cluster_broadcast]` | `%{nodes: n}` | `:name`, `:service`, `:op`, ... | When `MallaLru.Cluster` broadcasts an invalidation to remote nodes |
  | `[:malla_lru, :cluster_receive]` | `%{counter: 1}` | `:name`, `:service`, `:op`, ... | When `MallaLru.Cluster` applies a remote invalidation locally |

  ## Metrics

  When the optional `:telemetry_metrics` dependency is available, `metrics/1` returns
  `Telemetry.Metrics` definitions suitable for reporters such as Prometheus
  (`TelemetryMetricsPrometheus`) or `Phoenix.LiveDashboard` (pass `:extra_tags` to
  append additional metadata tag atoms):

      children = [
        {TelemetryMetricsPrometheus, metrics: MallaLru.Telemetry.metrics()}
      ]
  """

  if Code.ensure_loaded?(Telemetry.Metrics) do
    alias Telemetry.Metrics

    @doc """
    Returns `Telemetry.Metrics` definitions for all `MallaLru` telemetry events.

    Available when the optional `:telemetry_metrics` dependency is present.

    Options:
      * `:extra_tags` - additional tag atoms appended to each metric's `:tags` list.
    """
    @spec metrics(keyword()) :: [Telemetry.Metrics.t()]
    def metrics(opts \\ []) do
      extra_tags = Keyword.get(opts, :extra_tags, [])

      [
        Metrics.counter("malla_lru.cache_hit.counter",
          description: "Cache hits across MallaLru instances",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_miss.counter",
          description: "Cache misses across MallaLru instances",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_total.counter",
          description: "Total cache lookups across MallaLru instances",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_put.counter",
          description: "Cache writes across MallaLru instances",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_del.counter",
          description: "Explicit cache deletions across MallaLru instances",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_removal.counter",
          description: "LRU evictions for memory or max_entries bounds",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_expired.counter",
          description: "TTL expirations across MallaLru instances",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_swr_refresh.counter",
          description: "Background stale-while-revalidate refreshes triggered",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cache_rejected.counter",
          description: "Writes rejected by max_entry_bytes or admission filter",
          tags: [:service, :name, :reason] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.last_value("malla_lru.cache_warm.entries",
          description: "Entries loaded during the most recent cache warm run",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.last_value("malla_lru.cache_warm.duration_ms",
          description: "Duration in milliseconds of the most recent cache warm run",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.last_value("malla_lru.memory.bytes",
          description: "Measured cache memory usage in bytes",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.last_value("malla_lru.memory.used",
          description: "Percentage of configured memory budget used",
          tags: [:service, :name] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.sum("malla_lru.cluster_broadcast.nodes",
          description: "Remote cluster nodes notified for cache invalidations",
          tags: [:service, :name, :op] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_lru.cluster_receive.counter",
          description: "Remote cluster invalidations applied locally",
          tags: [:service, :name, :op] ++ extra_tags,
          tag_values: &tag_values/1
        )
      ]
    end
  end

  @doc false
  @spec tag_values(map()) :: map()
  def tag_values(metadata) do
    Map.new(metadata, fn
      {:service, service} when is_atom(service) -> {:service, Malla.get_service_name(service)}
      {:name, name} -> {:name, to_string(name)}
      {:op, op} -> {:op, to_string(op)}
      {:reason, reason} -> {:reason, to_string(reason)}
      other -> other
    end)
  end
end
