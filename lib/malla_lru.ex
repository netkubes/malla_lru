defmodule MallaLru do
  @moduledoc """
  In-memory ETS Least Recently Used (LRU) cache plugin for `Malla.Service`.

  Each configured `:malla_lru` block starts a `MallaLru.Cache` `GenServer` under the
  service's plugin supervisor owning unnamed ETS tables registered in
  `:persistent_term`:

    * `ets_store` (`:set`) — stores
      `{key, value, last_used, queued_at, expires_at, indexes, bin_bytes, soft_expires_at, ttl_ms, compressed?}`.
    * `ets_time` (`tuple()` of `:ordered_set` shards, or `nil` when `eviction_policy: :sampled_lru`) —
      one `{{queued_at, key}, nil}` row per entry, where eviction looks for the least recently used.
    * `ets_index` (`:ordered_set`) — one row per `{index, key}` pair, for secondary-index lookup
      and bulk invalidation.

  Reads and writes hit ETS directly from caller processes for low latency, while
  periodic sweeps expire TTL entries and evict least-recently-used keys whenever
  measured memory exceeds `round(memory * factor)` or entry count exceeds `max_entries`.
  Between sweeps, writers evict too once the cache goes over a margin above those limits.

  ## Quick Start

      defmodule MyApp.CatalogService do
        use Malla.Service,
          plugins: [MallaLru],
          malla_lru: [name: :default, memory: 10 * 1024 * 1024, factor: 0.8],
          malla_lru: [name: :sessions, memory: 4 * 1024 * 1024, ttl: 300_000]

        def get_item(id) do
          lru_fetch(id, [name: :default, index: :items], fn ->
            load_item(id)
          end)
        end
      end

  ## Configuration Options (`:malla_lru`)

  Multiple `:malla_lru` blocks may be supplied on the same service as long as each
  has a distinct `:name`.

    * `:name` (`atom() | String.t()`, default: `:default`) — unique instance identifier
      within the service (non-nil, non-boolean atom or non-empty string).
    * `:memory` (`t:pos_integer/0`, default: `1_048_576`) — memory budget in bytes. Sweeps go down
      to `memory * factor`; between sweeps writers can take it up to about `memory`.
    * `:factor` (`float() | 1`, default: `0.8`) — high-water ratio in `(0.0, 1.0]` at
      which LRU eviction starts (`round(memory * factor)`).
    * `:max_entries` (`t:pos_integer/0 | nil`, default: `nil`) — optional limit of
      entries. Sweeps go down to it; between sweeps there can be 10 % more (at least 64).
    * `:ttl` (`pos_integer() | :infinity | nil`, default: `nil`) — optional default
      time-to-live in milliseconds for entries inserted without an explicit `:ttl`.
    * `:stale_ttl` (`pos_integer() | nil`, default: `nil`) — optional stale-while-revalidate
      grace window in milliseconds after `:ttl` expires (requires a finite `:ttl`).
    * `:sliding_ttl` (`t:boolean/0`, default: `false`) — when `true`, read hits extend
      the entry's expiration timestamp (subject to `:touch_interval`).
    * `:ttl_jitter` (`float() | 0`, default: `0.0`) — uniform fractional jitter in
      `[0.0, 1.0)` applied to finite TTLs to spread expirations across time.
    * `:check_interval` (`t:pos_integer/0`, default: `1_000`) — interval in milliseconds
      between background sweep and `:memory` telemetry ticks.
    * `:eviction_policy` (`:lru | :sampled_lru`, default: `:lru`) — `:lru` maintains exact
      sharded `ets_time` `:ordered_set` tables; `:sampled_lru` omits `ets_time` shards
      and samples candidates from `ets_store` during sweeps for faster writes and lower RAM.
    * `:eviction_samples` (`t:pos_integer/0`, default: `5`) — sample multiplier per batch
      item when `eviction_policy: :sampled_lru`.
    * `:max_entry_bytes` (`t:pos_integer/0 | nil`, default: `nil`) — optional maximum
      encoded entry size in bytes; larger values are rejected without evicting healthy items.
    * `:admission` (`:always | :two_hit`, default: `:always`) — when `:two_hit`, newly seen
      keys require two insertion attempts before admission via a lock-free `MallaLru.Admission`
      doorkeeper filter.
    * `:admission_size` (`t:pos_integer/0 | nil`, default: `nil`) — bit count of the
      `:two_hit` admission filter (rounded up to 64-bit words). By default 16 bits per
      expected entry (`:max_entries`, or one per KB of `:memory`), from 4,096 to 1,048,576.
    * `:compress_threshold` (`t:pos_integer/0 | nil`, default: `nil`) — byte threshold above
      which inserted values are transparently compressed via `:erlang.term_to_binary/2`.
    * `:compress_level` (`1..9`, default: `1`) — zlib compression level when compressing
      entries (default `1` prioritizes speed).
    * `:warm_on_start` (`t:boolean/0`, default: `false`) — runs `warm_fn` or
      `c:MallaLru.lru_warm/1` asynchronously after worker startup.
    * `:warm_fn` (`(-> term()) | (name() -> term()) | mfa() | nil`, default: `nil`) —
      optional zero/one-arity loader function or MFA invoked for cache warming.
    * `:track_binaries` (`t:boolean/0`, default: `true`) — counts off-heap
      reference-counted binaries (`byte_size > 64`) in keys and values, via
      `MallaLru.BinarySize.of/1`, in memory usage and eviction decisions. With `false`
      writes skip that count, and `:memory` does not limit binary data.
    * `:index_concurrency` (`t:boolean/0`, default: `false`) — enables `write_concurrency`
      on `ets_index`, for index writes contended across many cores.
    * `:time_shards` (`t:pos_integer/0`, default: `16`) — number of `:ordered_set` shards
      used for `ets_time` LRU ordering when `eviction_policy: :lru`.
    * `:touch_interval` (`:auto | t:non_neg_integer/0`, default: `:auto`, or `0` with
      `:sliding_ttl`) — how often a `get`/`lookup` hit records the time of use of its entry.
      `:auto` records the first read after each sweep, and more often while writers are
      evicting; the other reads write nothing, so they scale with the number of cores. A
      number is the minimum milliseconds between records, and `0` records every read, for
      strict LRU order.
    * `:telemetry` (`t:boolean/0`, default: `true`) — with `false` the instance emits no
      per-operation `:telemetry` events. `MallaLru.info/1` keeps its counters either way.

  ## See Also

  * `MallaLru.Cache` — core cache operations, batch APIs, secondary indexes, counters, streaming, and diagnostics
  * `MallaLru.Cluster` — opt-in best-effort cluster invalidation across connected nodes
  * `MallaLru.Admission` — lock-free two-hit bloom doorkeeper used when `admission: :two_hit`
  * `MallaLru.Telemetry` — `:telemetry` event reference and optional `Telemetry.Metrics` definitions (`MallaLru.Telemetry.metrics/1`)
  """

  use Malla.Plugin
  alias MallaLru.Cache

  defmodule InstanceNotFound do
    @moduledoc """
    Exception raised when a `MallaLru` operation targets an unknown or stopped cache instance.
    """
    defexception [:service_id, :name, :message]

    @impl true
    def exception(opts) when is_list(opts) do
      srv_id = Keyword.get(opts, :service_id)
      name = Keyword.get(opts, :name, :default)

      %__MODULE__{
        service_id: srv_id,
        name: name,
        message: "MallaLru instance #{inspect(name)} not found for service #{inspect(srv_id)}"
      }
    end
  end

  @optional_callbacks [
    lru_get: 1,
    lru_get: 2,
    lru_lookup: 1,
    lru_lookup: 2,
    lru_peek: 1,
    lru_peek: 2,
    lru_peek_lookup: 1,
    lru_peek_lookup: 2,
    lru_exists?: 1,
    lru_exists?: 2,
    lru_ttl: 1,
    lru_ttl: 2,
    lru_put: 2,
    lru_put: 3,
    lru_put_new: 2,
    lru_put_new: 3,
    lru_del: 1,
    lru_del: 2,
    lru_take: 1,
    lru_take: 2,
    lru_touch: 1,
    lru_touch: 2,
    lru_fetch: 2,
    lru_fetch: 3,
    lru_get_many: 1,
    lru_get_many: 2,
    lru_lookup_many: 1,
    lru_lookup_many: 2,
    lru_put_many: 1,
    lru_put_many: 2,
    lru_del_many: 1,
    lru_del_many: 2,
    lru_fetch_many: 2,
    lru_fetch_many: 3,
    lru_delete_all: 0,
    lru_delete_all: 1,
    lru_get_index_keys: 1,
    lru_get_index_keys: 2,
    lru_get_index_entries: 1,
    lru_get_index_entries: 2,
    lru_del_index: 1,
    lru_del_index: 2,
    lru_incr: 1,
    lru_incr: 2,
    lru_incr: 3,
    lru_decr: 1,
    lru_decr: 2,
    lru_decr: 3,
    lru_stream: 0,
    lru_stream: 1,
    lru_warm: 1,
    lru_on_evict: 4
  ]

  ## ===================================================================
  ## Types
  ## ===================================================================

  @type name :: atom() | String.t()
  @type key :: term()
  @type value :: term()
  @type index :: term()
  @type ttl :: pos_integer() | :infinity | nil

  @type id_opt :: {:service_id, Malla.id()} | {:name, name()}
  @type get_opt :: id_opt() | {:default, term()}
  @type put_opt ::
          id_opt()
          | {:index, index()}
          | {:indexes, [index()]}
          | {:replace_index, boolean()}
          | {:ttl, ttl()}
          | {:stale_ttl, pos_integer() | false | nil}
          | {:ttl_jitter, float() | 0}
          | {:compress, boolean()}
          | {:admit, boolean()}
          | {:cluster_sync, boolean()}
  @type touch_opt ::
          id_opt() | {:ttl, ttl() | :default} | {:stale_ttl, pos_integer() | false | nil}
  @type ttl_opt :: id_opt() | {:soft, boolean()}
  @type fetch_opt ::
          put_opt() | {:coalesce, boolean()} | {:coalesce_timeout, timeout()}
  @type incr_opt ::
          id_opt()
          | {:initial, integer()}
          | {:ttl, ttl()}
          | {:stale_ttl, pos_integer() | false | nil}
          | {:ttl_jitter, float() | 0}
          | {:index, index()}
          | {:indexes, [index()]}
          | {:admit, boolean()}
          | {:cluster_sync, boolean()}
  @type evict_reason :: :memory | :max_entries | :expired
  @type fetch_result ::
          {:commit, value()} | {:commit, value(), keyword()} | {:ignore, value()} | value()
  @type batch_entry :: {key(), value()} | {key(), value(), [put_opt()]}
  @type batch_fetch_result ::
          {:commit, %{optional(key()) => value()} | [batch_entry()]}
          | {:commit, %{optional(key()) => value()} | [batch_entry()], keyword()}
          | {:ignore, %{optional(key()) => value()} | [batch_entry()]}
          | %{optional(key()) => value()}
          | [batch_entry()]

  @instance_schema [
    name: [type: {:custom, __MODULE__, :validate_name, []}, default: :default],
    memory: [type: :pos_integer, default: 1 * 1024 * 1024],
    factor: [type: {:custom, __MODULE__, :validate_factor, []}, default: 0.8],
    max_entries: [type: {:or, [:pos_integer, {:in, [nil]}]}, default: nil],
    ttl: [type: {:custom, __MODULE__, :validate_ttl, []}, default: nil],
    stale_ttl: [type: {:or, [:pos_integer, {:in, [nil]}]}, default: nil],
    sliding_ttl: [type: :boolean, default: false],
    ttl_jitter: [type: {:custom, __MODULE__, :validate_jitter, []}, default: 0.0],
    check_interval: [type: :pos_integer, default: 1_000],
    eviction_policy: [type: {:in, [:lru, :sampled_lru]}, default: :lru],
    eviction_samples: [type: :pos_integer, default: 5],
    max_entry_bytes: [type: {:or, [:pos_integer, {:in, [nil]}]}, default: nil],
    admission: [type: {:in, [:always, :two_hit]}, default: :always],
    admission_size: [type: {:or, [:pos_integer, {:in, [nil]}]}, default: nil],
    compress_threshold: [type: {:or, [:pos_integer, {:in, [nil]}]}, default: nil],
    compress_level: [type: {:in, 1..9}, default: 1],
    warm_on_start: [type: :boolean, default: false],
    warm_fn: [type: {:custom, __MODULE__, :validate_warm_fn, []}, default: nil],
    track_binaries: [type: :boolean, default: true],
    index_concurrency: [type: :boolean, default: false],
    time_shards: [type: :pos_integer, default: 16],
    touch_interval: [type: {:or, [:non_neg_integer, {:in, [:auto, nil]}]}, default: nil],
    telemetry: [type: :boolean, default: true]
  ]

  ## ===================================================================
  ## API
  ## ===================================================================

  @doc "Returns `{name, pid}` pairs for all alive cache worker instances of the service."
  @spec get_instances([{:service_id, Malla.id()}]) :: [{name(), pid()}]
  def get_instances(opts \\ []) do
    srv_id = Malla.get_service_id!(opts)

    case Malla.Service.get_plugin_sup(srv_id, __MODULE__) do
      sup_pid when is_pid(sup_pid) ->
        for {name, pid, _, _} <- Supervisor.which_children(sup_pid),
            is_pid(pid),
            do: {name, pid}

      _ ->
        []
    end
  end

  @doc "Returns total memory usage in bytes (ETS + tracked off-heap binaries) for an instance."
  @spec get_memory([id_opt()]) :: non_neg_integer()
  def get_memory(opts \\ []), do: Cache.get_memory(opts)

  @doc "Returns the current number of entries stored in an instance (including not-yet-swept expired entries)."
  @spec size([id_opt()]) :: non_neg_integer()
  def size(opts \\ []), do: Cache.size(opts)

  @doc "Returns a detailed status, metrics, and configuration map for an instance. See `MallaLru.Cache.info/1`."
  @spec info([id_opt()]) :: map()
  def info(opts \\ []), do: Cache.info(opts)

  @doc "Deletes all entries from an instance."
  @spec delete_all([id_opt()]) :: :ok
  def delete_all(opts \\ []), do: Cache.delete_all(opts)

  @doc "Runs or awaits cache warming for an instance. See `MallaLru.Cache.warm/1`."
  @spec warm([id_opt() | {:timeout, timeout()} | {:warm_fn, term()}]) ::
          {:ok, %{entries: non_neg_integer(), duration_ms: non_neg_integer()}} | {:error, term()}
  def warm(opts \\ []), do: Cache.warm(opts)

  @doc "Returns a lazy stream over unexpired entries in an instance. See `MallaLru.Cache.stream/1`."
  @spec stream([id_opt() | {:batch_size, pos_integer()} | {:keys_only, boolean()}]) ::
          Enumerable.t()
  def stream(opts \\ []), do: Cache.stream(opts)

  @doc """
  Waits until cache instance(s) for `srv_id` have created their ETS tables and
  registered `:persistent_term` metadata.

  Options:
    * `:name` — wait for a specific instance name.
    * `:names` — wait for a list of instance names.
    * `:timeout` — timeout in milliseconds (default: `5_000`).
    * `:interval` — polling interval in milliseconds (default: `10`).
    * `:warmed` — when `true`, also waits until initial warming (`warm_on_start`)
      has completed (default: `false`).

  When neither `:name` nor `:names` is given, waits for all instances configured
  on `srv_id` once `plugin_start/2` has run.
  """
  @spec wait_ready(Malla.id(), keyword()) :: :ok | {:error, :timeout}
  def wait_ready(srv_id, opts \\ []) when is_atom(srv_id) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, 5_000)
    interval = Keyword.get(opts, :interval, 10)
    warmed? = Keyword.get(opts, :warmed, false)
    deadline = System.monotonic_time(:millisecond) + timeout

    explicit_names =
      case {Keyword.fetch(opts, :names), Keyword.fetch(opts, :name)} do
        {{:ok, names}, _} when is_list(names) -> names
        {_, {:ok, name}} -> [name]
        _ -> nil
      end

    do_wait_ready(srv_id, explicit_names, warmed?, deadline, interval)
  end

  ## ===================================================================
  ## Plugin callbacks
  ## ===================================================================

  @impl true
  def plugin_config(_srv_id, config) do
    with {:ok, normalized} <- plugin_do_config(config, []),
         :ok <- check_duplicate_names(normalized) do
      {:ok, normalized}
    end
  end

  @impl true
  def plugin_start(srv_id, config) do
    entries = Keyword.get_values(config, :malla_lru)
    new_names = Enum.map(entries, &Keyword.fetch!(&1, :name))
    old_names = :persistent_term.get({__MODULE__, srv_id, :instances}, [])

    for stale_name <- old_names -- new_names do
      erase_instance_terms(srv_id, stale_name)
    end

    :persistent_term.put({__MODULE__, srv_id, :instances}, new_names)

    children =
      for opts <- entries do
        name = Keyword.fetch!(opts, :name)
        %{id: name, start: {Cache, :start_link, [srv_id, name, [{:standalone, false} | opts]]}}
      end

    if children == [], do: :ok, else: {:ok, children: children}
  end

  @impl true
  def plugin_updated(_srv_id, old_config, new_config) do
    if normalize_config(old_config) == normalize_config(new_config),
      do: :ok,
      else: {:ok, restart: true}
  end

  @impl true
  def plugin_stop(srv_id, config) do
    config_names =
      config
      |> Keyword.get_values(:malla_lru)
      |> Enum.map(&Keyword.get(&1, :name, :default))

    tracked_names = :persistent_term.get({__MODULE__, srv_id, :instances}, [])

    for name <- Enum.uniq(config_names ++ tracked_names) do
      erase_instance_terms(srv_id, name)
    end

    :persistent_term.erase({__MODULE__, srv_id, :instances})
    :ok
  end

  ## ===================================================================
  ## Offered callbacks
  ## ===================================================================

  @doc "Deletes all entries from the default cache instance."
  @callback lru_delete_all() :: :ok | Malla.cont()
  defcb lru_delete_all(), do: dispatch_local(:lru_delete_all, [[]])

  @doc "Deletes all entries from the cache instance selected by `opts`."
  @callback lru_delete_all([id_opt() | {:cluster_sync, boolean()}]) :: :ok | Malla.cont()
  defcb lru_delete_all(opts), do: Cache.delete_all(opts)

  @doc "Returns the cached value for `key`, or computes, optionally caches, and returns `fun.()`."
  @callback lru_fetch(key(), (-> fetch_result())) :: value() | Malla.cont()
  defcb lru_fetch(key, fun) when is_function(fun, 0),
    do: dispatch_local(:lru_fetch, [key, [], fun])

  @doc """
  Returns the cached value for `key`, or computes, optionally caches, and returns `fun.()`.

  See `MallaLru.Cache.fetch/3` for supported options and return tuples (`{:commit, value}`,
  `{:commit, value, opts}`, `{:ignore, value}`, or any plain term).
  """
  @callback lru_fetch(key(), [fetch_opt()], (-> fetch_result())) :: value() | Malla.cont()
  defcb lru_fetch(key, opts, fun) when is_list(opts) and is_function(fun, 0) do
    case Malla.get_service_id(opts) do
      srv_id when is_atom(srv_id) and not is_nil(srv_id) ->
        lookup_fn =
          if has_callback_override?(srv_id, {:lru_lookup, 2}) and
               function_exported?(srv_id, :lru_lookup, 2),
             do: &srv_id.lru_lookup/2,
             else: &Cache.lookup_detailed/2

        put_fn =
          if function_exported?(srv_id, :lru_put, 3),
            do: &srv_id.lru_put(&1, &2, loaded_put_opts(srv_id, &3)),
            else: &Cache.put/3

        Cache.fetch_with(key, opts, fun, lookup_fn, put_fn)

      _ ->
        Cache.fetch(key, opts, fun)
    end
  end

  @doc "Retrieves a key from cache and updates its LRU position. See `MallaLru.Cache.get/2`."
  @callback lru_get(key()) :: value() | nil | Malla.cont()
  defcb lru_get(key), do: dispatch_local(:lru_get, [key, []])

  @doc "Retrieves a key from cache and updates its LRU position. See `MallaLru.Cache.get/2`."
  @callback lru_get(key(), [get_opt()]) :: value() | nil | Malla.cont()
  defcb lru_get(key, opts), do: Cache.get(key, opts)

  @doc "Looks up a key in cache unambiguously (`{:ok, value}` or `:error`). See `MallaLru.Cache.lookup/2`."
  @callback lru_lookup(key()) :: {:ok, value()} | :error | Malla.cont()
  defcb lru_lookup(key), do: dispatch_local(:lru_lookup, [key, []])

  @doc "Looks up a key in cache unambiguously (`{:ok, value}` or `:error`). See `MallaLru.Cache.lookup/2`."
  @callback lru_lookup(key(), [id_opt()]) :: {:ok, value()} | :error | Malla.cont()
  defcb lru_lookup(key, opts), do: Cache.lookup(key, opts)

  @doc "Retrieves a key from cache without updating usage. See `MallaLru.Cache.peek/2`."
  @callback lru_peek(key()) :: value() | nil | Malla.cont()
  defcb lru_peek(key), do: dispatch_local(:lru_peek, [key, []])

  @doc "Retrieves a key from cache without updating usage. See `MallaLru.Cache.peek/2`."
  @callback lru_peek(key(), [get_opt()]) :: value() | nil | Malla.cont()
  defcb lru_peek(key, opts), do: Cache.peek(key, opts)

  @doc "Looks up a key without updating usage (`{:ok, value}` or `:error`). See `MallaLru.Cache.peek_lookup/2`."
  @callback lru_peek_lookup(key()) :: {:ok, value()} | :error | Malla.cont()
  defcb lru_peek_lookup(key), do: dispatch_local(:lru_peek_lookup, [key, []])

  @doc "Looks up a key without updating usage (`{:ok, value}` or `:error`). See `MallaLru.Cache.peek_lookup/2`."
  @callback lru_peek_lookup(key(), [id_opt()]) :: {:ok, value()} | :error | Malla.cont()
  defcb lru_peek_lookup(key, opts), do: Cache.peek_lookup(key, opts)

  @doc "Returns `true` if `key` is present and unexpired. See `MallaLru.Cache.exists?/2`."
  @callback lru_exists?(key()) :: boolean() | Malla.cont()
  defcb lru_exists?(key), do: dispatch_local(:lru_exists?, [key, []])

  @doc "Returns `true` if `key` is present and unexpired. See `MallaLru.Cache.exists?/2`."
  @callback lru_exists?(key(), [id_opt()]) :: boolean() | Malla.cont()
  defcb lru_exists?(key, opts), do: Cache.exists?(key, opts)

  @doc "Returns the remaining TTL in milliseconds for `key`. See `MallaLru.Cache.ttl/2`."
  @callback lru_ttl(key()) :: {:ok, non_neg_integer() | :infinity} | :error | Malla.cont()
  defcb lru_ttl(key), do: dispatch_local(:lru_ttl, [key, []])

  @doc "Returns the remaining TTL in milliseconds for `key`. See `MallaLru.Cache.ttl/2`."
  @callback lru_ttl(key(), [ttl_opt()]) ::
              {:ok, non_neg_integer() | :infinity} | :error | Malla.cont()
  defcb lru_ttl(key, opts), do: Cache.ttl(key, opts)

  @doc "Sets a key in cache. See `MallaLru.Cache.put/3`."
  @callback lru_put(key(), value()) :: value() | nil | Malla.cont()
  defcb lru_put(key, value), do: dispatch_local(:lru_put, [key, value, []])

  @doc "Sets a key in cache. See `MallaLru.Cache.put/3`."
  @callback lru_put(key(), value(), [put_opt()]) :: value() | nil | Malla.cont()
  defcb lru_put(key, value, opts), do: Cache.put(key, value, opts)

  @doc "Inserts a key only if absent or expired. See `MallaLru.Cache.put_new/3`."
  @callback lru_put_new(key(), value()) :: boolean() | Malla.cont()
  defcb lru_put_new(key, value), do: dispatch_local(:lru_put_new, [key, value, []])

  @doc "Inserts a key only if absent or expired. See `MallaLru.Cache.put_new/3`."
  @callback lru_put_new(key(), value(), [put_opt()]) :: boolean() | Malla.cont()
  defcb lru_put_new(key, value, opts), do: Cache.put_new(key, value, opts)

  @doc "Removes a key from cache. See `MallaLru.Cache.del/2`."
  @callback lru_del(key()) :: :ok | Malla.cont()
  defcb lru_del(key), do: dispatch_local(:lru_del, [key, []])

  @doc "Removes a key from cache. See `MallaLru.Cache.del/2`."
  @callback lru_del(key(), [id_opt() | {:cluster_sync, boolean()}]) :: :ok | Malla.cont()
  defcb lru_del(key, opts), do: Cache.del(key, opts)

  @doc "Atomically deletes and returns a key's value. See `MallaLru.Cache.take/2`."
  @callback lru_take(key()) :: {:ok, value()} | :error | Malla.cont()
  defcb lru_take(key), do: dispatch_local(:lru_take, [key, []])

  @doc "Atomically deletes and returns a key's value. See `MallaLru.Cache.take/2`."
  @callback lru_take(key(), [id_opt() | {:cluster_sync, boolean()}]) ::
              {:ok, value()} | :error | Malla.cont()
  defcb lru_take(key, opts), do: Cache.take(key, opts)

  @doc "Refreshes a key's LRU timestamp without returning its value. See `MallaLru.Cache.touch/2`."
  @callback lru_touch(key()) :: boolean() | Malla.cont()
  defcb lru_touch(key), do: dispatch_local(:lru_touch, [key, []])

  @doc "Refreshes a key's LRU timestamp and optionally its TTL. See `MallaLru.Cache.touch/2`."
  @callback lru_touch(key(), [touch_opt()]) :: boolean() | Malla.cont()
  defcb lru_touch(key, opts), do: Cache.touch(key, opts)

  @doc "Retrieves multiple keys into a map. See `MallaLru.Cache.get_many/2`."
  @callback lru_get_many([key()]) :: %{optional(key()) => value()} | Malla.cont()
  defcb lru_get_many(keys), do: dispatch_local(:lru_get_many, [keys, []])

  @doc "Retrieves multiple keys into a map. See `MallaLru.Cache.get_many/2`."
  @callback lru_get_many([key()], [id_opt()]) :: %{optional(key()) => value()} | Malla.cont()
  defcb lru_get_many(keys, opts), do: Cache.get_many(keys, opts)

  @doc "Looks up multiple keys unambiguously. See `MallaLru.Cache.lookup_many/2`."
  @callback lru_lookup_many([key()]) ::
              %{optional(key()) => {:ok, value()} | :error} | Malla.cont()
  defcb lru_lookup_many(keys), do: dispatch_local(:lru_lookup_many, [keys, []])

  @doc "Looks up multiple keys unambiguously. See `MallaLru.Cache.lookup_many/2`."
  @callback lru_lookup_many([key()], [id_opt()]) ::
              %{optional(key()) => {:ok, value()} | :error} | Malla.cont()
  defcb lru_lookup_many(keys, opts), do: Cache.lookup_many(keys, opts)

  @doc "Inserts multiple entries into cache. See `MallaLru.Cache.put_many/2`."
  @callback lru_put_many(Enumerable.t()) :: :ok | Malla.cont()
  defcb lru_put_many(entries), do: dispatch_local(:lru_put_many, [entries, []])

  @doc "Inserts multiple entries into cache. See `MallaLru.Cache.put_many/2`."
  @callback lru_put_many(Enumerable.t(), [put_opt()]) :: :ok | Malla.cont()
  defcb lru_put_many(entries, opts), do: Cache.put_many(entries, opts)

  @doc "Deletes multiple keys from cache. See `MallaLru.Cache.del_many/2`."
  @callback lru_del_many([key()]) :: :ok | Malla.cont()
  defcb lru_del_many(keys), do: dispatch_local(:lru_del_many, [keys, []])

  @doc "Deletes multiple keys from cache. See `MallaLru.Cache.del_many/2`."
  @callback lru_del_many([key()], [id_opt() | {:cluster_sync, boolean()}]) :: :ok | Malla.cont()
  defcb lru_del_many(keys, opts), do: Cache.del_many(keys, opts)

  @doc "Reads multiple keys and computes misses in one batch. See `MallaLru.Cache.fetch_many/3`."
  @callback lru_fetch_many([key()], ([key()] -> batch_fetch_result())) ::
              %{optional(key()) => value()} | Malla.cont()
  defcb lru_fetch_many(keys, fun) when is_function(fun, 1),
    do: dispatch_local(:lru_fetch_many, [keys, [], fun])

  @doc "Reads multiple keys and computes misses in one batch. See `MallaLru.Cache.fetch_many/3`."
  @callback lru_fetch_many([key()], [put_opt()], ([key()] -> batch_fetch_result())) ::
              %{optional(key()) => value()} | Malla.cont()
  defcb lru_fetch_many(keys, opts, fun) when is_list(opts) and is_function(fun, 1) do
    case Malla.get_service_id(opts) do
      srv_id when is_atom(srv_id) and not is_nil(srv_id) ->
        lookup_many_fn =
          if has_callback_override?(srv_id, {:lru_lookup_many, 2}) and
               function_exported?(srv_id, :lru_lookup_many, 2),
             do: &srv_id.lru_lookup_many/2,
             else: &Cache.lookup_many_detailed/2

        put_many_fn =
          if function_exported?(srv_id, :lru_put_many, 2),
            do: &srv_id.lru_put_many(&1, loaded_put_opts(srv_id, &2)),
            else: &Cache.put_many/2

        Cache.fetch_many_with(keys, opts, fun, lookup_many_fn, put_many_fn)

      _ ->
        Cache.fetch_many(keys, opts, fun)
    end
  end

  @doc "Returns keys inserted with an index. See `MallaLru.Cache.get_index_keys/2`."
  @callback lru_get_index_keys(index()) :: [key()] | Malla.cont()
  defcb lru_get_index_keys(index), do: dispatch_local(:lru_get_index_keys, [index, []])

  @doc "Returns keys inserted with an index. See `MallaLru.Cache.get_index_keys/2`."
  @callback lru_get_index_keys(index(), [id_opt()]) :: [key()] | Malla.cont()
  defcb lru_get_index_keys(index, opts), do: Cache.get_index_keys(index, opts)

  @doc "Returns `{key, value}` pairs inserted with an index. See `MallaLru.Cache.get_index_entries/2`."
  @callback lru_get_index_entries(index()) :: [{key(), value()}] | Malla.cont()
  defcb lru_get_index_entries(index), do: dispatch_local(:lru_get_index_entries, [index, []])

  @doc "Returns `{key, value}` pairs inserted with an index. See `MallaLru.Cache.get_index_entries/2`."
  @callback lru_get_index_entries(index(), [id_opt()]) :: [{key(), value()}] | Malla.cont()
  defcb lru_get_index_entries(index, opts), do: Cache.get_index_entries(index, opts)

  @doc "Deletes every key inserted with an index. See `MallaLru.Cache.del_index/2`."
  @callback lru_del_index(index()) :: :ok | Malla.cont()
  defcb lru_del_index(index), do: dispatch_local(:lru_del_index, [index, []])

  @doc "Deletes every key inserted with an index. See `MallaLru.Cache.del_index/2`."
  @callback lru_del_index(index(), [id_opt() | {:cluster_sync, boolean()}]) :: :ok | Malla.cont()
  defcb lru_del_index(index, opts), do: Cache.del_index(index, opts)

  @doc "Atomically increments an integer counter in cache. See `MallaLru.Cache.incr/3`."
  @callback lru_incr(key()) :: integer() | Malla.cont()
  defcb lru_incr(key), do: dispatch_local(:lru_incr, [key, 1, []])

  @doc "Atomically increments an integer counter in cache. See `MallaLru.Cache.incr/3`."
  @callback lru_incr(key(), integer()) :: integer() | Malla.cont()
  defcb lru_incr(key, amount), do: dispatch_local(:lru_incr, [key, amount, []])

  @doc "Atomically increments an integer counter in cache. See `MallaLru.Cache.incr/3`."
  @callback lru_incr(key(), integer(), [incr_opt()]) :: integer() | Malla.cont()
  defcb lru_incr(key, amount, opts), do: Cache.incr(key, amount, opts)

  @doc "Atomically decrements an integer counter in cache. See `MallaLru.Cache.decr/3`."
  @callback lru_decr(key()) :: integer() | Malla.cont()
  defcb lru_decr(key), do: dispatch_local(:lru_decr, [key, 1, []])

  @doc "Atomically decrements an integer counter in cache. See `MallaLru.Cache.decr/3`."
  @callback lru_decr(key(), integer()) :: integer() | Malla.cont()
  defcb lru_decr(key, amount), do: dispatch_local(:lru_decr, [key, amount, []])

  @doc "Atomically decrements an integer counter in cache. See `MallaLru.Cache.decr/3`."
  @callback lru_decr(key(), integer(), [incr_opt()]) :: integer() | Malla.cont()
  defcb lru_decr(key, amount, opts), do: Cache.decr(key, amount, opts)

  @doc "Returns a lazy stream over entries in the default cache instance. See `MallaLru.Cache.stream/1`."
  @callback lru_stream() :: Enumerable.t() | Malla.cont()
  defcb lru_stream(), do: dispatch_local(:lru_stream, [[]])

  @doc "Returns a lazy stream over entries in the selected cache instance. See `MallaLru.Cache.stream/1`."
  @callback lru_stream([id_opt() | {:batch_size, pos_integer()} | {:keys_only, boolean()}]) ::
              Enumerable.t() | Malla.cont()
  defcb lru_stream(opts), do: Cache.stream(opts)

  @doc """
  Optional hook invoked to warm a cache instance when `warm_on_start: true` or
  `MallaLru.warm/1` is called (unless overridden by a per-instance `:warm_fn`).

  Receives `opts` containing `[service_id: srv_id, name: name]`. May either return
  an enumerable of `{key, value}` / `{key, value, opts}` entries (or `{:ok, entries}`)
  to be inserted with `admit: true`, or insert entries directly and return `:ok`.
  """
  @callback lru_warm(keyword()) :: Enumerable.t() | {:ok, Enumerable.t()} | :ok | {:error, term()}
  defcb lru_warm(_opts), do: :ok

  @doc """
  Optional hook invoked when an entry is evicted or expired (`:memory`, `:max_entries`, or `:expired`).

  Exceptions and exits raised here are caught and ignored. Only invoked when overridden
  by a plugin or the host service. Plugins overriding this callback should return `:cont`
  so downstream observers also receive the notification.
  """
  @callback lru_on_evict(key(), value(), evict_reason(), keyword()) :: any() | Malla.cont()
  defcb lru_on_evict(_key, _value, _reason, _opts), do: :ok

  ## ===================================================================
  ## Internal
  ## ===================================================================

  @doc false
  @spec get_ets(keyword()) :: {:ets.tid(), tuple() | nil, :ets.tid()}
  def get_ets(opts \\ []) do
    %{ets_store: ets_store, time_shards: time_shards, ets_index: ets_index} = get_meta!(opts)
    {ets_store, time_shards, ets_index}
  end

  @doc false
  @spec get_meta!(keyword()) :: map()
  def get_meta!(opts \\ []) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError, "expected keyword list options for MallaLru, got: #{inspect(opts)}"
    end

    srv_id = Malla.get_service_id!(opts)
    name = Keyword.get(opts, :name, :default)

    case :persistent_term.get({__MODULE__, srv_id, name, :meta}, nil) do
      nil -> raise InstanceNotFound, service_id: srv_id, name: name
      meta -> meta
    end
  end

  @doc false
  @spec has_callback_override?(Malla.id(), {atom(), non_neg_integer()}) :: boolean()
  def has_callback_override?(srv_id, callback) when is_atom(srv_id) do
    if function_exported?(srv_id, :service, 0) do
      case List.keyfind(srv_id.service().callbacks, callback, 0) do
        {^callback, [_first, _second | _]} -> true
        _ -> false
      end
    else
      false
    end
  end

  @doc false
  @spec validate_instance_opts!(keyword()) :: keyword()
  def validate_instance_opts!(opts) do
    unless is_list(opts) and Keyword.keyword?(opts) do
      raise ArgumentError, "expected keyword list options for MallaLru, got: #{inspect(opts)}"
    end

    with {:ok, validated} <- NimbleOptions.validate(opts, @instance_schema),
         {:ok, checked} <- validate_cross_opts(validated) do
      checked
    else
      {:error, error} -> raise error
    end
  end

  @doc false
  def validate_name(name) when is_atom(name) and not is_nil(name) and not is_boolean(name),
    do: {:ok, name}

  def validate_name(name) when is_binary(name) and byte_size(name) > 0, do: {:ok, name}

  def validate_name(other) do
    {:error, "expected a non-nil atom or non-empty string for :name, got: #{inspect(other)}"}
  end

  @doc false
  def validate_factor(val) when (is_float(val) or is_integer(val)) and val > 0 and val <= 1 do
    {:ok, val * 1.0}
  end

  def validate_factor(other) do
    {:error, "expected a number in (0.0, 1.0] for :factor, got: #{inspect(other)}"}
  end

  @doc false
  def validate_ttl(nil), do: {:ok, nil}
  def validate_ttl(:infinity), do: {:ok, nil}
  def validate_ttl(ms) when is_integer(ms) and ms > 0, do: {:ok, ms}

  def validate_ttl(other) do
    {:error,
     "expected a positive integer (ms), :infinity, or nil for :ttl, got: #{inspect(other)}"}
  end

  @doc false
  def validate_jitter(val) when (is_float(val) or is_integer(val)) and val >= 0 and val < 1 do
    {:ok, val * 1.0}
  end

  def validate_jitter(other) do
    {:error, "expected a number in [0.0, 1.0) for :ttl_jitter, got: #{inspect(other)}"}
  end

  @doc false
  def validate_warm_fn(nil), do: {:ok, nil}
  def validate_warm_fn(fun) when is_function(fun, 0) or is_function(fun, 1), do: {:ok, fun}

  def validate_warm_fn({mod, fun, args} = mfa)
      when is_atom(mod) and is_atom(fun) and is_list(args),
      do: {:ok, mfa}

  def validate_warm_fn(other) do
    {:error,
     "expected a 0/1-arity function, {mod, fun, args}, or nil for :warm_fn, got: #{inspect(other)}"}
  end

  defp validate_cross_opts(validated) do
    stale_ttl = Keyword.get(validated, :stale_ttl)
    ttl = Keyword.get(validated, :ttl)

    if stale_ttl != nil and ttl == nil do
      {:error,
       %NimbleOptions.ValidationError{
         key: :stale_ttl,
         value: stale_ttl,
         message: ":stale_ttl requires a finite :ttl"
       }}
    else
      {:ok, Keyword.update(validated, :touch_interval, nil, &(&1 || default_touch(validated)))}
    end
  end

  # Skipping refreshes would let entries read all the time expire
  defp default_touch(validated), do: if(validated[:sliding_ttl], do: 0, else: :auto)

  # A value loaded on a miss is not a change: broadcasting it would delete it from the nodes
  # that already loaded it, which would load it again and delete it here, and so on.
  defp loaded_put_opts(srv_id, opts) do
    if :persistent_term.get({MallaLru.Cluster, srv_id}, nil) == nil,
      do: opts,
      else: Keyword.put_new(opts, :cluster_sync, false)
  end

  defp dispatch_local(fun, args) do
    srv_id = Malla.get_service_id() || Malla.Application.get_default_service_id()

    if is_atom(srv_id) and not is_nil(srv_id) and function_exported?(srv_id, :service_cb_in, 3) do
      Malla.local(srv_id, fun, args)
    else
      apply(__MODULE__, fun, args)
    end
  end

  defp erase_instance_terms(srv_id, name) do
    :persistent_term.erase({__MODULE__, srv_id, name, :ets})
    :persistent_term.erase({__MODULE__, srv_id, name, :meta})
  end

  defp do_wait_ready(srv_id, explicit_names, warmed?, deadline, interval) do
    names =
      case explicit_names do
        nil ->
          case :persistent_term.get({__MODULE__, srv_id, :instances}, nil) do
            nil ->
              if :persistent_term.get({__MODULE__, srv_id, :default, :meta}, nil) != nil,
                do: [:default],
                else: nil

            list ->
              list
          end

        list ->
          list
      end

    ready? =
      case names do
        nil ->
          false

        list ->
          Enum.all?(list, fn name ->
            case :persistent_term.get({__MODULE__, srv_id, name, :meta}, nil) do
              %{pid: pid, ets_store: ets_store} = meta ->
                is_pid(pid) and Process.alive?(pid) and :ets.info(ets_store, :id) != :undefined and
                  (not warmed? or Cache.warmed?(meta))

              nil ->
                false
            end
          end)
      end

    if ready? do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        {:error, :timeout}
      else
        Process.sleep(interval)
        do_wait_ready(srv_id, explicit_names, warmed?, deadline, interval)
      end
    end
  end

  defp plugin_do_config([], acc), do: {:ok, Enum.reverse(acc)}

  defp plugin_do_config([{:malla_lru, opts} | rest], acc) do
    if is_list(opts) and Keyword.keyword?(opts) do
      with {:ok, validated} <- NimbleOptions.validate(opts, @instance_schema),
           {:ok, checked} <- validate_cross_opts(validated) do
        plugin_do_config(rest, [{:malla_lru, checked} | acc])
      end
    else
      {:error,
       %NimbleOptions.ValidationError{
         key: :malla_lru,
         value: opts,
         message: "expected a keyword list for :malla_lru, got: #{inspect(opts)}"
       }}
    end
  end

  defp plugin_do_config([other | rest], acc), do: plugin_do_config(rest, [other | acc])

  defp check_duplicate_names(config) do
    config
    |> Keyword.get_values(:malla_lru)
    |> Enum.reduce_while(MapSet.new(), fn opts, seen ->
      name = Keyword.fetch!(opts, :name)

      if MapSet.member?(seen, name),
        do: {:halt, {:error, {:duplicate_instance_name, name}}},
        else: {:cont, MapSet.put(seen, name)}
    end)
    |> case do
      {:error, _} = err -> err
      _seen -> :ok
    end
  end

  defp normalize_config(config) do
    config
    |> Keyword.get_values(:malla_lru)
    |> Enum.map(fn
      opts when is_list(opts) -> Enum.sort(opts)
      other -> other
    end)
    |> Enum.sort_by(fn
      opts when is_list(opts) -> Keyword.get(opts, :name, :default)
      other -> other
    end)
  end
end
