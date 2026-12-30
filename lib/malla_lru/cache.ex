defmodule MallaLru.Cache do
  @moduledoc """
  ETS-backed LRU cache server and direct caller API for `MallaLru`.

  Each instance runs a `MallaLru.Cache` `GenServer` that owns unnamed ETS
  tables registered in `:persistent_term`:

    * **Direct ETS fast path**: `get/2`, `lookup/2`, `peek/2`, `peek_lookup/2`,
      `exists?/2`, `ttl/2`, `put/3`, `put_new/3`, `del/2`, `take/2`, `touch/2`,
      `get_many/2`, `lookup_many/2`, `put_many/2`, `del_many/2`, `incr/3`,
      `decr/3`, `get_index_keys/2`, `get_index_entries/2`, `del_index/2`,
      `delete_all/1`, `size/1`, `get_memory/1`, `info/1`, and `stream/1`
      execute directly in the caller process without bottlenecking on the
      `GenServer`.
    * **Eviction policies**: `:lru` keeps one `{time, key}` row per entry in `:time_shards`
      `:ordered_set` tables. Reads and overwrites leave the row alone and only record the
      last use in the entry; eviction moves the rows of the entries used since, so it
      follows the exact LRU order. `:sampled_lru` has no such rows and evicts the least
      recently used of a sample.
    * **Background sweep**: every `check_interval` milliseconds (default `1_000`),
      the `GenServer` expires timed-out entries, emits `[:malla_lru, :memory]`, and evicts
      while memory exceeds `round(memory * factor)` or the entry count exceeds `max_entries`.
    * **Limits between sweeps**: writers that find the cache over a margin above its limits
      evict a few entries before going on, so they cannot outrun the sweeps.
    * **Coalescing & Stale-While-Revalidate**: on a miss in `fetch/3`,
      `coalesce: true` coordinates concurrent callers via the `GenServer` so
      the loader runs once; when `:stale_ttl` is configured, stale hits return
      immediately and trigger a single background refresh.
  """

  use GenServer
  require Logger

  alias MallaLru.Admission

  defmodule IndexCannotBeUpdated do
    @moduledoc """
    Exception raised when `MallaLru.Cache.put/3` attempts to change a key's secondary
    indexes without `replace_index: true`.
    """
    defexception [:key, :old_indexes, :new_indexes, :message]
  end

  @default_coalesce_timeout 30_000
  @periodic_expire_limit 500
  @periodic_evict_limit 10_000
  @periodic_work_limit 20_000
  @periodic_compact_limit 2_000
  @max_swr_concurrency 64
  @encoded_key :malla_lru_encoded_key
  @stale_seen {__MODULE__, :stale_seen}

  @atomic_has_expiring 1
  @atomic_has_on_evict 2
  @atomic_warmed 3
  @atomic_epoch 4
  @atomic_recount 5
  @atomic_swr_log 6
  @atomic_mark 7
  @atomic_sweep_asked 8
  @atomic_count 8

  @stat_hits 1
  @stat_misses 2
  @stat_puts 3
  @stat_dels 4
  @stat_evictions 5
  @stat_expirations 6
  @stat_coalesced 7
  @stat_swr_refreshes 8
  @stat_rejected 9
  @stat_count 9

  # `room` array: see `charge/3`
  @room_left 1
  @room_avg 2
  @room_over 3
  @room_measure 4
  @room_count 4
  @room_step 16
  @room_unknown 64
  @assist_evictions 64
  @assist_work 512

  # Slots of the `invalidations` array: see `load_token/3`
  @inval_all 1
  @inval_any_index 2
  @inval_slots 1_024

  # `swr_asked` array: see `ask_refresh?/2`
  @swr_slots 512
  @swr_ask_interval 10
  @word32 4_294_967_296

  ## ===================================================================
  ## Types
  ## ===================================================================

  @type key :: MallaLru.key()
  @type value :: MallaLru.value()
  @type index :: MallaLru.index()
  @type id_opt :: MallaLru.id_opt()
  @type get_opt :: MallaLru.get_opt()
  @type put_opt :: MallaLru.put_opt()
  @type touch_opt :: MallaLru.touch_opt()
  @type ttl_opt :: MallaLru.ttl_opt()
  @type fetch_opt :: MallaLru.fetch_opt()
  @type incr_opt :: MallaLru.incr_opt()
  @type fetch_result :: MallaLru.fetch_result()
  @type batch_fetch_result :: MallaLru.batch_fetch_result()

  ## ===================================================================
  ## Public Read API
  ## ===================================================================

  @doc """
  Retrieves the value for `key` and refreshes its LRU timestamp (subject to `:touch_interval`
  and `:sliding_ttl`).

  Returns `Keyword.get(opts, :default, nil)` if the key is absent or expired.
  Use `lookup/2` when you need to distinguish a missing key from a cached `nil`.
  """
  @spec get(key(), [get_opt()]) :: value() | nil
  def get(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    default = Keyword.get(opts, :default)

    case do_lookup(meta, key, true) do
      {:ok, value} -> value
      :error -> default
    end
  end

  @doc """
  Looks up `key`, returning `{:ok, value}` if found and unexpired, or `:error` otherwise.

  Updates the entry's LRU timestamp (and expiration when `sliding_ttl: true`, subject
  to `:touch_interval`) and emits `[:malla_lru, :cache_total]` and
  `[:malla_lru, :cache_hit]` / `[:malla_lru, :cache_miss]`.
  """
  @spec lookup(key(), [id_opt()]) :: {:ok, value()} | :error
  def lookup(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    do_lookup(meta, key, true)
  end

  @doc false
  @spec lookup_detailed(key(), [id_opt()]) :: {:fresh, value()} | {:stale, value()} | :error
  def lookup_detailed(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    do_lookup_detailed(meta, key, true)
  end

  @doc """
  Retrieves the value for `key` without updating its LRU timestamp or emitting hit/miss metrics.

  Returns `Keyword.get(opts, :default, nil)` if the key is absent or expired.
  """
  @spec peek(key(), [get_opt()]) :: value() | nil
  def peek(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    default = Keyword.get(opts, :default)

    case do_lookup(meta, key, false) do
      {:ok, value} -> value
      :error -> default
    end
  end

  @doc """
  Looks up `key` without updating its LRU timestamp or emitting hit/miss metrics.

  Returns `{:ok, value}` if found and unexpired, or `:error` otherwise.
  """
  @spec peek_lookup(key(), [id_opt()]) :: {:ok, value()} | :error
  def peek_lookup(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    do_lookup(meta, key, false)
  end

  @doc """
  Returns `true` if `key` exists and is unexpired, or `false` otherwise.

  Does not update LRU ordering or emit hit/miss metrics.
  """
  @spec exists?(key(), [id_opt()]) :: boolean()
  def exists?(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)

    key = encode_key(key)

    try do
      case lookup_time_and_expiry(meta.ets_store, key) do
        {:ok, last_time, expires_at} ->
          if expired?(expires_at) do
            expire_if_matching(meta, key, last_time)
            false
          else
            true
          end

        :error ->
          false
      end
    rescue
      ArgumentError -> false
    end
  end

  @doc """
  Returns the remaining time-to-live in milliseconds for `key`, `{:ok, :infinity}`
  when the entry never expires, or `:error` if `key` is absent or expired.

  ## Options

    * `:soft` — when `true` and `:stale_ttl` is configured on the entry, returns the
      remaining fresh TTL until stale-while-revalidate refresh triggers (default: `false`,
      which returns remaining hard lifetime).
  """
  @spec ttl(key(), [ttl_opt()]) :: {:ok, non_neg_integer() | :infinity} | :error
  def ttl(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    soft? = Keyword.get(opts, :soft, false)

    unless is_boolean(soft?) do
      raise ArgumentError, "expected boolean for :soft option, got: #{inspect(soft?)}"
    end

    key = encode_key(key)

    try do
      case :ets.lookup(meta.ets_store, key) do
        [] ->
          :error

        [
          {^key, _val, last_time, _queued_at, expires_at, _idx, _bin, soft_expires_at, _ttl,
           _comp}
        ] ->
          now_ms = mono_now()

          if expires_at != :infinity and now_ms >= expires_at do
            expire_if_matching(meta, key, last_time)
            :error
          else
            target =
              if soft? and is_integer(soft_expires_at),
                do: soft_expires_at,
                else: expires_at

            case target do
              :infinity -> {:ok, :infinity}
              ts -> {:ok, max(ts - now_ms, 0)}
            end
          end
      end
    rescue
      ArgumentError -> :error
    end
  end

  ## ===================================================================
  ## Public Write & Delete API
  ## ===================================================================

  @doc """
  Inserts or updates `key` with `value`, returning the previous unexpired value or `nil`.

  ## Options

    * `:index` — single secondary index term (`nil` is treated as no index).
    * `:indexes` — list of secondary index terms (`nil` elements are ignored).
    * `:replace_index` — when `true`, replaces any existing indexes on `key` instead
      of raising `MallaLru.Cache.IndexCannotBeUpdated` (default: `false`).
    * `:ttl` — entry TTL in milliseconds, `:infinity` to never expire, or `nil` to use
      the instance default `:ttl`. Note that overriding `:ttl` alone still inherits
      the instance default `:stale_ttl` unless `stale_ttl: false` or an explicit
      `:stale_ttl` is also passed.
    * `:stale_ttl` — stale-while-revalidate grace window in milliseconds after `:ttl`,
      or `false` to disable instance-level `:stale_ttl` for this entry.
    * `:ttl_jitter` — override fractional jitter in `[0.0, 1.0)` for this write.
    * `:compress` — `true` forces compression, `false` disables compression for this write.
    * `:admit` — when `true`, bypasses any `:two_hit` admission filter.
    * `:service_id` / `:name` — target instance selectors.
  """
  @spec put(key(), value(), [put_opt()]) :: value() | nil
  def put(key, value, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    put_with_meta(meta, key, value, opts)
  end

  @doc """
  Inserts `key` with `value` only if `key` is currently absent or expired.

  Returns `true` if inserted, or `false` if an unexpired entry already exists,
  the entry is rejected by `:max_entry_bytes` or `:admission`, or the instance
  tables are restarting. Accepts the same options as `put/3`.
  """
  @spec put_new(key(), value(), [put_opt()]) :: boolean()
  def put_new(key, value, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    key = encode_key(key)
    indexes = extract_indexes!(opts)
    {soft_expires_at, expires_at, ttl_ms} = resolve_ttls!(opts, meta)
    {stored_value, compressed?, est_bytes} = encode_value(value, meta, opts)

    if exceeds_max_entry_bytes?(meta, est_bytes) do
      emit_rejected(meta, :max_entry_bytes)
      false
    else
      bin_bytes = entry_bin_bytes(meta, key, stored_value)
      admit_bypass? = Keyword.get(opts, :admit, false)

      try do
        do_put_new(
          meta,
          key,
          stored_value,
          compressed?,
          expires_at,
          soft_expires_at,
          ttl_ms,
          indexes,
          bin_bytes,
          admit_bypass?
        )
      rescue
        e in ArgumentError ->
          if :ets.info(meta.ets_store, :id) == :undefined,
            do: false,
            else: reraise(e, __STACKTRACE__)
      end
    end
  end

  @doc """
  Deletes `key` and any associated index entries from the cache.
  """
  @spec del(key(), [id_opt()]) :: :ok
  def del(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    do_del(meta, key)
  end

  @doc """
  Atomically deletes `key` and returns `{:ok, value}` if present and unexpired, or `:error`.
  """
  @spec take(key(), [id_opt()]) :: {:ok, value()} | :error
  def take(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    key = encode_key(key)
    mark_key_invalidated(meta, key)

    try do
      case :ets.take(meta.ets_store, key) do
        [] ->
          :error

        [
          {^key, raw_value, _last_used, queued_at, expires_at, indexes, bin_bytes, _soft, _ttl,
           compressed?}
        ] ->
          delete_time_row(meta, key, queued_at)
          cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
          adjust_bin_bytes(meta, -bin_bytes)
          value = decode_value(raw_value, compressed?)

          if expired?(expires_at) do
            record_expiration(meta, key, value)
            :error
          else
            inc_stat(meta, @stat_dels)
            metric(meta, :cache_del, %{counter: 1})
            {:ok, value}
          end
      end
    rescue
      ArgumentError -> :error
    end
  end

  @doc """
  Refreshes `key`'s LRU timestamp without returning or copying its value.

  Always updates the LRU position regardless of `:touch_interval`. Returns `true`
  if `key` is present and unexpired, or `false` otherwise.

  Passing `ttl:` updates expiration at the same time:
    * `nil` (or omitted) — keeps existing expiration.
    * `pos_integer()` — sets expiration to `now + ttl` ms.
    * `:infinity` — clears expiration.
    * `:default` — resets expiration to the instance default `:ttl`.
  """
  @spec touch(key(), [touch_opt()]) :: boolean()
  def touch(key, opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    ttl_override = resolve_touch_ttls!(opts, meta)
    do_touch(meta, encode_key(key), ttl_override)
  end

  defp do_touch(meta, key, ttl_override) do
    case lookup_time_and_expiry(meta.ets_store, key) do
      {:ok, last_used, expires_at} ->
        if expired?(expires_at) do
          expire_if_matching(meta, key, last_used)
          false
        else
          touched? = :ets.update_element(meta.ets_store, key, touch_changes(ttl_override))

          if match?({_soft, exp, _ttl} when is_integer(exp), ttl_override),
            do: mark_expiring(meta, elem(ttl_override, 1))

          touched?
        end

      :error ->
        false
    end
  rescue
    ArgumentError -> false
  end

  defp touch_changes(:keep), do: {3, clock()}
  defp touch_changes(:infinity), do: touch_changes({:infinity, :infinity, nil})

  defp touch_changes({soft_expires_at, expires_at, ttl_ms}),
    do: [{3, clock()}, {5, expires_at}, {8, soft_expires_at}, {9, ttl_ms}]

  ## ===================================================================
  ## Public Atomic Counters
  ## ===================================================================

  @doc """
  Atomically increments an integer counter stored at `key` by `amount` (default `1`).

  If `key` is missing or expired, initializes it to `initial + amount` (default
  `initial: 0`) using any `:ttl`, `:stale_ttl`, `:ttl_jitter`, `:index`, or `:indexes`
  options provided. When `key` already exists, its value is updated atomically while
  keeping its existing expiration (unless `sliding_ttl: true` is configured on the
  instance, in which case its remaining TTL is refreshed from now) and indexes. Raises
  `ArgumentError` if `key` currently holds a non-integer or compressed value.

  ## Options

    * `:initial` — integer base value when initializing a missing or expired counter
      (default: `0`).
    * `:ttl`, `:stale_ttl`, `:ttl_jitter`, `:index`, `:indexes` — applied when
      initializing a missing or expired counter (same semantics as `put/3`).
    * `:admit` — defaults to `true` so counters bypass `:two_hit` admission filters unless
      `admit: false` is explicitly given (when rejected on miss, emits
      `:cache_rejected` and returns `:initial` without storing the counter).
  """
  @spec incr(key(), integer(), [incr_opt()]) :: integer()
  def incr(key, amount \\ 1, opts \\ [])

  def incr(key, amount, opts) when is_integer(amount) do
    meta = MallaLru.get_meta!(opts)
    initial = Keyword.get(opts, :initial, 0)

    unless is_integer(initial) do
      raise ArgumentError, "expected integer for :initial option, got: #{inspect(initial)}"
    end

    indexes = extract_indexes!(opts)
    {soft_expires_at, expires_at, ttl_ms} = resolve_ttls!(opts, meta)
    admit_bypass? = Keyword.get(opts, :admit, true)

    try do
      do_incr(
        meta,
        encode_key(key),
        amount,
        initial,
        expires_at,
        soft_expires_at,
        ttl_ms,
        indexes,
        admit_bypass?
      )
    rescue
      e in ArgumentError ->
        if :ets.info(meta.ets_store, :id) == :undefined,
          do: initial + amount,
          else: reraise(e, __STACKTRACE__)
    end
  end

  @doc """
  Atomically decrements an integer counter stored at `key` by `amount` (default `1`).

  Equivalent to `incr(key, -amount, opts)`.
  """
  @spec decr(key(), integer(), [incr_opt()]) :: integer()
  def decr(key, amount \\ 1, opts \\ []) when is_integer(amount) do
    incr(key, -amount, opts)
  end

  ## ===================================================================
  ## Batch Operations
  ## ===================================================================

  @doc """
  Retrieves multiple keys in one call, returning a map of present, unexpired `%{key => value}`
  entries (absent or expired keys are omitted).
  """
  @spec get_many([key()], [id_opt()]) :: %{optional(key()) => value()}
  def get_many(keys, opts \\ []) when is_list(keys) do
    meta = MallaLru.get_meta!(opts)

    Enum.reduce(keys, %{}, fn key, acc ->
      case do_lookup(meta, key, true) do
        {:ok, value} -> Map.put(acc, key, value)
        :error -> acc
      end
    end)
  end

  @doc """
  Looks up multiple keys unambiguously, returning `%{key => {:ok, value} | :error}` for
  every key in `keys`.
  """
  @spec lookup_many([key()], [id_opt()]) :: %{optional(key()) => {:ok, value()} | :error}
  def lookup_many(keys, opts \\ []) when is_list(keys) do
    meta = MallaLru.get_meta!(opts)
    Map.new(keys, fn key -> {key, do_lookup(meta, key, true)} end)
  end

  @doc false
  @spec lookup_many_detailed([key()], [id_opt()]) ::
          %{optional(key()) => {:fresh, value()} | {:stale, value()} | :error}
  def lookup_many_detailed(keys, opts \\ []) when is_list(keys) do
    meta = MallaLru.get_meta!(opts)
    Map.new(keys, fn key -> {key, do_lookup_detailed(meta, key, true)} end)
  end

  @doc """
  Inserts multiple entries into the cache.

  Accepts any enumerable of `{key, value}` or `{key, value, entry_opts}` tuples
  (including maps and keyword lists). Per-entry `entry_opts` merge on top of `opts`.
  """
  @spec put_many(Enumerable.t(), [put_opt()]) :: :ok
  def put_many(entries, opts \\ []) do
    meta = MallaLru.get_meta!(opts)

    Enum.each(entries, fn
      {key, value, entry_opts} when is_list(entry_opts) ->
        put_with_meta(meta, key, value, Keyword.merge(opts, entry_opts))

      {key, value} ->
        put_with_meta(meta, key, value, opts)
    end)

    :ok
  end

  @doc """
  Deletes multiple keys and their associated index entries in one call.
  """
  @spec del_many([key()], [id_opt()]) :: :ok
  def del_many(keys, opts \\ []) when is_list(keys) do
    meta = MallaLru.get_meta!(opts)
    Enum.each(keys, &do_del(meta, &1))
    :ok
  end

  @doc "Reads multiple keys and computes only missing keys via `fun.(missing_keys)`."
  @spec fetch_many([key()], ([key()] -> batch_fetch_result())) :: %{optional(key()) => value()}
  def fetch_many(keys, fun) when is_list(keys) and is_function(fun, 1),
    do: fetch_many(keys, [], fun)

  @doc """
  Reads multiple keys into a map and invokes `fun.(missing_keys)` once for any missing
  or hard-expired keys.

  When cached entries are inside their `:stale_ttl` grace window, returns the stale
  values immediately while scheduling background refreshes for those keys.

  `fun.(missing_keys)` may return:
    * `{:commit, entries}` — commits returned `{k, v}` map/list with `opts`.
    * `{:commit, entries, extra_opts}` — commits returned entries with `Keyword.merge(opts, extra_opts)`.
    * `{:ignore, entries}` — returns entries merged into the result without caching them.
    * any enumerable of `{k, v}` (such as a map) — commits entries with `opts`.
  """
  @spec fetch_many([key()], [put_opt()], ([key()] -> batch_fetch_result())) ::
          %{optional(key()) => value()}
  def fetch_many(keys, opts, fun)
      when is_list(keys) and is_list(opts) and is_function(fun, 1) do
    fetch_many_with(keys, opts, fun, &lookup_many_detailed/2, &put_many/2)
  end

  @doc false
  def fetch_many_with(keys, opts, fun, lookup_many_fn, put_many_fn)
      when is_list(keys) and is_list(opts) and is_function(fun, 1) and
             is_function(lookup_many_fn, 2) and is_function(put_many_fn, 2) do
    unique_keys = Enum.uniq(keys)
    base_put_opts = Keyword.drop(opts, [:coalesce, :coalesce_timeout, :default])
    {results, seen} = noting_stale(fn -> lookup_many_fn.(unique_keys, opts) end)

    {hits_map, stale_keys_rev, missing_keys_rev} =
      Enum.reduce(unique_keys, {%{}, [], []}, fn k, {hits, stales, misses} ->
        case Map.get(results, k, :error) do
          {:fresh, v} -> {Map.put(hits, k, v), stales, misses}
          {:ok, v} -> {Map.put(hits, k, v), stales, misses}
          {:stale, v} -> {Map.put(hits, k, v), [k | stales], misses}
          :error -> {hits, stales, [k | misses]}
        end
      end)

    # When a plugin renamed the keys there is no telling which ones are stale: refresh all
    stale_keys =
      case {stale_keys_rev, Enum.filter(unique_keys, &(&1 in seen))} do
        {[], []} when seen != [] -> Enum.filter(unique_keys, &is_map_key(hits_map, &1))
        {[], named} -> named
        {detailed, _named} -> Enum.reverse(detailed)
      end

    meta = if stale_keys != [], do: find_meta(opts)

    if meta do
      schedule_swr_refresh_many(meta, stale_keys, fn batch_keys ->
        run_batch_swr_many(meta, batch_keys, base_put_opts, fun, put_many_fn)
      end)
    end

    missing_keys = Enum.reverse(missing_keys_rev)

    if missing_keys == [] do
      hits_map
    else
      meta = find_meta(opts)
      token = load_token(meta, missing_keys, base_put_opts)

      case parse_batch_fetch_result(fun.(missing_keys)) do
        {:commit, entries, extra_opts} ->
          entry_list = normalize_batch_entries(entries)

          put_loaded(meta, token, entry_list, base_put_opts, extra_opts, put_many_fn)

          Map.merge(hits_map, entries_to_value_map(entry_list))

        {:ignore, entries} ->
          entry_list = normalize_batch_entries(entries)
          Map.merge(hits_map, entries_to_value_map(entry_list))
      end
    end
  end

  ## ===================================================================
  ## Fetch (with optional single-flight coalescing & SWR)
  ## ===================================================================

  @doc "Returns the cached value for `key`, or computes and stores `fun.()`."
  @spec fetch(key(), (-> fetch_result())) :: value()
  def fetch(key, fun) when is_function(fun, 0), do: fetch(key, [], fun)

  @doc """
  Returns the cached value for `key`, or computes, optionally stores, and returns `fun.()`.

  `fun.()` may return:
    * `{:commit, value}` — caches `value` with `opts` and returns `value`.
    * `{:commit, value, extra_opts}` — caches `value` with `Keyword.merge(opts, extra_opts)` and returns `value`.
    * `{:ignore, value}` — returns `value` without caching it.
    * any other term `value` — caches `value` with `opts` and returns `value` (including `nil`).

  When the entry is within its `:stale_ttl` grace window, returns the stale value
  immediately while scheduling a single background refresh via the instance `GenServer`.

  ## Additional Options

    * `:coalesce` — when `true`, concurrent misses for `key` execute `fun.()` only
      once via single-flight coordination on the instance `GenServer` (default: `false`).
    * `:coalesce_timeout` — timeout in milliseconds for coalesced waiters (default: `30_000`).
  """
  @spec fetch(key(), [fetch_opt()], (-> fetch_result())) :: value()
  def fetch(key, opts, fun) when is_list(opts) and is_function(fun, 0) do
    fetch_with(key, opts, fun, &__MODULE__.lookup_detailed/2, &put/3)
  end

  @doc false
  def fetch_with(key, opts, fun, lookup_fn, put_fn)
      when is_list(opts) and is_function(fun, 0) and is_function(lookup_fn, 2) and
             is_function(put_fn, 3) do
    coalesce? = Keyword.get(opts, :coalesce, false)
    base_put_opts = Keyword.drop(opts, [:coalesce, :coalesce_timeout, :default])

    case fetch_lookup(lookup_fn, key, opts) do
      {:fresh, value} ->
        value

      {:ok, value} ->
        value

      {:stale, value, stale_key} ->
        if meta = find_meta(opts) do
          schedule_swr_refresh(meta, stale_key, fn ->
            run_direct_fetch(meta, key, base_put_opts, fun, put_fn)
          end)
        end

        value

      :error when coalesce? ->
        meta = MallaLru.get_meta!(opts)
        timeout = Keyword.get(opts, :coalesce_timeout, @default_coalesce_timeout)
        coalesced_fetch(meta, key, opts, base_put_opts, fun, lookup_fn, put_fn, timeout)

      :error ->
        run_direct_fetch(find_meta(opts), key, base_put_opts, fun, put_fn)
    end
  end

  # A plugin that overrides `lru_lookup/2` or `lru_lookup_many/2` answers `{:ok, value}`,
  # which does not tell a stale value. The lookups it makes run in this process, so they
  # leave the stale keys they find here, as the plugin asked for them.
  defp noting_stale(fun) do
    outer = Process.put(@stale_seen, [])

    try do
      result = fun.()
      {result, Process.get(@stale_seen, [])}
    after
      if outer == nil, do: Process.delete(@stale_seen), else: Process.put(@stale_seen, outer)
    end
  end

  defp note_stale(key) do
    case Process.get(@stale_seen) do
      nil -> :ok
      seen -> Process.put(@stale_seen, [key | seen])
    end
  end

  # Returns the key to refresh next to a stale value
  defp fetch_lookup(lookup_fn, key, opts) do
    case noting_stale(fn -> lookup_fn.(key, opts) end) do
      {{:ok, value}, [stale_key | _]} -> {:stale, value, stale_key}
      {{:stale, value}, _seen} -> {:stale, value, key}
      {result, _seen} -> result
    end
  end

  # Plugins may serve lookups and puts without a local instance
  defp find_meta(opts) do
    MallaLru.get_meta!(opts)
  rescue
    MallaLru.InstanceNotFound -> nil
  end

  ## ===================================================================
  ## Secondary Indexes, Stream, Warming & Management
  ## ===================================================================

  @doc """
  Retrieves all live, unexpired keys associated with `index`.
  """
  @spec get_index_keys(index(), [id_opt()]) :: [key()]
  def get_index_keys(index, opts \\ []) do
    meta = MallaLru.get_meta!(opts)

    try do
      now_ms = mono_now()

      index = encode_key(index)

      for key <- index_keys(meta, index),
          live_indexed_key?(meta, key, index, now_ms) do
        decode_key(key)
      end
    rescue
      ArgumentError -> []
    end
  end

  @doc """
  Retrieves all live, unexpired `{key, value}` pairs associated with `index`.
  """
  @spec get_index_entries(index(), [id_opt()]) :: [{key(), value()}]
  def get_index_entries(index, opts \\ []) do
    meta = MallaLru.get_meta!(opts)

    try do
      now_ms = mono_now()

      index = encode_key(index)

      for key <- index_keys(meta, index),
          {:ok, val} <- [live_indexed_entry(meta, key, index, now_ms)] do
        {decode_key(key), val}
      end
    rescue
      ArgumentError -> []
    end
  end

  @doc """
  Deletes every key associated with `index` and purges stale index rows.

  Keys that were concurrently re-indexed away from `index` (via `replace_index: true`)
  are preserved while their stale index link is cleaned up.
  """
  @spec del_index(index(), [id_opt()]) :: :ok
  def del_index(index, opts \\ []) do
    meta = MallaLru.get_meta!(opts)

    index = encode_key(index)
    mark_index_invalidated(meta, index)

    try do
      for key <- index_keys(meta, index), do: del_one_indexed(meta, key, index)

      :ok
    rescue
      ArgumentError -> :ok
    end
  end

  @doc "Deletes all entries from the cache instance."
  @spec delete_all([id_opt()]) :: :ok
  def delete_all(opts \\ []) do
    meta = MallaLru.get_meta!(opts)

    :atomics.add(meta.invalidations, @inval_all, 1)

    try do
      :ets.delete_all_objects(meta.ets_store)
      delete_all_shards(meta.time_shards, meta.time_shards_count)
      :ets.delete_all_objects(meta.ets_index)
      bump_epoch(meta)
      restore_rows(meta)
      :atomics.put(meta.bytes, 1, 0)
      refill_room(meta)
      # Writes under way may have counted their bytes on either side of the reset
      :atomics.put(meta.atomics, @atomic_recount, 1)
      if meta.ttl == nil, do: :atomics.put(meta.atomics, @atomic_has_expiring, 0)
      if meta.admission_filter != nil, do: Admission.clear(meta.admission_filter)
      :ok
    rescue
      ArgumentError -> :ok
    end
  end

  # Entries stored while `delete_all/1` was clearing the tables may have lost their rows
  defp restore_rows(meta) do
    ms = [{{:"$1", :_, :_, :"$2", :_, :"$3", :_, :_, :_, :_}, [], [{{:"$1", :"$2", :"$3"}}]}]

    for {key, time, indexes} <- :ets.select(meta.ets_store, ms) do
      restore_time_row(meta, key, time)
      Enum.each(indexes, &sync_index_row(meta.ets_store, meta.ets_index, &1, key))
    end

    :ok
  end

  @doc """
  Returns a lazy `Stream` over unexpired entries in the cache instance.

  Does not update LRU timestamps or emit hit/miss metrics.

  ## Options

    * `:batch_size` — ETS page size per `:ets.select/3` call (default: `200`).
    * `:keys_only` — when `true`, yields only `key` instead of `{key, value}` (default: `false`).
    * `:service_id` / `:name` — target instance selectors.
  """
  @spec stream([id_opt() | {:batch_size, pos_integer()} | {:keys_only, boolean()}]) ::
          Enumerable.t()
  def stream(opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    batch_size = Keyword.get(opts, :batch_size, 200)
    keys_only? = Keyword.get(opts, :keys_only, false)

    unless is_integer(batch_size) and batch_size > 0 do
      raise ArgumentError,
            "expected positive integer for :batch_size, got: #{inspect(batch_size)}"
    end

    unless is_boolean(keys_only?) do
      raise ArgumentError, "expected boolean for :keys_only, got: #{inspect(keys_only?)}"
    end

    Stream.resource(
      fn -> {:init, mono_now()} end,
      fn
        :done ->
          {:halt, :done}

        {:init, now_ms} ->
          ms = stream_match_spec(now_ms, keys_only?)
          step_stream(safe_ets_select_init(meta.ets_store, ms, batch_size), keys_only?)

        cont ->
          step_stream(safe_ets_select_cont(cont), keys_only?)
      end,
      fn _state -> :ok end
    )
  end

  @doc """
  Triggers (or awaits an in-flight) cache warming run for the instance.

  Returns `{:ok, %{entries: n, duration_ms: ms}}` or `{:error, reason}`.
  """
  @spec warm([id_opt() | {:timeout, timeout()} | {:warm_fn, term()}]) ::
          {:ok, %{entries: non_neg_integer(), duration_ms: non_neg_integer()}} | {:error, term()}
  def warm(opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    timeout = Keyword.get(opts, :timeout, 30_000)

    override_fn =
      case Keyword.fetch(opts, :warm_fn) do
        :error ->
          nil

        {:ok, fun} ->
          case MallaLru.validate_warm_fn(fun) do
            {:ok, valid} -> valid
            {:error, msg} -> raise ArgumentError, msg
          end
      end

    GenServer.call(meta.pid, {:warm, override_fn}, timeout)
  end

  @doc "Returns total memory usage in bytes (ETS + tracked off-heap binaries)."
  @spec get_memory([id_opt()]) :: non_neg_integer()
  def get_memory(opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    compute_total_bytes(meta)
  end

  @doc "Returns the current number of entries in `ets_store`."
  @spec size([id_opt()]) :: non_neg_integer()
  def size(opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    safe_ets_size(meta.ets_store)
  end

  @doc """
  Returns a map describing current state, configuration, cumulative counters,
  and memory usage of an instance.
  """
  @spec info([id_opt()]) :: map()
  def info(opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    word_size = :erlang.system_info(:wordsize)
    ets_bytes = compute_ets_bytes(meta, word_size)

    binary_bytes =
      if ets_bytes == 0 do
        0
      else
        if meta.track_binaries, do: max(:atomics.get(meta.bytes, 1), 0), else: 0
      end

    memory_bytes = ets_bytes + binary_bytes
    entries = safe_ets_size(meta.ets_store)

    hits = :counters.get(meta.stats, @stat_hits)
    misses = :counters.get(meta.stats, @stat_misses)
    total_lookups = hits + misses
    hit_ratio = if total_lookups > 0, do: Float.round(hits / total_lookups, 4), else: 0.0

    %{
      service_id: meta.service_id,
      name: meta.name,
      pid: meta.pid,
      memory_bytes: memory_bytes,
      ets_bytes: ets_bytes,
      binary_bytes: binary_bytes,
      memory_limit: meta.memory,
      factor: meta.factor,
      threshold_bytes: meta.threshold_bytes,
      used_percent: round(memory_bytes / meta.memory * 100),
      entries: entries,
      max_entries: meta.max_entries,
      time_entries: safe_time_entries(meta.time_shards, meta.time_shards_count),
      index_entries: safe_ets_size(meta.ets_index),
      ttl: meta.ttl,
      stale_ttl: meta.stale_ttl,
      sliding_ttl: meta.sliding_ttl,
      ttl_jitter: meta.ttl_jitter,
      check_interval: meta.check_interval,
      eviction_policy: meta.eviction_policy,
      eviction_samples: meta.eviction_samples,
      max_entry_bytes: meta.max_entry_bytes,
      admission: meta.admission,
      compress_threshold: meta.compress_threshold,
      track_binaries: meta.track_binaries,
      index_concurrency: meta.index_concurrency,
      time_shards: meta.time_shards_count,
      touch_interval: meta.touch_interval,
      telemetry: meta.telemetry,
      hits: hits,
      misses: misses,
      hit_ratio: hit_ratio,
      puts: :counters.get(meta.stats, @stat_puts),
      dels: :counters.get(meta.stats, @stat_dels),
      evictions: :counters.get(meta.stats, @stat_evictions),
      expirations: :counters.get(meta.stats, @stat_expirations),
      coalesced: :counters.get(meta.stats, @stat_coalesced),
      swr_refreshes: :counters.get(meta.stats, @stat_swr_refreshes),
      rejected: :counters.get(meta.stats, @stat_rejected),
      warmed: warmed?(meta)
    }
  end

  @doc false
  @spec warmed?(map()) :: boolean()
  def warmed?(%{atomics: atomics}), do: :atomics.get(atomics, @atomic_warmed) == 1

  @doc """
  Synchronously runs a full expiration, LRU eviction, and `ets_time` compaction sweep.

  Returns `%{expired: n, evicted: n, compacted: n, memory_bytes: n, entries: n}`.
  """
  @spec clean([id_opt() | {:timeout, timeout()}]) :: %{
          expired: non_neg_integer(),
          evicted: non_neg_integer(),
          compacted: non_neg_integer(),
          memory_bytes: non_neg_integer(),
          entries: non_neg_integer()
        }
  def clean(opts \\ []) do
    meta = MallaLru.get_meta!(opts)
    timeout = Keyword.get(opts, :timeout, 15_000)
    GenServer.call(meta.pid, :clean, timeout)
  end

  ## ===================================================================
  ## Worker
  ## ===================================================================

  defstruct [
    :meta,
    :bytes,
    :telemetry,
    :sweep_started,
    :service_id,
    :name,
    :ets_store,
    :time_shards,
    :time_shards_count,
    :ets_index,
    :memory,
    :factor,
    :threshold_bytes,
    :baseline_bytes,
    :max_entries,
    :ttl,
    :stale_ttl,
    :sliding_ttl,
    :ttl_jitter,
    :check_interval,
    :eviction_policy,
    :eviction_samples,
    :max_entry_bytes,
    :admission,
    :admission_filter,
    :compress_threshold,
    :compress_level,
    :warm_on_start,
    :warm_fn,
    :track_binaries,
    :index_concurrency,
    :touch_interval,
    :atomics,
    :stats,
    :invalidations,
    :swr_asked,
    :metric_meta,
    :standalone,
    :timer_ref,
    :warm_ref,
    :warm_pid,
    sample_cursor: nil,
    compact_shard_idx: nil,
    compact_cursor: nil,
    inflight: %{},
    inflight_refs: %{},
    swr_inflight: %{},
    swr_refs: %{},
    warm_waiters: [],
    pending_warms: []
  ]

  alias __MODULE__, as: State

  @doc """
  Builds a `Supervisor` child spec for `MallaLru.Cache`.

  Accepts either `{service_id, name, opts}` or a keyword list containing `:service_id`
  (plus optional `:name` and cache instance options).
  """
  @spec child_spec({Malla.id(), MallaLru.name(), keyword()} | keyword()) ::
          Supervisor.child_spec()
  def child_spec({srv_id, name, opts}) when is_atom(srv_id) and is_list(opts) do
    %{
      id: {__MODULE__, srv_id, name},
      start: {__MODULE__, :start_link, [srv_id, name, opts]}
    }
  end

  def child_spec(opts) when is_list(opts) do
    srv_id = Keyword.fetch!(opts, :service_id)
    name = Keyword.get(opts, :name, :default)
    instance_opts = Keyword.delete(opts, :service_id)

    %{
      id: {__MODULE__, srv_id, name},
      start: {__MODULE__, :start_link, [srv_id, name, instance_opts]}
    }
  end

  @doc """
  Starts a `MallaLru.Cache` `GenServer` for `srv_id` and `name`.

  Can be called directly in supervision trees or tests outside `Malla.Service`
  (options are validated using the same schema as `:malla_lru` plugin config).
  """
  @spec start_link(Malla.id(), MallaLru.name(), keyword()) :: GenServer.on_start()
  def start_link(srv_id, name \\ :default, opts \\ []) when is_atom(srv_id) and is_list(opts) do
    {standalone, instance_opts} = Keyword.pop(opts, :standalone, true)

    validated =
      instance_opts
      |> Keyword.put(:name, name)
      |> MallaLru.validate_instance_opts!()

    GenServer.start_link(__MODULE__, {srv_id, name, validated, standalone},
      name: via(srv_id, name)
    )
  end

  @impl true
  def init({srv_id, name, opts, standalone}) do
    Process.flag(:trap_exit, true)

    ets_store =
      :ets.new(:malla_lru_store, [
        :public,
        :set,
        read_concurrency: true,
        write_concurrency: :auto,
        decentralized_counters: true
      ])

    eviction_policy = Keyword.get(opts, :eviction_policy, :lru)
    eviction_samples = Keyword.get(opts, :eviction_samples, 5)

    {time_shards, time_shards_count} =
      if eviction_policy == :sampled_lru do
        {nil, 0}
      else
        count = Keyword.fetch!(opts, :time_shards)

        shards =
          1..count
          |> Enum.map(fn _ ->
            :ets.new(:malla_lru_time, [
              :public,
              :ordered_set,
              write_concurrency: true,
              decentralized_counters: false
            ])
          end)
          |> List.to_tuple()

        {shards, count}
      end

    index_concurrency = Keyword.get(opts, :index_concurrency, false)

    # One `{{index, key, hash}}` row per pair. Unlike a `:bag`, adding or removing a key
    # costs the same however many keys share the index.
    ets_index_opts =
      if index_concurrency,
        do: [:public, :ordered_set, read_concurrency: true, write_concurrency: true],
        else: [:public, :ordered_set, read_concurrency: true]

    ets_index = :ets.new(:malla_lru_index, ets_index_opts)

    memory = Keyword.fetch!(opts, :memory)
    factor = Keyword.fetch!(opts, :factor)
    threshold_bytes = round(memory * factor)
    max_entries = Keyword.get(opts, :max_entries)
    ttl = Keyword.get(opts, :ttl)
    stale_ttl = Keyword.get(opts, :stale_ttl)
    sliding_ttl = Keyword.get(opts, :sliding_ttl, false)
    ttl_jitter = Keyword.get(opts, :ttl_jitter, 0.0)
    check_interval = Keyword.fetch!(opts, :check_interval)
    max_entry_bytes = Keyword.get(opts, :max_entry_bytes)
    admission = Keyword.get(opts, :admission, :always)

    admission_size =
      Keyword.get(opts, :admission_size) || default_admission_size(max_entries, memory)

    admission_filter =
      if admission == :two_hit, do: Admission.new(admission_size), else: nil

    compress_threshold = Keyword.get(opts, :compress_threshold)
    compress_level = Keyword.get(opts, :compress_level, 1)
    warm_on_start = Keyword.get(opts, :warm_on_start, false)
    warm_fn = Keyword.get(opts, :warm_fn)
    track_binaries = Keyword.get(opts, :track_binaries, true)
    touch_interval = Keyword.fetch!(opts, :touch_interval)

    atomics = :atomics.new(@atomic_count, signed: true)
    :atomics.put(atomics, @atomic_mark, clock())
    # On their own, so that writers changing them do not slow down readers of `atomics`
    bytes = :atomics.new(1, signed: true)
    room = :atomics.new(@room_count, signed: true)
    :atomics.put(room, @room_avg, 256)
    stats = :counters.new(@stat_count, [:write_concurrency])
    invalidations = :atomics.new(@inval_any_index + @inval_slots, signed: false)
    swr_asked = :atomics.new(@swr_slots, signed: false)

    if MallaLru.has_callback_override?(srv_id, {:lru_on_evict, 4}),
      do: :atomics.put(atomics, @atomic_has_on_evict, 1)

    unless warm_on_start, do: :atomics.put(atomics, @atomic_warmed, 1)

    metric_meta = srv_id |> Malla.get_service_meta() |> Map.put(:name, name)

    word_size = :erlang.system_info(:wordsize)

    baseline_bytes =
      (:ets.info(ets_store, :memory) + :ets.info(ets_index, :memory) +
         sum_shard_memories(time_shards, time_shards_count)) * word_size

    if threshold_bytes <= baseline_bytes do
      Logger.warning(
        "MallaLru instance #{inspect(name)} for #{inspect(srv_id)} has eviction threshold " <>
          "#{threshold_bytes} bytes <= empty ETS baseline #{baseline_bytes} bytes; " <>
          "entries will be evicted on every sweep (increase :memory or use :max_entries)"
      )
    end

    hard_entries = if max_entries, do: max_entries + max(div(max_entries, 10), 64)

    meta = %{
      service_id: srv_id,
      name: name,
      pid: self(),
      ets_store: ets_store,
      time_shards: time_shards,
      time_shards_count: time_shards_count,
      ets_index: ets_index,
      memory: memory,
      factor: factor,
      threshold_bytes: threshold_bytes,
      hard_bytes: max(memory, round(threshold_bytes * 1.1)),
      hard_entries: hard_entries,
      baseline_bytes: baseline_bytes,
      max_entries: max_entries,
      ttl: ttl,
      stale_ttl: stale_ttl,
      sliding_ttl: sliding_ttl,
      ttl_jitter: ttl_jitter,
      check_interval: check_interval,
      eviction_policy: eviction_policy,
      eviction_samples: eviction_samples,
      max_entry_bytes: max_entry_bytes,
      admission: admission,
      admission_filter: admission_filter,
      compress_threshold: compress_threshold,
      compress_level: compress_level,
      track_binaries: track_binaries,
      index_concurrency: index_concurrency,
      touch_interval: touch_interval,
      touch_after: touch_after(touch_interval),
      telemetry: Keyword.get(opts, :telemetry, true),
      plain_puts?: ttl == nil and compress_threshold == nil and max_entry_bytes == nil,
      atomics: atomics,
      bytes: bytes,
      room: room,
      stats: stats,
      invalidations: invalidations,
      swr_asked: swr_asked,
      metric_meta: metric_meta
    }

    refill_room(meta)

    :persistent_term.put({MallaLru, srv_id, name, :ets}, {ets_store, time_shards, ets_index})
    :persistent_term.put({MallaLru, srv_id, name, :meta}, meta)

    Malla.put_service_id(srv_id)

    state = %State{
      meta: meta,
      bytes: bytes,
      telemetry: meta.telemetry,
      service_id: srv_id,
      name: name,
      ets_store: ets_store,
      time_shards: time_shards,
      time_shards_count: time_shards_count,
      ets_index: ets_index,
      memory: memory,
      factor: factor,
      threshold_bytes: threshold_bytes,
      baseline_bytes: baseline_bytes,
      max_entries: max_entries,
      ttl: ttl,
      stale_ttl: stale_ttl,
      sliding_ttl: sliding_ttl,
      ttl_jitter: ttl_jitter,
      check_interval: check_interval,
      eviction_policy: eviction_policy,
      eviction_samples: eviction_samples,
      max_entry_bytes: max_entry_bytes,
      admission: admission,
      admission_filter: admission_filter,
      compress_threshold: compress_threshold,
      compress_level: compress_level,
      warm_on_start: warm_on_start,
      warm_fn: warm_fn,
      track_binaries: track_binaries,
      index_concurrency: index_concurrency,
      touch_interval: touch_interval,
      atomics: atomics,
      stats: stats,
      invalidations: invalidations,
      swr_asked: swr_asked,
      metric_meta: metric_meta,
      standalone: standalone
    }

    send(self(), :check_memory)
    if warm_on_start, do: send(self(), :run_warm)
    {:ok, state}
  end

  @impl true
  def handle_call(:clean, _from, %State{} = state) do
    {stats, state} = sweep(state, :sync)
    {:reply, stats, state}
  end

  def handle_call({:inflight_join, key, caller_pid}, from, %State{} = state) do
    case Map.get(state.inflight, key) do
      nil ->
        ref = Process.monitor(caller_pid)
        entry = %{leader: caller_pid, ref: ref, waiters: []}

        {:reply, {:leader, ref},
         %State{
           state
           | inflight: Map.put(state.inflight, key, entry),
             inflight_refs: Map.put(state.inflight_refs, ref, {:leader, key})
         }}

      %{waiters: waiters} = entry ->
        inc_stat(state, @stat_coalesced)
        waiter_ref = Process.monitor(caller_pid)
        updated = %{entry | waiters: [{from, caller_pid, waiter_ref} | waiters]}

        {:noreply,
         %State{
           state
           | inflight: Map.put(state.inflight, key, updated),
             inflight_refs: Map.put(state.inflight_refs, waiter_ref, {:waiter, key})
         }}
    end
  end

  def handle_call({:warm, override_fn}, from, %State{} = state) do
    cond do
      state.warm_ref == nil ->
        {:noreply, start_warm(state, override_fn, [from])}

      override_fn == nil ->
        {:noreply, %State{state | warm_waiters: [from | state.warm_waiters]}}

      true ->
        {:noreply, %State{state | pending_warms: state.pending_warms ++ [{override_fn, from}]}}
    end
  end

  @impl true
  def handle_cast({:inflight_done, key, ref, result}, %State{} = state) do
    case Map.get(state.inflight, key) do
      %{ref: ^ref, waiters: waiters} = entry ->
        if entry[:promote_timer], do: Process.cancel_timer(entry.promote_timer)
        Process.demonitor(ref, [:flush])

        for {from, _waiter_pid, waiter_ref} <- waiters do
          Process.demonitor(waiter_ref, [:flush])
          GenServer.reply(from, result)
        end

        inflight_refs =
          state.inflight_refs
          |> Map.delete(ref)
          |> delete_waiter_refs(waiters)

        {:noreply,
         %State{state | inflight: Map.delete(state.inflight, key), inflight_refs: inflight_refs}}

      _ ->
        {:noreply, state}
    end
  end

  def handle_cast({:inflight_leave, key, pid}, %State{} = state) do
    case Map.get(state.inflight, key) do
      %{leader: ^pid, ref: ref} ->
        Process.demonitor(ref, [:flush])
        {:noreply, handle_coalesce_down(state, ref)}

      %{waiters: waiters} = entry ->
        {removed, remaining} =
          Enum.split_with(waiters, fn {_from, wpid, _wref} -> wpid == pid end)

        inflight_refs =
          Enum.reduce(removed, state.inflight_refs, fn {_from, _wpid, wref}, acc ->
            Process.demonitor(wref, [:flush])
            Map.delete(acc, wref)
          end)

        {:noreply,
         %State{
           state
           | inflight: Map.put(state.inflight, key, %{entry | waiters: remaining}),
             inflight_refs: inflight_refs
         }}

      nil ->
        {:noreply, state}
    end
  end

  def handle_cast({:promote_ack, key, ref}, %State{} = state) do
    case Map.get(state.inflight, key) do
      %{ref: ^ref} = entry ->
        if entry[:promote_timer], do: Process.cancel_timer(entry.promote_timer)
        updated = %{entry | promoted_ack: true, promote_timer: nil}
        {:noreply, %State{state | inflight: Map.put(state.inflight, key, updated)}}

      _ ->
        {:noreply, state}
    end
  end

  def handle_cast({:swr_refresh, key, caller_srv_id, refresh_fun}, %State{} = state) do
    if Map.has_key?(state.swr_inflight, key) or map_size(state.swr_refs) >= @max_swr_concurrency do
      {:noreply, state}
    else
      spawn_swr_job(state, [key], caller_srv_id, fn -> refresh_fun.() end)
    end
  end

  def handle_cast({:swr_refresh_many, keys, caller_srv_id, refresh_fun}, %State{} = state) do
    if map_size(state.swr_refs) >= @max_swr_concurrency do
      {:noreply, state}
    else
      case Enum.reject(keys, &Map.has_key?(state.swr_inflight, &1)) do
        [] ->
          {:noreply, state}

        to_refresh ->
          spawn_swr_job(state, to_refresh, caller_srv_id, fn -> refresh_fun.(to_refresh) end)
      end
    end
  end

  @impl true
  def handle_info(:check_memory, %State{} = state) do
    if state.timer_ref, do: Process.cancel_timer(state.timer_ref)
    :atomics.put(state.atomics, @atomic_sweep_asked, 0)

    if MallaLru.has_callback_override?(state.service_id, {:lru_on_evict, 4}),
      do: :atomics.put(state.atomics, @atomic_has_on_evict, 1),
      else: :atomics.put(state.atomics, @atomic_has_on_evict, 0)

    {stats, %State{} = state} = sweep(state, :periodic)
    used_percent = round(stats.memory_bytes / state.memory * 100)
    emit_metric(state, :memory, %{bytes: stats.memory_bytes, used: used_percent})

    next_ms = if stats.more_pending?, do: 1, else: state.check_interval
    timer_ref = Process.send_after(self(), :check_memory, next_ms)
    {:noreply, %State{state | timer_ref: timer_ref}}
  end

  def handle_info(:run_warm, %State{} = state) do
    if state.warm_ref == nil do
      {:noreply, start_warm(state, nil, state.warm_waiters)}
    else
      {:noreply, state}
    end
  end

  def handle_info({:warm_finished, pid, result}, %State{warm_pid: pid} = state) do
    if state.warm_ref, do: Process.demonitor(state.warm_ref, [:flush])

    case result do
      {:ok, stats} ->
        emit_metric(state, :cache_warm, stats)

      {:error, reason} ->
        Logger.warning(
          "MallaLru warm failed for #{inspect(state.name)} (#{inspect(state.service_id)}): #{inspect(reason)}"
        )
    end

    :atomics.put(state.atomics, @atomic_warmed, 1)

    for from <- Enum.reverse(state.warm_waiters) do
      GenServer.reply(from, result)
    end

    {:noreply,
     %State{state | warm_ref: nil, warm_pid: nil, warm_waiters: []}
     |> maybe_start_next_pending_warm()}
  end

  def handle_info({:warm_finished, _pid, _result}, %State{} = state), do: {:noreply, state}

  def handle_info({:promote_ack_timeout, key, ref}, %State{} = state) do
    case Map.get(state.inflight, key) do
      %{ref: ^ref, promoted_ack: false, waiters: waiters} ->
        Process.demonitor(ref, [:flush])
        state = %State{state | inflight_refs: Map.delete(state.inflight_refs, ref)}

        if waiters == [] do
          {:noreply, %State{state | inflight: Map.delete(state.inflight, key)}}
        else
          {:noreply, promote_next_waiter(state, key, waiters)}
        end

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %State{} = state) do
    {:noreply, handle_process_down(state, ref, reason)}
  end

  # `lru_on_evict/4` runs here, so its messages can arrive too: crashing on one of them
  # would lose the whole cache.
  def handle_info(msg, %State{} = state) do
    Logger.debug(fn ->
      "MallaLru #{inspect(state.name)} (#{inspect(state.service_id)}) ignored message: #{inspect(msg)}"
    end)

    {:noreply, state}
  end

  @impl true
  def terminate(reason, state) do
    if state.standalone and normal_termination?(reason) do
      current = :persistent_term.get({MallaLru, state.service_id, state.name, :ets}, nil)

      if current == {state.ets_store, state.time_shards, state.ets_index} do
        :persistent_term.erase({MallaLru, state.service_id, state.name, :ets})
        :persistent_term.erase({MallaLru, state.service_id, state.name, :meta})
      end
    end

    :ok
  end

  ## ===================================================================
  ## Internal: Lookup & Touch
  ## ===================================================================

  defp do_lookup(meta, key, touch?) do
    case do_lookup_detailed(meta, key, touch?) do
      {:fresh, value} ->
        {:ok, value}

      {:stale, value} ->
        note_stale(key)
        {:ok, value}

      :error ->
        :error
    end
  end

  defp do_lookup_detailed(meta, key, touch?) do
    key = encode_key(key)

    try do
      case :ets.lookup(meta.ets_store, key) do
        [] ->
          if touch? do
            inc_stat(meta, @stat_misses)
            metric(meta, :cache_miss, %{counter: 1})
            metric(meta, :cache_total, %{counter: 1})
          end

          :error

        [
          {^key, raw_value, last_time, _queued_at, expires_at, _indexes, _bin_bytes,
           soft_expires_at, ttl_ms, compressed?}
        ] ->
          now_ms = if expires_at == :infinity, do: 0, else: mono_now()

          if expires_at != :infinity and now_ms >= expires_at do
            expire_if_matching(meta, key, last_time)

            if touch? do
              inc_stat(meta, @stat_misses)
              metric(meta, :cache_miss, %{counter: 1})
              metric(meta, :cache_total, %{counter: 1})
            end

            :error
          else
            stale? = soft_expires_at != :infinity and now_ms >= soft_expires_at

            if touch? do
              if touch_due?(meta, last_time) do
                if meta.sliding_ttl and is_integer(ttl_ms) and not stale?,
                  do: slide(meta, key, last_time, expires_at, soft_expires_at, ttl_ms, now_ms),
                  else: :ets.update_element(meta.ets_store, key, {3, clock()})
              end

              inc_stat(meta, @stat_hits)
              metric(meta, :cache_hit, %{counter: 1})
              metric(meta, :cache_total, %{counter: 1})
            end

            value = decode_value(raw_value, compressed?)

            if stale? do
              {:stale, value}
            else
              {:fresh, value}
            end
          end
      end
    rescue
      ArgumentError -> :error
    end
  end

  # `:auto` writes the time of a read only once after each `mark`, which moves on every
  # sweep and every time writers evict: the order is as fine as evictions need.
  defp touch_due?(%{touch_after: :auto, atomics: atomics}, last_used),
    do: last_used < :atomics.get(atomics, @atomic_mark)

  defp touch_due?(%{touch_after: 0}, _last_used), do: true
  defp touch_due?(%{touch_after: interval}, last_used), do: clock() - last_used >= interval

  defp default_admission_size(max_entries, memory),
    do: ((max_entries || div(memory, 1_024)) * 16) |> max(4_096) |> min(1_048_576)

  defp touch_after(ms) when is_integer(ms),
    do: System.convert_time_unit(ms, :millisecond, :native)

  defp touch_after(:auto), do: :auto

  # A new expiration must only land on the entry that was read
  defp slide(meta, key, last_used, expires_at, soft_expires_at, ttl_ms, now_ms) do
    {new_exp, new_soft} = slid_expiry(expires_at, soft_expires_at, ttl_ms, now_ms)

    :ets.select_replace(meta.ets_store, [
      {{key, :"$2", last_used, :"$4", expires_at, :"$6", :"$7", soft_expires_at, ttl_ms, :"$10"},
       [],
       [
         {{{:const, key}, :"$2", clock(), :"$4", new_exp, :"$6", :"$7", new_soft, ttl_ms, :"$10"}}
       ]}
    ])
  end

  defp slid_expiry(expires_at, soft_expires_at, ttl_ms, now_ms)
       when is_integer(soft_expires_at) do
    new_soft = now_ms + ttl_ms
    {new_soft + max(expires_at - soft_expires_at, 0), new_soft}
  end

  defp slid_expiry(_expires_at, _soft_expires_at, ttl_ms, now_ms),
    do: {now_ms + ttl_ms, :infinity}

  ## ===================================================================
  ## Internal: Put, Put New & Counters
  ## ===================================================================

  defp put_with_meta(meta, key, value, opts) do
    elem(put_with_meta_status(meta, key, value, opts), 1)
  end

  # Most writes only say which instance they are for: nothing to look for in the options
  defp put_with_meta_status(%{plain_puts?: true} = meta, key, value, opts) do
    if plain_opts?(opts) do
      key = encode_key(key)
      bin_bytes = entry_bin_bytes(meta, key, value)

      try do
        do_put(meta, key, value, false, :infinity, :infinity, nil, [], false, bin_bytes, false)
      rescue
        e in ArgumentError -> put_failed(meta, e, __STACKTRACE__)
      end
    else
      put_with_options(meta, key, value, opts)
    end
  end

  defp put_with_meta_status(meta, key, value, opts), do: put_with_options(meta, key, value, opts)

  defp plain_opts?([]), do: true
  defp plain_opts?([{:service_id, _} | rest]), do: plain_opts?(rest)
  defp plain_opts?([{:name, _} | rest]), do: plain_opts?(rest)
  defp plain_opts?(_opts), do: false

  # The tables are gone while the instance restarts
  defp put_failed(meta, error, stacktrace) do
    if :ets.info(meta.ets_store, :id) == :undefined,
      do: {:rejected, nil},
      else: reraise(error, stacktrace)
  end

  defp put_with_options(meta, key, value, opts) do
    key = encode_key(key)
    indexes = extract_indexes!(opts)
    replace_index? = Keyword.get(opts, :replace_index, false)

    unless is_boolean(replace_index?) do
      raise ArgumentError,
            "expected boolean for :replace_index option, got: #{inspect(replace_index?)}"
    end

    {soft_expires_at, expires_at, ttl_ms} = resolve_ttls!(opts, meta)
    {stored_value, compressed?, est_bytes} = encode_value(value, meta, opts)

    if exceeds_max_entry_bytes?(meta, est_bytes) do
      {:rejected, delete_existing_for_rejection(meta, key)}
    else
      bin_bytes = entry_bin_bytes(meta, key, stored_value)
      admit_bypass? = Keyword.get(opts, :admit, false)
      mark_expiring(meta, expires_at)

      try do
        do_put(
          meta,
          key,
          stored_value,
          compressed?,
          expires_at,
          soft_expires_at,
          ttl_ms,
          indexes,
          replace_index?,
          bin_bytes,
          admit_bypass?
        )
      rescue
        e in ArgumentError -> put_failed(meta, e, __STACKTRACE__)
      end
    end
  end

  defp delete_existing_for_rejection(meta, key) do
    old_val =
      try do
        case :ets.take(meta.ets_store, key) do
          [] ->
            nil

          [
            {^key, raw_val, _last_used, queued_at, expires_at, indexes, bin_bytes, _soft, _ttl,
             compressed?}
          ] ->
            delete_time_row(meta, key, queued_at)
            cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
            adjust_bin_bytes(meta, -bin_bytes)
            decoded = decode_value(raw_val, compressed?)

            if expired?(expires_at) do
              record_expiration(meta, key, decoded)
              nil
            else
              inc_stat(meta, @stat_dels)
              metric(meta, :cache_del, %{counter: 1})
              decoded
            end
        end
      rescue
        ArgumentError -> nil
      end

    emit_rejected(meta, :max_entry_bytes)
    old_val
  end

  # Overwriting changes the entry in place: its row in `time_shards` stays where it is, and
  # an eviction that finds it there moves it (see `evict_row/5`).
  defp do_put(
         meta,
         key,
         value,
         compressed?,
         expires_at,
         soft_expires_at,
         ttl_ms,
         indexes,
         replace_index?,
         bin_bytes,
         admit_bypass?
       ) do
    outcome =
      case :ets.lookup(meta.ets_store, key) do
        [] ->
          cond do
            not admit_insert?(meta, key, admit_bypass?) ->
              emit_rejected(meta, :admission)
              {:rejected, nil}

            insert_entry(
              meta,
              key,
              value,
              compressed?,
              expires_at,
              soft_expires_at,
              ttl_ms,
              indexes,
              bin_bytes
            ) ->
              {:ok, nil}

            true ->
              :retry
          end

        [
          {^key, old_value, old_used, _queued_at, old_expires_at, old_indexes, old_bin_bytes,
           _old_soft, _old_ttl, old_compressed?}
        ] ->
          cond do
            expired?(old_expires_at) ->
              expire_if_matching(meta, key, old_used)
              :retry

            old_indexes == indexes ->
              changes = [{2, value}, {3, clock()}, {10, compressed?}]

              changes =
                if expires_at == :infinity and old_expires_at == :infinity,
                  do: changes,
                  else: [{5, expires_at}, {8, soft_expires_at}, {9, ttl_ms} | changes]

              if :ets.update_element(meta.ets_store, key, changes) do
                if bin_bytes != old_bin_bytes, do: swap_bin_bytes(meta, key, bin_bytes)
                count_put(meta)
                {:ok, decode_value(old_value, old_compressed?)}
              else
                :retry
              end

            not replace_index? ->
              raise_index_cannot_be_updated(key, old_indexes, indexes)

            replace_with_indexes(
              meta,
              key,
              {value, compressed?, expires_at, soft_expires_at, ttl_ms, indexes, bin_bytes},
              old_indexes,
              old_bin_bytes
            ) ->
              count_put(meta)
              {:ok, decode_value(old_value, old_compressed?)}

            true ->
              :retry
          end
      end

    case outcome do
      :retry ->
        do_put(
          meta,
          key,
          value,
          compressed?,
          expires_at,
          soft_expires_at,
          ttl_ms,
          indexes,
          replace_index?,
          bin_bytes,
          admit_bypass?
        )

      {:ok, _old} ->
        mark_expiring(meta, expires_at)
        outcome

      {:rejected, _old} ->
        outcome
    end
  end

  # Returns `false`, leaving nothing behind, when the key is already there
  defp insert_entry(
         meta,
         key,
         value,
         compressed?,
         expires_at,
         soft_expires_at,
         ttl_ms,
         indexes,
         bin_bytes
       ) do
    now = clock()
    epoch = epoch(meta)
    queued_at = if meta.time_shards == nil, do: 0, else: now

    record =
      {key, value, now, queued_at, expires_at, indexes, bin_bytes, soft_expires_at, ttl_ms,
       compressed?}

    insert_time_row(meta, key, queued_at)
    for idx <- indexes, do: insert_index_row(meta.ets_index, idx, key)

    if :ets.insert_new(meta.ets_store, record) do
      confirm_rows(meta, key, queued_at, indexes, epoch)
      mark_expiring(meta, expires_at)
      adjust_bin_bytes(meta, bin_bytes)
      count_put(meta)
      charge(meta, key, bin_bytes)
      true
    else
      delete_time_row(meta, key, queued_at)
      cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
      false
    end
  end

  defp count_put(meta) do
    inc_stat(meta, @stat_puts)
    metric(meta, :cache_put, %{counter: 1})
  end

  # Swaps the stored count in one step and accounts for what was really there, so the total
  # is always the sum of the stored counts, whatever other writers do.
  defp swap_bin_bytes(meta, key, bin_bytes) do
    [old, _set] = :ets.update_counter(meta.ets_store, key, [{7, 0}, {7, 1, -1, bin_bytes}])
    adjust_bin_bytes(meta, bin_bytes - old)
    if bin_bytes > old, do: charge(meta, key, bin_bytes - old)
    :ok
  rescue
    # Deleted meanwhile, along with the count it had
    e in ArgumentError ->
      if :ets.member(meta.ets_store, key), do: reraise(e, __STACKTRACE__), else: :ok
  end

  defp replace_with_indexes(meta, key, new, old_indexes, old_bin_bytes) do
    {value, compressed?, expires_at, soft_expires_at, ttl_ms, indexes, bin_bytes} = new
    added = indexes -- old_indexes
    for idx <- added, do: insert_index_row(meta.ets_index, idx, key)

    replaced =
      :ets.select_replace(meta.ets_store, [
        {{key, :_, :_, :"$4", :_, :"$6", old_bin_bytes, :_, :_, :_},
         [{:"=:=", :"$6", {:const, old_indexes}}],
         [
           {{{:const, key}, {:const, value}, clock(), :"$4", expires_at, {:const, indexes},
             bin_bytes, soft_expires_at, ttl_ms, compressed?}}
         ]}
      ])

    if replaced == 1 do
      removed = old_indexes -- indexes
      Enum.each(added, &sync_index_row(meta.ets_store, meta.ets_index, &1, key))
      cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, removed)
      adjust_bin_bytes(meta, bin_bytes - old_bin_bytes)
      true
    else
      cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, added)
      false
    end
  end

  defp do_put_new(
         meta,
         key,
         value,
         compressed?,
         expires_at,
         soft_expires_at,
         ttl_ms,
         indexes,
         bin_bytes,
         admit_bypass?
       ) do
    case :ets.lookup(meta.ets_store, key) do
      [
        {^key, _raw_old, old_time, _old_queued_at, old_expires_at, _old_idx, _old_bytes,
         _old_soft, _old_ttl, _old_comp}
      ] ->
        if expired?(old_expires_at) do
          expire_if_matching(meta, key, old_time)

          do_put_new(
            meta,
            key,
            value,
            compressed?,
            expires_at,
            soft_expires_at,
            ttl_ms,
            indexes,
            bin_bytes,
            admit_bypass?
          )
        else
          false
        end

      [] ->
        cond do
          not admit_insert?(meta, key, admit_bypass?) ->
            emit_rejected(meta, :admission)
            false

          insert_entry(
            meta,
            key,
            value,
            compressed?,
            expires_at,
            soft_expires_at,
            ttl_ms,
            indexes,
            bin_bytes
          ) ->
            true

          true ->
            do_put_new(
              meta,
              key,
              value,
              compressed?,
              expires_at,
              soft_expires_at,
              ttl_ms,
              indexes,
              bin_bytes,
              admit_bypass?
            )
        end
    end
  end

  defp do_incr(
         meta,
         key,
         amount,
         initial,
         expires_at,
         soft_expires_at,
         ttl_ms,
         indexes,
         admit_bypass?
       ) do
    case :ets.lookup(meta.ets_store, key) do
      [] ->
        value = initial + amount
        bin_bytes = entry_bin_bytes(meta, key, value)

        cond do
          not admit_insert?(meta, key, admit_bypass?) ->
            emit_rejected(meta, :admission)
            initial

          insert_entry(
            meta,
            key,
            value,
            false,
            expires_at,
            soft_expires_at,
            ttl_ms,
            indexes,
            bin_bytes
          ) ->
            value

          true ->
            do_incr(
              meta,
              key,
              amount,
              initial,
              expires_at,
              soft_expires_at,
              ttl_ms,
              indexes,
              admit_bypass?
            )
        end

      [
        {^key, old_val, old_time, _queued_at, old_expires_at, _old_indexes, _old_bytes, old_soft,
         old_ttl_ms, compressed?}
      ] ->
        cond do
          expired?(old_expires_at) ->
            expire_if_matching(meta, key, old_time)

            do_incr(
              meta,
              key,
              amount,
              initial,
              expires_at,
              soft_expires_at,
              ttl_ms,
              indexes,
              admit_bypass?
            )

          compressed? or not is_integer(old_val) ->
            raise ArgumentError,
                  "cannot increment non-integer cached value for #{inspect(decode_key(key))}"

          old_expires_at == :infinity and meta.ttl == nil and
              :atomics.get(meta.atomics, @atomic_has_expiring) == 0 ->
            try do
              new_val = :ets.update_counter(meta.ets_store, key, {2, amount})

              if touch_due?(meta, old_time),
                do: :ets.update_element(meta.ets_store, key, {3, clock()})

              count_put(meta)
              new_val
            rescue
              e in ArgumentError ->
                case :ets.lookup(meta.ets_store, key) do
                  [{^key, val, _, _, _, _, _, _, _, _}] when not is_integer(val) ->
                    reraise e, __STACKTRACE__

                  _ ->
                    if :ets.info(meta.ets_store, :id) == :undefined do
                      reraise e, __STACKTRACE__
                    else
                      do_incr(
                        meta,
                        key,
                        amount,
                        initial,
                        expires_at,
                        soft_expires_at,
                        ttl_ms,
                        indexes,
                        admit_bypass?
                      )
                    end
                end
            end

          true ->
            due? = touch_due?(meta, old_time)

            {new_exp, new_soft} =
              if meta.sliding_ttl and is_integer(old_ttl_ms) and due?,
                do: slid_expiry(old_expires_at, old_soft, old_ttl_ms, mono_now()),
                else: {old_expires_at, old_soft}

            new_time =
              if meta.sliding_ttl and is_integer(old_ttl_ms) and not due?,
                do: old_time,
                else: clock()

            new_val = old_val + amount

            # Matches the value and not the time, which any read may change
            replaced =
              :ets.select_replace(meta.ets_store, [
                {{key, old_val, :_, :"$4", old_expires_at, :"$6", :"$7", old_soft, old_ttl_ms,
                  false}, [],
                 [
                   {{{:const, key}, new_val, new_time, :"$4", new_exp, :"$6", :"$7", new_soft,
                     old_ttl_ms, false}}
                 ]}
              ])

            if replaced == 1 do
              count_put(meta)
              new_val
            else
              do_incr(
                meta,
                key,
                amount,
                initial,
                expires_at,
                soft_expires_at,
                ttl_ms,
                indexes,
                admit_bypass?
              )
            end
        end
    end
  end

  defp do_del(meta, key) do
    key = encode_key(key)
    mark_key_invalidated(meta, key)

    try do
      case :ets.take(meta.ets_store, key) do
        [] ->
          :ok

        [
          {^key, _raw_value, _last_used, queued_at, _expires_at, indexes, bin_bytes, _soft, _ttl,
           _comp}
        ] ->
          delete_time_row(meta, key, queued_at)
          cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
          adjust_bin_bytes(meta, -bin_bytes)
          inc_stat(meta, @stat_dels)
          metric(meta, :cache_del, %{counter: 1})
          :ok
      end
    rescue
      ArgumentError -> :ok
    end
  end

  ## ===================================================================
  ## Internal: Fetch, Batch Fetch, Coalesce & SWR
  ## ===================================================================

  defp coalesced_fetch(meta, key, opts, base_put_opts, fun, lookup_fn, put_fn, timeout) do
    join_result =
      try do
        GenServer.call(meta.pid, {:inflight_join, key, self()}, timeout)
      catch
        :exit, {:noproc, _} ->
          :fallback

        :exit, {:normal, _} ->
          :fallback

        :exit, {:shutdown, _} ->
          :fallback

        :exit, {{:shutdown, _}, _} ->
          :fallback

        :exit, {:killed, _} ->
          :fallback

        :exit, {:timeout, _} ->
          GenServer.cast(meta.pid, {:inflight_leave, key, self()})
          exit(:timeout)
      end

    case join_result do
      :fallback ->
        run_direct_fetch(meta, key, base_put_opts, fun, put_fn)

      {:leader, ref} ->
        run_leader_fetch(meta, ref, key, opts, base_put_opts, fun, lookup_fn, put_fn)

      {:leader, ref, :promoted} ->
        GenServer.cast(meta.pid, {:promote_ack, key, ref})
        run_leader_fetch(meta, ref, key, opts, base_put_opts, fun, lookup_fn, put_fn)

      {:ok, value} ->
        value

      {:error, kind, reason} ->
        reraise_waiter_error(kind, reason)
    end
  end

  defp run_leader_fetch(meta, ref, key, opts, base_put_opts, fun, lookup_fn, put_fn) do
    # The caller already counted this miss
    recheck =
      if lookup_fn == (&__MODULE__.lookup_detailed/2),
        do: fetch_lookup(fn key, _opts -> do_lookup_detailed(meta, key, false) end, key, opts),
        else: fetch_lookup(lookup_fn, key, opts)

    case recheck do
      {:fresh, value} ->
        GenServer.cast(meta.pid, {:inflight_done, key, ref, {:ok, value}})
        value

      {:ok, value} ->
        GenServer.cast(meta.pid, {:inflight_done, key, ref, {:ok, value}})
        value

      {:stale, value, stale_key} ->
        schedule_swr_refresh(meta, stale_key, fn ->
          run_direct_fetch(meta, key, base_put_opts, fun, put_fn)
        end)

        GenServer.cast(meta.pid, {:inflight_done, key, ref, {:ok, value}})
        value

      :error ->
        try do
          value = run_direct_fetch(meta, key, base_put_opts, fun, put_fn)
          GenServer.cast(meta.pid, {:inflight_done, key, ref, {:ok, value}})
          value
        catch
          kind, reason ->
            stack = __STACKTRACE__
            GenServer.cast(meta.pid, {:inflight_done, key, ref, {:error, kind, reason}})
            :erlang.raise(kind, reason, stack)
        end
    end
  end

  defp run_direct_fetch(meta, key, base_put_opts, fun, put_fn) do
    token = load_token(meta, [key], base_put_opts)

    case parse_fetch_result(fun.()) do
      {:commit, value, extra_opts} ->
        unless invalidated?(token, key, extra_opts) do
          t_before = clock()
          put_fn.(key, value, Keyword.merge(base_put_opts, extra_opts))
          if invalidated?(token, key, extra_opts), do: drop_loaded(meta, key, t_before)
        end

        value

      {:ignore, value} ->
        value
    end
  end

  defp run_batch_swr_many(meta, keys, base_put_opts, fun, put_many_fn) do
    token = load_token(meta, keys, base_put_opts)

    case parse_batch_fetch_result(fun.(keys)) do
      {:commit, entries, extra_opts} ->
        put_loaded(
          meta,
          token,
          normalize_batch_entries(entries),
          base_put_opts,
          extra_opts,
          put_many_fn
        )

        :ok

      {:ignore, _entries} ->
        :ok
    end
  end

  defp put_loaded(meta, token, entry_list, base_put_opts, extra_opts, put_many_fn) do
    stale? = fn entry -> invalidated?(token, elem(entry, 0), entry_opts(entry, extra_opts)) end

    case Enum.reject(entry_list, stale?) do
      [] ->
        :ok

      loaded ->
        t_before = clock()
        put_many_fn.(loaded, Keyword.merge(base_put_opts, extra_opts))

        for entry <- loaded,
            stale?.(entry),
            do: drop_loaded(meta, elem(entry, 0), t_before)

        :ok
    end
  end

  # Drops what a load has just stored, without counting it as a delete. What was there from
  # before stays. A read changes the time of last use, so a later one does not tell a newer
  # write from the loaded value: both go, as a miss is better than a stale value.
  defp drop_loaded(nil, _key, _t_before), do: :ok

  defp drop_loaded(meta, key, t_before) do
    key = encode_key(key)

    with last_used when is_integer(last_used) and last_used >= t_before <-
           stored_element(meta.ets_store, key, 3, nil),
         [{^key, _raw, _used, queued_at, _expires, indexes, bin_bytes, _soft, _ttl, _comp}] <-
           :ets.take(meta.ets_store, key) do
      delete_time_row(meta, key, queued_at)
      cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
      adjust_bin_bytes(meta, -bin_bytes)
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  defp entry_opts({_key, _value, opts}, extra_opts), do: opts ++ extra_opts
  defp entry_opts(_entry, extra_opts), do: extra_opts

  # Deletes count in `invalidations`, by hash of the key or index. A load compares the
  # counts from before it started: if they changed, its value may be older than the
  # delete, so it is returned but not kept. Sharing a slot only means one load not kept.
  defp load_token(nil, _keys, _put_opts), do: nil

  defp load_token(meta, keys, put_opts) do
    shared = [@inval_all | Enum.map(extract_indexes!(put_opts), &inval_slot({:index, &1}))]

    %{
      array: meta.invalidations,
      shared: Enum.map(shared, &{&1, :atomics.get(meta.invalidations, &1)}),
      any_index: :atomics.get(meta.invalidations, @inval_any_index),
      keys:
        Map.new(keys, fn key ->
          slot = inval_slot(encode_key(key))
          {key, {slot, :atomics.get(meta.invalidations, slot)}}
        end)
    }
  end

  defp invalidated?(nil, _key, _extra_opts), do: false

  defp invalidated?(token, key, extra_opts) do
    changed? = fn {slot, count} -> :atomics.get(token.array, slot) != count end
    late_index? = Keyword.has_key?(extra_opts, :index) or Keyword.has_key?(extra_opts, :indexes)

    Enum.any?(token.shared, changed?) or
      (is_map_key(token.keys, key) and changed?.(Map.fetch!(token.keys, key))) or
      (late_index? and changed?.({@inval_any_index, token.any_index}))
  end

  defp mark_key_invalidated(meta, key),
    do: :atomics.add(meta.invalidations, inval_slot(key), 1)

  defp mark_index_invalidated(meta, index) do
    :atomics.add(meta.invalidations, @inval_any_index, 1)
    :atomics.add(meta.invalidations, inval_slot({:index, index}), 1)
  end

  defp inval_slot(term), do: @inval_any_index + 1 + :erlang.phash2(term, @inval_slots)

  defp schedule_swr_refresh(meta, key, refresh_fun) do
    if ask_refresh?(meta, key),
      do: GenServer.cast(meta.pid, {:swr_refresh, key, Malla.get_service_id(), refresh_fun})

    :ok
  end

  # Every read of a stale key asks for its refresh. Asking the worker once per key and
  # interval is enough, and keeps a hot key from filling its mailbox. Each slot holds the
  # time and hash of the last key asked for; keys sharing it only ask more often.
  defp ask_refresh?(meta, key) do
    hash = :erlang.phash2(key, @word32)
    slot = rem(hash, @swr_slots) + 1
    now_ms = Integer.mod(mono_now(), @word32)
    last = :atomics.get(meta.swr_asked, slot)

    recent? =
      rem(last, @word32) == hash and
        Integer.mod(now_ms - div(last, @word32), @word32) < @swr_ask_interval

    not recent? and
      :atomics.compare_exchange(meta.swr_asked, slot, last, now_ms * @word32 + hash) == :ok
  end

  defp schedule_swr_refresh_many(meta, keys, refresh_fun) do
    case Enum.filter(keys, &ask_refresh?(meta, &1)) do
      [] ->
        :ok

      keys ->
        GenServer.cast(meta.pid, {:swr_refresh_many, keys, Malla.get_service_id(), refresh_fun})
    end
  end

  defp spawn_swr_job(%State{} = state, keys, caller_srv_id, fun) do
    target_srv = caller_srv_id || state.service_id

    {_pid, ref} =
      spawn_monitor(fn ->
        Malla.put_service_id(target_srv)

        try do
          fun.()
        catch
          kind, reason -> log_refresh_failure(state, keys, kind, reason, __STACKTRACE__)
        end
      end)

    swr_inflight =
      Enum.reduce(keys, state.swr_inflight, fn k, acc -> Map.put(acc, k, ref) end)

    swr_refs = Map.put(state.swr_refs, ref, keys)
    inc_stat(state, @stat_swr_refreshes)
    metric(state, :cache_swr_refresh, %{counter: 1})
    {:noreply, %State{state | swr_inflight: swr_inflight, swr_refs: swr_refs}}
  end

  # At most one line per second and instance: while the loader fails, every stale hit retries
  defp log_refresh_failure(state, keys, kind, reason, stacktrace) do
    now_ms = mono_now()
    last = :atomics.get(state.atomics, @atomic_swr_log)

    if (last == 0 or now_ms - last >= 1_000) and
         :atomics.compare_exchange(state.atomics, @atomic_swr_log, last, now_ms) == :ok do
      Logger.warning(
        "MallaLru #{inspect(state.name)} (#{inspect(state.service_id)}) could not refresh " <>
          "#{length(keys)} stale key(s); the old values are served until they expire: " <>
          Exception.format(kind, reason, stacktrace)
      )
    end

    :ok
  end

  defp parse_fetch_result({:commit, value}), do: {:commit, value, []}

  defp parse_fetch_result({:commit, value, extra_opts}) when is_list(extra_opts) do
    unless Keyword.keyword?(extra_opts) do
      raise ArgumentError,
            "expected keyword list in {:commit, value, opts}, got: #{inspect(extra_opts)}"
    end

    {:commit, value, extra_opts}
  end

  defp parse_fetch_result({:ignore, value}), do: {:ignore, value}
  defp parse_fetch_result(value), do: {:commit, value, []}

  defp parse_batch_fetch_result({:commit, entries}), do: {:commit, entries, []}

  defp parse_batch_fetch_result({:commit, entries, extra_opts}) when is_list(extra_opts) do
    unless Keyword.keyword?(extra_opts) do
      raise ArgumentError,
            "expected keyword list in {:commit, entries, opts}, got: #{inspect(extra_opts)}"
    end

    {:commit, entries, extra_opts}
  end

  defp parse_batch_fetch_result({:ignore, entries}), do: {:ignore, entries}
  defp parse_batch_fetch_result(entries), do: {:commit, entries, []}

  defp normalize_batch_entries(entries), do: Enum.to_list(entries)

  defp entries_to_value_map(entry_list) do
    Enum.reduce(entry_list, %{}, fn
      {k, v, _entry_opts}, acc -> Map.put(acc, k, v)
      {k, v}, acc -> Map.put(acc, k, v)
    end)
  end

  defp reraise_waiter_error(:error, reason), do: :erlang.error(reason)
  defp reraise_waiter_error(:exit, reason), do: exit(reason)
  defp reraise_waiter_error(:throw, reason), do: throw(reason)

  defp handle_process_down(%State{warm_ref: ref} = state, ref, reason) do
    :atomics.put(state.atomics, @atomic_warmed, 1)

    Logger.warning(
      "MallaLru warm process exited for #{inspect(state.name)} (#{inspect(state.service_id)}): #{inspect(reason)}"
    )

    for from <- Enum.reverse(state.warm_waiters) do
      GenServer.reply(from, {:error, reason})
    end

    %State{state | warm_ref: nil, warm_pid: nil, warm_waiters: []}
    |> maybe_start_next_pending_warm()
  end

  defp handle_process_down(%State{} = state, ref, _reason) do
    case Map.pop(state.swr_refs, ref) do
      {nil, _swr_refs} ->
        handle_coalesce_down(state, ref)

      {keys, swr_refs} ->
        swr_inflight = Map.drop(state.swr_inflight, keys)
        %State{state | swr_inflight: swr_inflight, swr_refs: swr_refs}
    end
  end

  defp handle_coalesce_down(%State{} = state, ref) do
    case Map.pop(state.inflight_refs, ref) do
      {nil, _refs} ->
        state

      {{:leader, key}, inflight_refs} ->
        state = %State{state | inflight_refs: inflight_refs}

        case Map.get(state.inflight, key) do
          %{ref: ^ref, waiters: []} = entry ->
            if entry[:promote_timer], do: Process.cancel_timer(entry.promote_timer)
            %State{state | inflight: Map.delete(state.inflight, key)}

          %{ref: ^ref, waiters: waiters} = entry ->
            if entry[:promote_timer], do: Process.cancel_timer(entry.promote_timer)
            promote_next_waiter(state, key, waiters)

          _ ->
            state
        end

      {{:waiter, key}, inflight_refs} ->
        state = %State{state | inflight_refs: inflight_refs}

        case Map.get(state.inflight, key) do
          %{waiters: waiters} = entry ->
            remaining = Enum.reject(waiters, fn {_from, _pid, wref} -> wref == ref end)
            %State{state | inflight: Map.put(state.inflight, key, %{entry | waiters: remaining})}

          nil ->
            state
        end
    end
  end

  defp promote_next_waiter(%State{} = state, key, waiters) do
    # Preserve FIFO promotion order among waiters
    [{next_from, next_pid, next_waiter_ref} | rest] = Enum.reverse(waiters)
    Process.demonitor(next_waiter_ref, [:flush])
    new_ref = Process.monitor(next_pid)
    timer = Process.send_after(self(), {:promote_ack_timeout, key, new_ref}, 200)

    new_entry = %{
      leader: next_pid,
      ref: new_ref,
      waiters: Enum.reverse(rest),
      promoted_ack: false,
      promote_timer: timer
    }

    inflight_refs =
      state.inflight_refs
      |> Map.delete(next_waiter_ref)
      |> Map.put(new_ref, {:leader, key})

    GenServer.reply(next_from, {:leader, new_ref, :promoted})

    %State{
      state
      | inflight: Map.put(state.inflight, key, new_entry),
        inflight_refs: inflight_refs
    }
  end

  defp delete_waiter_refs(refs, waiters) do
    Enum.reduce(waiters, refs, fn {_from, _waiter_pid, waiter_ref}, acc ->
      Map.delete(acc, waiter_ref)
    end)
  end

  ## ===================================================================
  ## Internal: Indexes
  ## ===================================================================

  defp live_indexed_key?(meta, key, index, now_ms) do
    case :ets.lookup(meta.ets_store, key) do
      [{^key, _val, last_time, _queued_at, expires_at, indexes, _bytes, _soft, _ttl, _comp}] ->
        if expires_at != :infinity and expires_at <= now_ms do
          expire_if_matching(meta, key, last_time)
          false
        else
          index in indexes
        end

      [] ->
        false
    end
  end

  defp live_indexed_entry(meta, key, index, now_ms) do
    case :ets.lookup(meta.ets_store, key) do
      [
        {^key, raw_val, last_time, _queued_at, expires_at, indexes, _bytes, _soft, _ttl,
         compressed?}
      ] ->
        if expires_at != :infinity and expires_at <= now_ms do
          expire_if_matching(meta, key, last_time)
          :skip
        else
          if index in indexes, do: {:ok, decode_value(raw_val, compressed?)}, else: :skip
        end

      [] ->
        :skip
    end
  end

  defp del_one_indexed(meta, key, index) do
    case :ets.lookup(meta.ets_store, key) do
      [] ->
        sync_index_row(meta.ets_store, meta.ets_index, index, key)

      [
        {^key, raw_value, last_time, queued_at, expires_at, indexes, bin_bytes, _soft, _ttl,
         compressed?}
      ] ->
        cond do
          expired?(expires_at) ->
            if atomic_delete_by_time(meta.ets_store, key, last_time, bin_bytes) == 1 do
              delete_time_row(meta, key, queued_at)
              cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, [index | indexes])
              adjust_bin_bytes(meta, -bin_bytes)
              record_expiration(meta, key, decode_value(raw_value, compressed?))
            else
              del_one_indexed(meta, key, index)
            end

          index in indexes ->
            if atomic_delete_by_time(meta.ets_store, key, last_time, bin_bytes) == 1 do
              delete_time_row(meta, key, queued_at)
              cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
              adjust_bin_bytes(meta, -bin_bytes)
              inc_stat(meta, @stat_dels)
              metric(meta, :cache_del, %{counter: 1})
            else
              del_one_indexed(meta, key, index)
            end

          true ->
            sync_index_row(meta.ets_store, meta.ets_index, index, key)
        end
    end
  end

  defp cleanup_removed_indexes(ets_store, ets_index, key, indexes) do
    Enum.each(indexes, &sync_index_row(ets_store, ets_index, &1, key))
  end

  # Makes the `{index, key}` row agree with the entry in `ets_store`, and checks the entry
  # again after writing the row: whoever changes the entry calls this afterwards, so the
  # last one to act always leaves the row that matches the final entry.
  defp sync_index_row(ets_store, ets_index, index, key) do
    sync_index_row(ets_store, ets_index, index, key, indexed?(ets_store, key, index))
  end

  defp sync_index_row(ets_store, ets_index, index, key, wanted?) do
    if wanted?,
      do: insert_index_row(ets_index, index, key),
      else: :ets.delete(ets_index, index_row_key(index, key))

    case indexed?(ets_store, key, index) do
      ^wanted? -> :ok
      changed -> sync_index_row(ets_store, ets_index, index, key, changed)
    end
  end

  defp indexed?(ets_store, key, index), do: index in stored_element(ets_store, key, 6, [])

  # Reads one element without copying the value
  defp stored_element(ets_store, key, position, default) do
    if :ets.member(ets_store, key) do
      try do
        :ets.lookup_element(ets_store, key, position)
      rescue
        ArgumentError -> default
      end
    else
      default
    end
  end

  defp insert_index_row(ets_index, index, key),
    do: :ets.insert(ets_index, {index_row_key(index, key)})

  # `ordered_set` compares with `==`; the hash keeps `1` and `1.0` apart
  defp index_row_key(index, key), do: {index, key, :erlang.phash2({index, key})}

  defp index_keys(meta, index),
    do: :ets.select(meta.ets_index, [{{{index, :"$1", :_}}, [], [:"$1"]}])

  @spec raise_index_cannot_be_updated(term(), list(), list()) :: no_return()
  defp raise_index_cannot_be_updated(key, old_indexes, new_indexes) do
    key = decode_key(key)
    old_indexes = Enum.map(old_indexes, &decode_key/1)
    new_indexes = Enum.map(new_indexes, &decode_key/1)

    raise IndexCannotBeUpdated,
      key: key,
      old_indexes: old_indexes,
      new_indexes: new_indexes,
      message:
        "MallaLru: cannot update indexes for #{inspect(key)} from #{inspect(old_indexes)} to #{inspect(new_indexes)}"
  end

  ## ===================================================================
  ## Internal: Background Sweep (Expiration, LRU Eviction, Compaction)
  ## ===================================================================

  defp sweep(%State{} = state, mode) do
    expire_limit = if mode == :sync, do: :all, else: @periodic_expire_limit
    evict_limit = if mode == :sync, do: :all, else: @periodic_evict_limit

    recount_bin_bytes(state)
    state = %State{state | sweep_started: clock()}
    :atomics.put(state.atomics, @atomic_mark, state.sweep_started)
    {expired, more_expire?} = expire_pass(state, expire_limit)
    usage = measure_usage(state)
    {evicted, usage, more_evict?, %State{} = state} = evict_to_limit(state, usage, evict_limit)
    {compacted, %State{} = state} = compact_time_table(state, usage, mode)
    final_usage = if compacted > 0, do: measure_usage(state), else: usage

    if state.admission_filter != nil and Admission.needs_reset?(state.admission_filter) do
      Admission.clear(state.admission_filter)
    end

    refill_room(state.meta)

    stats = %{
      expired: expired,
      evicted: evicted,
      compacted: compacted,
      memory_bytes: final_usage.total_bytes,
      entries: final_usage.entries
    }

    stats =
      if mode == :periodic,
        do: Map.put(stats, :more_pending?, more_evict? or more_expire?),
        else: stats

    {stats, state}
  end

  # After a `delete_all/1`: adds the bytes up again, unless a write changes them meanwhile
  # (then the next sweep tries again).
  defp recount_bin_bytes(state) do
    if state.track_binaries and :atomics.get(state.atomics, @atomic_recount) == 1 do
      :atomics.put(state.atomics, @atomic_recount, 0)
      counted = :atomics.get(state.bytes, 1)
      ms = [{{:_, :_, :_, :_, :_, :_, :"$7", :_, :_, :_}, [{:>, :"$7", 0}], [:"$7"]}]
      stored = Enum.sum(:ets.select(state.ets_store, ms))

      if :atomics.compare_exchange(state.bytes, 1, counted, stored) != :ok,
        do: :atomics.put(state.atomics, @atomic_recount, 1)
    end

    :ok
  end

  defp expire_pass(state, limit) do
    if state.ttl == nil and :atomics.get(state.atomics, @atomic_has_expiring) == 0 do
      {0, false}
    else
      now_ms = mono_now()
      on_evict? = has_on_evict?(state)
      batch = if limit == :all, do: 500, else: min(limit, 500)

      ms =
        if on_evict? do
          [
            {{:"$1", :"$2", :"$3", :"$4", :"$5", :"$6", :"$7", :_, :_, :"$10"},
             [{:is_integer, :"$5"}, {:"=<", :"$5", now_ms}],
             [{{:"$1", :"$2", :"$3", :"$4", :"$6", :"$7", :"$10"}}]}
          ]
        else
          [
            {{:"$1", :_, :"$3", :"$4", :"$5", :"$6", :"$7", :_, :_, :_},
             [{:is_integer, :"$5"}, {:"=<", :"$5", now_ms}],
             [{{:"$1", :"$3", :"$4", :"$6", :"$7"}}]}
          ]
        end

      {count, finished?} =
        do_expire_select(:ets.select(state.ets_store, ms, batch), state, limit, 0)

      if finished? and state.ttl == nil do
        maybe_clear_expiring_flag(state)
      end

      {count, not finished?}
    end
  end

  defp do_expire_select(:"$end_of_table", _state, _limit, count), do: {count, true}

  defp do_expire_select({matches, cont}, state, limit, count) do
    deleted =
      Enum.reduce(matches, 0, fn match, acc ->
        {key, raw_value, last_time, queued_at, indexes, bin_bytes, compressed?} =
          normalize_expire_match(match)

        if atomic_delete_by_time(state.ets_store, key, last_time, bin_bytes) == 1 do
          delete_time_row(state, key, queued_at)
          cleanup_removed_indexes(state.ets_store, state.ets_index, key, indexes)
          adjust_bin_bytes(state, -bin_bytes)
          inc_stat(state, @stat_expirations)
          metric(state, :cache_expired, %{counter: 1})

          if raw_value != :"$no_value",
            do: maybe_on_evict(state, key, decode_value(raw_value, compressed?), :expired)

          acc + 1
        else
          acc
        end
      end)

    new_count = count + deleted

    if limit != :all and new_count >= limit do
      {new_count, false}
    else
      do_expire_select(:ets.select(cont), state, limit, new_count)
    end
  end

  defp normalize_expire_match({_key, _value, _used, _queued, _idx, _bytes, _comp} = match),
    do: match

  defp normalize_expire_match({key, last_time, queued_at, indexes, bin_bytes}),
    do: {key, :"$no_value", last_time, queued_at, indexes, bin_bytes, false}

  defp maybe_clear_expiring_flag(state) do
    _ = :atomics.compare_exchange(state.atomics, @atomic_has_expiring, 1, 0)

    has_any? =
      :ets.select(
        state.ets_store,
        [{{:_, :_, :_, :_, :"$5", :_, :_, :_, :_, :_}, [{:is_integer, :"$5"}], [true]}],
        1
      ) != :"$end_of_table"

    if has_any?, do: :atomics.put(state.atomics, @atomic_has_expiring, 1)
    :ok
  end

  defp evict_to_limit(state, usage, limit) do
    do_evict_loop(state, usage, limit, 0, 0)
  end

  defp do_evict_loop(state, usage, limit, evicted, zero_rounds) do
    reason = eviction_reason(state, usage)

    cond do
      reason == nil ->
        {evicted, usage, false, state}

      limit != :all and evicted >= limit ->
        {evicted, usage, true, state}

      zero_rounds >= 3 ->
        {evicted, usage, false, state}

      true ->
        batch = compute_evict_batch(state, usage, reason, limit, evicted)

        work = if limit == :all, do: :infinity, else: @periodic_work_limit

        case run_evict_batch(state, reason, batch, work) do
          {:empty, n, new_state} ->
            new_usage = measure_usage(new_state)
            {evicted + n, new_usage, false, new_state}

          {:paused, n, new_state} ->
            {evicted + n, measure_usage(new_state), true, new_state}

          {:done, 0, new_state} ->
            new_usage = measure_usage(new_state)
            do_evict_loop(new_state, new_usage, limit, evicted, zero_rounds + 1)

          {:done, n, new_state} ->
            new_usage = measure_usage(new_state)
            do_evict_loop(new_state, new_usage, limit, evicted + n, 0)
        end
    end
  end

  defp eviction_reason(state, usage) do
    cond do
      usage.total_bytes > state.threshold_bytes -> :memory
      state.max_entries != nil and usage.entries > state.max_entries -> :max_entries
      true -> nil
    end
  end

  defp compute_evict_batch(state, usage, :max_entries, limit, evicted) do
    over = max(usage.entries - state.max_entries, 1)

    case limit do
      :all -> min(over, 256)
      n -> min(over, min(n - evicted, 256))
    end
  end

  defp compute_evict_batch(state, usage, :memory, limit, evicted) do
    excess = max(usage.total_bytes - state.threshold_bytes, 1)
    used_data = max(usage.total_bytes - state.baseline_bytes, 1)
    avg_entry = max(div(used_data, max(usage.entries, 1)), 1)
    est = div(excess, avg_entry * 2) |> max(1) |> min(64)

    case limit do
      :all -> est
      n -> min(est, max(n - evicted, 1))
    end
  end

  defp run_evict_batch(%State{eviction_policy: :sampled_lru} = state, reason, batch, _work) do
    sample_count = min(max(batch * state.eviction_samples, state.eviction_samples), 2_048)
    {samples, next_cursor} = collect_samples(state.ets_store, state.sample_cursor, sample_count)
    new_state = %State{state | sample_cursor: next_cursor}

    if samples == [],
      do: {:empty, 0, new_state},
      else: {:done, evict_samples(state, samples, reason, batch), new_state}
  end

  defp run_evict_batch(%State{} = state, reason, batch, work) do
    {status, n} = evict_oldest(state, :all, reason, batch, work, state.sweep_started, 0)
    {status, n, state}
  end

  defp evict_samples(meta, samples, reason, batch) do
    samples
    |> Enum.uniq_by(&elem(&1, 0))
    |> Enum.sort_by(&elem(&1, 1))
    |> Enum.take(batch)
    |> Enum.count(fn {key, last_used} ->
      stored_element(meta.ets_store, key, 3, nil) == last_used and
        evict_entry(meta, key, reason)
    end)
  end

  # Each entry has one row in `time_shards`, whose time is never later than the last use of
  # the entry. The oldest row is therefore the least recently used entry if its time is
  # still right; if not, the row moves to the time of the last use and the search goes on.
  # That keeps the exact order while reads and overwrites leave the rows alone.
  defp evict_oldest(_meta, _shards, _reason, 0, _work, _started, evicted), do: {:done, evicted}

  defp evict_oldest(_meta, _shards, _reason, _batch, 0, _started, evicted),
    do: {:paused, evicted}

  defp evict_oldest(meta, shards, reason, batch, work, started, evicted) do
    case oldest_row(meta, shards) do
      nil ->
        {:empty, evicted}

      {shard, row} ->
        work = if work == :infinity, do: work, else: work - 1

        if evict_row(meta, shard, row, reason, started),
          do: evict_oldest(meta, shards, reason, batch - 1, work, started, evicted + 1),
          else: evict_oldest(meta, shards, reason, batch, work, started, evicted)
    end
  end

  # Several processes may handle the same row. The entry points to one row at any time, and
  # a row that no entry points to is dropped when its turn comes.
  defp evict_row(meta, shard, {queued_at, key} = row, reason, started) do
    if stored_element(meta.ets_store, key, 4, nil) == queued_at do
      last_used = stored_element(meta.ets_store, key, 3, queued_at)

      # Rows moved after `started` are not moved again: an entry in constant use must not
      # keep an eviction from ending.
      if last_used > queued_at and queued_at < started do
        :ets.insert(shard, {{last_used, key}, nil})

        unless :ets.update_element(meta.ets_store, key, {4, last_used}) do
          :ets.delete(shard, {last_used, key})
          restore_time_row(meta, key, last_used)
        end

        :ets.delete(shard, row)
        restore_time_row(meta, key, queued_at)
        false
      else
        evicted? = evict_entry(meta, key, reason)
        :ets.delete(shard, row)
        restore_time_row(meta, key, queued_at)
        evicted?
      end
    else
      # The write of its entry may still be under way
      :ets.delete(shard, row)
      bump_epoch(meta)
      restore_time_row(meta, key, queued_at)
      false
    end
  end

  defp evict_entry(meta, key, reason) do
    case :ets.take(meta.ets_store, key) do
      [{^key, raw_value, _used, queued_at, _expires, indexes, bin_bytes, _soft, _ttl, comp?}] ->
        delete_time_row(meta, key, queued_at)
        cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
        adjust_bin_bytes(meta, -bin_bytes)
        inc_stat(meta, @stat_evictions)
        metric(meta, :cache_removal, %{counter: 1})

        if has_on_evict?(meta),
          do: maybe_on_evict(meta, key, decode_value(raw_value, comp?), reason)

        true

      [] ->
        false
    end
  end

  ## Limits between sweeps
  #
  # `room` holds how many more entries of the average size fit before the hard limit. Each
  # insert takes its share, and the writer that finds none left measures the cache and, if
  # it is really full, evicts before going on. Writers can therefore never outrun evictions,
  # and pay for them only when the sweeps are not enough.

  defp charge(meta, key, bin_bytes) do
    case charge_units(meta, bin_bytes) do
      0 -> :ok
      units -> if :atomics.sub_get(meta.room, @room_left, units) < 0, do: relieve(meta, key)
    end

    :ok
  end

  # One insert in 16 pays for all of them, to keep writers off each other's cache line
  defp charge_units(_meta, 0),
    do: if(:erlang.phash2(clock(), @room_step) == 0, do: @room_step, else: 0)

  defp charge_units(meta, bin_bytes),
    do: 1 + div(bin_bytes, :atomics.get(meta.room, @room_avg))

  # Measuring is slow while others write, so a cache that was over a limit is taken to be
  # still there three times out of four. `@room_over` is that limit, 0 for none.
  defp relieve(meta, key) do
    over = :atomics.get(meta.room, @room_over)

    left =
      if over != 0 and :erlang.phash2(clock(), 4) != 0,
        do: min(:atomics.get(meta.room, @room_left), 0),
        else: refill_room(meta)

    cond do
      left > 0 ->
        :ok

      # The callback always runs in the worker
      has_on_evict?(meta) ->
        :atomics.put(meta.room, @room_left, @room_unknown)

        if :atomics.exchange(meta.atomics, @atomic_sweep_asked, 1) == 0,
          do: send(meta.pid, :check_memory)

      true ->
        :atomics.put(meta.atomics, @atomic_mark, clock())

        reason = over_reason(:atomics.get(meta.room, @room_over))

        case assist_eviction(meta, key, reason, assist_batch(meta, left)) do
          0 -> :atomics.add(meta.room, @room_left, @room_unknown)
          # What was already over the limit stays owed: the next writers go on evicting
          evicted -> :atomics.add(meta.room, @room_left, evicted)
        end
    end

    :ok
  end

  defp over_reason(1), do: :max_entries
  defp over_reason(_), do: :memory

  # A small part of the cache, unless more is owed: few large entries must not go all at once
  defp assist_batch(meta, left) do
    div(safe_ets_size(meta.ets_store), 16) |> max(-left) |> max(1) |> min(@assist_evictions)
  end

  # The walk starts at the key just written, which hashing puts anywhere in the table
  defp assist_eviction(%{time_shards: nil} = meta, key, reason, batch) do
    batch = min(batch, div(@assist_evictions, 2))
    samples = walk_samples(meta.ets_store, key, batch * meta.eviction_samples, [], false)
    evict_samples(meta, samples, reason, batch)
  end

  defp assist_eviction(meta, key, reason, batch) do
    # With few entries per shard their order would show
    shard = time_shard(meta, key)
    shards = if safe_ets_size(shard) > 64, do: shard, else: :all

    {_status, evicted} =
      evict_oldest(meta, shards, reason, batch, @assist_work, clock(), 0)

    evicted
  end

  defp walk_samples(_store, _key, 0, acc, _wrapped?), do: acc

  defp walk_samples(store, key, left, acc, wrapped?) do
    case safe_next(store, key) do
      :"$end_of_table" when wrapped? ->
        acc

      :"$end_of_table" ->
        case :ets.first(store) do
          :"$end_of_table" -> acc
          first -> walk_samples(store, first, left, acc, true)
        end

      next ->
        case stored_element(store, next, 3, nil) do
          nil -> acc
          used -> walk_samples(store, next, left - 1, [{next, used} | acc], wrapped?)
        end
    end
  end

  defp safe_next(store, key) do
    :ets.next(store, key)
  rescue
    ArgumentError -> :"$end_of_table"
  end

  # A writer may be held up after it measures, while others fill the cache. Its measure is
  # then stale and would give away the same room twice, so it is recorded only if
  # no other was since it began.
  defp refill_room(meta) do
    measure = :atomics.get(meta.room, @room_measure)
    entries = safe_ets_size(meta.ets_store)
    total_bytes = compute_total_bytes(meta)

    avg =
      if entries > 0,
        do: max(div(total_bytes - meta.baseline_bytes, entries), 1),
        else: :atomics.get(meta.room, @room_avg)

    by_entries = if meta.hard_entries, do: meta.hard_entries - entries, else: :infinity

    # Never more than what is already stored: the next entries may be larger than these
    left =
      div(meta.hard_bytes - total_bytes, avg)
      |> min(by_entries)
      |> min(max(entries, @room_unknown))

    over =
      cond do
        left > 0 -> 0
        left == by_entries -> 1
        true -> 2
      end

    if :atomics.compare_exchange(meta.room, @room_measure, measure, measure + 1) == :ok do
      :atomics.put(meta.room, @room_over, over)
      :atomics.put(meta.room, @room_avg, avg)
      :atomics.put(meta.room, @room_left, left)
    end

    left
  end

  defp collect_samples(ets_store, cursor, target_count) do
    ms = [{{:"$1", :_, :"$3", :_, :_, :_, :_, :_, :_, :_}, [], [{{:"$1", :"$3"}}]}]
    do_collect_samples(ets_store, cursor, ms, target_count, [], cursor == nil)
  end

  defp do_collect_samples(_ets_store, _cursor, _ms, remaining, acc, _wrapped?)
       when remaining <= 0,
       do: {acc, nil}

  defp do_collect_samples(ets_store, cursor, ms, remaining, acc, wrapped?) do
    res =
      case cursor do
        nil -> safe_ets_select_init(ets_store, ms, min(max(remaining, 1), 64))
        cont -> safe_ets_select_cont(cont)
      end

    case res do
      :"$end_of_table" ->
        if wrapped? do
          {acc, nil}
        else
          do_collect_samples(ets_store, nil, ms, remaining, acc, true)
        end

      {items, next_cont} ->
        new_acc = items ++ acc
        left = remaining - length(items)

        if left <= 0 do
          {new_acc, next_cont}
        else
          do_collect_samples(ets_store, next_cont, ms, left, new_acc, wrapped?)
        end
    end
  end

  defp oldest_row(meta, :all),
    do: oldest_row(meta.time_shards, meta.time_shards_count, nil)

  defp oldest_row(_meta, shard) do
    case :ets.first(shard) do
      :"$end_of_table" -> nil
      row -> {shard, row}
    end
  end

  defp oldest_row(_shards, 0, best), do: best

  defp oldest_row(shards, idx, best) do
    shard = :erlang.element(idx, shards)

    case :ets.first(shard) do
      :"$end_of_table" ->
        oldest_row(shards, idx - 1, best)

      row ->
        if best == nil or row < elem(best, 1),
          do: oldest_row(shards, idx - 1, {shard, row}),
          else: oldest_row(shards, idx - 1, best)
    end
  end

  defp compact_time_table(%State{time_shards: nil} = state, _usage, _mode), do: {0, state}

  defp compact_time_table(%State{} = state, _usage, :sync) do
    {compacted, _next_idx, _next_cursor} =
      compact_shards(state, state.time_shards_count, state.time_shards_count, :all, nil, 0, 0)

    {compacted, %State{state | compact_cursor: nil}}
  end

  defp compact_time_table(%State{} = state, usage, :periodic) do
    should_compact? = usage.time_entries > usage.entries * 2 + 1_024

    if should_compact? do
      {start_idx, initial_cont} =
        case state.compact_cursor do
          {idx, cont} when is_integer(idx) and idx >= 1 and idx <= state.time_shards_count ->
            {idx, cont}

          _ ->
            {state.compact_shard_idx || state.time_shards_count, nil}
        end

      {compacted, next_idx, next_cursor} =
        compact_shards(
          state,
          start_idx,
          state.time_shards_count,
          @periodic_compact_limit,
          initial_cont,
          0,
          0
        )

      {compacted, %State{state | compact_shard_idx: next_idx, compact_cursor: next_cursor}}
    else
      {0, %State{state | compact_cursor: nil}}
    end
  end

  defp compact_shards(_state, idx, 0, _limit, cont, _scanned, compacted),
    do: {compacted, idx, if(cont != nil, do: {idx, cont}, else: nil)}

  defp compact_shards(state, idx, remaining, limit, cont, scanned, compacted) do
    if limit != :all and scanned >= limit do
      {compacted, idx, if(cont != nil, do: {idx, cont}, else: nil)}
    else
      next_idx = if idx <= 1, do: state.time_shards_count, else: idx - 1
      shard = :erlang.element(idx, state.time_shards)
      ms = [{{:"$1", :_}, [], [:"$1"]}]

      select_res =
        case cont do
          nil -> safe_ets_select_init(shard, ms, 200)
          c -> safe_ets_select_cont(c)
        end

      case do_compact_select(select_res, shard, state, limit, scanned, compacted) do
        {:done, new_scanned, new_compacted} ->
          compact_shards(state, next_idx, remaining - 1, limit, nil, new_scanned, new_compacted)

        {:paused, _new_scanned, new_compacted, pause_cont} ->
          {new_compacted, idx, {idx, pause_cont}}
      end
    end
  end

  defp do_compact_select(:"$end_of_table", _shard, _state, _limit, scanned, compacted),
    do: {:done, scanned, compacted}

  defp do_compact_select({keys, cont}, shard, state, limit, scanned, compacted) do
    deleted =
      for {time, key} <- keys, not current_time?(state, key, time) do
        :ets.delete(shard, {time, key})
        {time, key}
      end

    if deleted != [] do
      bump_epoch(state)
      for {time, key} <- deleted, do: restore_time_row(state, key, time)
    end

    new_scanned = scanned + length(keys)
    new_compacted = compacted + length(deleted)

    if limit != :all and new_scanned >= limit do
      {:paused, new_scanned, new_compacted, cont}
    else
      do_compact_select(
        safe_ets_select_cont(cont),
        shard,
        state,
        limit,
        new_scanned,
        new_compacted
      )
    end
  end

  ## ===================================================================
  ## Internal: Warming
  ## ===================================================================

  defp maybe_start_next_pending_warm(%State{pending_warms: []} = state), do: state

  defp maybe_start_next_pending_warm(%State{pending_warms: [{override_fn, from} | rest]} = state) do
    start_warm(%State{state | pending_warms: rest}, override_fn, [from])
  end

  defp start_warm(%State{} = state, override_fn, waiters) do
    parent = self()
    warm_fn = override_fn || state.warm_fn
    before_puts = :counters.get(state.stats, @stat_puts)
    start_ms = mono_now()

    {pid, ref} =
      spawn_monitor(fn ->
        Malla.put_service_id(state.service_id)
        warm_opts = [service_id: state.service_id, name: state.name]

        outcome =
          try do
            case execute_warm(state, warm_fn, warm_opts, before_puts) do
              {:error, _} = err ->
                err

              count when is_integer(count) ->
                {:ok, %{entries: count, duration_ms: max(mono_now() - start_ms, 0)}}
            end
          catch
            kind, reason ->
              {:error, {kind, reason}}
          end

        send(parent, {:warm_finished, self(), outcome})
      end)

    %State{state | warm_ref: ref, warm_pid: pid, warm_waiters: waiters}
  end

  defp execute_warm(state, warm_fn, warm_opts, before_puts) do
    raw =
      cond do
        is_function(warm_fn, 0) -> warm_fn.()
        is_function(warm_fn, 1) -> warm_fn.(state.name)
        is_tuple(warm_fn) -> apply(elem(warm_fn, 0), elem(warm_fn, 1), elem(warm_fn, 2))
        function_exported?(state.service_id, :lru_warm, 1) -> state.service_id.lru_warm(warm_opts)
        true -> :ok
      end

    case raw do
      :ok ->
        max(:counters.get(state.stats, @stat_puts) - before_puts, 0)

      {:error, reason} ->
        {:error, reason}

      {:ok, entries} ->
        load_warm_entries(state, entries)

      entries ->
        if Enumerable.impl_for(entries) do
          load_warm_entries(state, entries)
        else
          max(:counters.get(state.stats, @stat_puts) - before_puts, 0)
        end
    end
  end

  defp load_warm_entries(state, entries) do
    entry_list = Enum.to_list(entries)
    opts = [service_id: state.service_id, name: state.name, admit: true]

    if entry_list == [] do
      0
    else
      meta = MallaLru.get_meta!(opts)

      Enum.reduce(entry_list, 0, fn
        {key, value, entry_opts}, acc when is_list(entry_opts) ->
          case put_with_meta_status(meta, key, value, Keyword.merge(opts, entry_opts)) do
            {:ok, _old} -> acc + 1
            {:rejected, _old} -> acc
          end

        {key, value}, acc ->
          case put_with_meta_status(meta, key, value, opts) do
            {:ok, _old} -> acc + 1
            {:rejected, _old} -> acc
          end
      end)
    end
  end

  ## ===================================================================
  ## Internal: Stream Helpers
  ## ===================================================================

  defp stream_match_spec(now_ms, true) do
    [
      {{:"$1", :_, :_, :_, :"$5", :_, :_, :_, :_, :_},
       [{:orelse, {:"=:=", :"$5", :infinity}, {:>, :"$5", now_ms}}], [:"$1"]}
    ]
  end

  defp stream_match_spec(now_ms, false) do
    [
      {{:"$1", :"$2", :_, :_, :"$5", :_, :_, :_, :_, :"$10"},
       [{:orelse, {:"=:=", :"$5", :infinity}, {:>, :"$5", now_ms}}], [{{:"$1", :"$2", :"$10"}}]}
    ]
  end

  defp step_stream(:"$end_of_table", _keys_only?), do: {:halt, :done}

  defp step_stream({[], cont}, keys_only?),
    do: step_stream(safe_ets_select_cont(cont), keys_only?)

  defp step_stream({items, cont}, true), do: {Enum.map(items, &decode_key/1), cont}

  defp step_stream({items, cont}, false) do
    decoded =
      Enum.map(items, fn {k, raw_v, comp?} -> {decode_key(k), decode_value(raw_v, comp?)} end)

    {decoded, cont}
  end

  defp safe_ets_select_init(tab, ms, limit) do
    try do
      :ets.select(tab, ms, limit)
    rescue
      e in ArgumentError ->
        if :ets.info(tab, :id) == :undefined,
          do: :"$end_of_table",
          else: reraise(e, __STACKTRACE__)
    end
  end

  defp safe_ets_select_cont(cont) do
    try do
      :ets.select(cont)
    rescue
      ArgumentError -> :"$end_of_table"
    end
  end

  ## ===================================================================
  ## Internal: Encoding, Compression, Admission & Helpers
  ## ===================================================================

  defp encode_value(
         value,
         %{compress_threshold: nil, max_entry_bytes: nil, compress_level: level},
         opts
       ) do
    if Keyword.get(opts, :compress) == true do
      ext_bytes = :erlang.external_size(value)
      maybe_compress_value(value, ext_bytes, level)
    else
      {value, false, 0}
    end
  end

  defp encode_value(value, meta, opts) do
    ext_bytes = :erlang.external_size(value)

    compress? =
      case Keyword.get(opts, :compress) do
        true -> true
        false -> false
        nil -> meta.compress_threshold != nil and ext_bytes >= meta.compress_threshold
      end

    if compress? do
      maybe_compress_value(value, ext_bytes, meta.compress_level)
    else
      {value, false, ext_bytes}
    end
  end

  defp maybe_compress_value(value, ext_bytes, level) do
    compressed = :erlang.term_to_binary(value, compressed: level)

    if byte_size(compressed) < ext_bytes do
      {compressed, true, byte_size(compressed)}
    else
      {value, false, ext_bytes}
    end
  end

  defp decode_value(value, false), do: value
  defp decode_value(bin, true), do: :erlang.binary_to_term(bin)

  defp exceeds_max_entry_bytes?(%{max_entry_bytes: nil}, _est_bytes), do: false
  defp exceeds_max_entry_bytes?(%{max_entry_bytes: limit}, est_bytes), do: est_bytes > limit

  defp admit_insert?(%{admission_filter: nil}, _key, _bypass?), do: true
  defp admit_insert?(_meta, _key, true), do: true
  defp admit_insert?(%{admission_filter: filter}, key, false), do: Admission.admit?(filter, key)

  defp emit_rejected(meta, reason) do
    inc_stat(meta, @stat_rejected)

    if meta.telemetry do
      :telemetry.execute(
        [:malla_lru, :cache_rejected],
        %{counter: 1},
        Map.put(meta.metric_meta, :reason, reason)
      )
    end

    :ok
  end

  defp time_shard(%{time_shards: shards, time_shards_count: 1}, _key),
    do: :erlang.element(1, shards)

  defp time_shard(%{time_shards: shards, time_shards_count: count}, key),
    do: :erlang.element(:erlang.phash2(key, count) + 1, shards)

  defp insert_time_row(%{time_shards: nil}, _key, _time), do: :ok

  defp insert_time_row(meta, key, time) do
    :ets.insert(time_shard(meta, key), {{time, key}, nil})
    :ok
  end

  # `epoch` changes whenever rows are removed without knowing whether a write that is still
  # under way needs them (`delete_all/1`, sweeps dropping stale LRU rows). A write whose
  # epoch changed puts its rows back; one whose epoch did not had already stored its entry,
  # which the remover sees when it checks again. Otherwise the entry would stay out of
  # reach of eviction or `del_index/2`.
  defp epoch(meta), do: :atomics.get(meta.atomics, @atomic_epoch)
  defp bump_epoch(meta), do: :atomics.add(meta.atomics, @atomic_epoch, 1)

  defp confirm_rows(meta, key, time, indexes, epoch) do
    confirm_time_row(meta, key, time, epoch)

    # `del_index/2` drops the row when it runs before the entry is stored
    Enum.each(indexes, fn index ->
      unless :ets.member(meta.ets_index, index_row_key(index, key)),
        do: sync_index_row(meta.ets_store, meta.ets_index, index, key)
    end)
  end

  defp confirm_time_row(meta, key, time, epoch) do
    if epoch(meta) != epoch, do: restore_time_row(meta, key, time)
    :ok
  end

  defp restore_time_row(%{time_shards: nil}, _key, _time), do: :ok

  defp restore_time_row(meta, key, time) do
    if current_time?(meta, key, time) do
      insert_time_row(meta, key, time)
      unless current_time?(meta, key, time), do: delete_time_row(meta, key, time)
    end

    :ok
  end

  defp current_time?(meta, key, time), do: stored_element(meta.ets_store, key, 4, nil) == time

  defp delete_time_row(%{time_shards: nil}, _key, _time), do: :ok

  defp delete_time_row(meta, key, time) do
    :ets.delete(time_shard(meta, key), {time, key})
    :ok
  end

  defp expire_if_matching(meta, key, last_time) do
    case :ets.lookup(meta.ets_store, key) do
      [
        {^key, raw_value, ^last_time, queued_at, _expires_at, indexes, bin_bytes, _soft, _ttl,
         compressed?}
      ] ->
        if atomic_delete_by_time(meta.ets_store, key, last_time, bin_bytes) == 1 do
          delete_time_row(meta, key, queued_at)
          cleanup_removed_indexes(meta.ets_store, meta.ets_index, key, indexes)
          adjust_bin_bytes(meta, -bin_bytes)
          record_expiration(meta, key, decode_value(raw_value, compressed?))
        end

        :ok

      _ ->
        :ok
    end
  end

  defp record_expiration(meta, key, value) do
    inc_stat(meta, @stat_expirations)
    metric(meta, :cache_expired, %{counter: 1})
    maybe_on_evict(meta, key, value, :expired)
  end

  defp lookup_time_and_expiry(ets_store, key) do
    case :ets.select(ets_store, [
           {{key, :_, :"$1", :_, :"$2", :_, :_, :_, :_, :_}, [], [{{:"$1", :"$2"}}]}
         ]) do
      [{last_time, expires_at}] -> {:ok, last_time, expires_at}
      [] -> :error
    end
  end

  defp atomic_delete_by_time(ets_store, key, last_time, bin_bytes) do
    :ets.select_delete(ets_store, [
      {{key, :_, last_time, :_, :_, :_, bin_bytes, :_, :_, :_}, [], [true]}
    ])
  end

  # Match-spec heads give `:_`, `:"$N"` and maps a special meaning, and ETS scans the whole
  # table when it cannot tell that the key is fixed. Keys (and indexes) that contain any of
  # them, or that are too large to check cheaply, are stored as an external-format binary,
  # so every operation finds its entry by hash.
  defp encode_key(key) when is_binary(key) or is_integer(key), do: key

  defp encode_key(key) do
    if safe_literal_key?(key) and not match?({@encoded_key, _}, key),
      do: key,
      else: {@encoded_key, :erlang.term_to_binary(key, [:deterministic])}
  end

  defp decode_key({@encoded_key, bin}), do: :erlang.binary_to_term(bin)
  defp decode_key(key), do: key

  defp safe_literal_key?(term, depth \\ 0)
  defp safe_literal_key?(_term, depth) when depth > 8, do: false

  defp safe_literal_key?(term, _depth)
       when is_binary(term) or is_integer(term) or is_float(term) or is_pid(term) or
              is_reference(term),
       do: true

  defp safe_literal_key?(term, _depth) when is_atom(term) do
    term != :_ and not dollar_atom?(term)
  end

  defp safe_literal_key?(term, depth) when is_tuple(term) do
    size = tuple_size(term)
    size <= 16 and tuple_safe_literal?(term, size, depth + 1)
  end

  defp safe_literal_key?(term, depth) when is_list(term) do
    list_safe_literal?(term, 0, depth + 1)
  end

  defp safe_literal_key?(_term, _depth), do: false

  defp tuple_safe_literal?(_tuple, 0, _depth), do: true

  defp tuple_safe_literal?(tuple, idx, depth) do
    safe_literal_key?(:erlang.element(idx, tuple), depth) and
      tuple_safe_literal?(tuple, idx - 1, depth)
  end

  defp list_safe_literal?([], _len, _depth), do: true
  defp list_safe_literal?(_list, len, _depth) when len >= 16, do: false

  defp list_safe_literal?([head | tail], len, depth) when is_list(tail) do
    safe_literal_key?(head, depth) and list_safe_literal?(tail, len + 1, depth)
  end

  defp list_safe_literal?([head | tail], _len, depth) do
    safe_literal_key?(head, depth) and safe_literal_key?(tail, depth)
  end

  defp dollar_atom?(atom) do
    case Atom.to_string(atom) do
      <<?$, _::binary>> -> true
      _ -> false
    end
  end

  defp extract_indexes!(opts) do
    single =
      case Keyword.get(opts, :index) do
        nil -> []
        idx -> [idx]
      end

    multi =
      case Keyword.get(opts, :indexes) do
        nil ->
          []

        list when is_list(list) ->
          Enum.reject(list, &is_nil/1)

        other ->
          raise ArgumentError, "expected list for :indexes option, got: #{inspect(other)}"
      end

    :lists.usort(Enum.map(single ++ multi, &encode_key/1))
  end

  defp resolve_ttls!(opts, meta) do
    raw_ttl =
      case Keyword.fetch(opts, :ttl) do
        :error ->
          meta.ttl

        {:ok, nil} ->
          meta.ttl

        {:ok, :infinity} ->
          nil

        {:ok, ms} when is_integer(ms) and ms > 0 ->
          ms

        {:ok, other} ->
          raise ArgumentError,
                "expected positive integer (ms), :infinity, or nil for :ttl, got: #{inspect(other)}"
      end

    jitter =
      case Keyword.fetch(opts, :ttl_jitter) do
        :error ->
          meta.ttl_jitter

        {:ok, val} when (is_float(val) or is_integer(val)) and val >= 0 and val < 1 ->
          val * 1.0

        {:ok, other} ->
          raise ArgumentError,
                "expected a number in [0.0, 1.0) for :ttl_jitter, got: #{inspect(other)}"
      end

    {raw_stale, explicit_stale?} =
      case Keyword.fetch(opts, :stale_ttl) do
        :error ->
          {meta.stale_ttl, false}

        {:ok, nil} ->
          {meta.stale_ttl, false}

        {:ok, false} ->
          {nil, false}

        {:ok, ms} when is_integer(ms) and ms > 0 ->
          {ms, true}

        {:ok, other} ->
          raise ArgumentError,
                "expected positive integer (ms), false, or nil for :stale_ttl, got: #{inspect(other)}"
      end

    build_ttls!(raw_ttl, raw_stale, explicit_stale?, jitter)
  end

  defp resolve_touch_ttls!(opts, meta) do
    ttl_opt = Keyword.fetch(opts, :ttl)
    stale_opt = Keyword.fetch(opts, :stale_ttl)

    if ttl_opt in [:error, {:ok, nil}] and stale_opt in [:error, {:ok, nil}] do
      :keep
    else
      raw_ttl =
        case ttl_opt do
          :error ->
            meta.ttl

          {:ok, nil} ->
            meta.ttl

          {:ok, :infinity} ->
            nil

          {:ok, :default} ->
            meta.ttl

          {:ok, ms} when is_integer(ms) and ms > 0 ->
            ms

          {:ok, other} ->
            raise ArgumentError,
                  "expected positive integer (ms), :infinity, :default, or nil for :ttl, got: #{inspect(other)}"
        end

      {raw_stale, explicit_stale?} =
        case stale_opt do
          :error ->
            {meta.stale_ttl, false}

          {:ok, nil} ->
            {meta.stale_ttl, false}

          {:ok, false} ->
            {nil, false}

          {:ok, ms} when is_integer(ms) and ms > 0 ->
            {ms, true}

          {:ok, other} ->
            raise ArgumentError,
                  "expected positive integer (ms), false, or nil for :stale_ttl, got: #{inspect(other)}"
        end

      if raw_ttl == nil and not explicit_stale? do
        :infinity
      else
        build_ttls!(raw_ttl, raw_stale, explicit_stale?, 0.0)
      end
    end
  end

  defp build_ttls!(nil, _stale_ttl, true, _jitter) do
    raise ArgumentError, ":stale_ttl requires a finite :ttl"
  end

  defp build_ttls!(nil, _stale_ttl, false, _jitter) do
    {:infinity, :infinity, nil}
  end

  defp build_ttls!(ttl_ms, stale_ms, _explicit_stale?, jitter) do
    effective_ttl = apply_jitter(ttl_ms, jitter)
    now_ms = mono_now()

    if is_integer(stale_ms) do
      soft_expires_at = now_ms + effective_ttl
      expires_at = soft_expires_at + stale_ms
      {soft_expires_at, expires_at, effective_ttl}
    else
      {:infinity, now_ms + effective_ttl, effective_ttl}
    end
  end

  defp apply_jitter(ttl_ms, jitter) when jitter <= 0.0, do: ttl_ms

  defp apply_jitter(ttl_ms, jitter) do
    delta = round(ttl_ms * jitter)

    if delta <= 0 do
      ttl_ms
    else
      offset = :rand.uniform(delta * 2 + 1) - delta - 1
      max(ttl_ms + offset, 1)
    end
  end

  defp mark_expiring(_meta, :infinity), do: :ok

  defp mark_expiring(%{atomics: atomics}, _expires_at) do
    if :atomics.get(atomics, @atomic_has_expiring) == 0,
      do: :atomics.put(atomics, @atomic_has_expiring, 1)

    :ok
  end

  defp entry_bin_bytes(%{track_binaries: true}, key, value),
    do: MallaLru.BinarySize.of(key) + MallaLru.BinarySize.of(value)

  defp entry_bin_bytes(_meta, _key, _value), do: 0

  defp adjust_bin_bytes(%{track_binaries: true, bytes: bytes}, delta) when delta != 0 do
    :atomics.add(bytes, 1, delta)
    :ok
  end

  defp adjust_bin_bytes(_meta, _delta), do: :ok

  defp expired?(:infinity), do: false
  defp expired?(expires_at), do: mono_now() >= expires_at

  defp clock(), do: :erlang.monotonic_time()
  defp mono_now(), do: System.monotonic_time(:millisecond)

  defp measure_usage(state) do
    word_size = :erlang.system_info(:wordsize)
    ets_bytes = compute_ets_bytes(state, word_size)

    bin_bytes =
      if state.track_binaries, do: max(:atomics.get(state.bytes, 1), 0), else: 0

    %{
      ets_bytes: ets_bytes,
      bin_bytes: bin_bytes,
      total_bytes: ets_bytes + bin_bytes,
      entries: safe_ets_size(state.ets_store),
      time_entries: safe_time_entries(state.time_shards, state.time_shards_count)
    }
  end

  defp compute_total_bytes(meta) do
    ets_bytes = compute_ets_bytes(meta, :erlang.system_info(:wordsize))

    if ets_bytes == 0 do
      0
    else
      bin_bytes =
        if meta.track_binaries, do: max(:atomics.get(meta.bytes, 1), 0), else: 0

      ets_bytes + bin_bytes
    end
  end

  defp compute_ets_bytes(
         %{ets_store: s, time_shards: shards, time_shards_count: count, ets_index: i},
         word_size
       ) do
    case {:ets.info(s, :memory), :ets.info(i, :memory), sum_shard_memories(shards, count)} do
      {m1, m2, m3} when is_integer(m1) and is_integer(m2) and is_integer(m3) ->
        (m1 + m2 + m3) * word_size

      _ ->
        0
    end
  end

  defp sum_shard_memories(nil, _count), do: 0
  defp sum_shard_memories(shards, count), do: sum_shard_memories(shards, count, 0)
  defp sum_shard_memories(_shards, 0, acc), do: acc

  defp sum_shard_memories(shards, idx, acc) do
    case :ets.info(:erlang.element(idx, shards), :memory) do
      m when is_integer(m) -> sum_shard_memories(shards, idx - 1, acc + m)
      :undefined -> :undefined
    end
  end

  defp safe_time_entries(nil, _count), do: 0
  defp safe_time_entries(shards, count), do: safe_time_entries(shards, count, 0)
  defp safe_time_entries(_shards, 0, acc), do: acc

  defp safe_time_entries(shards, idx, acc) do
    safe_time_entries(shards, idx - 1, acc + safe_ets_size(:erlang.element(idx, shards)))
  end

  defp delete_all_shards(nil, _count), do: :ok
  defp delete_all_shards(_shards, 0), do: :ok

  defp delete_all_shards(shards, idx) do
    :ets.delete_all_objects(:erlang.element(idx, shards))
    delete_all_shards(shards, idx - 1)
  end

  defp safe_ets_size(tab) do
    case :ets.info(tab, :size) do
      n when is_integer(n) -> n
      :undefined -> 0
    end
  end

  defp has_on_evict?(%{atomics: atomics}), do: :atomics.get(atomics, @atomic_has_on_evict) == 1

  defp maybe_on_evict(%{atomics: atomics, service_id: srv_id, name: name}, key, value, reason) do
    if :atomics.get(atomics, @atomic_has_on_evict) == 1 and
         function_exported?(srv_id, :lru_on_evict, 4) do
      try do
        srv_id.lru_on_evict(decode_key(key), value, reason, service_id: srv_id, name: name)
      catch
        _, _ -> :ok
      end
    end

    :ok
  end

  defp via(srv_id, name), do: Malla.Registry.via({__MODULE__, srv_id, name})

  defp normal_termination?(:normal), do: true
  defp normal_termination?(:shutdown), do: true
  defp normal_termination?({:shutdown, _}), do: true
  defp normal_termination?(_), do: false

  defp inc_stat(%{stats: stats}, slot), do: :counters.add(stats, slot, 1)

  defp metric(%{telemetry: false}, _id, _value), do: :ok
  defp metric(meta, id, value), do: emit_metric(meta, id, value)

  defp emit_metric(%{metric_meta: metric_meta}, id, value) do
    :telemetry.execute([:malla_lru, id], value, metric_meta)
  end
end
