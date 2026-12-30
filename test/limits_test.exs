defmodule MallaLru.LimitsTest do
  use ExUnit.Case, async: false

  alias MallaLru.{Admission, Cache}

  defmodule RenamingPlugin do
    use Malla.Plugin, plugin_deps: [MallaLru]

    defcb lru_lookup(key, opts) when not is_tuple(key), do: {:cont, [{:mine, key}, opts]}
    defcb lru_lookup(_key, _opts), do: :cont

    defcb lru_lookup_many(keys, opts) do
      found = Cache.lookup_many(Enum.map(keys, &{:mine, &1}), opts)
      Map.new(found, fn {{:mine, key}, result} -> {key, result} end)
    end

    defcb lru_put(key, value, opts) when not is_tuple(key),
      do: {:cont, [{:mine, key}, value, opts]}

    defcb lru_put(_key, _value, _opts), do: :cont

    defcb lru_put_many(entries, opts),
      do: Cache.put_many(for({key, value} <- entries, do: {{:mine, key}, value}), opts)
  end

  defmodule RenamingSvc do
    use Malla.Service,
      plugins: [RenamingPlugin],
      malla_lru: [name: :default, ttl: 30, stale_ttl: 60_000]
  end

  defp start_cache(extra) do
    srv_id = :"limits_#{System.unique_integer([:positive])}"
    defaults = [service_id: srv_id, memory: 256 * 1024 * 1024, check_interval: 60_000]
    pid = start_supervised!({Cache, Keyword.merge(defaults, extra)}, id: srv_id)
    # The first sweep runs right after the start
    Cache.clean(service_id: srv_id)
    {pid, [service_id: srv_id]}
  end

  defp assert_consistent(opts) do
    {store, shards, index} = MallaLru.get_ets(opts)
    meta = MallaLru.get_meta!(opts)
    # A sweep between two reads of the tables would remove what expires meanwhile
    :sys.suspend(meta.pid)
    rows = :ets.tab2list(store)

    assert :atomics.get(meta.bytes, 1) == Enum.sum(for row <- rows, do: elem(row, 6))

    if shards do
      queued =
        for shard <- Tuple.to_list(shards), {{t, k}, nil} <- :ets.tab2list(shard), do: {t, k}

      assert Enum.sort(queued) == Enum.sort(for row <- rows, do: {elem(row, 3), elem(row, 0)})
    end

    indexed = for {{idx, key, _hash}} <- :ets.tab2list(index), do: {idx, key}
    expected = for row <- rows, idx <- elem(row, 5), do: {idx, elem(row, 0)}
    assert Enum.sort(indexed) == Enum.sort(expected)
    :sys.resume(meta.pid)
  end

  for policy <- [:lru, :sampled_lru] do
    test "#{policy}: writers cannot outrun :max_entries, even with the worker stopped" do
      {pid, opts} = start_cache(max_entries: 2_000, eviction_policy: unquote(policy))
      :sys.suspend(pid)

      1..8
      |> Enum.map(fn worker ->
        Task.async(fn ->
          for i <- 1..10_000 do
            Cache.put({worker, i}, i, opts)
            if rem(i, 1_000) == 0, do: Cache.size(opts), else: 0
          end
          |> Enum.max()
        end)
      end)
      |> Task.await_many(60_000)
      |> Enum.each(&assert &1 < 4_000)

      assert Cache.size(opts) < 2_700
      :sys.resume(pid)
      # Several writers that evict at once can go a little below
      assert Cache.clean(opts).entries in 1_600..2_000
    end

    test "#{policy}: writers cannot outrun :memory with large binaries" do
      memory = 20 * 1024 * 1024
      {pid, opts} = start_cache(memory: memory, eviction_policy: unquote(policy))
      :sys.suspend(pid)

      for i <- 1..3_000 do
        Cache.put(i, :crypto.strong_rand_bytes(64 * 1024), opts)
        if rem(i, 100) == 0, do: assert(Cache.get_memory(opts) < memory * 1.2)
      end

      :sys.resume(pid)
      Cache.clean(opts)
      assert_consistent(opts)
    end
  end

  test "a writer over the limit makes room without emptying a cache of few large entries" do
    for policy <- [:lru, :sampled_lru] do
      {pid, opts} = start_cache(memory: 20 * 1024 * 1024, eviction_policy: policy)
      :sys.suspend(pid)

      for i <- 1..100 do
        Cache.put(i, :crypto.strong_rand_bytes(1024 * 1024), opts)
        if i > 20, do: assert(Cache.size(opts) in 14..22)
        if policy == :lru, do: assert(Cache.exists?(i, opts))
      end

      :sys.resume(pid)
    end
  end

  test "evictions follow the last use although reads and overwrites leave the queue alone" do
    {_pid, opts} = start_cache(max_entries: 50, touch_interval: 0)
    for i <- 1..100, do: Cache.put(i, i, opts)
    for i <- 1..20, do: Cache.get(i, opts)
    for i <- 21..40, do: Cache.put(i, :new, opts)
    assert 41 == Cache.peek(41, opts)

    assert %{evicted: 50, entries: 50} = Cache.clean(opts)
    kept = opts |> Keyword.put(:keys_only, true) |> Cache.stream() |> Enum.sort()
    assert kept == Enum.to_list(1..40) ++ Enum.to_list(91..100)
  end

  test ":auto records the first read after a sweep" do
    {_pid, opts} = start_cache([])
    {store, _shards, _index} = MallaLru.get_ets(opts)
    used = fn -> :ets.lookup_element(store, :k, 3) end
    Cache.put(:k, 1, opts)
    written = used.()
    Cache.get(:k, opts)
    assert used.() == written

    Cache.clean(opts)
    Cache.get(:k, opts)
    assert used.() > written
  end

  test "rows, indexes and bytes stay consistent under writes, reads, deletes and evictions" do
    {_pid, opts} = start_cache(max_entries: 200, check_interval: 1, touch_interval: 0)
    big = :binary.copy("x", 5_000)

    1..8
    |> Enum.map(fn worker ->
      Task.async(fn ->
        :rand.seed(:exsss, worker)

        for i <- 1..15_000 do
          key = :rand.uniform(600)
          group = rem(key, 7)

          case :rand.uniform(12) do
            1 -> Cache.put(key, i, [index: group, replace_index: true] ++ opts)
            2 -> Cache.put(key, big, [replace_index: true] ++ opts)
            3 -> Cache.del(key, opts)
            4 -> Cache.take(key, opts)
            5 -> if(rem(i, 50) == 0, do: Cache.del_index(group, opts))
            6 -> Cache.put({:text, key}, :binary.part(big, 0, :rand.uniform(300)), opts)
            7 -> Cache.put({:text, key}, i, [ttl: 5] ++ opts)
            8 -> Cache.touch(key, opts)
            _ -> Cache.get(key, opts)
          end
        end
      end)
    end)
    |> Task.await_many(60_000)

    Cache.clean(opts)
    assert_consistent(opts)
    assert Cache.size(opts) <= 200
  end

  test "counters add up while others read them and evictions run" do
    {_pid, opts} = start_cache(touch_interval: 0, ttl: 60_000)

    1..8
    |> Enum.map(fn _ ->
      Task.async(fn ->
        for _ <- 1..2_000 do
          Cache.incr(:n, 1, opts)
          Cache.get(:n, opts)
        end
      end)
    end)
    |> Task.await_many(60_000)

    assert 16_000 == Cache.peek(:n, opts)
  end

  test "with lru_on_evict/4 only the worker evicts" do
    defmodule EvictSvc do
      use Malla.Service,
        plugins: [MallaLru],
        malla_lru: [name: :default, max_entries: 100, memory: 64 * 1024 * 1024]

      defcb lru_on_evict(_key, _value, _reason, _opts) do
        :persistent_term.put({__MODULE__, self()}, true)
        :cont
      end
    end

    start_supervised!(EvictSvc)
    assert :ok == MallaLru.wait_ready(EvictSvc)
    opts = [service_id: EvictSvc]
    Cache.clean(opts)
    for i <- 1..5_000, do: Cache.put(i, i, opts)
    Cache.clean(opts)

    pids = for {{EvictSvc, pid}, true} <- :persistent_term.get(), do: pid
    assert pids == [MallaLru.get_meta!(opts).pid]
    assert Cache.size(opts) == 100
  end

  test "the :two_hit filter does not fill up between sweeps" do
    {pid, opts} = start_cache(admission: :two_hit)
    :sys.suspend(pid)
    for i <- 1..50_000, do: Cache.put(i, i, opts)
    assert Cache.size(opts) < 2_500

    small = Admission.new(4_096)
    assert Enum.count(1..50_000, &Admission.admit?(small, &1)) < 2_500
    :sys.resume(pid)
  end

  test "telemetry: false suppresses per-operation events and keeps counting and lifecycle events" do
    {_pid, opts} = start_cache(telemetry: false)
    events = for id <- [:cache_hit, :cache_total, :cache_put], do: [:malla_lru, id]
    handler = "limits-#{System.unique_integer([:positive])}"
    warm_handler = "limits-warm-#{System.unique_integer([:positive])}"
    target = {self(), Malla.get_service_name(opts[:service_id])}
    :telemetry.attach_many(handler, events, &__MODULE__.handle/4, target)

    :telemetry.attach(
      warm_handler,
      [:malla_lru, :cache_warm],
      &__MODULE__.handle/4,
      target
    )

    on_exit(fn ->
      :telemetry.detach(handler)
      :telemetry.detach(warm_handler)
    end)

    Cache.put(:a, 1, opts)
    assert 1 == Cache.get(:a, opts)
    refute_receive :event, 20
    assert %{puts: 1, hits: 1, telemetry: false} = Cache.info(opts)

    assert {:ok, _} = Cache.warm([{:warm_fn, fn -> :ok end} | opts])
    assert_receive :event, 200
  end

  test "plugins that override the lookups keep stale-while-revalidate" do
    start_supervised!(RenamingSvc)
    assert :ok == MallaLru.wait_ready(RenamingSvc)

    assert 1 == RenamingSvc.lru_fetch(:one, [], fn -> 1 end)
    assert %{two: 1} == RenamingSvc.lru_fetch_many([:two], [], fn [:two] -> %{two: 1} end)
    Process.sleep(50)

    assert 1 == RenamingSvc.lru_fetch(:one, [], fn -> 2 end)
    assert %{two: 1} == RenamingSvc.lru_fetch_many([:two], [], fn [:two] -> %{two: 2} end)
    Process.sleep(100)

    assert {:ok, 2} == Cache.lookup({:mine, :one}, service_id: RenamingSvc)
    assert {:ok, 2} == Cache.lookup({:mine, :two}, service_id: RenamingSvc)
  end

  @doc false
  def handle(_event, _measurements, %{service: service}, {parent, service}),
    do: send(parent, :event)

  def handle(_event, _measurements, _metadata, _config), do: :ok
end
