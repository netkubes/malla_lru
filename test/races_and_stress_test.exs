defmodule MallaLru.RacesAndStressTest do
  use ExUnit.Case, async: false

  alias MallaLru.Cache

  defmodule RaceSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :default,
        memory: 2 * 1024 * 1024,
        factor: 0.8,
        max_entries: 120,
        track_binaries: true,
        touch_interval: 0,
        check_interval: 40
      ]
  end

  setup do
    start_supervised!(RaceSvc)
    assert :ok == MallaLru.wait_ready(RaceSvc)
    Malla.put_service_id(RaceSvc)
    :ok
  end

  defp assert_table_invariants!(srv_id, name \\ :default) do
    {ets_store, time_shards, ets_index} = MallaLru.get_ets(service_id: srv_id, name: name)
    store_rows = :ets.tab2list(ets_store)
    time_rows = time_shards |> Tuple.to_list() |> Enum.flat_map(&:ets.tab2list/1)
    index_rows = :ets.tab2list(ets_index)

    # Every stored key must have its exact {queued_at, key} row and all index rows
    expected_time =
      for {key, _val, _used, queued_at, _exp, _indexes, _bytes, _soft, _ttl, _comp} <-
            store_rows,
          into: MapSet.new(),
          do: {queued_at, key}

    actual_time =
      for {{t, k}, nil} <- time_rows, into: MapSet.new(), do: {t, k}

    assert actual_time == expected_time

    expected_index =
      for {key, _val, _used, _queued, _exp, indexes, _bytes, _soft, _ttl, _comp} <- store_rows,
          idx <- indexes,
          into: MapSet.new(),
          do: {idx, key}

    actual_index = MapSet.new(index_rows, fn {{index, key, _hash}} -> {index, key} end)
    assert actual_index == expected_index
  end

  test "get/del/put races never resurrect deleted keys or revert newer puts" do
    RaceSvc.lru_put(:k, :old)
    {store, time_shards, _} = MallaLru.get_ets([])
    [{:k, :old, t0, _queued, :infinity, [], 0, :infinity, nil, false}] = :ets.lookup(store, :k)
    RaceSvc.lru_del(:k)
    refute :ets.update_element(store, :k, {3, t0 + 1})
    assert RaceSvc.lru_get(:k) == nil
    assert Enum.flat_map(Tuple.to_list(time_shards), &:ets.tab2list/1) == []

    RaceSvc.lru_put(:k, 0)

    1..200
    |> Enum.map(fn i ->
      Task.async(fn ->
        Malla.put_service_id(RaceSvc)
        if rem(i, 2) == 0, do: RaceSvc.lru_get(:k), else: RaceSvc.lru_put(:k, i)
      end)
    end)
    |> Task.await_many()

    RaceSvc.lru_put(:k, :last)
    assert RaceSvc.lru_get(:k) == :last
    assert {:ok, _} = Cache.clean(service_id: RaceSvc) |> then(&{:ok, &1})
    assert_table_invariants!(RaceSvc)
  end

  test "clean/1 racing hot updates never evicts a newly updated key" do
    for i <- 1..150 do
      RaceSvc.lru_put(i, :v, index: {:g, rem(i, 5)})
    end

    # Repeatedly touch and overwrite the oldest key while clean/1 runs concurrently
    toucher =
      Task.async(fn ->
        Malla.put_service_id(RaceSvc)

        for n <- 1..100 do
          RaceSvc.lru_put(1, {:fresh, n}, replace_index: true, index: {:g, 1})
          RaceSvc.lru_get(1)
        end
      end)

    cleaner =
      Task.async(fn ->
        for _ <- 1..30, do: Cache.clean(service_id: RaceSvc)
      end)

    Task.await_many([toucher, cleaner])
    assert {:fresh, 100} == RaceSvc.lru_get(1)
    assert MallaLru.size() <= 120
    Cache.clean(service_id: RaceSvc)
    assert_table_invariants!(RaceSvc)
  end

  test "high-concurrency mixed workload preserves 3-table invariants and memory bounds" do
    # 24 concurrent workers running 400 operations each across overlapping keys, indexes, TTLs, and coalesce fetches
    1..24
    |> Enum.map(fn worker_id ->
      Task.async(fn ->
        Malla.put_service_id(RaceSvc)

        for step <- 1..400 do
          k = :erlang.phash2({worker_id, step}, 180)
          idx = {:grp, rem(k, 12)}

          case rem(step + worker_id, 9) do
            0 ->
              RaceSvc.lru_put(k, :crypto.strong_rand_bytes(128), index: idx, replace_index: true)

            1 ->
              RaceSvc.lru_put_new(k, {:new, step}, indexes: [idx, {:alt, rem(k, 4)}])

            2 ->
              RaceSvc.lru_get(k)

            3 ->
              RaceSvc.lru_peek_lookup(k)

            4 ->
              RaceSvc.lru_touch(k, ttl: 200)

            5 ->
              RaceSvc.lru_del(k)

            6 ->
              RaceSvc.lru_del_index(idx)

            7 ->
              RaceSvc.lru_fetch({:herd, rem(k, 8)}, [coalesce: true, ttl: 150], fn ->
                {:commit, {:loaded, k}, index: :herd}
              end)

            8 ->
              RaceSvc.lru_take(k)
          end
        end
      end)
    end)
    |> Task.await_many(15_000)

    Cache.clean(service_id: RaceSvc)
    info = MallaLru.info()
    assert info.entries <= 120
    assert info.memory_bytes <= info.threshold_bytes
    assert_table_invariants!(RaceSvc)
  end

  test "survives repeated Cache GenServer kills under active traffic and recovers" do
    stop_flag = :atomics.new(1, [])

    workers =
      for w <- 1..6 do
        Task.async(fn ->
          Malla.put_service_id(RaceSvc)
          loop_traffic(w, stop_flag, 0)
        end)
      end

    # Kill the Cache GenServer 2 times (within default supervisor max_restarts: 3)
    for _ <- 1..2 do
      Process.sleep(30)
      [{:default, pid}] = MallaLru.get_instances(service_id: RaceSvc)
      Process.exit(pid, :kill)
      assert :ok == MallaLru.wait_ready(RaceSvc, timeout: 2_000)
    end

    :atomics.put(stop_flag, 1, 1)
    counts = Task.await_many(workers, 10_000)
    assert Enum.all?(counts, &(&1 > 0))

    assert nil == RaceSvc.lru_put(:after_crash, :healthy)
    assert :healthy == RaceSvc.lru_get(:after_crash)
    Cache.clean(service_id: RaceSvc)
    assert_table_invariants!(RaceSvc)
  end

  test "concurrent touch/get with put preserves new TTLs and incr respects finite TTLs" do
    start_supervised!(
      {Cache,
       service_id: :ttl_race_svc,
       name: :tr,
       memory: 8 * 1024 * 1024,
       sliding_ttl: true,
       check_interval: 60_000}
    )

    opts = [service_id: :ttl_race_svc, name: :tr]
    assert :ok == MallaLru.wait_ready(:ttl_race_svc, name: :tr)
    Cache.put({:tuple_key, 1}, :init, [{:ttl, 80} | opts])

    stop_flag = :atomics.new(1, [])

    readers =
      for _ <- 1..4 do
        Task.async(fn ->
          loop_ttl_reads(stop_flag, opts)
        end)
      end

    writers =
      for _ <- 1..2 do
        Task.async(fn ->
          loop_ttl_writes(stop_flag, opts, 0)
        end)
      end

    Process.sleep(100)
    :atomics.put(stop_flag, 1, 1)
    Task.await_many(readers ++ writers, 5_000)

    Cache.put({:tuple_key, 1}, :final, [{:ttl, :infinity} | opts])
    assert {:ok, :infinity} == Cache.ttl({:tuple_key, 1}, opts)
    Cache.clean(opts)
    {store, shards, _idx} = MallaLru.get_ets(opts)
    total_time_rows = Enum.sum(for s <- Tuple.to_list(shards), do: :ets.info(s, :size))
    assert total_time_rows == :ets.info(store, :size)

    # incr must respect finite TTL expiration on a TTL cache
    Cache.put(:cnt, 10, [{:ttl, 45} | opts])
    assert 11 == Cache.incr(:cnt, 1, opts)
    Process.sleep(65)
    assert 1 == Cache.incr(:cnt, 1, opts)
  end

  defp loop_ttl_reads(stop_flag, opts) do
    if :atomics.get(stop_flag, 1) == 1 do
      :ok
    else
      Cache.get({:tuple_key, 1}, opts)
      Cache.touch({:tuple_key, 1}, opts)
      loop_ttl_reads(stop_flag, opts)
    end
  end

  defp loop_ttl_writes(stop_flag, opts, n) do
    if :atomics.get(stop_flag, 1) == 1 do
      :ok
    else
      ttl = if rem(n, 2) == 0, do: :infinity, else: 80
      Cache.put({:tuple_key, 1}, n, [{:ttl, ttl} | opts])
      loop_ttl_writes(stop_flag, opts, n + 1)
    end
  end

  defp loop_traffic(worker_id, stop_flag, n) do
    if :atomics.get(stop_flag, 1) == 1 do
      n
    else
      k = {:crash_key, worker_id, rem(n, 20)}
      RaceSvc.lru_put(k, n)
      RaceSvc.lru_get(k)
      RaceSvc.lru_fetch({:crash_fetch, rem(n, 5)}, [coalesce: true], fn -> n end)
      loop_traffic(worker_id, stop_flag, n + 1)
    end
  end
end
