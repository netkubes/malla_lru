defmodule MallaLru.EvictionTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias MallaLru.Cache

  defmodule MemSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :default,
        memory: 500 * 1024,
        factor: 0.8,
        touch_interval: 0,
        check_interval: 5_000
      ],
      malla_lru: [
        name: :bounded_entries,
        memory: 4 * 1024 * 1024,
        max_entries: 4,
        touch_interval: 0,
        check_interval: 80
      ],
      # The binaries alone go over 80 % of this: the size of the tables depends on the machine
      malla_lru: [
        name: :binary_tracked,
        memory: 780 * 1024,
        factor: 0.8,
        track_binaries: true,
        check_interval: 5_000
      ],
      malla_lru: [
        name: :binary_untracked,
        memory: 780 * 1024,
        factor: 0.8,
        track_binaries: false,
        check_interval: 5_000
      ],
      malla_lru: [
        name: :touch_window,
        memory: 2 * 1024 * 1024,
        touch_interval: 60,
        check_interval: 5_000
      ]
  end

  setup do
    start_supervised!(MemSvc)
    assert :ok == MallaLru.wait_ready(MemSvc)
    Malla.put_service_id(MemSvc)
    :ok
  end

  test "evicts least recently used keys under memory pressure while get and touch promote" do
    # Use on-heap charlist/list values (~16 KB each) so ETS memory grows predictably
    payload = :binary.bin_to_list(:crypto.strong_rand_bytes(1024))

    for i <- 1..30 do
      MemSvc.lru_put(i, payload, index: {:bucket, rem(i, 3)})
    end

    assert MallaLru.get_memory() > 400 * 1024

    # Promote keys 1 (via get) and 2 (via touch); peek/exists? on key 3 must NOT promote it
    assert ^payload = MemSvc.lru_get(1)
    assert true == MemSvc.lru_touch(2)
    assert ^payload = MemSvc.lru_peek(3)
    assert true == MemSvc.lru_exists?(4)

    summary = Cache.clean(service_id: MemSvc)
    assert summary.evicted > 0
    assert summary.memory_bytes <= round(500 * 1024 * 0.8)

    # Keys 3 and 4 (oldest untouched / peeked) are evicted, while promoted 1 and 2 survive
    assert MemSvc.lru_lookup(3) == :error
    assert MemSvc.lru_lookup(4) == :error
    assert MemSvc.lru_lookup(1) == {:ok, payload}
    assert MemSvc.lru_lookup(2) == {:ok, payload}

    # Evicted keys are also removed from secondary indexes
    for bucket <- 0..2 do
      for key <- MemSvc.lru_get_index_keys({:bucket, bucket}) do
        assert MemSvc.lru_exists?(key)
      end
    end
  end

  test "enforces max_entries periodically and during clean/1" do
    opts = [name: :bounded_entries]

    for i <- 1..10, do: MemSvc.lru_put(i, i, opts)
    # Refresh key 1 so 2..7 become oldest
    assert 1 == MemSvc.lru_get(1, opts)

    # Periodic sweep runs every 40ms
    wait_until(fn -> MallaLru.size(opts) <= 4 end, 1_000)
    assert MallaLru.size(opts) <= 4
    assert MemSvc.lru_peek(1, opts) == 1
    assert MemSvc.lru_peek(2, opts) == nil
  end

  defp wait_until(fun, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(fun, deadline)
  end

  defp do_wait_until(fun, deadline) do
    if fun.() or System.monotonic_time(:millisecond) >= deadline do
      :ok
    else
      Process.sleep(15)
      do_wait_until(fun, deadline)
    end
  end

  test "track_binaries: true accounts for off-heap refc binaries (> 64 bytes)" do
    big_bin = :crypto.strong_rand_bytes(64 * 1024)

    for i <- 1..10 do
      MemSvc.lru_put(i, big_bin, name: :binary_tracked)
      MemSvc.lru_put(i, big_bin, name: :binary_untracked)
    end

    tracked_info = MallaLru.info(name: :binary_tracked)
    untracked_info = MallaLru.info(name: :binary_untracked)

    assert tracked_info.binary_bytes == 10 * 64 * 1024
    assert untracked_info.binary_bytes == 0
    assert tracked_info.memory_bytes > tracked_info.threshold_bytes
    assert untracked_info.memory_bytes < untracked_info.threshold_bytes

    res_tracked = Cache.clean(service_id: MemSvc, name: :binary_tracked)
    res_untracked = Cache.clean(service_id: MemSvc, name: :binary_untracked)

    assert res_tracked.evicted > 0
    assert res_tracked.memory_bytes <= tracked_info.threshold_bytes
    assert res_untracked.evicted == 0
    assert MallaLru.info(name: :binary_tracked).binary_bytes <= tracked_info.threshold_bytes
  end

  test "clean/1 compacts stray ets_time rows left by hot-key updates" do
    {store, shards, _index} = MallaLru.get_ets([])
    MemSvc.lru_put(:hot, :val)

    [{:hot, :val, _used, real_t, :infinity, [], 0, :infinity, nil, false}] =
      :ets.lookup(store, :hot)

    shard = elem(shards, :erlang.phash2(:hot, tuple_size(shards)))

    # Simulate stray rows from past concurrent touches and deleted keys
    for offset <- 1..20 do
      :ets.insert(shard, {{real_t - offset, :hot}, nil})
      :ets.insert(shard, {{real_t - offset - 100, {:gone, offset}}, nil})
    end

    assert :ets.info(shard, :size) == 41

    stats = Cache.clean(service_id: MemSvc)
    assert stats.compacted == 40
    assert :ets.info(shard, :size) == 1
    assert MemSvc.lru_get(:hot) == :val
  end

  test "touch_interval skips hot-read timestamp writes inside the window and refreshes afterwards" do
    opts = [name: :touch_window]
    {store, _shards, _index} = MallaLru.get_ets(opts)

    MemSvc.lru_put(:hot_key, :v, opts)

    [{:hot_key, :v, t0, queued, :infinity, [], 0, :infinity, nil, false}] =
      :ets.lookup(store, :hot_key)

    # Immediate read stays inside 60ms window -> timestamp unchanged
    assert :v == MemSvc.lru_get(:hot_key, opts)

    [{:hot_key, :v, ^t0, ^queued, :infinity, [], 0, :infinity, nil, false}] =
      :ets.lookup(store, :hot_key)

    # Explicit touch always updates immediately regardless of touch_interval
    assert true == MemSvc.lru_touch(:hot_key, opts)

    [{:hot_key, :v, t1, ^queued, :infinity, [], 0, :infinity, nil, false}] =
      :ets.lookup(store, :hot_key)

    assert t1 > t0

    # After waiting past touch_interval, lru_get refreshes timestamp
    Process.sleep(75)
    assert :v == MemSvc.lru_get(:hot_key, opts)

    [{:hot_key, :v, t2, ^queued, :infinity, [], 0, :infinity, nil, false}] =
      :ets.lookup(store, :hot_key)

    assert t2 >= t1 + System.convert_time_unit(60, :millisecond, :native)
  end

  test "logs a warning when memory threshold is below empty ETS baseline and handles empty sweeps" do
    log =
      capture_log(fn ->
        start_supervised!(
          {Cache, service_id: :tiny_budget_test, name: :tiny, memory: 1024, factor: 0.8}
        )

        assert :ok == MallaLru.wait_ready(:tiny_budget_test, name: :tiny)
      end)

    assert log =~ "empty ETS baseline"

    # Empty cache must still sweep cleanly without infinite recursion
    assert %{evicted: 0, entries: 0} = Cache.clean(service_id: :tiny_budget_test, name: :tiny)
    assert :ok == stop_supervised({Cache, :tiny_budget_test, :tiny})
  end

  test "periodic compaction rotates across time shards instead of starving shards 1..N-1" do
    start_supervised!(
      {Cache,
       service_id: :shard_rotate_test,
       name: :rot,
       memory: 16 * 1024 * 1024,
       time_shards: 4,
       check_interval: 60_000}
    )

    opts = [service_id: :shard_rotate_test, name: :rot]
    assert :ok == MallaLru.wait_ready(:shard_rotate_test, name: :rot)
    {store, shards, _idx} = MallaLru.get_ets(opts)
    meta = MallaLru.get_meta!(opts)

    # Insert 2,100 live keys into shard 4 so periodic scan budget (2,000) fills on shard 4
    shard4 = elem(shards, 3)

    Enum.each(1..25_000, fn i ->
      if :erlang.phash2(i, 4) == 3 and :ets.info(shard4, :size) < 2_100 do
        Cache.put(i, 1, opts)
      end
    end)

    # Inject synthetic stale time rows into shard 1 so total time_entries exceeds 2*entries+1024
    shard1 = elem(shards, 0)
    stale_count = :ets.info(store, :size) * 2 + 1_100

    for j <- 1..stale_count do
      :ets.insert(shard1, {{j, {:ghost, j}}, nil})
    end

    before_s1 = :ets.info(shard1, :size)
    assert before_s1 == stale_count

    # Periodic sweep 1 starts at shard 4 (hits 2,000 limit), then advances compact_shard_idx!
    send(meta.pid, :check_memory)
    Process.sleep(50)
    # Periodic sweeps 2..4 rotate to shards 3, 2, 1 and compact shard 1
    for _ <- 1..4 do
      send(meta.pid, :check_memory)
      Process.sleep(50)
    end

    after_s1 = :ets.info(shard1, :size)
    assert after_s1 < before_s1
    assert :ok == stop_supervised({Cache, :shard_rotate_test, :rot})
  end

  test "periodic compaction resumes via cursor to reach tail of a large single shard" do
    start_supervised!(
      {Cache,
       service_id: :single_shard_compact,
       name: :sc,
       memory: 16 * 1024 * 1024,
       time_shards: 1,
       check_interval: 60_000}
    )

    opts = [service_id: :single_shard_compact, name: :sc]
    assert :ok == MallaLru.wait_ready(:single_shard_compact, name: :sc)
    Cache.clean(opts)
    {store, shards, _idx} = MallaLru.get_ets(opts)
    meta = MallaLru.get_meta!(opts)
    shard = elem(shards, 0)

    for i <- 1..2_200, do: Cache.put(i, 1, opts)

    {last_time, _} = :ets.last(shard)
    stale_count = :ets.info(store, :size) + 1_200

    for j <- 1..stale_count do
      :ets.insert(shard, {{last_time + j, {:tail_ghost, j}}, nil})
    end

    before_size = :ets.info(shard, :size)
    assert before_size == 2_200 + stale_count

    # Tick 1 scans first 2,000 live rows and pauses with compact_cursor at shard 1
    send(meta.pid, :check_memory)
    Process.sleep(50)
    assert {1, _cont} = :sys.get_state(meta.pid).compact_cursor

    # Tick 2 resumes from compact_cursor, reaches the tail, and deletes tail ghosts
    send(meta.pid, :check_memory)
    Process.sleep(50)
    assert :ets.info(shard, :size) < before_size
    assert :ok == stop_supervised({Cache, :single_shard_compact, :sc})
  end

  test "sampled_lru wrap-around deduplicates candidates and evicts exact count" do
    start_supervised!(
      {Cache,
       service_id: :sampled_wrap_test,
       name: :sw,
       memory: 4 * 1024 * 1024,
       max_entries: 4,
       eviction_policy: :sampled_lru,
       eviction_samples: 20,
       check_interval: 60_000}
    )

    opts = [service_id: :sampled_wrap_test, name: :sw]
    assert :ok == MallaLru.wait_ready(:sampled_wrap_test, name: :sw)
    Cache.clean(opts)
    meta = MallaLru.get_meta!(opts)

    for i <- 1..6, do: Cache.put(i, i, opts)
    assert Cache.size(opts) == 6

    send(meta.pid, :check_memory)
    Process.sleep(40)
    assert Cache.size(opts) == 4
    assert :ok == stop_supervised({Cache, :sampled_wrap_test, :sw})
  end
end
