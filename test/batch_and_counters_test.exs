defmodule MallaLru.BatchAndCountersTest do
  use ExUnit.Case, async: false

  alias MallaLru.Cache

  defmodule BatchSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :default,
        memory: 4 * 1024 * 1024,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :swr,
        memory: 4 * 1024 * 1024,
        ttl: 250,
        stale_ttl: 600,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :sliding,
        memory: 4 * 1024 * 1024,
        ttl: 700,
        sliding_ttl: true,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :compress,
        memory: 4 * 1024 * 1024,
        compress_threshold: 64,
        check_interval: 60_000
      ]
  end

  setup do
    start_supervised!(BatchSvc)
    assert :ok == MallaLru.wait_ready(BatchSvc)
    Malla.put_service_id(BatchSvc)
    :ok
  end

  test "put_many/2, get_many/2, lookup_many/2, and del_many/2 handle mixed entries and misses" do
    :ok =
      BatchSvc.lru_put_many([
        {:a, 1},
        {:b, nil, index: :grp_nil},
        {:c, 3, ttl: 25}
      ])

    assert %{a: 1, b: nil, c: 3} == BatchSvc.lru_get_many([:a, :b, :c, :missing])

    assert %{
             a: {:ok, 1},
             b: {:ok, nil},
             c: {:ok, 3},
             missing: :error
           } == BatchSvc.lru_lookup_many([:a, :b, :c, :missing])

    Process.sleep(45)
    assert %{a: 1, b: nil} == BatchSvc.lru_get_many([:a, :b, :c])

    :ok = BatchSvc.lru_put_many(%{d: 4, e: 5})
    assert %{a: 1, d: 4, e: 5} == BatchSvc.lru_get_many([:a, :d, :e])

    :ok = BatchSvc.lru_del_many([:a, :d])
    assert %{e: 5} == BatchSvc.lru_get_many([:a, :d, :e])
  end

  test "fetch_many/3 deduplicates missing keys, respects commit/ignore, and triggers SWR" do
    swr_opts = [name: :swr]
    BatchSvc.lru_put(:k1, :cached_1, [{:ttl, :infinity} | swr_opts])
    calls = :counters.new(1, [])

    result =
      BatchSvc.lru_fetch_many([:k1, :k2, :k2, :k3], swr_opts, fn missing ->
        :counters.add(calls, 1, 1)
        assert missing == [:k2, :k3]
        {:commit, %{k2: :loaded_2, k3: :loaded_3}}
      end)

    assert result == %{k1: :cached_1, k2: :loaded_2, k3: :loaded_3}
    assert :counters.get(calls, 1) == 1

    # Second fetch hits all keys -> loader never invoked
    assert %{k1: :cached_1, k2: :loaded_2} ==
             BatchSvc.lru_fetch_many([:k1, :k2], swr_opts, fn _missing ->
               flunk("loader must not run when all keys hit")
             end)

    # {:ignore, ...} returns values without caching
    res_ignored =
      BatchSvc.lru_fetch_many([:k1, :temp], swr_opts, fn missing ->
        assert missing == [:temp]
        {:ignore, %{temp: :transient}}
      end)

    assert res_ignored == %{k1: :cached_1, temp: :transient}
    assert :error == BatchSvc.lru_lookup(:temp, swr_opts)

    # Wait until :k2 enters stale grace window
    Process.sleep(300)
    parent = self()

    swr_res =
      BatchSvc.lru_fetch_many([:k1, :k2], swr_opts, fn missing ->
        send(parent, {:swr_batch_refresh, missing})
        {:commit, %{k2: :refreshed_2}, ttl: 200, stale_ttl: 200}
      end)

    assert swr_res == %{k1: :cached_1, k2: :loaded_2}
    assert_receive {:swr_batch_refresh, [:k2]}, 500
    Process.sleep(25)
    assert :refreshed_2 == BatchSvc.lru_get(:k2, swr_opts)
  end

  test "get_index_entries/2 returns decoded values, filters expired, and supports compression" do
    big = String.duplicate("compressible-payload-", 20)
    c_opts = [name: :compress, index: :team_a]

    Cache.put(:u1, big, c_opts)
    Cache.put(:u2, :small_val, c_opts)
    Cache.put(:u3, :short_lived, [{:ttl, 25} | c_opts])

    Process.sleep(45)

    entries = BatchSvc.lru_get_index_entries(:team_a, name: :compress) |> Map.new()
    assert entries == %{u1: big, u2: :small_val}
  end

  test "incr/3 and decr/3 handle initialization, negative delta, TTLs, and error cases" do
    assert 1 == BatchSvc.lru_incr(:counter)
    assert 6 == BatchSvc.lru_incr(:counter, 5)
    assert 4 == BatchSvc.lru_decr(:counter, 2)
    assert 3 == BatchSvc.lru_decr(:counter)

    # Custom :initial
    assert 105 == Cache.incr(:custom, 5, service_id: BatchSvc, initial: 100)

    # Expiring counter resets after expiry
    assert 1 == BatchSvc.lru_incr(:exp_cnt, 1, ttl: 30)
    assert 2 == BatchSvc.lru_incr(:exp_cnt, 1)
    Process.sleep(50)
    assert 1 == BatchSvc.lru_incr(:exp_cnt, 1, ttl: 200)

    # Non-integer error
    BatchSvc.lru_put(:str_key, "not-an-int")

    assert_raise ArgumentError, fn ->
      BatchSvc.lru_incr(:str_key)
    end

    # Sliding TTL counter extends lifetime across original 700ms expiry on increments
    assert 1 == BatchSvc.lru_incr(:slide_cnt, 1, name: :sliding)
    Process.sleep(250)
    assert 2 == BatchSvc.lru_incr(:slide_cnt, 1, name: :sliding)
    Process.sleep(500)
    assert 3 == BatchSvc.lru_incr(:slide_cnt, 1, name: :sliding)
  end

  test "incr/3 is linearizable across 20 concurrent workers for both non-TTL and TTL counters" do
    workers = 20
    per_worker = 500
    expected = workers * per_worker

    BatchSvc.lru_put(:race_inf, 0, ttl: :infinity)
    BatchSvc.lru_put(:race_ttl, 0, ttl: 10_000)

    1..workers
    |> Enum.map(fn _ ->
      Task.async(fn ->
        Malla.put_service_id(BatchSvc)

        for _ <- 1..per_worker do
          BatchSvc.lru_incr(:race_inf)
          BatchSvc.lru_incr(:race_ttl)
        end
      end)
    end)
    |> Task.await_many(15_000)

    assert expected == BatchSvc.lru_get(:race_inf)
    assert expected == BatchSvc.lru_get(:race_ttl)
  end
end
