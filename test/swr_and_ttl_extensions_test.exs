defmodule MallaLru.SwrAndTtlExtensionsTest do
  use ExUnit.Case, async: false

  alias MallaLru.Cache

  defmodule SwrSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :default,
        memory: 4 * 1024 * 1024,
        ttl: 300,
        stale_ttl: 700,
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
        name: :sliding_window,
        memory: 4 * 1024 * 1024,
        ttl: 600,
        sliding_ttl: true,
        touch_interval: 300,
        check_interval: 60_000
      ]
  end

  setup do
    start_supervised!(SwrSvc)
    assert :ok == MallaLru.wait_ready(SwrSvc)
    Malla.put_service_id(SwrSvc)
    :ok
  end

  test "ttl/2 inspects remaining hard/soft lifetime and expires lazily" do
    assert :error == SwrSvc.lru_ttl(:missing)

    SwrSvc.lru_put(:forever, :v, ttl: :infinity)
    assert {:ok, :infinity} == SwrSvc.lru_ttl(:forever)

    SwrSvc.lru_put(:swr_key, :v, ttl: 200, stale_ttl: 500)
    assert {:ok, hard_ms} = Cache.ttl(:swr_key, service_id: SwrSvc)
    assert {:ok, soft_ms} = Cache.ttl(:swr_key, service_id: SwrSvc, soft: true)
    assert soft_ms > 0 and soft_ms <= 200
    assert hard_ms > soft_ms and hard_ms <= 700

    Process.sleep(250)
    assert {:ok, soft_after} = Cache.ttl(:swr_key, service_id: SwrSvc, soft: true)
    assert soft_after == 0
    assert {:ok, hard_after} = Cache.ttl(:swr_key, service_id: SwrSvc)
    assert hard_after > 0

    Process.sleep(520)
    assert :error == Cache.ttl(:swr_key, service_id: SwrSvc)
  end

  test "validation rejects :stale_ttl without a finite :ttl" do
    assert_raise NimbleOptions.ValidationError, ~r/:stale_ttl requires a finite :ttl/, fn ->
      MallaLru.validate_instance_opts!(memory: 2 * 1024 * 1024, stale_ttl: 500)
    end

    assert_raise NimbleOptions.ValidationError, ~r/:stale_ttl requires a finite :ttl/, fn ->
      MallaLru.validate_instance_opts!(memory: 2 * 1024 * 1024, ttl: :infinity, stale_ttl: 500)
    end

    assert {:error, %NimbleOptions.ValidationError{key: :stale_ttl}} =
             MallaLru.plugin_config(SwrSvc, malla_lru: [memory: 2 * 1024 * 1024, stale_ttl: 500])

    assert_raise ArgumentError, ~r/:stale_ttl requires a finite :ttl/, fn ->
      Cache.put(:bad, :v, service_id: SwrSvc, ttl: :infinity, stale_ttl: 100)
    end
  end

  test "sliding_ttl extends expiration on read hits but not peek, respecting touch_interval" do
    opts = [name: :sliding]
    SwrSvc.lru_put(:session, :active, opts)

    Process.sleep(220)
    # peek must NOT extend TTL
    assert :active == SwrSvc.lru_peek(:session, opts)
    {:ok, rem_before_hit} = SwrSvc.lru_ttl(:session, opts)
    assert rem_before_hit < 580

    # get extends TTL back near 700ms
    assert :active == SwrSvc.lru_get(:session, opts)
    {:ok, rem_after_hit} = SwrSvc.lru_ttl(:session, opts)
    assert rem_after_hit > rem_before_hit and rem_after_hit > 500

    # Survives beyond original 700ms total lifetime thanks to sliding refresh
    Process.sleep(520)
    assert :active == SwrSvc.lru_get(:session, opts)

    # With touch_interval, reads inside window do not extend TTL
    w_opts = [name: :sliding_window]
    SwrSvc.lru_put(:win_session, :v, w_opts)
    Process.sleep(50)
    {:ok, before_win} = SwrSvc.lru_ttl(:win_session, w_opts)
    assert :v == SwrSvc.lru_get(:win_session, w_opts)
    {:ok, after_win} = SwrSvc.lru_ttl(:win_session, w_opts)
    assert after_win <= before_win
  end

  test "ttl_jitter spreads finite expirations uniformly across entries" do
    for i <- 1..150 do
      SwrSvc.lru_put({:jitter, i}, i, ttl: 1_000, stale_ttl: false, ttl_jitter: 0.3)
    end

    ttls =
      for i <- 1..150 do
        {:ok, ms} = SwrSvc.lru_ttl({:jitter, i})
        assert ms >= 650 and ms <= 1_320
        ms
      end

    assert length(Enum.uniq(ttls)) > 10
  end

  test "fetch/3 SWR serves stale immediately, deduplicates background refresh, and handles loader errors" do
    parent = self()
    handler_id = "swr-telemetry-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:malla_lru, :cache_swr_refresh],
      &__MODULE__.handle_telemetry/4,
      parent
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    loads = :counters.new(1, [])

    assert "v1" ==
             SwrSvc.lru_fetch(:swr_item, fn ->
               :counters.add(loads, 1, 1)
               {:commit, "v1"}
             end)

    assert :counters.get(loads, 1) == 1

    # Fresh hit should not trigger loader
    assert "v1" ==
             SwrSvc.lru_fetch(:swr_item, fn ->
               :counters.add(loads, 1, 1)
               {:commit, "unexpected"}
             end)

    assert :counters.get(loads, 1) == 1

    # Wait until soft TTL (300ms) passes while hard TTL (1000ms) is still valid
    Process.sleep(350)

    # Storm of 25 callers arrives while stale: all get "v1" instantly, only 1 refresh spawns
    results =
      1..25
      |> Enum.map(fn _ ->
        Task.async(fn ->
          SwrSvc.lru_fetch(:swr_item, fn ->
            :counters.add(loads, 1, 1)
            Process.sleep(20)
            send(parent, {:refreshed, :counters.get(loads, 1)})
            {:commit, "v2"}
          end)
        end)
      end)
      |> Task.await_many()

    assert Enum.all?(results, &(&1 == "v1"))
    assert_receive {:swr_metric, %{counter: 1}}, 500
    assert_receive {:refreshed, 2}, 500
    Process.sleep(30)
    assert :counters.get(loads, 1) == 2

    # Next caller sees updated fresh value
    assert "v2" ==
             SwrSvc.lru_fetch(:swr_item, fn ->
               :counters.add(loads, 1, 1)
               {:commit, "unexpected"}
             end)

    assert :counters.get(loads, 1) == 2
    assert MallaLru.info(service_id: SwrSvc).swr_refreshes == 1

    # Background loader error keeps stale value servable until hard expiry
    Process.sleep(350)

    assert "v2" ==
             SwrSvc.lru_fetch(:swr_item, fn ->
               raise "upstream down"
             end)

    Process.sleep(20)
    assert {:ok, "v2"} == SwrSvc.lru_lookup(:swr_item)

    # Wait past hard TTL (700ms grace) -> expires and loads synchronously
    Process.sleep(800)

    assert "v3" ==
             SwrSvc.lru_fetch(:swr_item, fn ->
               {:commit, "v3"}
             end)
  end

  test "sliding_ttl + stale_ttl does not promote stale entry back to :fresh when refresh fails" do
    start_supervised!(
      {Cache,
       service_id: :sliding_swr_svc,
       name: :s1,
       memory: 4 * 1024 * 1024,
       ttl: 70,
       stale_ttl: 350,
       sliding_ttl: true,
       check_interval: 60_000}
    )

    opts = [service_id: :sliding_swr_svc, name: :s1]
    assert :ok == MallaLru.wait_ready(:sliding_swr_svc, name: :s1)

    Cache.put(:k, "v1", opts)
    Process.sleep(100)

    assert {:stale, "v1"} == Cache.lookup_detailed(:k, opts)
    assert "v1" == Cache.fetch(:k, opts, fn -> raise "upstream failed" end)

    Process.sleep(30)
    assert {:stale, "v1"} == Cache.lookup_detailed(:k, opts)
  end

  test "fetch_many SWR batches stale keys in one callback and bounds concurrent SWR jobs" do
    parent = self()

    start_supervised!(
      {Cache,
       service_id: :batch_swr_svc,
       name: :b1,
       memory: 4 * 1024 * 1024,
       ttl: 50,
       stale_ttl: 2_000,
       check_interval: 60_000}
    )

    opts = [service_id: :batch_swr_svc, name: :b1]
    assert :ok == MallaLru.wait_ready(:batch_swr_svc, name: :b1)

    Cache.put(:a, 1, opts)
    Cache.put(:b, 2, opts)
    Cache.put(:c, 3, opts)
    Process.sleep(75)

    res =
      Cache.fetch_many([:a, :b, :c], opts, fn keys ->
        send(parent, {:swr_batch, Enum.sort(keys)})
        Map.new(keys, &{&1, :refreshed})
      end)

    assert res == %{a: 1, b: 2, c: 3}
    assert_receive {:swr_batch, [:a, :b, :c]}, 500
    refute_receive {:swr_batch, _}, 50

    Process.sleep(30)
    meta = MallaLru.get_meta!(opts)
    st = :sys.get_state(meta.pid)
    assert st.swr_inflight == %{}
    assert st.swr_refs == %{}

    # SWR concurrency bound (@max_swr_concurrency = 64)
    start_supervised!(
      {Cache,
       service_id: :cap_swr_svc,
       name: :cap,
       memory: 8 * 1024 * 1024,
       ttl: 40,
       stale_ttl: 5_000,
       check_interval: 60_000}
    )

    cap_opts = [service_id: :cap_swr_svc, name: :cap]
    assert :ok == MallaLru.wait_ready(:cap_swr_svc, name: :cap)

    for i <- 1..70, do: Cache.put(i, i, cap_opts)
    Process.sleep(60)

    for i <- 1..70 do
      Cache.fetch(i, cap_opts, fn ->
        send(parent, {:cap_worker, i, self()})

        receive do
          :release -> i * 10
        end
      end)
    end

    Process.sleep(40)
    cap_meta = MallaLru.get_meta!(cap_opts)
    cap_state = :sys.get_state(cap_meta.pid)
    assert map_size(cap_state.swr_refs) == 64

    workers =
      for _ <- 1..64 do
        assert_receive {:cap_worker, _i, wp}, 500
        wp
      end

    Enum.each(workers, &send(&1, :release))
    Process.sleep(40)
    cap_after = :sys.get_state(cap_meta.pid)
    assert cap_after.swr_refs == %{}
    assert cap_after.swr_inflight == %{}
  end

  @doc false
  def handle_telemetry(_ev, meas, _meta, parent) do
    send(parent, {:swr_metric, meas})
  end
end
