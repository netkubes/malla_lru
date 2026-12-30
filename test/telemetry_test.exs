defmodule MallaLru.TelemetryTest do
  use ExUnit.Case, async: false

  alias MallaLru.Cache
  alias MallaLru.Telemetry

  defmodule TelemetrySvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :metrics_cache,
        memory: 2 * 1024 * 1024,
        max_entries: 2,
        check_interval: 5_000
      ]
  end

  test "metrics/0 defines all MallaLru metrics and tag_values/1 normalizes tags" do
    names = Telemetry.metrics() |> Enum.map(&Enum.join(&1.name, "."))

    assert Enum.all?(Telemetry.metrics(extra_tags: [:cluster]), fn metric ->
             List.last(metric.tags) == :cluster
           end)

    assert names == [
             "malla_lru.cache_hit.counter",
             "malla_lru.cache_miss.counter",
             "malla_lru.cache_total.counter",
             "malla_lru.cache_put.counter",
             "malla_lru.cache_del.counter",
             "malla_lru.cache_removal.counter",
             "malla_lru.cache_expired.counter",
             "malla_lru.cache_swr_refresh.counter",
             "malla_lru.cache_rejected.counter",
             "malla_lru.cache_warm.entries",
             "malla_lru.cache_warm.duration_ms",
             "malla_lru.memory.bytes",
             "malla_lru.memory.used",
             "malla_lru.cluster_broadcast.nodes",
             "malla_lru.cluster_receive.counter"
           ]

    assert Telemetry.tag_values(%{
             service: TelemetrySvc,
             name: :default,
             op: :del_index,
             reason: :admission,
             other: 1
           }) == %{
             service: inspect(TelemetrySvc),
             name: "default",
             op: "del_index",
             reason: "admission",
             other: 1
           }

    assert Telemetry.tag_values(%{service: "CustomSvc", name: "sessions"}) == %{
             service: "CustomSvc",
             name: "sessions"
           }
  end

  test "emits accurate hit, miss, total, put, del, removal, expired, and memory events" do
    parent = self()
    handler_id = "malla-lru-telemetry-test-#{System.unique_integer([:positive])}"
    expected_service = inspect(TelemetrySvc)

    events = [
      [:malla_lru, :cache_hit],
      [:malla_lru, :cache_miss],
      [:malla_lru, :cache_total],
      [:malla_lru, :cache_put],
      [:malla_lru, :cache_del],
      [:malla_lru, :cache_removal],
      [:malla_lru, :cache_expired],
      [:malla_lru, :memory]
    ]

    :telemetry.attach_many(
      handler_id,
      events,
      &__MODULE__.handle_event/4,
      {parent, expected_service}
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    start_supervised!(TelemetrySvc)
    assert :ok == MallaLru.wait_ready(TelemetrySvc)
    opts = [service_id: TelemetrySvc, name: :metrics_cache]

    # Initial :memory metric emitted on Cache startup
    assert_receive {:telemetry_event, [:malla_lru, :memory], %{bytes: bytes, used: used},
                    %{name: :metrics_cache}}
                   when is_integer(bytes) and bytes > 0 and is_integer(used)

    # Miss emits cache_miss + cache_total
    assert :error == Cache.lookup(:missing, opts)
    assert_receive {:telemetry_event, [:malla_lru, :cache_miss], %{counter: 1}, _}
    assert_receive {:telemetry_event, [:malla_lru, :cache_total], %{counter: 1}, _}
    refute_received {:telemetry_event, [:malla_lru, :cache_hit], _, _}

    # Put emits cache_put; IndexCannotBeUpdated must NOT emit cache_put
    assert nil == Cache.put(:a, 1, [{:index, :i1} | opts])
    assert_receive {:telemetry_event, [:malla_lru, :cache_put], %{counter: 1}, _}

    assert_raise MallaLru.Cache.IndexCannotBeUpdated, fn ->
      Cache.put(:a, 2, [{:index, :i2} | opts])
    end

    refute_received {:telemetry_event, [:malla_lru, :cache_put], _, _}

    # Peek must NOT emit hit/miss/total
    assert 1 == Cache.peek(:a, opts)
    refute_received {:telemetry_event, [:malla_lru, :cache_hit], _, _}
    refute_received {:telemetry_event, [:malla_lru, :cache_miss], _, _}
    refute_received {:telemetry_event, [:malla_lru, :cache_total], _, _}

    # Hit emits cache_hit + cache_total
    assert 1 == Cache.get(:a, opts)
    assert_receive {:telemetry_event, [:malla_lru, :cache_hit], %{counter: 1}, _}
    assert_receive {:telemetry_event, [:malla_lru, :cache_total], %{counter: 1}, _}

    # Concurrent del emits cache_del only ONCE for a present key
    1..10
    |> Enum.map(fn _ -> Task.async(fn -> Cache.del(:a, opts) end) end)
    |> Task.await_many()

    assert_receive {:telemetry_event, [:malla_lru, :cache_del], %{counter: 1}, _}
    refute_received {:telemetry_event, [:malla_lru, :cache_del], _, _}

    # Expiration emits cache_expired + cache_miss + cache_total on read
    Cache.put(:exp, :v, [{:ttl, 25} | opts])
    assert_receive {:telemetry_event, [:malla_lru, :cache_put], %{counter: 1}, _}
    Process.sleep(40)

    assert :error == Cache.lookup(:exp, opts)
    assert_receive {:telemetry_event, [:malla_lru, :cache_expired], %{counter: 1}, _}
    assert_receive {:telemetry_event, [:malla_lru, :cache_miss], %{counter: 1}, _}
    assert_receive {:telemetry_event, [:malla_lru, :cache_total], %{counter: 1}, _}

    # Eviction emits cache_removal
    Cache.put(:e1, 1, opts)
    Cache.put(:e2, 2, opts)
    Cache.put(:e3, 3, opts)
    Cache.clean(opts)
    assert_receive {:telemetry_event, [:malla_lru, :cache_removal], %{counter: 1}, _}

    # Live cumulative stats in info/1
    info = Cache.info(opts)
    assert info.hits == 1
    assert info.misses == 2
    assert_in_delta info.hit_ratio, 1 / 3, 0.001
    assert info.puts == 5
    assert info.dels == 1
    assert info.evictions >= 1
    assert info.expirations == 1
    assert info.coalesced == 0
    assert info.swr_refreshes == 0
    assert info.rejected == 0
    assert info.warmed == true
  end

  @doc false
  def handle_event(event, measurements, meta, {parent, expected_service}) do
    if meta[:service] == expected_service do
      send(parent, {:telemetry_event, event, measurements, meta})
    end
  end
end
