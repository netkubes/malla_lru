defmodule MallaLru.CompressionStreamWarmTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureLog

  alias MallaLru.Cache

  defmodule WarmHelper do
    def load_entries(prefix, count) do
      for i <- 1..count, do: {:"#{prefix}_#{i}", i * 10}
    end
  end

  defmodule CompSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :default,
        memory: 8 * 1024 * 1024,
        compress_threshold: 100,
        compress_level: 6,
        track_binaries: true,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :callback_warm,
        memory: 4 * 1024 * 1024,
        warm_on_start: true,
        admission: :two_hit,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :fn_warm,
        memory: 4 * 1024 * 1024,
        warm_on_start: true,
        warm_fn: {WarmHelper, :load_entries, [:pre, 4]},
        check_interval: 60_000
      ]

    defcb lru_warm(opts) do
      if opts[:name] == :callback_warm do
        Process.sleep(30)
        [{:cb_1, "one"}, {:cb_2, "two", index: :warm_idx}]
      else
        :ok
      end
    end
  end

  test "transparent compression encodes large terms and decodes across every operation" do
    start_supervised!(CompSvc)
    assert :ok == MallaLru.wait_ready(CompSvc, warmed: true)
    opts = [service_id: CompSvc, name: :default]
    {store, _, _} = MallaLru.get_ets(opts)

    big = %{payload: String.duplicate("telemetry-chunk-", 40), list: Enum.to_list(1..30)}
    assert nil == Cache.put(:big, big, [{:index, :blobs} | opts])

    [{:big, raw_stored, _t, _ta, :infinity, [:blobs], bin_bytes, :infinity, nil, true}] =
      :ets.lookup(store, :big)

    assert is_binary(raw_stored)
    assert byte_size(raw_stored) < :erlang.external_size(big)
    assert bin_bytes == byte_size(raw_stored)

    assert big == Cache.get(:big, opts)
    assert big == Cache.peek(:big, opts)
    assert {:ok, big} == Cache.lookup(:big, opts)
    assert [{:big, big}] == Cache.get_index_entries(:blobs, opts)
    assert [{:big, big}] == Cache.stream(opts) |> Enum.to_list()
    assert %{big: big} == Cache.get_many([:big], opts)

    # Overwriting returns decoded old value
    assert big == Cache.put(:big, :tiny, [{:replace_index, true} | opts])

    [{:big, :tiny, _used, _queued, :infinity, [], 0, :infinity, nil, false}] =
      :ets.lookup(store, :big)

    # compress: false keeps original value uncompressed
    assert :tiny == Cache.put(:big, big, [{:compress, false} | opts])
    assert {:ok, ^big} = Cache.take(:big, opts)
  end

  test "stream/1 paginates cleanly, skips expired keys, and handles keys_only without touching metrics" do
    start_supervised!(CompSvc)
    assert :ok == MallaLru.wait_ready(CompSvc)
    opts = [service_id: CompSvc, name: :default]

    for i <- 1..15, do: Cache.put(i, i * 2, opts)
    Cache.put(:exp_soon, :gone, [{:ttl, 25} | opts])
    Process.sleep(40)

    before = Cache.info(opts)

    entries = CompSvc.lru_stream([{:batch_size, 4} | opts]) |> Map.new()
    assert map_size(entries) == 15
    refute Map.has_key?(entries, :exp_soon)
    assert entries[7] == 14

    keys = CompSvc.lru_stream([{:batch_size, 3}, {:keys_only, true} | opts]) |> MapSet.new()
    assert keys == MapSet.new(1..15)

    after_info = Cache.info(opts)
    assert after_info.hits == before.hits
    assert after_info.misses == before.misses
  end

  test "warm_on_start, defcb lru_warm/1, warm_fn, and manual warm/1 with error resilience" do
    parent = self()
    handler_id = "warm-telemetry-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:malla_lru, :cache_warm],
      &__MODULE__.handle_warm/4,
      parent
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    start_supervised!(CompSvc)
    # Startup warming finished once wait_ready(warmed: true) returns
    assert :ok == MallaLru.wait_ready(CompSvc, warmed: true)

    assert "one" == Cache.get(:cb_1, service_id: CompSvc, name: :callback_warm)
    assert [:cb_2] == Cache.get_index_keys(:warm_idx, service_id: CompSvc, name: :callback_warm)
    assert 40 == Cache.get(:pre_4, service_id: CompSvc, name: :fn_warm)

    assert_receive {:warmed, %{entries: 2, duration_ms: d1}, %{name: :callback_warm}}
                   when is_integer(d1)

    assert_receive {:warmed, %{entries: 4, duration_ms: d2}, %{name: :fn_warm}}
                   when is_integer(d2)

    assert MallaLru.info(service_id: CompSvc).warmed == true

    # Manual Cache.warm/1 with custom warm_fn
    assert {:ok, %{entries: 2}} =
             Cache.warm(
               service_id: CompSvc,
               name: :default,
               warm_fn: fn _name -> [manual_a: 1, manual_b: 2] end
             )

    assert 1 == Cache.get(:manual_a, service_id: CompSvc)

    # Failing warm_fn does not crash worker and releases wait_ready(warmed: true)
    log =
      capture_log(fn ->
        start_supervised!(
          {Cache,
           service_id: :failing_warm_srv,
           name: :fail_warm,
           memory: 2 * 1024 * 1024,
           warm_on_start: true,
           warm_fn: fn -> raise "boom" end}
        )

        assert :ok == MallaLru.wait_ready(:failing_warm_srv, name: :fail_warm, warmed: true)
      end)

    assert log =~ "MallaLru warm failed"
    assert Cache.info(service_id: :failing_warm_srv, name: :fail_warm).warmed == true
  end

  test "queued warm(warm_fn: override) runs after in-flight warm and counts accurately" do
    parent = self()

    start_supervised!(
      {Cache,
       service_id: :warm_queue_srv,
       name: :wq,
       memory: 4 * 1024 * 1024,
       warm_on_start: true,
       warm_fn: fn ->
         send(parent, {:startup_warm_started, self()})

         receive do
           :release_warm -> [startup: 1]
         end
       end}
    )

    assert_receive {:startup_warm_started, warm_pid}, 1_000

    override_task =
      Task.async(fn ->
        Cache.warm(
          service_id: :warm_queue_srv,
          name: :wq,
          warm_fn: fn -> [override: 2] end
        )
      end)

    Process.sleep(20)
    send(warm_pid, :release_warm)

    assert {:ok, %{entries: 1}} = Task.await(override_task, 2_000)
    assert 1 == Cache.get(:startup, service_id: :warm_queue_srv, name: :wq)
    assert 2 == Cache.get(:override, service_id: :warm_queue_srv, name: :wq)

    # :ok warm overwrite count and max_entry_bytes rejection exclusion
    start_supervised!(
      {Cache,
       service_id: :warm_count_srv, name: :wc, memory: 4 * 1024 * 1024, max_entry_bytes: 128}
    )

    assert :ok == MallaLru.wait_ready(:warm_count_srv, name: :wc)
    Cache.put(:existing, :v1, service_id: :warm_count_srv, name: :wc)

    assert {:ok, %{entries: 1}} =
             Cache.warm(
               service_id: :warm_count_srv,
               name: :wc,
               warm_fn: fn ->
                 Cache.put(:existing, :v2, service_id: :warm_count_srv, name: :wc)
                 :ok
               end
             )

    assert :v2 == Cache.get(:existing, service_id: :warm_count_srv, name: :wc)

    assert {:ok, %{entries: 1}} =
             Cache.warm(
               service_id: :warm_count_srv,
               name: :wc,
               warm_fn: fn -> [{:small, "ok"}, {:too_big, String.duplicate("x", 500)}] end
             )

    assert "ok" == Cache.get(:small, service_id: :warm_count_srv, name: :wc)
    assert nil == Cache.get(:too_big, service_id: :warm_count_srv, name: :wc)
  end

  @doc false
  def handle_warm(_ev, meas, meta, parent), do: send(parent, {:warmed, meas, meta})
end
