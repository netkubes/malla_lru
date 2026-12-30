defmodule MallaLru.RegressionsTest do
  @moduledoc "One test per bug found in the review before the first public release."
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias MallaLru.{BinarySize, Cache, Cluster}

  defmodule Peers do
    def nodes(_srv_id), do: [node(), :peer@localhost]
    def to_a(_, _, _, [_, name, op], _), do: Cluster.apply_remote(LruRegNodeA, name, op)
    def to_b(_, _, _, [_, name, op], _), do: Cluster.apply_remote(LruRegNodeB, name, op)
  end

  defmodule Elixir.LruRegNodeA do
    use Malla.Service,
      plugins: [MallaLru, Cluster],
      malla_lru: [name: :default],
      malla_lru_cluster: [
        on_put: :invalidate,
        nodes_fun: {Peers, :nodes},
        transport_fun: &Peers.to_b/5
      ]
  end

  defmodule Elixir.LruRegNodeB do
    use Malla.Service,
      plugins: [MallaLru, Cluster],
      malla_lru: [name: :default],
      malla_lru_cluster: [
        on_put: :invalidate,
        nodes_fun: {Peers, :nodes},
        transport_fun: &Peers.to_a/5
      ]
  end

  defp start_cache(opts \\ []) do
    srv = :"lru_reg_#{System.unique_integer([:positive])}"

    pid =
      start_supervised!(
        {Cache, [service_id: srv, name: :default, check_interval: 60_000] ++ opts},
        id: srv
      )

    assert :ok == MallaLru.wait_ready(srv)
    # The worker sweeps once on start: let it pass, so that it does not evict during the test
    Cache.clean(service_id: srv)
    {pid, [service_id: srv]}
  end

  describe "memory accounting" do
    test "off-heap binaries count against :memory by default" do
      {_pid, opts} = start_cache(memory: 20 * 1024 * 1024)
      for i <- 1..100, do: Cache.put(i, :crypto.strong_rand_bytes(100_000), opts)
      assert Cache.info(opts).binary_bytes == 100 * 100_000

      # Without waiting for a sweep
      {_pid, opts} = start_cache(memory: 2 * 1024 * 1024)
      for i <- 1..100, do: Cache.put(i, :crypto.strong_rand_bytes(100_000), opts)
      assert Cache.info(opts).memory_bytes < 2.5 * 1024 * 1024
      Cache.clean(opts)
      assert Cache.info(opts).memory_bytes <= 0.8 * 2 * 1024 * 1024
    end

    test "a slice counts as the binary it keeps alive, once per term" do
      parent = :crypto.strong_rand_bytes(100_000)
      slice = binary_part(parent, 0, 100)

      assert BinarySize.of(slice) == 100_000
      assert BinarySize.of([slice, binary_part(parent, 200, 100)]) == 100_000
      assert BinarySize.of(:binary.copy(slice)) == 100
    end

    test "binaries in keys count, and leave with the entry" do
      {_pid, opts} = start_cache()
      key = {:blob, :crypto.strong_rand_bytes(500)}

      Cache.put(key, 1, opts)
      assert Cache.info(opts).binary_bytes == 500
      assert 2 == Cache.incr(key, 1, opts)
      Cache.del(key, opts)
      assert Cache.info(opts).binary_bytes == 0

      assert 1 == Cache.incr(key, 1, opts)
      assert Cache.info(opts).binary_bytes == 500
      Cache.delete_all(opts)
      assert Cache.info(opts).binary_bytes == 0
    end
  end

  test "keys that match specs cannot hold are found without scanning, in every operation" do
    {_pid, opts} = start_cache(memory: 64 * 1024 * 1024)
    for i <- 1..20_000, do: Cache.put(i, i, opts)

    keys = [%{page: 1}, {:q, %{a: 1}}, ~c"a charlist of over 16 characters", :_, {:"$1", 1}]
    index = %{tenant: 1}

    for key <- keys do
      Cache.put(key, :v, [index: index] ++ opts)

      {us, _} = :timer.tc(fn -> for _ <- 1..200, do: Cache.touch(key, opts) end)
      # A scan of 20,000 entries takes about 1 ms
      assert us < 200 * 300

      assert Cache.exists?(key, opts)
      assert {:ok, :infinity} == Cache.ttl(key, opts)
      refute Cache.put_new(key, :other, opts)
    end

    assert Enum.sort(Cache.get_index_keys(index, opts)) == Enum.sort(keys)

    assert Enum.sort(Cache.get_index_entries(index, opts)) ==
             Enum.sort(for k <- keys, do: {k, :v})

    streamed = Enum.reject(Cache.stream([keys_only: true] ++ opts), &is_integer/1)
    assert Enum.sort(streamed) == Enum.sort(keys)

    assert %MallaLru.Cache.IndexCannotBeUpdated{key: %{page: 1}, old_indexes: [^index]} =
             catch_error(Cache.put(%{page: 1}, :v, [index: :other] ++ opts))

    assert {:ok, :v} == Cache.take(%{page: 1}, opts)
    Cache.del_index(index, opts)
    assert Cache.size(opts) == 20_000
  end

  test "writing to an index does not slow down with the number of keys in it" do
    {_pid, opts} = start_cache(memory: 256 * 1024 * 1024)
    put = fn range -> for i <- range, do: Cache.put(i, i, [index: :all] ++ opts) end

    put.(1..30_000)
    {us, _} = :timer.tc(fn -> put.(30_001..31_000) end)
    # As a bag it took over 100 us per put
    assert us < 1_000 * 50

    {us, :ok} = :timer.tc(fn -> Cache.del_index(:all, opts) end)
    # As a bag it took several seconds
    assert us < 1_500_000
    assert Cache.size(opts) == 0
  end

  test "indexes and keys that are equal but not the same stay apart" do
    {_pid, opts} = start_cache()
    Cache.put(1, :int, [index: 1] ++ opts)
    Cache.put(1.0, :float, [index: 1] ++ opts)
    Cache.put(:other, :v, [index: 1.0] ++ opts)

    assert MapSet.new(Cache.get_index_entries(1, opts)) == MapSet.new([{1, :int}, {1.0, :float}])
    Cache.del(1, opts)
    assert Cache.get_index_entries(1, opts) == [{1.0, :float}]
    assert Cache.get_index_keys(1.0, opts) == [:other]
  end

  for {name, remove} <- [
        del_index: quote(do: &Cache.del_index({:g, rem(&1, 4)}, &2)),
        delete_all: quote(do: fn _i, opts -> Cache.delete_all(opts) end),
        clean: quote(do: fn _i, opts -> Cache.clean(opts) end)
      ] do
    test "entries written during #{name}/2 keep their LRU and index rows" do
      {_pid, opts} = start_cache(memory: 256 * 1024 * 1024)
      {store, shards, index} = MallaLru.get_ets(opts)
      remove = unquote(remove)

      for round <- 1..150 do
        1..6
        |> Enum.map(fn worker ->
          Task.async(fn ->
            for i <- 1..60 do
              Cache.put({round, worker, i}, i, [index: {:g, rem(i, 4)}] ++ opts)
              if worker <= 2, do: remove.(i, opts)
            end
          end)
        end)
        |> Task.await_many(30_000)

        for row <- :ets.tab2list(store) do
          {key, time, [group]} = {elem(row, 0), elem(row, 3), elem(row, 5)}
          assert :ets.member(index, {group, key, :erlang.phash2({group, key})})
          assert Enum.any?(Tuple.to_list(shards), &:ets.member(&1, {time, key}))
        end

        Cache.delete_all(opts)
      end
    end
  end

  test "an unexpected message does not stop the worker" do
    {pid, opts} = start_cache()
    Cache.put(:a, 1, opts)
    send(pid, :hello)
    send(pid, {make_ref(), :late_reply})

    assert %{} = Cache.clean(opts)
    assert Process.alive?(pid)
    assert 1 == Cache.get(:a, opts)
  end

  test "a put on a key that others read all the time goes through" do
    {_pid, opts} = start_cache(touch_interval: 0, memory: 64 * 1024 * 1024)
    Cache.put(:hot, 0, opts)
    stop = :atomics.new(1, [])

    readers =
      for _ <- 1..8 do
        Task.async(fn ->
          Stream.repeatedly(fn -> Cache.get(:hot, opts) end)
          |> Enum.find(fn _ -> :atomics.get(stop, 1) == 1 end)
        end)
      end

    times = for n <- 1..200, do: elem(:timer.tc(fn -> Cache.put(:hot, n, opts) end), 0)
    :atomics.put(stop, 1, 1)
    Task.await_many(readers)

    assert Enum.at(Enum.sort(times), 100) < 5_000
    assert 200 == Cache.peek(:hot, opts)
    # Hot reads and writes do not pile up LRU rows
    assert Cache.info(opts).time_entries < 200
    Cache.clean(opts)
    assert Cache.info(opts).time_entries == 1
  end

  describe "cluster" do
    setup do
      start_supervised!(LruRegNodeA)
      start_supervised!(LruRegNodeB)
      assert :ok == MallaLru.wait_ready(LruRegNodeA)
      assert :ok == MallaLru.wait_ready(LruRegNodeB)
      :ok
    end

    test "values loaded by lru_fetch/3 and lru_fetch_many/3 do not invalidate the peers" do
      loads = :counters.new(1, [])

      for _ <- 1..20, srv <- [LruRegNodeA, LruRegNodeB] do
        assert :v ==
                 srv.lru_fetch(:config, [], fn ->
                   :counters.add(loads, 1, 1)
                   :v
                 end)

        assert %{x: 1} ==
                 srv.lru_fetch_many([:x], [], fn _keys ->
                   :counters.add(loads, 1, 1)
                   %{x: 1}
                 end)
      end

      assert :counters.get(loads, 1) == 4

      # A real change still does
      LruRegNodeA.lru_put(:config, :v2)
      assert :error == Cache.lookup(:config, service_id: LruRegNodeB)
    end

    test "lru_take/2 removes the key from the peers even when it is not here" do
      LruRegNodeB.lru_put(:only_b, 1, cluster_sync: false)
      assert :error == LruRegNodeA.lru_take(:only_b, [])
      assert :error == Cache.lookup(:only_b, service_id: LruRegNodeB)
    end
  end

  describe "fetch/3" do
    test "a value whose key, index or cache was deleted while loading is not kept" do
      {_pid, opts} = start_cache()

      deletes = [
        fn -> Cache.del(:k, opts) end,
        fn -> Cache.take(:k, opts) end,
        fn -> Cache.del_index(:g, opts) end,
        fn -> Cache.delete_all(opts) end
      ]

      for delete <- deletes, extra <- [[], [coalesce: true]] do
        load = fn ->
          delete.()
          :old
        end

        assert :old == Cache.fetch(:k, [index: :g] ++ extra ++ opts, load)
        assert :error == Cache.peek_lookup(:k, opts)
      end

      late_index = fn ->
        Cache.del_index(:g, opts)
        {:commit, :old, index: :g}
      end

      assert :old == Cache.fetch(:k, opts, late_index)
      assert :error == Cache.peek_lookup(:k, opts)

      many = fn _keys ->
        Cache.del(:a, opts)
        %{a: 1, b: 2}
      end

      assert %{a: 1, b: 2} == Cache.fetch_many([:a, :b], opts, many)
      assert :error == Cache.peek_lookup(:a, opts)
      assert {:ok, 2} == Cache.peek_lookup(:b, opts)
    end

    test "coalesce: true counts one miss" do
      {_pid, opts} = start_cache()
      Cache.fetch(:k, [coalesce: true] ++ opts, fn -> 1 end)
      assert %{hits: 0, misses: 1} = Cache.info(opts)
    end

    test "a failed background refresh is logged" do
      {_pid, opts} = start_cache(ttl: 20, stale_ttl: 60_000)
      Cache.put(:k, 1, opts)
      Process.sleep(40)

      log =
        capture_log(fn ->
          assert 1 == Cache.fetch(:k, opts, fn -> raise "db down" end)
          Process.sleep(100)
        end)

      assert log =~ "could not refresh"
      assert log =~ "db down"
    end

    test "reads of a stale key do not fill the worker's mailbox" do
      {pid, opts} = start_cache(ttl: 20, stale_ttl: 60_000)
      Cache.put(:k, 1, opts)
      Process.sleep(40)
      :sys.suspend(pid)
      for _ <- 1..5_000, do: Cache.fetch(:k, opts, fn -> 2 end)
      {:message_queue_len, queued} = Process.info(pid, :message_queue_len)
      :sys.resume(pid)
      assert queued < 500
    end

    test "a load invalidated during put does not increment dels" do
      {_pid, opts} = start_cache()
      dels_before = Cache.info(opts).dels

      put_then_del = fn key, value, put_opts ->
        res = Cache.put(key, value, put_opts)
        Cache.del(key, opts)
        res
      end

      assert :old ==
               Cache.fetch_with(
                 :k_drop,
                 opts,
                 fn -> :old end,
                 &Cache.lookup_detailed/2,
                 put_then_del
               )

      assert :error == Cache.peek_lookup(:k_drop, opts)
      # Explicit del ran, but drop_loaded must not count a second deletion
      assert Cache.info(opts).dels == dels_before + 1
    end

    test "a load invalidated during put is dropped although others read it at once" do
      {_pid, opts} = start_cache(touch_interval: 0)
      current = :atomics.new(1, [])

      readers =
        for _ <- 1..4 do
          spawn_link(fn ->
            Stream.repeatedly(fn -> Cache.get(:atomics.get(current, 1), opts) end)
            |> Stream.run()
          end)
        end

      del_then_put = fn key, value, put_opts ->
        Cache.del(key, opts)
        Cache.put(key, value, put_opts)
      end

      kept =
        Enum.count(1..5_000, fn key ->
          :atomics.put(current, 1, key)
          Cache.fetch_with(key, opts, fn -> :old end, &Cache.lookup_detailed/2, del_then_put)
          Cache.peek_lookup(key, opts) != :error
        end)

      for pid <- readers do
        Process.unlink(pid)
        Process.exit(pid, :kill)
      end

      assert kept == 0
    end

    test "a load invalidated during put_fn when rejected does not emit a bogus del" do
      {_pid, opts} = start_cache(max_entry_bytes: 16)
      dels_before = Cache.info(opts).dels

      put_fn = fn key, _value, put_opts ->
        Cache.del(key, opts)
        Cache.put(key, :crypto.strong_rand_bytes(64), put_opts)
      end

      assert :big ==
               Cache.fetch_with(
                 :k_rej,
                 opts,
                 fn -> :big end,
                 &Cache.lookup_detailed/2,
                 put_fn
               )

      assert :error == Cache.peek_lookup(:k_rej, opts)
      assert Cache.info(opts).dels == dels_before
    end
  end

  test "incr/3 with sliding_ttl respects touch_interval" do
    {_pid, paced} = start_cache(ttl: 200, sliding_ttl: true, touch_interval: 5_000)
    assert 1 == Cache.incr(:c, 1, paced)
    Process.sleep(60)
    {:ok, rem_before} = Cache.ttl(:c, paced)
    assert 2 == Cache.incr(:c, 1, paced)
    {:ok, rem_after} = Cache.ttl(:c, paced)
    assert rem_after <= rem_before

    {_pid, immediate} = start_cache(ttl: 200, sliding_ttl: true, touch_interval: 0)
    assert 1 == Cache.incr(:c, 1, immediate)
    Process.sleep(60)
    {:ok, rem_before2} = Cache.ttl(:c, immediate)
    assert 2 == Cache.incr(:c, 1, immediate)
    {:ok, rem_after2} = Cache.ttl(:c, immediate)
    assert rem_after2 > rem_before2
  end
end
