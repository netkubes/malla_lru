defmodule MallaLru.FetchTest do
  use ExUnit.Case, async: true

  alias MallaLru.Cache

  defmodule FetchSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 4 * 1024 * 1024, check_interval: 5_000]
  end

  setup do
    start_supervised!(FetchSvc)
    assert :ok == MallaLru.wait_ready(FetchSvc)
    Malla.put_service_id(FetchSvc)
    :ok
  end

  test "caches hits, nil values, {:commit, ...}, and skips {:ignore, ...}" do
    calls = :counters.new(1, [])

    val1 =
      FetchSvc.lru_fetch(:k_nil, fn ->
        :counters.add(calls, 1, 1)
        nil
      end)

    assert val1 == nil

    val2 =
      FetchSvc.lru_fetch(:k_nil, fn ->
        :counters.add(calls, 1, 1)
        :should_not_run
      end)

    assert val2 == nil
    assert :counters.get(calls, 1) == 1

    # {:commit, value} and {:commit, value, extra_opts}
    assert :committed ==
             FetchSvc.lru_fetch(:k_commit, [index: :grp], fn ->
               {:commit, :committed, ttl: 50}
             end)

    assert FetchSvc.lru_get(:k_commit) == :committed
    assert FetchSvc.lru_get_index_keys(:grp) == [:k_commit]
    Process.sleep(65)
    assert FetchSvc.lru_lookup(:k_commit) == :error

    # {:ignore, value} must not populate the cache
    ignore_calls = :counters.new(1, [])

    assert {:error, :temp} ==
             Cache.fetch(:k_ignore, [service_id: FetchSvc], fn ->
               :counters.add(ignore_calls, 1, 1)
               {:ignore, {:error, :temp}}
             end)

    assert FetchSvc.lru_exists?(:k_ignore) == false

    assert :ok_now ==
             Cache.fetch(:k_ignore, [service_id: FetchSvc], fn ->
               :counters.add(ignore_calls, 1, 1)
               {:commit, :ok_now}
             end)

    assert :counters.get(ignore_calls, 1) == 2
    assert FetchSvc.lru_get(:k_ignore) == :ok_now
  end

  test "propagates loader exceptions without poisoning cache" do
    assert_raise RuntimeError, "loader failed", fn ->
      FetchSvc.lru_fetch(:bad, fn -> raise "loader failed" end)
    end

    assert FetchSvc.lru_exists?(:bad) == false
    assert :recovered == FetchSvc.lru_fetch(:bad, fn -> :recovered end)
  end

  test "coalesce: true runs loader once across concurrent callers and supports {:ignore, val}" do
    calls = :counters.new(1, [])
    parent = self()

    results =
      1..40
      |> Enum.map(fn _ ->
        Task.async(fn ->
          Malla.put_service_id(FetchSvc)

          FetchSvc.lru_fetch(:herd_key, [coalesce: true, index: :herd], fn ->
            :counters.add(calls, 1, 1)
            send(parent, {:loader_started, self()})
            Process.sleep(40)
            :computed_once
          end)
        end)
      end)
      |> Task.await_many()

    assert Enum.all?(results, &(&1 == :computed_once))
    assert :counters.get(calls, 1) == 1
    assert FetchSvc.lru_get_index_keys(:herd) == [:herd_key]

    # Coalescing with {:ignore, ...} shares result among current wave without caching
    ignore_calls = :counters.new(1, [])

    ignore_results =
      1..10
      |> Enum.map(fn _ ->
        Task.async(fn ->
          Cache.fetch(:herd_ignore, [service_id: FetchSvc, coalesce: true], fn ->
            :counters.add(ignore_calls, 1, 1)
            Process.sleep(25)
            {:ignore, :transient_reply}
          end)
        end)
      end)
      |> Task.await_many()

    assert Enum.all?(ignore_results, &(&1 == :transient_reply))
    assert :counters.get(ignore_calls, 1) == 1
    assert FetchSvc.lru_exists?(:herd_ignore) == false
  end

  test "coalesce: true propagates loader exceptions cleanly and recovers for future callers" do
    calls = :counters.new(1, [])

    tasks =
      1..10
      |> Enum.map(fn _ ->
        Task.async(fn ->
          try do
            {:ok,
             Cache.fetch(:err_herd, [service_id: FetchSvc, coalesce: true], fn ->
               :counters.add(calls, 1, 1)
               Process.sleep(25)
               raise "upstream down"
             end)}
          rescue
            e in RuntimeError -> {:raised, e.message}
          end
        end)
      end)

    outcomes = Task.await_many(tasks)
    assert Enum.all?(outcomes, &(&1 == {:raised, "upstream down"}))
    assert :counters.get(calls, 1) == 1

    # Subsequent call must NOT be stuck waiting on cleaned-up inflight state
    assert :back_up ==
             Cache.fetch(:err_herd, [service_id: FetchSvc, coalesce: true], fn -> :back_up end)
  end

  test "coalesce: true promotes a waiter when the leader process is killed externally" do
    parent = self()
    calls = :counters.new(1, [])

    leader =
      spawn(fn ->
        Cache.fetch(:kill_leader_key, [service_id: FetchSvc, coalesce: true], fn ->
          :counters.add(calls, 1, 1)
          send(parent, {:leader_pid, self()})
          Process.sleep(:infinity)
        end)
      end)

    assert_receive {:leader_pid, ^leader}, 1_000

    waiter_task =
      Task.async(fn ->
        Cache.fetch(:kill_leader_key, [service_id: FetchSvc, coalesce: true], fn ->
          :counters.add(calls, 1, 1)
          :promoted_value
        end)
      end)

    # Give waiter a moment to queue in GenServer state.inflight, then kill the leader
    Process.sleep(25)
    Process.exit(leader, :kill)

    assert Task.await(waiter_task, 2_000) == :promoted_value
    assert :counters.get(calls, 1) == 2
    assert FetchSvc.lru_get(:kill_leader_key) == :promoted_value
  end

  test "coalesce: true recovers when a timed-out waiter stays alive and leader crashes" do
    parent = self()

    leader =
      spawn(fn ->
        Cache.fetch(:timeout_waiter_key, [service_id: FetchSvc, coalesce: true], fn ->
          send(parent, {:leader_started, self()})
          Process.sleep(:infinity)
        end)
      end)

    assert_receive {:leader_started, ^leader}, 1_000

    # Waiter times out of GenServer.call, catches exit, and stays alive
    stale_waiter =
      spawn(fn ->
        try do
          Cache.fetch(
            :timeout_waiter_key,
            [service_id: FetchSvc, coalesce: true, coalesce_timeout: 30],
            fn -> :unexpected end
          )
        catch
          :exit, :timeout -> send(parent, :waiter_timed_out)
        end

        Process.sleep(1_000)
      end)

    assert_receive :waiter_timed_out, 1_000
    Process.exit(leader, :kill)

    # Subsequent fetch must not deadlock even while stale_waiter is still alive
    assert :recovered ==
             Cache.fetch(
               :timeout_waiter_key,
               [service_id: FetchSvc, coalesce: true, coalesce_timeout: 1_000],
               fn -> :recovered end
             )

    Process.exit(stale_waiter, :kill)
  end
end
