defmodule MallaLru.PluginTest do
  use ExUnit.Case, async: false

  defmodule KeyPrefixPlugin do
    use Malla.Plugin, plugin_deps: [MallaLru]

    defp record(event) do
      if pid = Process.get(:plugin_test_trace), do: send(pid, event)
    end

    defp prefix_key(key, opts) do
      case Keyword.get(opts, :prefix) do
        nil -> key
        prefix -> {prefix, key}
      end
    end

    defcb lru_get(key, opts) do
      record({:get, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_lookup(key, opts) do
      record({:lookup, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_peek(key, opts) do
      record({:peek, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_peek_lookup(key, opts) do
      record({:peek_lookup, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_exists?(key, opts) do
      record({:exists?, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_put(key, value, opts) do
      record({:put, key, value, opts})
      {:cont, [prefix_key(key, opts), value, opts]}
    end

    defcb lru_put_new(key, value, opts) do
      record({:put_new, key, value, opts})
      {:cont, [prefix_key(key, opts), value, opts]}
    end

    defcb lru_del(key, opts) do
      record({:del, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_take(key, opts) do
      record({:take, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_touch(key, opts) do
      record({:touch, key, opts})
      {:cont, [prefix_key(key, opts), opts]}
    end

    defcb lru_fetch(key, opts, fun) do
      record({:fetch, key, opts})
      {prefix, rest} = Keyword.pop(opts, :prefix)
      scoped = if prefix == nil, do: key, else: {prefix, key}
      {:cont, [scoped, rest, fun]}
    end

    defcb lru_delete_all(opts) do
      record({:delete_all, opts})
      :cont
    end

    defcb lru_get_index_keys(index, opts) do
      record({:get_index_keys, index, opts})
      :cont
    end

    defcb lru_del_index(index, opts) do
      record({:del_index, index, opts})
      :cont
    end

    defcb lru_on_evict(key, value, reason, opts) do
      if pid = :persistent_term.get({__MODULE__, :evict_sink}, nil) do
        send(pid, {:evicted, key, value, reason, opts})
      end

      :cont
    end
  end

  defmodule StackedSvc do
    use Malla.Service,
      plugins: [KeyPrefixPlugin],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024, max_entries: 3, check_interval: 5_000]
  end

  defmodule EvictExplodingSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024, max_entries: 2, check_interval: 5_000]

    defcb lru_on_evict(:boom_raise, _value, _reason, _opts), do: raise("evict hook error")
    defcb lru_on_evict(:boom_exit, _value, _reason, _opts), do: exit(:evict_exit)

    defcb lru_on_evict(key, value, reason, opts) do
      if pid = :persistent_term.get({__MODULE__, :sink}, nil) do
        send(pid, {:svc_evicted, key, value, reason, opts})
      end

      :ok
    end
  end

  defmodule ReconfigSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :alpha, memory: 2 * 1024 * 1024],
      malla_lru: [name: "alpha", memory: 2 * 1024 * 1024]
  end

  test "plugin_config/2 validates defaults, custom options, and rejects invalid configs" do
    assert MallaLru.plugin_config(Svc, []) == {:ok, []}

    assert {:ok, [malla_lru: opts]} = MallaLru.plugin_config(Svc, malla_lru: [])
    assert opts[:name] == :default
    assert opts[:memory] == 1_048_576
    assert opts[:factor] == 0.8
    assert opts[:max_entries] == nil
    assert opts[:ttl] == nil
    assert opts[:check_interval] == 1_000
    assert opts[:track_binaries] == true
    assert opts[:index_concurrency] == false
    assert opts[:time_shards] == 16
    assert opts[:touch_interval] == :auto

    # Skipping refreshes would let entries that are read all the time expire
    assert {:ok, [malla_lru: sliding]} =
             MallaLru.plugin_config(Svc, malla_lru: [ttl: 500, sliding_ttl: true])

    assert sliding[:touch_interval] == 0
    assert opts[:stale_ttl] == nil
    assert opts[:sliding_ttl] == false
    assert opts[:ttl_jitter] == 0.0
    assert opts[:eviction_policy] == :lru
    assert opts[:eviction_samples] == 5
    assert opts[:max_entry_bytes] == nil
    assert opts[:admission] == :always
    assert opts[:admission_size] == nil
    assert opts[:telemetry] == true
    assert opts[:compress_threshold] == nil
    assert opts[:compress_level] == 1
    assert opts[:warm_on_start] == false
    assert opts[:warm_fn] == nil

    assert {:ok, [malla_lru: custom]} =
             MallaLru.plugin_config(Svc,
               malla_lru: [
                 name: "sessions",
                 memory: 4 * 1024 * 1024,
                 factor: 1,
                 max_entries: 500,
                 ttl: :infinity,
                 check_interval: 250,
                 track_binaries: true,
                 index_concurrency: true,
                 time_shards: 8,
                 touch_interval: 500
               ]
             )

    assert custom[:name] == "sessions"
    assert custom[:factor] == 1.0
    assert custom[:max_entries] == 500
    assert custom[:ttl] == nil
    assert custom[:check_interval] == 250
    assert custom[:track_binaries] == true
    assert custom[:index_concurrency] == true
    assert custom[:time_shards] == 8
    assert custom[:touch_interval] == 500

    # Atom vs string with identical text are distinct names and valid together
    assert {:ok, _} =
             MallaLru.plugin_config(Svc,
               malla_lru: [name: :shared],
               malla_lru: [name: "shared"]
             )

    # Reject invalid factor boundaries
    for bad_factor <- [0, 0.0, -0.5, 1.01, 2, :bad] do
      assert {:error, %NimbleOptions.ValidationError{}} =
               MallaLru.plugin_config(Svc, malla_lru: [factor: bad_factor])
    end

    # Reject invalid name, memory, max_entries, ttl, check_interval, non-keyword
    for bad_entry <- [
          [name: nil],
          [name: true],
          [name: ""],
          [memory: 0],
          [memory: -1],
          [max_entries: 0],
          [ttl: 0],
          [ttl: -10],
          [check_interval: 0],
          [time_shards: 0],
          [touch_interval: -1],
          [ttl: 100, ttl_jitter: 1.0],
          [ttl: 100, ttl_jitter: -0.1],
          [ttl: 100, stale_ttl: 0],
          [stale_ttl: 500],
          [eviction_policy: :fifo],
          [eviction_samples: 0],
          [max_entry_bytes: 0],
          [admission: :tinylfu],
          [admission_size: 0],
          [compress_threshold: 0],
          [compress_level: 10],
          [warm_fn: :bad_warm],
          [unknown_opt: 1],
          :not_a_keyword_list
        ] do
      assert {:error, %NimbleOptions.ValidationError{}} =
               MallaLru.plugin_config(Svc, malla_lru: bad_entry)
    end

    # Reject duplicate instance names (explicit or implicit :default)
    assert {:error, {:duplicate_instance_name, :default}} =
             MallaLru.plugin_config(Svc, malla_lru: [], malla_lru: [])

    assert {:error, {:duplicate_instance_name, "dup"}} =
             MallaLru.plugin_config(Svc, malla_lru: [name: "dup"], malla_lru: [name: "dup"])
  end

  test "plugin_updated/3 ignores option and instance ordering" do
    cfg_a = [
      malla_lru: [name: :a, memory: 2_000_000, factor: 0.8],
      malla_lru: [name: :b, memory: 4_000_000, factor: 0.75]
    ]

    cfg_reordered = [
      malla_lru: [factor: 0.75, memory: 4_000_000, name: :b],
      malla_lru: [factor: 0.8, name: :a, memory: 2_000_000]
    ]

    assert MallaLru.plugin_updated(Svc, cfg_a, cfg_reordered) == :ok

    cfg_changed = [
      malla_lru: [name: :a, memory: 3_000_000, factor: 0.8],
      malla_lru: [name: :b, memory: 4_000_000, factor: 0.75]
    ]

    assert MallaLru.plugin_updated(Svc, cfg_a, cfg_changed) == {:ok, restart: true}
  end

  test "plugin_deps: [MallaLru] orders chain and routes all arities through stacked defcb" do
    chain = StackedSvc.service().plugin_chain
    assert MallaLru in chain
    assert KeyPrefixPlugin in chain

    assert Enum.find_index(chain, &(&1 == KeyPrefixPlugin)) <
             Enum.find_index(chain, &(&1 == MallaLru))

    start_supervised!(StackedSvc)
    assert :ok == MallaLru.wait_ready(StackedSvc)
    Malla.put_service_id(StackedSvc)
    Process.put(:plugin_test_trace, self())

    on_exit(fn ->
      Process.delete(:plugin_test_trace)
      :persistent_term.erase({KeyPrefixPlugin, :evict_sink})
    end)

    # Low-arity calls must delegate through full-arity stacked callbacks
    assert nil == StackedSvc.lru_put(:k1, :v1)
    assert_received {:put, :k1, :v1, []}

    assert true == StackedSvc.lru_put_new(:k2, :v2)
    assert_received {:put_new, :k2, :v2, []}

    assert :v1 == StackedSvc.lru_get(:k1)
    assert_received {:get, :k1, []}

    assert {:ok, :v1} == StackedSvc.lru_lookup(:k1)
    assert_received {:lookup, :k1, []}

    assert :v1 == StackedSvc.lru_peek(:k1)
    assert_received {:peek, :k1, []}

    assert {:ok, :v1} == StackedSvc.lru_peek_lookup(:k1)
    assert_received {:peek_lookup, :k1, []}

    assert true == StackedSvc.lru_exists?(:k1)
    assert_received {:exists?, :k1, []}

    assert true == StackedSvc.lru_touch(:k1)
    assert_received {:touch, :k1, []}

    assert {:ok, :v2} == StackedSvc.lru_take(:k2)
    assert_received {:take, :k2, []}

    assert :ok == StackedSvc.lru_del(:k1)
    assert_received {:del, :k1, []}

    assert :fetched == StackedSvc.lru_fetch(:k3, fn -> :fetched end)
    assert_received {:fetch, :k3, []}
    assert_received {:lookup, :k3, []}
    assert_received {:put, :k3, :fetched, []}

    # Key-scoping fetch must not double-scope when opts carry :prefix
    assert :scoped_val == StackedSvc.lru_fetch(:k_scoped, [prefix: :t1], fn -> :scoped_val end)
    assert :scoped_val == StackedSvc.lru_get(:k_scoped, prefix: :t1)
    assert nil == StackedSvc.lru_get(:k_scoped, prefix: :t2)

    # Argument transformation via {:cont, ...} in stacked plugin isolates namespaces
    assert nil == StackedSvc.lru_put(:shared_key, :val_t1, prefix: :t1, index: :grp)
    assert nil == StackedSvc.lru_put(:shared_key, :val_t2, prefix: :t2, index: :grp)
    assert :val_t1 == StackedSvc.lru_get(:shared_key, prefix: :t1)
    assert :val_t2 == StackedSvc.lru_get(:shared_key, prefix: :t2)

    assert Enum.sort(StackedSvc.lru_get_index_keys(:grp)) == [
             {:t1, :shared_key},
             {:t2, :shared_key}
           ]

    assert_received {:get_index_keys, :grp, []}

    assert :ok == StackedSvc.lru_del_index(:grp)
    assert_received {:del_index, :grp, []}

    assert :ok == StackedSvc.lru_delete_all()
    assert_received {:delete_all, []}
  end

  test "lru_on_evict/4 runs for memory, max_entries, and expired evictions and isolates exceptions" do
    start_supervised!(StackedSvc)
    assert :ok == MallaLru.wait_ready(StackedSvc)
    :persistent_term.put({KeyPrefixPlugin, :evict_sink}, self())

    on_exit(fn ->
      :persistent_term.erase({KeyPrefixPlugin, :evict_sink})
      :persistent_term.erase({EvictExplodingSvc, :sink})
    end)

    StackedSvc.lru_put(:a, 1)
    StackedSvc.lru_put(:b, 2)
    StackedSvc.lru_put(:c, 3)
    StackedSvc.lru_put(:d, 4)

    summary = MallaLru.Cache.clean(service_id: StackedSvc)
    assert summary.evicted == 1
    assert_received {:evicted, :a, 1, :max_entries, [service_id: StackedSvc, name: :default]}

    StackedSvc.lru_put(:exp_key, :exp_val, ttl: 25)
    Process.sleep(40)
    summary2 = MallaLru.Cache.clean(service_id: StackedSvc)
    assert summary2.expired == 1

    assert_received {:evicted, :exp_key, :exp_val, :expired,
                     [service_id: StackedSvc, name: :default]}

    # Exceptions and exits in lru_on_evict must not crash the Cache GenServer
    start_supervised!(EvictExplodingSvc)
    assert :ok == MallaLru.wait_ready(EvictExplodingSvc)
    :persistent_term.put({EvictExplodingSvc, :sink}, self())

    EvictExplodingSvc.lru_put(:boom_raise, :v1)
    EvictExplodingSvc.lru_put(:boom_exit, :v2)
    EvictExplodingSvc.lru_put(:ok_evict, :v3)
    EvictExplodingSvc.lru_put(:keep1, :v4)
    EvictExplodingSvc.lru_put(:keep2, :v5)

    res = MallaLru.Cache.clean(service_id: EvictExplodingSvc)
    assert res.evicted == 3
    assert_received {:svc_evicted, :ok_evict, :v3, :max_entries, _}

    [{:default, pid}] = MallaLru.get_instances(service_id: EvictExplodingSvc)
    assert Process.alive?(pid)
    assert EvictExplodingSvc.lru_get(:keep1) == :v4
    assert EvictExplodingSvc.lru_get(:keep2) == :v5
  end

  test "reconfigure/1 and plugin_stop/2 clean up persistent_term entries and allow atom/string names" do
    start_supervised!(ReconfigSvc)
    assert :ok == MallaLru.wait_ready(ReconfigSvc)

    instances = MallaLru.get_instances(service_id: ReconfigSvc) |> Map.new()
    assert Map.has_key?(instances, :alpha)
    assert Map.has_key?(instances, "alpha")
    assert instances[:alpha] != instances["alpha"]

    ReconfigSvc.lru_put(:k, :atom_val, name: :alpha)
    ReconfigSvc.lru_put(:k, :string_val, name: "alpha")
    assert ReconfigSvc.lru_get(:k, name: :alpha) == :atom_val
    assert ReconfigSvc.lru_get(:k, name: "alpha") == :string_val

    # Reconfigure changing memory and dropping "alpha" via Malla keyword merge
    old_alpha_pid = instances[:alpha]
    ref = Process.monitor(old_alpha_pid)
    assert :ok == ReconfigSvc.reconfigure(malla_lru: [name: :alpha, memory: 4 * 1024 * 1024])
    assert_receive {:DOWN, ^ref, :process, ^old_alpha_pid, _}, 2_000
    assert :ok == MallaLru.wait_ready(ReconfigSvc, name: :alpha)

    assert MallaLru.info(service_id: ReconfigSvc, name: :alpha).memory_limit == 4 * 1024 * 1024

    assert_raise MallaLru.InstanceNotFound, fn ->
      ReconfigSvc.lru_get(:k, name: "alpha")
    end

    # Stop cleans up remaining instance metadata
    assert :ok == MallaLru.plugin_stop(ReconfigSvc, malla_lru: [name: :alpha])

    assert :persistent_term.get({MallaLru, ReconfigSvc, :alpha, :meta}, nil) == nil
    assert :persistent_term.get({MallaLru, ReconfigSvc, "alpha", :meta}, nil) == nil
    assert :persistent_term.get({MallaLru, ReconfigSvc, :instances}, nil) == nil

    assert_raise MallaLru.InstanceNotFound, fn ->
      ReconfigSvc.lru_get(:k, name: :alpha)
    end
  end
end
