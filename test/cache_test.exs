defmodule MallaLru.CacheTest do
  use ExUnit.Case, async: true

  alias MallaLru.Cache

  defmodule CacheSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 4 * 1024 * 1024],
      malla_lru: [name: :secondary, memory: 2 * 1024 * 1024],
      malla_lru: [name: "named", memory: 2 * 1024 * 1024]
  end

  setup do
    start_supervised!(CacheSvc)
    assert :ok == MallaLru.wait_ready(CacheSvc)
    Malla.put_service_id(CacheSvc)
    :ok
  end

  test "basic CRUD: put, get, lookup, peek, peek_lookup, exists?, put_new, take, del, touch, delete_all" do
    assert CacheSvc.lru_get(:missing) == nil
    assert CacheSvc.lru_get(:missing, default: :fallback) == :fallback
    assert CacheSvc.lru_lookup(:missing) == :error
    assert CacheSvc.lru_peek(:missing) == nil
    assert CacheSvc.lru_peek(:missing, default: :fallback) == :fallback
    assert CacheSvc.lru_peek_lookup(:missing) == :error
    assert CacheSvc.lru_exists?(:missing) == false
    assert CacheSvc.lru_touch(:missing) == false
    assert CacheSvc.lru_take(:missing) == :error
    assert CacheSvc.lru_del(:missing) == :ok

    assert nil == CacheSvc.lru_put(:k1, :v1a)
    assert true == CacheSvc.lru_exists?(:k1)
    assert :v1a == CacheSvc.lru_peek(:k1)
    assert {:ok, :v1a} == CacheSvc.lru_peek_lookup(:k1)
    assert :v1a == CacheSvc.lru_get(:k1)
    assert {:ok, :v1a} == CacheSvc.lru_lookup(:k1)
    assert :v1a == CacheSvc.lru_put(:k1, :v1b)
    assert :v1b == CacheSvc.lru_get(:k1)
    assert true == CacheSvc.lru_touch(:k1)

    assert false == CacheSvc.lru_put_new(:k1, :v1c)
    assert :v1b == CacheSvc.lru_get(:k1)

    assert true == CacheSvc.lru_put_new(:k2, :v2)
    assert MallaLru.size() == 2

    assert {:ok, :v2} == CacheSvc.lru_take(:k2)
    assert :error == CacheSvc.lru_take(:k2)
    assert false == CacheSvc.lru_exists?(:k2)
    assert MallaLru.size() == 1

    assert :ok == CacheSvc.lru_del(:k1)
    assert MallaLru.size() == 0

    CacheSvc.lru_put(:a, 1)
    CacheSvc.lru_put(:b, 2, index: :grp)
    assert :ok == CacheSvc.lru_delete_all()
    assert MallaLru.size() == 0
    assert CacheSvc.lru_get_index_keys(:grp) == []
  end

  test "stores nil and false unambiguously" do
    assert nil == CacheSvc.lru_put(:nil_key, nil)
    assert true == CacheSvc.lru_exists?(:nil_key)
    assert CacheSvc.lru_get(:nil_key, default: :fallback) == nil
    assert CacheSvc.lru_lookup(:nil_key) == {:ok, nil}
    assert CacheSvc.lru_peek_lookup(:nil_key) == {:ok, nil}
    assert false == CacheSvc.lru_put_new(:nil_key, :other)
    assert {:ok, nil} == CacheSvc.lru_take(:nil_key)
    assert :error == CacheSvc.lru_lookup(:nil_key)

    assert nil == CacheSvc.lru_put(:false_key, false)
    assert CacheSvc.lru_lookup(:false_key) == {:ok, false}
    assert CacheSvc.lru_get(:false_key) == false
  end

  test "handles special ETS match-spec keys cleanly (wildcards, match vars, maps, int vs float)" do
    special_keys = [
      :_,
      :"$1",
      :"$0",
      {:_, :nested},
      %{a: 1},
      %{a: 1, b: 2},
      1,
      1.0,
      {:tup, %{x: 10}, :_},
      [1, :_, %{k: :v}]
    ]

    for {k, idx} <- Enum.with_index(special_keys) do
      assert nil == CacheSvc.lru_put(k, {:val, idx})
    end

    assert MallaLru.size() == length(special_keys)

    for {k, idx} <- Enum.with_index(special_keys) do
      assert {:ok, {:val, ^idx}} = CacheSvc.lru_lookup(k)
      assert true == CacheSvc.lru_exists?(k)
      assert true == CacheSvc.lru_touch(k)
    end

    # Updating one map key must not clobber or match a superset map key
    assert {:val, 4} == CacheSvc.lru_put(%{a: 1}, :updated_small_map)
    assert CacheSvc.lru_get(%{a: 1}) == :updated_small_map
    assert CacheSvc.lru_get(%{a: 1, b: 2}) == {:val, 5}

    # Updating :_ and :"$1" must overwrite only their exact entry
    assert {:val, 0} == CacheSvc.lru_put(:_, :updated_underscore)
    assert CacheSvc.lru_get(:_) == :updated_underscore
    assert {:val, 1} == CacheSvc.lru_put(:"$1", :updated_dollar)
    assert CacheSvc.lru_get(:"$1") == :updated_dollar

    # Deleting :_ must not touch any other key
    assert :ok == CacheSvc.lru_del(:_)
    assert CacheSvc.lru_exists?(:_) == false
    assert CacheSvc.lru_exists?(:"$1") == true
    assert CacheSvc.lru_exists?(1) == true
    assert CacheSvc.lru_exists?(1.0) == true
    assert MallaLru.size() == length(special_keys) - 1
  end

  test "isolates multiple named instances and reports accurate info and memory" do
    CacheSvc.lru_put(:k, :v_def)
    CacheSvc.lru_put(:k, :v_sec, name: :secondary)
    CacheSvc.lru_put(:k, :v_str, name: "named")

    assert CacheSvc.lru_get(:k) == :v_def
    assert CacheSvc.lru_get(:k, name: :secondary) == :v_sec
    assert CacheSvc.lru_get(:k, name: "named") == :v_str

    info = MallaLru.info(name: :secondary)
    assert info.service_id == CacheSvc
    assert info.name == :secondary
    assert is_pid(info.pid)
    assert info.memory_limit == 2 * 1024 * 1024
    assert info.entries == 1
    assert info.memory_bytes == MallaLru.get_memory(name: :secondary)
    assert info.memory_bytes > 0
  end

  test "supports standalone Cache.start_link/3 and child_spec/1 without Malla.Service" do
    pid =
      start_supervised!(
        {Cache, service_id: :standalone_cache_test, name: :local, memory: 2 * 1024 * 1024}
      )

    assert Process.alive?(pid)
    assert :ok == MallaLru.wait_ready(:standalone_cache_test, name: :local)

    opts = [service_id: :standalone_cache_test, name: :local]
    assert nil == Cache.put(:a, 123, opts)
    assert 123 == Cache.get(:a, opts)
    assert 1 == MallaLru.size(opts)

    assert :ok == stop_supervised({Cache, :standalone_cache_test, :local})
    assert :persistent_term.get({MallaLru, :standalone_cache_test, :local, :meta}, nil) == nil
  end

  test "MallaLru.wait_ready/1 works for standalone Cache with :default name" do
    start_supervised!({Cache, service_id: :standalone_default_test, memory: 2 * 1024 * 1024})
    assert :ok == MallaLru.wait_ready(:standalone_default_test)
    assert :ok == stop_supervised({Cache, :standalone_default_test, :default})
  end

  test "raises clear errors for unknown instances and invalid option shapes" do
    assert_raise MallaLru.InstanceNotFound, fn ->
      CacheSvc.lru_get(:k, name: :nonexistent)
    end

    assert_raise MallaLru.InstanceNotFound, fn ->
      CacheSvc.lru_del(:k, name: :nonexistent)
    end

    assert_raise MallaLru.InstanceNotFound, fn ->
      Cache.put(:k, :v, service_id: :never_started)
    end

    assert_raise ArgumentError, fn ->
      apply(Cache, :get, [:k, :not_a_keyword_list])
    end

    assert_raise ArgumentError, fn ->
      apply(CacheSvc, :lru_put, [:k, :v, [replace_index: :yes]])
    end
  end
end
