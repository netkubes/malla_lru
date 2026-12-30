defmodule MallaLru.IndexTest do
  use ExUnit.Case, async: true

  defmodule IndexSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 4 * 1024 * 1024, check_interval: 5_000]
  end

  setup do
    start_supervised!(IndexSvc)
    assert :ok == MallaLru.wait_ready(IndexSvc)
    Malla.put_service_id(IndexSvc)
    :ok
  end

  test "single index CRUD, get_index_keys/2, and del_index/2" do
    assert nil == IndexSvc.lru_put(:k1, :v1a, index: :i1)
    assert :v1a == IndexSvc.lru_put(:k1, :v1b, index: :i1)
    assert nil == IndexSvc.lru_put(:k2, :v2, index: :i1)
    assert nil == IndexSvc.lru_put(:k3, :v3, index: :i2)

    assert Enum.sort(IndexSvc.lru_get_index_keys(:i1)) == [:k1, :k2]
    assert IndexSvc.lru_get_index_keys(:i2) == [:k3]

    assert :ok == IndexSvc.lru_del(:k3)
    assert IndexSvc.lru_get_index_keys(:i2) == []

    assert :ok == IndexSvc.lru_del_index(:i1)
    assert IndexSvc.lru_get(:k1) == nil
    assert IndexSvc.lru_get(:k2) == nil
    assert IndexSvc.lru_get_index_keys(:i1) == []
  end

  test "normalizes index: nil, preserves index: false, and handles duplicate :index options" do
    assert nil == IndexSvc.lru_put(:k_nil, :v1)
    assert :v1 == IndexSvc.lru_put(:k_nil, :v2, index: nil)
    assert :v2 == IndexSvc.lru_put(:k_nil, :v3, indexes: [nil])

    # false is a valid non-nil index term
    assert nil == IndexSvc.lru_put(:k_false, :vf, index: false)
    assert IndexSvc.lru_get_index_keys(false) == [:k_false]
    assert :ok == IndexSvc.lru_del_index(false)
    assert IndexSvc.lru_get(:k_false) == nil

    # Duplicate :index option follows Keyword.get/2 (first wins) consistently
    assert nil == IndexSvc.lru_put(:k_dup, :v1, index: :first, index: :second)
    assert IndexSvc.lru_get_index_keys(:first) == [:k_dup]
    assert IndexSvc.lru_get_index_keys(:second) == []
    assert :v1 == IndexSvc.lru_put(:k_dup, :v2, index: :first)
  end

  test "changing index raises IndexCannotBeUpdated without mutating value or index" do
    IndexSvc.lru_put(:k, :v1, index: :i1)

    assert_raise MallaLru.Cache.IndexCannotBeUpdated, fn ->
      IndexSvc.lru_put(:k, :v2, index: :i2)
    end

    assert_raise MallaLru.Cache.IndexCannotBeUpdated, fn ->
      IndexSvc.lru_put(:k, :v2)
    end

    assert IndexSvc.lru_get(:k) == :v1
    assert IndexSvc.lru_get_index_keys(:i1) == [:k]
    assert IndexSvc.lru_get_index_keys(:i2) == []
  end

  test "supports replace_index: true and multiple indexes per key" do
    assert nil == IndexSvc.lru_put(:k, :v1, indexes: [:a, :b, :a, nil])
    assert IndexSvc.lru_get_index_keys(:a) == [:k]
    assert IndexSvc.lru_get_index_keys(:b) == [:k]

    # Same set in different order does not require replace_index: true
    assert :v1 == IndexSvc.lru_put(:k, :v2, indexes: [:b, :a])

    # replace_index: true moves key cleanly from :a/:b to :b/:c
    assert :v2 == IndexSvc.lru_put(:k, :v3, indexes: [:b, :c], replace_index: true)
    assert IndexSvc.lru_get_index_keys(:a) == []
    assert IndexSvc.lru_get_index_keys(:b) == [:k]
    assert IndexSvc.lru_get_index_keys(:c) == [:k]

    # Combined :index and :indexes
    assert :v3 == IndexSvc.lru_put(:k, :v4, index: :d, indexes: [:c], replace_index: true)
    assert IndexSvc.lru_get_index_keys(:b) == []
    assert IndexSvc.lru_get_index_keys(:c) == [:k]
    assert IndexSvc.lru_get_index_keys(:d) == [:k]

    # Deleting via one index removes the key and cleans up all other indexes
    assert :ok == IndexSvc.lru_del_index(:c)
    assert IndexSvc.lru_get(:k) == nil
    assert IndexSvc.lru_get_index_keys(:d) == []

    assert_raise ArgumentError, fn ->
      IndexSvc.lru_put(:bad, :v, indexes: :not_a_list)
    end
  end

  test "del_index/2 cleans stale ets_index entries without deleting keys moved to a new index" do
    {_store, _time, ets_index} = MallaLru.get_ets([])
    IndexSvc.lru_put(:reindexed, :val, index: :new_idx)
    # Inject stale row for :reindexed under :old_idx and a completely gone key under :old_idx
    for key <- [:reindexed, :ghost_key],
        do: :ets.insert(ets_index, {{:old_idx, key, :erlang.phash2({:old_idx, key})}})

    assert IndexSvc.lru_get_index_keys(:old_idx) == []
    assert :ok == IndexSvc.lru_del_index(:old_idx)

    # Re-indexed key must survive, and stale rows in ets_index must be gone
    assert IndexSvc.lru_get(:reindexed) == :val
    assert IndexSvc.lru_get_index_keys(:new_idx) == [:reindexed]
    assert :ets.match(ets_index, {{:old_idx, :"$1", :_}}) == []
  end
end
