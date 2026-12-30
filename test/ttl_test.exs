defmodule MallaLru.TtlTest do
  use ExUnit.Case, async: true

  alias MallaLru.Cache

  defmodule TtlSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024, ttl: 60, check_interval: 5_000],
      malla_lru: [name: :no_default_ttl, memory: 2 * 1024 * 1024, check_interval: 5_000],
      malla_lru: [name: :auto_sweep, memory: 2 * 1024 * 1024, ttl: 40, check_interval: 30]
  end

  setup do
    start_supervised!(TtlSvc)
    assert :ok == MallaLru.wait_ready(TtlSvc)
    Malla.put_service_id(TtlSvc)
    :ok
  end

  test "enforces instance default ttl lazily across reads, exists?, take, touch, and indexes" do
    TtlSvc.lru_put(:k1, :v1, index: :grp)
    TtlSvc.lru_put(:k_inf, :forever, ttl: :infinity, index: :grp)

    assert TtlSvc.lru_get(:k1) == :v1
    assert TtlSvc.lru_get_index_keys(:grp) |> Enum.sort() == [:k1, :k_inf]

    Process.sleep(80)

    # Lazy expiration across all inspection/read APIs
    assert TtlSvc.lru_exists?(:k1) == false
    assert TtlSvc.lru_lookup(:k1) == :error
    assert TtlSvc.lru_peek(:k1) == nil
    assert TtlSvc.lru_peek_lookup(:k1) == :error
    assert TtlSvc.lru_take(:k1) == :error
    assert TtlSvc.lru_touch(:k1) == false
    assert TtlSvc.lru_get_index_keys(:grp) == [:k_inf]
    assert TtlSvc.lru_get(:k_inf) == :forever
  end

  test "expired entry acts as absent on put/3 and put_new/3 and allows changing index" do
    TtlSvc.lru_put(:k, :v1, index: :old_idx, ttl: 25)
    Process.sleep(40)

    # Put over expired entry returns nil (not :v1) and allows a brand new index
    assert nil == TtlSvc.lru_put(:k, :v2, index: :new_idx, ttl: 5_000)
    assert TtlSvc.lru_get(:k) == :v2
    assert TtlSvc.lru_get_index_keys(:old_idx) == []
    assert TtlSvc.lru_get_index_keys(:new_idx) == [:k]

    # put_new over expired entry succeeds
    TtlSvc.lru_put(:pnew, :v1, ttl: 25)
    assert false == TtlSvc.lru_put_new(:pnew, :v2)
    Process.sleep(40)
    assert true == TtlSvc.lru_put_new(:pnew, :v2, ttl: 5_000)
    assert TtlSvc.lru_get(:pnew) == :v2
  end

  test "touch/2 can keep, extend, reset to default, or clear ttl" do
    opts = [name: :no_default_ttl]

    TtlSvc.lru_put(:k, :v, [{:ttl, 45} | opts])
    assert true == TtlSvc.lru_touch(:k, opts)
    Process.sleep(60)
    # Keeping TTL still expires after original 45ms
    assert TtlSvc.lru_exists?(:k, opts) == false

    # Extending TTL with touch(ttl: ms)
    TtlSvc.lru_put(:k2, :v2, [{:ttl, 45} | opts])
    Process.sleep(20)
    assert true == TtlSvc.lru_touch(:k2, [{:ttl, 150} | opts])
    Process.sleep(45)
    assert TtlSvc.lru_get(:k2, opts) == :v2

    # Clearing TTL with touch(ttl: :infinity)
    assert true == TtlSvc.lru_touch(:k2, [{:ttl, :infinity} | opts])
    Process.sleep(160)
    assert TtlSvc.lru_get(:k2, opts) == :v2

    # Default instance TTL reset via touch(ttl: :default)
    TtlSvc.lru_put(:k3, :v3, ttl: 5_000)
    assert true == TtlSvc.lru_touch(:k3, ttl: :default)
    Process.sleep(80)
    assert TtlSvc.lru_exists?(:k3) == false
  end

  test "active sweep expires entries cleanly and resets finite-TTL scan flag when empty" do
    opts = [name: :no_default_ttl]
    TtlSvc.lru_put(:short, :val, [{:ttl, 30} | opts])
    TtlSvc.lru_put(:long, :val, opts)

    meta = MallaLru.get_meta!(opts)
    assert :atomics.get(meta.atomics, 1) == 1

    Process.sleep(50)
    stats = Cache.clean(Keyword.put(opts, :service_id, TtlSvc))
    assert stats.expired == 1
    assert MallaLru.size(opts) == 1
    assert :atomics.get(meta.atomics, 1) == 0

    # Periodic auto-sweep also clears expired entries
    TtlSvc.lru_put(:auto1, :v1, name: :auto_sweep)
    TtlSvc.lru_put(:auto2, :v2, name: :auto_sweep)
    wait_until(fn -> MallaLru.size(name: :auto_sweep) == 0 end, 1_000)
    assert MallaLru.size(name: :auto_sweep) == 0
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

  test "validates invalid :ttl options on put/3, put_new/3, and touch/2" do
    for bad <- [0, -10, :soon, "1000"] do
      assert_raise ArgumentError, fn -> TtlSvc.lru_put(:k, :v, ttl: bad) end
      assert_raise ArgumentError, fn -> TtlSvc.lru_put_new(:k, :v, ttl: bad) end
      assert_raise ArgumentError, fn -> TtlSvc.lru_touch(:k, ttl: bad) end
    end
  end
end
