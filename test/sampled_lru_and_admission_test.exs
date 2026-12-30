defmodule MallaLru.SampledLruAndAdmissionTest do
  use ExUnit.Case, async: false

  alias MallaLru.{Admission, Cache}

  defmodule GuardedSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [
        name: :sampled,
        memory: 8 * 1024 * 1024,
        max_entries: 10,
        eviction_policy: :sampled_lru,
        eviction_samples: 10,
        touch_interval: 0,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :bounded_size,
        memory: 4 * 1024 * 1024,
        max_entry_bytes: 128,
        compress_threshold: 64,
        check_interval: 60_000
      ],
      malla_lru: [
        name: :two_hit,
        memory: 4 * 1024 * 1024,
        admission: :two_hit,
        admission_size: 128,
        check_interval: 60_000
      ]
  end

  setup do
    start_supervised!(GuardedSvc)
    assert :ok == MallaLru.wait_ready(GuardedSvc)
    Malla.put_service_id(GuardedSvc)
    :ok
  end

  test "Admission bitset unit contract: rejects 1st sight, admits 2nd, resets cleanly" do
    filter = Admission.new(128)
    assert Admission.size_bytes(filter) == (2 + 1) * 8

    refute Admission.admit?(filter, {:item, 1})
    assert Admission.admit?(filter, {:item, 1})

    refute Admission.needs_reset?(filter)

    # Past the threshold the next caller would clear it
    filled =
      Enum.find(2..200, fn i ->
        Admission.admit?(filter, {:fill, i})
        Admission.needs_reset?(filter)
      end)

    assert filled
    assert :ok == Admission.clear(filter)
    refute Admission.needs_reset?(filter)
    refute Admission.admit?(filter, {:item, 1})
  end

  test "sampled_lru omits time_shards and enforces max_entries keeping hotter keys" do
    opts = [service_id: GuardedSvc, name: :sampled]
    {store, time_shards, _index} = MallaLru.get_ets(opts)
    assert time_shards == nil

    info = Cache.info(opts)
    assert info.eviction_policy == :sampled_lru
    assert info.eviction_samples == 10
    assert info.time_entries == 0

    for i <- 1..20 do
      Cache.put(i, {:v, i}, opts)
    end

    # Keep early keys hotter than mid keys
    for i <- 1..3, do: Cache.get(i, opts)

    stats = Cache.clean(opts)
    assert stats.compacted == 0
    assert stats.evicted == 10
    assert Cache.size(opts) == 10
    assert :ets.info(store, :size) == 10

    # Because batch(10) * eviction_samples(10) >= 20, hottest keys survive
    for i <- 1..3 do
      assert Cache.exists?(i, opts)
    end
  end

  test "max_entry_bytes rejects oversized terms, cleans stale value, and allows compressed fits" do
    opts = [service_id: GuardedSvc, name: :bounded_size]
    parent = self()
    handler_id = "max-entry-bytes-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:malla_lru, :cache_rejected],
      &__MODULE__.handle_rejected/4,
      parent
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    # Small value accepted
    assert nil == Cache.put(:k, :small, opts)

    # Uncompressible binary > 128 bytes rejected; stale :k deleted cleanly
    incompressible = :crypto.strong_rand_bytes(256)
    assert :small == Cache.put(:k, incompressible, opts)
    assert_receive {:rejected, %{counter: 1}, %{reason: :max_entry_bytes}}
    assert :error == Cache.lookup(:k, opts)

    # put_new also rejects oversized
    refute Cache.put_new(:k2, incompressible, opts)
    assert_receive {:rejected, %{counter: 1}, %{reason: :max_entry_bytes}}
    assert Cache.info(opts).rejected == 2

    # Highly compressible value > 128 bytes raw that compresses < 128 bytes IS accepted!
    compressible = String.duplicate("A", 300)
    assert nil == Cache.put(:comp_ok, compressible, opts)
    assert compressible == Cache.get(:comp_ok, opts)
  end

  test "admission: :two_hit rejects one-hit keys, bypasses updates and :admit, and resets at threshold" do
    opts = [service_id: GuardedSvc, name: :two_hit]
    parent = self()
    handler_id = "two-hit-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:malla_lru, :cache_rejected],
      &__MODULE__.handle_rejected/4,
      parent
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    # First insert rejected
    assert nil == Cache.put(:scan_1, :v1, opts)
    assert :error == Cache.lookup(:scan_1, opts)
    assert_receive {:rejected, %{counter: 1}, %{reason: :admission}}

    # Second insert admitted
    assert nil == Cache.put(:scan_1, :v1_admitted, opts)
    assert :v1_admitted == Cache.get(:scan_1, opts)

    # Updating already-live key bypasses filter
    assert :v1_admitted == Cache.put(:scan_1, :v2_updated, opts)
    assert :v2_updated == Cache.get(:scan_1, opts)

    # put_new rejects first sight and admits second
    refute Cache.put_new(:pn_key, :pn_val, opts)
    assert Cache.put_new(:pn_key, :pn_val, opts)

    # admit: true bypasses doorkeeper on first write
    assert nil == Cache.put(:warm_key, :warm_val, [{:admit, true} | opts])
    assert :warm_val == Cache.get(:warm_key, opts)

    # Saturate doorkeeper -> clean resets it so unseen/evicted keys go through 2-hit again
    for i <- 1..150, do: Cache.put({:flood, i}, i, opts)
    Cache.clean(opts)

    assert nil == Cache.put(:fresh_after_reset, :val, opts)
    assert :error == Cache.lookup(:fresh_after_reset, opts)
  end

  @doc false
  def handle_rejected(_ev, meas, meta, parent), do: send(parent, {:rejected, meas, meta})
end
