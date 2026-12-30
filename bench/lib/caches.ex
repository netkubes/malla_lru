defmodule Bench.Nebulex do
  use Nebulex.Cache, otp_app: :malla_lru_bench, adapter: Nebulex.Adapters.Local
end

defmodule Bench.Caches do
  @moduledoc "The caches under test, each reduced to the same few functions."

  import Cachex.Spec

  @huge 32_000_000_000

  @doc "Without a limit that acts during the run. Options as they come, unless the name says otherwise."
  def start("ets") do
    tab =
      :ets.new(:raw, [
        :public,
        :set,
        read_concurrency: true,
        write_concurrency: :auto,
        decentralized_counters: true
      ])

    %{
      get: &:ets.lookup(tab, &1),
      put: &:ets.insert(tab, {&1, &2}),
      size: fn -> :ets.info(tab, :size) end,
      clear: fn -> :ets.delete_all_objects(tab) end
    }
  end

  def start("malla_lru"), do: malla([])
  def start("malla_lru quiet"), do: malla(telemetry: false)
  def start("malla_lru strict"), do: malla(touch_interval: 0)
  def start("malla_lru sampled"), do: malla(eviction_policy: :sampled_lru)
  def start("malla_lru two_hit"), do: malla(admission: :two_hit)
  def start("cachex"), do: cachex([])
  def start("cachex stats"), do: cachex([hook(module: Cachex.Stats)])
  def start("cachex lru"), do: cachex([hook(module: Cachex.Limit.Accessed)])
  def start("nebulex"), do: nebulex([])
  def start("nebulex quiet"), do: nebulex(telemetry: false)

  def start("con_cache") do
    {:ok, _} = ConCache.start_link(name: :con, ttl_check_interval: false)

    %{
      get: &ConCache.get(:con, &1),
      put: &ConCache.put(:con, &1, &2),
      size: fn -> ConCache.size(:con) end,
      clear: fn ->
        for {k, _} <- :ets.tab2list(ConCache.ets(:con)), do: ConCache.delete(:con, k)
      end
    }
  end

  @doc "Holding at most `max` entries, each with its own means, checked every second."
  def start_bounded("malla_lru" <> _ = name, max) do
    opts =
      case name do
        "malla_lru" -> []
        "malla_lru sampled" -> [eviction_policy: :sampled_lru]
        "malla_lru two_hit" -> [admission: :two_hit]
      end

    malla([max_entries: max] ++ opts)
  end

  def start_bounded("cachex", max), do: cachex([scheduled(max)])

  def start_bounded("cachex lru", max),
    do: cachex([hook(module: Cachex.Limit.Accessed), scheduled(max)])

  def start_bounded("nebulex", max),
    do: nebulex(max_size: max, gc_memory_check_interval: 1_000, gc_cleanup_delay: 100)

  defp scheduled(max),
    do: hook(module: Cachex.Limit.Scheduled, args: {max, [], [frequency: 1_000]})

  defp malla(opts) do
    {:ok, _} = MallaLru.Cache.start_link(:bench, :default, [memory: @huge] ++ opts)
    at = [service_id: :bench]

    %{
      get: &MallaLru.Cache.get(&1, at),
      put: &MallaLru.Cache.put(&1, &2, at),
      size: fn -> MallaLru.Cache.size(at) end,
      clear: fn -> MallaLru.Cache.delete_all(at) end
    }
  end

  defp cachex(hooks) do
    {:ok, _} = Cachex.start_link(:cx, hooks: hooks)

    %{
      get: fn key ->
        case Cachex.get(:cx, key) do
          {:ok, value} -> value
          value -> value
        end
      end,
      put: &Cachex.put(:cx, &1, &2),
      size: fn -> Cachex.size!(:cx) end,
      clear: fn -> Cachex.clear(:cx) end
    }
  end

  defp nebulex(opts) do
    {:ok, _} = Bench.Nebulex.start_link(opts)

    %{
      get: &Bench.Nebulex.get!/1,
      put: &Bench.Nebulex.put(&1, &2),
      size: fn -> Bench.Nebulex.count_all!() end,
      clear: fn -> Bench.Nebulex.delete_all() end
    }
  end
end
