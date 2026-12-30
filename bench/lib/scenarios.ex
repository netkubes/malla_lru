defmodule Bench.Scenarios do
  @moduledoc """
  One scenario and one cache per VM (see `run.sh`), so that nothing one cache leaves behind
  (queues, garbage, timers) weighs on another. Each returns the row of a table.
  """

  alias Bench.Caches

  @value %{id: 1, kind: :session, active: true, tags: ["a", "b"]}
  @window 600
  @keys 10_000

  def columns("ops"),
    do: [
      "get x1",
      "put x1",
      "get xN",
      "95/5 xN",
      "50/50 xN",
      "put xN",
      "new keys x1",
      "new keys xN"
    ]

  def columns("limit"), do: ["writers", "puts/s", "entries, second by second"]
  def columns(name) when name in ["hits", "scans"], do: ["hit rate %", "mean entries"]
  def columns("groups"), do: ["50,000 entries", "500,000 entries"]
  def columns("herd"), do: ["median ms", "loads"]

  ## Operations per second, in thousands

  def run("ops", name) do
    %{get: get, put: put} = cache = Caches.start(name)
    n = System.schedulers_online()
    for i <- 1..@keys, do: put.(i, @value)

    mix = fn every ->
      fn k -> if :rand.uniform(every) == 1, do: put.(k, @value), else: get.(k) end
    end

    write = &put.(&1, @value)
    # Warm up
    window(n, mix.(2))

    fixed =
      for {workers, fun} <- [
            {1, get},
            {1, write},
            {n, get},
            {n, mix.(20)},
            {n, mix.(2)},
            {n, write}
          ],
          do: median(for _ <- 1..3, do: window(workers, fun))

    fresh =
      for {workers, each} <- [{1, 200_000}, {n, 50_000}],
          do: median(for _ <- 1..3, do: new_keys(cache, workers, each))

    Enum.map(fixed ++ fresh, &rate/1)
  end

  ## Writers that never stop, against a limit of 10,000 entries

  def run("limit", name) do
    n = System.schedulers_online()
    %{put: put, size: size} = Caches.start_bounded(name, 10_000)
    done = :counters.new(1, [:write_concurrency])

    for w <- 1..n do
      spawn(fn ->
        Enum.each(Stream.iterate(0, &(&1 + 1)), fn i ->
          put.({w, i}, 1)
          :counters.add(done, 1, 1)
        end)
      end)
    end

    sizes =
      for _ <- 1..6 do
        Process.sleep(1_000)
        size.()
      end

    [n, div(:counters.get(done, 1), 6), Enum.join(sizes, " ")]
  end

  ## Read-through with room for 5,000 entries, over 100,000 keys of Zipf popularity (0.9).
  ## 10,000 requests per second, so that sweeps every second see the cache turn over.

  def run("hits", name), do: read_through(name, fn _i, key -> key end)

  # One request in five asks for a key that nobody asks for again
  def run("scans", name),
    do: read_through(name, fn i, key -> if rem(i, 5) == 0, do: {:once, i}, else: key end)

  ## Deleting 5 groups of 100 entries, in ms

  def run("groups", name), do: for(groups <- [500, 5_000], do: groups(name, groups))

  ## 100 callers miss the same key at once; the loader takes 20 ms

  def run("herd", name) do
    fetch = herd(name)

    {times, loads} =
      Enum.unzip(
        for round <- 1..21 do
          count = :counters.new(1, [])

          load = fn ->
            :counters.add(count, 1, 1)
            Process.sleep(20)
            :loaded
          end

          time =
            ms(fn ->
              1..100
              |> Enum.map(fn _ -> Task.async(fn -> fetch.({:herd, round}, load) end) end)
              |> Task.await_many()
            end)

          {time, :counters.get(count, 1)}
        end
      )

    [Float.round(median(times), 1), Enum.max(loads)]
  end

  ## Tools

  # The time counts until every queue is empty: work left for later is not done yet
  defp window(workers, fun) do
    ops =
      in_parallel(workers, fn _worker ->
        stop = now() + @window * 1_000
        loop(fun, stop, 0)
      end)

    Enum.sum(ops.results) / ops.us
  end

  defp loop(fun, stop, count) do
    for _ <- 1..200, do: fun.(:rand.uniform(@keys))
    if now() < stop, do: loop(fun, stop, count + 200), else: count + 200
  end

  defp new_keys(%{put: put, clear: clear}, workers, each) do
    clear.()
    run = in_parallel(workers, fn w -> for i <- 1..each, do: put.({w, i}, @value) end)
    workers * each / run.us
  end

  defp in_parallel(workers, fun) do
    parent = self()

    pids =
      for w <- 1..workers do
        spawn_link(fn ->
          :rand.seed(:exsss, w)

          receive do
            :go -> send(parent, {:done, fun.(w)})
          end
        end)
      end

    start = now()
    Enum.each(pids, &send(&1, :go))
    results = for _ <- pids, do: receive(do: ({:done, result} -> result))
    drain()
    %{results: results, us: now() - start}
  end

  defp drain do
    busy? =
      Enum.any?(Process.list(), fn pid ->
        match?({_, len} when len > 0, Process.info(pid, :message_queue_len))
      end)

    if busy? do
      Process.sleep(2)
      drain()
    end
  end

  @capacity 5_000
  @requests 200_000
  @chunk 100

  defp read_through(name, key_of) do
    {weights, total} =
      Enum.map_reduce(1..100_000, 0.0, fn i, sum ->
        sum = sum + 1 / :math.pow(i, 0.9)
        {sum, sum}
      end)

    cdf = List.to_tuple(weights)
    :rand.seed(:exsss, 42)
    keys = for i <- 1..@requests, do: key_of.(i, pick(cdf, :rand.uniform() * total, 0, 99_999))

    if name == "ideal lru",
      do: [ideal_lru(keys), @capacity],
      else: paced(Caches.start_bounded(name, @capacity), keys)
  end

  defp paced(%{get: get, put: put, size: size}, keys) do
    start = now()

    {hits, sizes} =
      keys
      |> Enum.chunk_every(@chunk)
      |> Enum.with_index()
      |> Enum.map(fn {chunk, i} ->
        Process.sleep(max(div(start + i * @chunk * 100 - now(), 1_000), 0))

        hits =
          Enum.count(chunk, fn key ->
            hit? = get.(key) != nil
            unless hit?, do: put.(key, 1)
            hit?
          end)

        {hits, if(rem(i, 10) == 0, do: size.())}
      end)
      # The first fifth fills the cache
      |> Enum.drop(div(@requests, @chunk * 5))
      |> Enum.unzip()

    sizes = Enum.reject(sizes, &is_nil/1)
    [percent(Enum.sum(hits), length(hits) * @chunk), div(Enum.sum(sizes), length(sizes))]
  end

  defp ideal_lru(keys) do
    warm = div(@requests, 5)

    {hits, _, _} =
      keys
      |> Enum.with_index()
      |> Enum.reduce({0, %{}, :gb_trees.empty()}, fn {key, i}, {hits, last, order} ->
        {hits, last, order} =
          case last do
            %{^key => t} ->
              {if(i >= warm, do: hits + 1, else: hits), last, :gb_trees.delete(t, order)}

            _ when map_size(last) >= @capacity ->
              {_, oldest, order} = :gb_trees.take_smallest(order)
              {hits, Map.delete(last, oldest), order}

            _ ->
              {hits, last, order}
          end

        {hits, Map.put(last, key, i), :gb_trees.insert(i, key, order)}
      end)

    percent(hits, @requests - warm)
  end

  defp pick(_cdf, _u, at, at), do: at

  defp pick(cdf, u, low, high) do
    mid = div(low + high, 2)
    if elem(cdf, mid) < u, do: pick(cdf, u, mid + 1, high), else: pick(cdf, u, low, mid)
  end

  defp groups(name, groups) do
    keys = for g <- 1..groups, i <- 1..100, do: {:grp, g, i}
    {delete, size, stop} = grouped(name, keys)

    times =
      for round <- 0..4 do
        chosen = Enum.to_list((round * 5 + 1)..(round * 5 + 5))
        ms(fn -> delete.(chosen) end)
      end

    left = length(keys) - 2_500
    ^left = size.()
    stop.()
    Float.round(median(times), 2)
  end

  defp grouped("malla_lru", keys) do
    {:ok, pid} = MallaLru.Cache.start_link(:groups, :default, memory: 8_000_000_000)
    at = [service_id: :groups]
    for {_, g, _} = key <- keys, do: MallaLru.Cache.put(key, @value, [index: {:grp, g}] ++ at)

    {fn chosen -> for g <- chosen, do: MallaLru.Cache.del_index({:grp, g}, at) end,
     fn -> MallaLru.Cache.size(at) end, fn -> GenServer.stop(pid) end}
  end

  # The query finds the keys of the groups inside ETS, without copying the rest
  defp grouped("cachex", keys) do
    {:ok, pid} = Cachex.start_link(:groups, [])
    for key <- keys, do: Cachex.put(:groups, key, @value)

    delete = fn chosen ->
      any = List.to_tuple([:orelse | for(g <- chosen, do: {:==, :"$1", g})])
      [{head, _, _}] = Cachex.Query.build(output: :key)
      query = [{put_elem(head, 1, {:grp, :"$1", :"$9"}), [any], [{{:grp, :"$1", :"$9"}}]}]
      for key <- Cachex.stream!(:groups, query), do: Cachex.del(:groups, key)
    end

    {delete, fn -> Cachex.size!(:groups) end, fn -> Supervisor.stop(pid) end}
  end

  defp grouped("nebulex", keys) do
    {:ok, pid} = Bench.Nebulex.start_link([])
    for {_, g, _} = key <- keys, do: Bench.Nebulex.put(key, @value, tag: {:grp, g})

    delete = fn chosen ->
      any = List.to_tuple([:orelse | for(g <- chosen, do: {:==, :"$1", {:const, {:grp, g}}})])
      Bench.Nebulex.delete_all!(query: [{{:entry, :_, :_, :_, :_, :"$1"}, [any], [true]}])
    end

    {delete, fn -> Bench.Nebulex.count_all!() end, fn -> Supervisor.stop(pid) end}
  end

  defp grouped("ets", keys) do
    tab = :ets.new(:groups, [:public, :set])
    for key <- keys, do: :ets.insert(tab, {key, @value})

    delete = fn chosen ->
      any = List.to_tuple([:orelse | for(g <- chosen, do: {:==, :"$1", g})])
      :ets.select_delete(tab, [{{{:grp, :"$1", :_}, :_}, [any], [true]}])
    end

    {delete, fn -> :ets.info(tab, :size) end, fn -> :ets.delete(tab) end}
  end

  defp herd("malla_lru") do
    {:ok, _} = MallaLru.Cache.start_link(:herd, :default, [])
    fn key, load -> MallaLru.Cache.fetch(key, [service_id: :herd, coalesce: true], load) end
  end

  defp herd("cachex") do
    {:ok, _} = Cachex.start_link(:herd, [])
    fn key, load -> Cachex.fetch(:herd, key, fn _ -> {:commit, load.()} end) end
  end

  defp herd("nebulex") do
    {:ok, _} = Bench.Nebulex.start_link([])
    fn key, load -> Bench.Nebulex.fetch_or_store(key, fn -> {:ok, load.()} end) end
  end

  defp herd("con_cache") do
    {:ok, _} = ConCache.start_link(name: :herd, ttl_check_interval: false)
    fn key, load -> ConCache.get_or_store(:herd, key, load) end
  end

  defp now, do: System.monotonic_time(:microsecond)
  defp ms(fun), do: elem(:timer.tc(fun), 0) / 1_000
  defp percent(part, total), do: Float.round(100 * part / total, 1)
  defp rate(per_us), do: round(per_us * 1_000)
  defp median(list), do: list |> Enum.sort() |> Enum.at(div(length(list), 2))
end
