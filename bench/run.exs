# mix run run.exs SCENARIO CACHE
[scenario, name] = System.argv()
Logger.configure(level: :error)

row = fn cells -> IO.puts("| " <> Enum.join(cells, " | ") <> " |") end

if name == "header" do
  columns = Bench.Scenarios.columns(scenario)
  row.([scenario | columns])
  row.(["---" | Enum.map(columns, fn _ -> "---:" end)])
else
  row.([name | Bench.Scenarios.run(scenario, name)])
end

System.halt(0)
