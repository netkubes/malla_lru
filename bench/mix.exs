defmodule MallaLruBench.MixProject do
  use Mix.Project

  def project,
    do: [app: :malla_lru_bench, version: "0.1.0", elixir: "~> 1.18", deps: deps()]

  def application, do: [extra_applications: [:logger]]

  defp deps do
    [
      {:malla_lru, path: ".."},
      {:cachex, "~> 4.1"},
      {:nebulex, "~> 3.1"},
      {:nebulex_local, "~> 3.1"},
      {:con_cache, "~> 1.1"}
    ]
  end
end
