defmodule MallaLru.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/netkubes/malla_lru"

  def project do
    [
      app: :malla_lru,
      version: @version,
      elixir: "~> 1.17",
      description:
        "In-memory LRU cache with limits in bytes or entries, expiration, indexes and read-through, for Malla services or alone.",
      package: package(),
      source_url: @source_url,
      homepage_url: "https://hexdocs.pm/malla_lru",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      name: "MallaLru",
      docs: docs(),
      dialyzer: dialyzer()
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp deps do
    [
      {:malla, "~> 0.1.0"},
      {:nimble_options, "~> 1.0"},
      {:telemetry_metrics, "~> 1.0", optional: true},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      maintainers: ["Carlos González"],
      links: %{
        "GitHub" => @source_url,
        "Docs" => "https://hexdocs.pm/malla_lru",
        "Changelog" => "https://hexdocs.pm/malla_lru/changelog.html"
      },
      files: ~w(lib guides priv/ai .formatter.exs mix.exs README.md LICENSE NOTICE CHANGELOG.md)
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      source_url: @source_url,
      extras: extras(),
      groups_for_extras: groups_for_extras(),
      groups_for_modules: groups_for_modules(),
      before_closing_body_tag: &before_closing_body_tag/1
    ]
  end

  defp extras do
    [
      "README.md": [title: "Overview"],
      "guides/01-quick-start.md": [title: "Quick Start", filename: "quick-start"],
      "guides/02-architecture-and-concurrency.md": [
        title: "Architecture and Concurrency",
        filename: "architecture-and-concurrency"
      ],
      "guides/03-eviction-and-ttl.md": [
        title: "Eviction and Expiration",
        filename: "eviction-and-ttl"
      ],
      "guides/04-indexes-and-fetch.md": [
        title: "Indexes, Fetch, Batches and Counters",
        filename: "indexes-and-fetch"
      ],
      "guides/05-telemetry-and-testing.md": [
        title: "Telemetry, Warming and Testing",
        filename: "telemetry-and-testing"
      ],
      "guides/06-building-plugins.md": [
        title: "Building Plugins",
        filename: "building-plugins"
      ],
      "guides/07-benchmarks.md": [
        title: "Comparison and Benchmarks",
        filename: "benchmarks"
      ],
      "guides/08-cluster-invalidation.md": [
        title: "Cluster Invalidation",
        filename: "cluster-invalidation"
      ],
      "CHANGELOG.md": [title: "Changelog"],
      LICENSE: [title: "License"]
    ]
  end

  defp groups_for_extras do
    [
      Guides: ~r{^guides/}
    ]
  end

  defp groups_for_modules do
    [
      Core: [
        MallaLru,
        MallaLru.Cache,
        MallaLru.Cluster,
        MallaLru.Admission,
        MallaLru.BinarySize
      ],
      "Telemetry & Errors": [
        MallaLru.Telemetry,
        MallaLru.InstanceNotFound,
        MallaLru.Cache.IndexCannotBeUpdated
      ]
    ]
  end

  defp dialyzer do
    [
      plt_local_path: "priv/plts",
      plt_core_path: "priv/plts",
      plt_add_apps: [:ex_unit, :mix, :telemetry_metrics]
    ]
  end

  defp before_closing_body_tag(:html) do
    """
    <script src="https://cdn.jsdelivr.net/npm/mermaid@10.9.3/dist/mermaid.min.js"></script>
    <script>
      document.addEventListener("DOMContentLoaded", function () {
        mermaid.initialize({
          startOnLoad: false,
          theme: document.body.className.includes("dark") ? "dark" : "default"
        });
        let id = 0;
        for (const codeEl of document.querySelectorAll("pre code.mermaid")) {
          const preEl = codeEl.parentElement;
          const graphDefinition = codeEl.textContent;
          const graphEl = document.createElement("div");
          const graphId = "mermaid-graph-" + id++;
          mermaid.render(graphId, graphDefinition).then(({svg, bindFunctions}) => {
            graphEl.innerHTML = svg;
            bindFunctions?.(graphEl);
            preEl.insertAdjacentElement("afterend", graphEl);
            preEl.remove();
          });
        }
      });
    </script>
    """
  end

  defp before_closing_body_tag(_), do: ""
end
