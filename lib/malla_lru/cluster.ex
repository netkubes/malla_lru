defmodule MallaLru.Cluster do
  @moduledoc """
  Distributed L1 cache invalidation plugin built on top of `MallaLru`.

  Declares `plugin_deps: [MallaLru]` so every mutating `defcb` operation on the
  service passes through `MallaLru.Cluster` before reaching `MallaLru`. Local reads
  remain completely lock-free on ETS, while deletes (`lru_del/2`, `lru_del_many/2`,
  `lru_take/2`, `lru_del_index/2`, `lru_delete_all/1`) — and optionally writes when
  `on_put: :invalidate` is enabled — are broadcast to all other nodes running the
  same service via `Malla.Node.get_nodes/1` and `:erpc`.

  Remote nodes apply invalidations through `apply_remote/3`, which invokes
  `MallaLru.Cache` directly and therefore never re-triggers outgoing broadcasts.

  ## Usage

      defmodule MyApp.CatalogService do
        use Malla.Service,
          global: true,
          plugins: [MallaLru, MallaLru.Cluster],
          malla_lru: [name: :default, memory: 16 * 1024 * 1024, ttl: 60_000],
          malla_lru_cluster: [instances: :all, on_put: :invalidate, mode: :async]
      end

  ## Configuration Options (`:malla_lru_cluster`)

    * `:instances` (`:all | [MallaLru.name()]`, default: `:all`) — restricts
      broadcasts to the listed cache instance names, or `:all` to cover every
      instance configured on the service.
    * `:on_put` (`false | :invalidate`, default: `false`) — when `:invalidate`,
      `lru_put/3`, `lru_put_new/3` (only when it inserts), `lru_put_many/2`,
      `lru_incr/3`, and `lru_decr/3` also broadcast key invalidations so remote
      nodes do not keep stale cached values. Values that `lru_fetch/3` and
      `lru_fetch_many/3` load on a miss are not broadcast (pass `cluster_sync: true`
      to do it), since they are not changes.
    * `:mode` (`:async | :sync`, default: `:async`) — `:async` dispatches via
      `:erpc.cast/4` with zero wait; `:sync` uses `:erpc.multicall/5` bounded by
      `:timeout`.
    * `:timeout` (`t:pos_integer/0`, default: `5_000`) — timeout in milliseconds
      for `:sync` `:erpc.multicall/5`.
    * `:nodes_fun` (`(Malla.id() -> [node()]) | {module(), atom()} | nil`, default: `nil`) —
      custom peer-node discovery function (defaults to `Malla.Node.get_nodes/1`).
    * `:transport_fun` (`([node()], module(), atom(), list(), keyword() -> any()) | nil`,
      default: `nil`) — optional RPC dispatch override taking
      `(remote_nodes, mod, fun, args, opts)`.

  Per-call opt-out is available by passing `cluster_sync: false` in `opts`.
  Live configuration updates via `Malla.Service.reconfigure/2` take effect
  immediately without restarting `MallaLru.Cache` ETS tables.

  Because `MallaLru.Cluster` invokes `MallaLru` directly so broadcasts run only
  after local mutations succeed, any other plugin depending on `MallaLru` should
  be declared *before* `MallaLru.Cluster` in `plugins:` (plugins placed after it
  are bypassed on mutations).
  """

  use Malla.Plugin, plugin_deps: [MallaLru]

  alias MallaLru.Cache

  @cluster_schema [
    instances: [type: {:custom, __MODULE__, :validate_instances, []}, default: :all],
    on_put: [type: {:in, [false, :invalidate]}, default: false],
    mode: [type: {:in, [:async, :sync]}, default: :async],
    timeout: [type: :pos_integer, default: 5_000],
    nodes_fun: [type: {:custom, __MODULE__, :validate_nodes_fun, []}, default: nil],
    transport_fun: [type: {:custom, __MODULE__, :validate_transport_fun, []}, default: nil]
  ]

  ## ===================================================================
  ## Plugin Callbacks
  ## ===================================================================

  @impl true
  def plugin_config(_srv_id, config) do
    case extract_validated_cluster_opts(config) do
      {:ok, validated} ->
        cleaned = Keyword.delete(config, :malla_lru_cluster)
        {:ok, Keyword.put(cleaned, :malla_lru_cluster, validated)}

      {:error, _} = err ->
        err
    end
  end

  @impl true
  def plugin_start(srv_id, config) do
    case build_runtime_cfg(srv_id, config) do
      {:ok, cfg} ->
        :persistent_term.put({__MODULE__, srv_id}, cfg)
        :ok

      {:error, _} = err ->
        err
    end
  end

  @impl true
  def plugin_updated(srv_id, _old_config, new_config) do
    case build_runtime_cfg(srv_id, new_config) do
      {:ok, cfg} ->
        :persistent_term.put({__MODULE__, srv_id}, cfg)
        :ok

      {:error, _} = err ->
        err
    end
  end

  @impl true
  def plugin_stop(srv_id, _config) do
    :persistent_term.erase({__MODULE__, srv_id})
    :ok
  end

  ## ===================================================================
  ## Remote Apply Entry Point
  ## ===================================================================

  @doc """
  Applies a cluster invalidation `op` locally on the receiving node.

  Invokes `MallaLru.Cache` directly so remote invalidations never loop back out
  through `MallaLru.Cluster` callbacks, and ignores missing/stopped instances via
  `MallaLru.InstanceNotFound`.
  """
  @spec apply_remote(Malla.id(), MallaLru.name(), term()) :: :ok
  def apply_remote(srv_id, name, op) do
    opts = [service_id: srv_id, name: name]

    try do
      case op do
        {:del, key} -> Cache.del(key, opts)
        {:del_many, keys} -> Cache.del_many(keys, opts)
        {:del_index, index} -> Cache.del_index(index, opts)
        :delete_all -> Cache.delete_all(opts)
      end

      metric_meta =
        srv_id
        |> Malla.get_service_meta()
        |> Map.merge(%{name: name, op: op_tag(op)})

      :telemetry.execute([:malla_lru, :cluster_receive], %{counter: 1}, metric_meta)
      :ok
    rescue
      MallaLru.InstanceNotFound -> :ok
    end
  end

  ## ===================================================================
  ## Intercepted Mutating Callbacks
  ## ===================================================================

  defcb lru_del(key, opts) do
    res = MallaLru.lru_del(key, opts)
    maybe_broadcast(opts, false, fn -> {:del, key} end)
    res
  end

  defcb lru_del_many(keys, opts) do
    res = MallaLru.lru_del_many(keys, opts)
    if keys != [], do: maybe_broadcast(opts, false, fn -> {:del_many, keys} end)
    res
  end

  defcb lru_take(key, opts) do
    res = MallaLru.lru_take(key, opts)
    # Peers may hold the key even when this node does not
    maybe_broadcast(opts, false, fn -> {:del, key} end)
    res
  end

  defcb lru_del_index(index, opts) do
    res = MallaLru.lru_del_index(index, opts)
    maybe_broadcast(opts, false, fn -> {:del_index, index} end)
    res
  end

  defcb lru_delete_all(opts) do
    res = MallaLru.lru_delete_all(opts)
    maybe_broadcast(opts, false, fn -> :delete_all end)
    res
  end

  defcb lru_put(key, value, opts) do
    res = MallaLru.lru_put(key, value, opts)
    maybe_broadcast(opts, true, fn -> {:del, key} end)
    res
  end

  defcb lru_put_new(key, value, opts) do
    inserted? = MallaLru.lru_put_new(key, value, opts)
    if inserted?, do: maybe_broadcast(opts, true, fn -> {:del, key} end)
    inserted?
  end

  defcb lru_put_many(entries, opts) do
    entry_list = Enum.to_list(entries)
    res = MallaLru.lru_put_many(entry_list, opts)

    maybe_broadcast(opts, true, fn ->
      keys =
        Enum.map(entry_list, fn
          {k, _v, _entry_opts} -> k
          {k, _v} -> k
        end)

      if keys == [], do: :skip, else: {:del_many, keys}
    end)

    res
  end

  defcb lru_incr(key, amount, opts) do
    res = MallaLru.lru_incr(key, amount, opts)
    maybe_broadcast(opts, true, fn -> {:del, key} end)
    res
  end

  defcb lru_decr(key, amount, opts) do
    res = MallaLru.lru_decr(key, amount, opts)
    maybe_broadcast(opts, true, fn -> {:del, key} end)
    res
  end

  ## ===================================================================
  ## Config Helpers & Validators
  ## ===================================================================

  @doc false
  def validate_instances(:all), do: {:ok, :all}

  def validate_instances(list) when is_list(list) and list != [] do
    if Enum.all?(list, &(elem(MallaLru.validate_name(&1), 0) == :ok)) do
      {:ok, Enum.uniq(list)}
    else
      {:error, "expected valid instance names (non-nil atom or non-empty string) in :instances"}
    end
  end

  def validate_instances(other) do
    {:error,
     "expected :all or a non-empty list of instance names for :instances, got: #{inspect(other)}"}
  end

  @doc false
  def validate_nodes_fun(nil), do: {:ok, nil}
  def validate_nodes_fun(fun) when is_function(fun, 1), do: {:ok, fun}

  def validate_nodes_fun({mod, fun}) when is_atom(mod) and is_atom(fun),
    do: {:ok, {mod, fun}}

  def validate_nodes_fun(other) do
    {:error, "expected nil, fun/1, or {mod, fun} for :nodes_fun, got: #{inspect(other)}"}
  end

  @doc false
  def validate_transport_fun(nil), do: {:ok, nil}
  def validate_transport_fun(fun) when is_function(fun, 5), do: {:ok, fun}

  def validate_transport_fun(other) do
    {:error, "expected nil or fun/5 for :transport_fun, got: #{inspect(other)}"}
  end

  defp extract_validated_cluster_opts(config) do
    case Keyword.get_values(config, :malla_lru_cluster) do
      [] ->
        NimbleOptions.validate([], @cluster_schema)

      [opts] when is_list(opts) ->
        if Keyword.keyword?(opts) do
          NimbleOptions.validate(opts, @cluster_schema)
        else
          {:error,
           %NimbleOptions.ValidationError{
             key: :malla_lru_cluster,
             value: opts,
             message: "expected a keyword list for :malla_lru_cluster, got: #{inspect(opts)}"
           }}
        end

      [other] ->
        {:error,
         %NimbleOptions.ValidationError{
           key: :malla_lru_cluster,
           value: other,
           message: "expected a keyword list for :malla_lru_cluster, got: #{inspect(other)}"
         }}

      blocks ->
        {:error,
         %NimbleOptions.ValidationError{
           key: :malla_lru_cluster,
           value: blocks,
           message: "expected at most one :malla_lru_cluster block per service"
         }}
    end
  end

  defp build_runtime_cfg(srv_id, config) do
    with {:ok, validated} <- extract_validated_cluster_opts(config) do
      cfg = %{
        instances: Keyword.fetch!(validated, :instances),
        on_put: Keyword.fetch!(validated, :on_put),
        mode: Keyword.fetch!(validated, :mode),
        timeout: Keyword.fetch!(validated, :timeout),
        nodes_fun: Keyword.fetch!(validated, :nodes_fun),
        transport_fun: Keyword.fetch!(validated, :transport_fun),
        metric_meta: Malla.get_service_meta(srv_id)
      }

      {:ok, cfg}
    end
  end

  defp maybe_broadcast(opts, put_op?, op_fun) do
    with true <- Keyword.get(opts, :cluster_sync, true),
         srv_id when is_atom(srv_id) and not is_nil(srv_id) <- Malla.get_service_id(opts),
         %{} = cfg <- :persistent_term.get({__MODULE__, srv_id}, nil),
         true <- not put_op? or cfg.on_put == :invalidate,
         name = Keyword.get(opts, :name, :default),
         true <- instance_enabled?(cfg.instances, name),
         op when op != :skip <- op_fun.(),
         remote_nodes when remote_nodes != [] <- resolve_remote_nodes(cfg.nodes_fun, srv_id) do
      dispatch_remote(cfg, remote_nodes, srv_id, name, op)
    else
      _ -> :ok
    end
  end

  defp instance_enabled?(:all, _name), do: true
  defp instance_enabled?(list, name) when is_list(list), do: name in list

  defp resolve_remote_nodes(nil, srv_id), do: reject_local(Malla.Node.get_nodes(srv_id))
  defp resolve_remote_nodes(fun, srv_id) when is_function(fun, 1), do: reject_local(fun.(srv_id))
  defp resolve_remote_nodes({mod, fun}, srv_id), do: reject_local(apply(mod, fun, [srv_id]))

  defp reject_local(nodes) do
    local = node()
    Enum.reject(nodes, &(&1 == local))
  end

  defp dispatch_remote(cfg, remote_nodes, srv_id, name, op) do
    args = [srv_id, name, op]

    case cfg.transport_fun do
      fun when is_function(fun, 5) ->
        fun.(remote_nodes, __MODULE__, :apply_remote, args, mode: cfg.mode, timeout: cfg.timeout)

      nil when cfg.mode == :async ->
        for n <- remote_nodes do
          :erpc.cast(n, __MODULE__, :apply_remote, args)
        end

      nil when cfg.mode == :sync ->
        :erpc.multicall(remote_nodes, __MODULE__, :apply_remote, args, cfg.timeout)
    end

    metric_meta = Map.merge(cfg.metric_meta, %{name: name, op: op_tag(op)})

    :telemetry.execute(
      [:malla_lru, :cluster_broadcast],
      %{nodes: length(remote_nodes)},
      metric_meta
    )

    :ok
  end

  defp op_tag({tag, _}), do: tag
  defp op_tag(:delete_all), do: :delete_all
end
