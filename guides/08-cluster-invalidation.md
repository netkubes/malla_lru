# Cluster Invalidation (`MallaLru.Cluster`)

`MallaLru.Cluster` is an optional plugin built on top of `MallaLru` (`plugin_deps: [MallaLru]`) that sends the deletes of each node to the others. Each node keeps its own cache and reads only from it.

It is best effort, with no order between nodes: a message that is lost leaves an old copy until its TTL ends. Always set a `:ttl` in the caches that use it.

## How It Works

```mermaid
flowchart LR
  CallerA["Caller on Node A"] -->|"lru_del / lru_del_index / ..."| ClusterA["MallaLru.Cluster (Node A)"]
  ClusterA -->|":erpc.cast / :erpc.multicall"| RemoteB["MallaLru.Cluster.apply_remote/3 (Node B)"]
  ClusterA -->|"calls MallaLru directly"| CacheA["MallaLru (Node A local ETS)"]
  RemoteB -->|"direct MallaLru.Cache call (no broadcast loop)"| CacheB["MallaLru.Cache (Node B ETS)"]
```

- **Local reads stay lock-free**: `get`, `lookup`, `peek`, `get_many`, and `fetch` hits never cross node boundaries.
- **Selective replication of mutations**: Because `MallaLru.Cluster` declares `plugin_deps: [MallaLru]`, its `defcb` callbacks intercept `lru_del/2`, `lru_del_many/2`, `lru_take/2`, `lru_del_index/2`, and `lru_delete_all/1` before they execute locally. When `on_put: :invalidate` is configured, writes (`lru_put/3`, `lru_put_new/3` when it inserts, `lru_put_many/2`, `lru_incr/3`, `lru_decr/3`) also broadcast key invalidations to peers. Values that `lru_fetch/3` and `lru_fetch_many/3` load on a miss do not: they are not changes, and broadcasting them would make the nodes delete each other's copies on every load. Pass `cluster_sync: true` to broadcast them anyway.
- **No infinite broadcast loops**: Peer nodes handle incoming invalidations in `MallaLru.Cluster.apply_remote/3`, which calls `MallaLru.Cache` directly rather than re-entering the service `defcb` chain.
- **Hot reconfiguration**: Updating `:malla_lru_cluster` via `Malla.Service.reconfigure/2` updates cluster rules live in `:persistent_term` without restarting `MallaLru.Cache` ETS tables or losing cached entries.

## Mounting & Configuration

```elixir
defmodule MyApp.DirectoryService do
  use Malla.Service,
    global: true,
    plugins: [MallaLru, MallaLru.Cluster],
    malla_lru: [name: :default, memory: 16 * 1024 * 1024, ttl: 60_000, stale_ttl: 300_000],
    malla_lru: [name: :node_local, memory: 4 * 1024 * 1024],
    malla_lru_cluster: [
      instances: [:default],
      on_put: :invalidate,
      mode: :async,
      timeout: 5_000
    ]
end
```

### Configuration Options (`:malla_lru_cluster`)

| Option | Type | Default | Description |
|---|---|---|---|
| `:instances` | `:all \| [MallaLru.name()]` | `:all` | Which cache instances on the service replicate invalidations |
| `:on_put` | `false \| :invalidate` | `false` | Whether local `put`, `put_new` (on insert), `put_many`, `incr`, and `decr` invalidate peer copies |
| `:mode` | `:async \| :sync` | `:async` | `:async` uses `:erpc.cast/4`; `:sync` uses `:erpc.multicall/5` |
| `:timeout` | `pos_integer()` | `5_000` | Timeout in milliseconds for `:sync` `:erpc.multicall/5` |
| `:nodes_fun` | `(Malla.id() -> [node()]) \| {module(), atom()} \| nil` | `nil` | Peer discovery hook (defaults to `Malla.Node.get_nodes/1`) |
| `:transport_fun` | `([node()], module(), atom(), list(), keyword() -> any()) \| nil` | `nil` | Optional custom RPC dispatcher `(remote_nodes, mod, fun, args, opts)` for tests or custom transports |

## Plugin Ordering

When stacking custom plugins alongside `MallaLru.Cluster` (for example, a key-namespacing plugin built on `plugin_deps: [MallaLru]`), declare the key-transforming plugin *before* `MallaLru.Cluster` in `plugins:` (or declare `plugin_deps: [MallaLru, {MallaLru.Cluster, optional: true}]`) so `MallaLru.Cluster` receives and broadcasts the transformed keys. Because `MallaLru.Cluster` invokes `MallaLru` directly so broadcasts run after local mutations succeed, any plugin placed *after* `MallaLru.Cluster` in `plugins:` is bypassed on mutations.

## Per-Call Opt-Out & Telemetry

Pass `cluster_sync: false` in `opts` when a specific deletion or write is intentionally node-local:

```elixir
MyApp.DirectoryService.lru_del(:local_scratch, cluster_sync: false)
```

Every outgoing broadcast and incoming remote invalidation emits telemetry events documented in `MallaLru.Telemetry`:

- `[:malla_lru, :cluster_broadcast]` (`%{nodes: count}`, metadata includes `:name`, `:op`, `:service`)
- `[:malla_lru, :cluster_receive]` (`%{counter: 1}`, metadata includes `:name`, `:op`, `:service`)

Combine `MallaLru.Cluster` with `MallaLru.Cache.del_index/2` to delete a whole group in every node with one small message.

## Consistency & Failure Modes

- **Best-effort L1 coherence**: `MallaLru.Cluster` keeps reads strictly node-local and propagates invalidations asynchronously (`:erpc.cast/4`) by default or synchronously (`:erpc.multicall/5` with `:timeout`) when `mode: :sync`.
- **Resilient under netsplits**: A disconnected node or RPC timeout never rolls back local ETS mutations or blocks local reads; copies left stale in other nodes go when their `:ttl` (plus `:stale_ttl`) ends, and never without one.
- **Write invalidation vs delete-only**: Keep `on_put: false` for immutable/content-addressed keys to eliminate write fanout, or set `on_put: :invalidate` when updates mutate shared keys across nodes.

## Deterministic Testing

Inject `:nodes_fun` and `:transport_fun` to test cluster invalidation deterministically in unit tests without spawning distributed Erlang nodes:

```elixir
defmodule MyApp.ClusterTest do
  use ExUnit.Case

  defmodule NodeASvc do
    use Malla.Service,
      plugins: [MallaLru, MallaLru.Cluster],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024],
      malla_lru_cluster: [
        instances: [:default],
        nodes_fun: {__MODULE__, :nodes},
        transport_fun: &__MODULE__.forward_to_b/5
      ]

    def nodes(_srv_id), do: [node(), :peer@localhost]

    def forward_to_b(_nodes, _mod, :apply_remote, [_srv, name, op], _opts) do
      MallaLru.Cluster.apply_remote(MyApp.ClusterTest.NodeBSvc, name, op)
    end
  end

  defmodule NodeBSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024]
  end
end
```
