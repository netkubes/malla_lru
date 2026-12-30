defmodule MallaLru.ClusterTest do
  use ExUnit.Case, async: false

  alias MallaLru.{Cache, Cluster}

  defmodule PeerHelpers do
    def nodes(_srv_id), do: [node(), :peer1@localhost, :peer2@localhost]
  end

  defmodule NodeASvc do
    use Malla.Service,
      plugins: [MallaLru, Cluster],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024, check_interval: 60_000],
      malla_lru: [name: :local_only, memory: 2 * 1024 * 1024, check_interval: 60_000],
      malla_lru_cluster: [
        instances: [:default],
        on_put: false,
        mode: :async,
        nodes_fun: {PeerHelpers, :nodes},
        transport_fun: &__MODULE__.forward_to_b/5
      ]

    def forward_to_b(_nodes, _mod, :apply_remote, [_srv, name, op], _opts) do
      Cluster.apply_remote(MallaLru.ClusterTest.NodeBSvc, name, op)
    end
  end

  defmodule NodeBSvc do
    use Malla.Service,
      plugins: [MallaLru],
      malla_lru: [name: :default, memory: 2 * 1024 * 1024, check_interval: 60_000]
  end

  setup do
    start_supervised!(NodeASvc)
    start_supervised!(NodeBSvc)
    assert :ok == MallaLru.wait_ready(NodeASvc)
    assert :ok == MallaLru.wait_ready(NodeBSvc)
    :ok
  end

  test "validates :malla_lru_cluster options" do
    assert {:error, %NimbleOptions.ValidationError{key: :instances}} =
             Cluster.plugin_config(NodeASvc, malla_lru_cluster: [instances: []])

    assert {:error, %NimbleOptions.ValidationError{key: :on_put}} =
             Cluster.plugin_config(NodeASvc, malla_lru_cluster: [on_put: :sync])

    assert {:error, %NimbleOptions.ValidationError{key: :mode}} =
             Cluster.plugin_config(NodeASvc, malla_lru_cluster: [mode: :batch])

    assert {:error, %NimbleOptions.ValidationError{key: :malla_lru_cluster}} =
             Cluster.plugin_config(NodeASvc,
               malla_lru_cluster: [mode: :async],
               malla_lru_cluster: [mode: :sync]
             )
  end

  test "broadcasts deletes, takes, del_many, del_index, and delete_all to peers and emits telemetry" do
    test_pid = self()
    handler_id = "cluster-telemetry-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler_id,
      [[:malla_lru, :cluster_broadcast], [:malla_lru, :cluster_receive]],
      &__MODULE__.handle_telemetry/4,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    # Seed matching entries on "peer" B
    Cache.put(:k1, :v1, service_id: NodeBSvc, index: :grp_a)
    Cache.put(:k2, :v2, service_id: NodeBSvc, index: :grp_a)
    Cache.put(:k3, :v3, service_id: NodeBSvc)
    Cache.put(:k4, :v4, service_id: NodeBSvc)

    # Seed on A too
    NodeASvc.lru_put(:k1, :v1, index: :grp_a)
    NodeASvc.lru_put(:k2, :v2, index: :grp_a)
    NodeASvc.lru_put(:k3, :v3)
    NodeASvc.lru_put(:k4, :v4)

    # on_put: false -> puts did not broadcast
    refute_received {:telemetry, [:malla_lru, :cluster_broadcast], _, _}

    # del/2 broadcasts and deletes on B (and strips local node())
    NodeASvc.lru_del(:k3)
    assert :error == Cache.lookup(:k3, service_id: NodeBSvc)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del}}
    assert_receive {:telemetry, [:malla_lru, :cluster_receive], %{counter: 1}, %{op: :del}}

    # take/2 broadcasts :del
    assert {:ok, :v4} == NodeASvc.lru_take(:k4)
    assert :error == Cache.lookup(:k4, service_id: NodeBSvc)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del}}
    assert_receive {:telemetry, [:malla_lru, :cluster_receive], %{counter: 1}, %{op: :del}}

    # del_index/2 broadcasts {:del_index, :grp_a}
    NodeASvc.lru_del_index(:grp_a)
    assert :error == Cache.lookup(:k1, service_id: NodeBSvc)
    assert :error == Cache.lookup(:k2, service_id: NodeBSvc)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del_index}}
    assert_receive {:telemetry, [:malla_lru, :cluster_receive], %{counter: 1}, %{op: :del_index}}

    # del_many/2 and delete_all/1
    Cache.put(:m1, 1, service_id: NodeBSvc)
    Cache.put(:m2, 2, service_id: NodeBSvc)
    NodeASvc.lru_del_many([:m1, :m2])
    assert %{} == Cache.get_many([:m1, :m2], service_id: NodeBSvc)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del_many}}
    assert_receive {:telemetry, [:malla_lru, :cluster_receive], %{counter: 1}, %{op: :del_many}}

    Cache.put(:all_gone, 1, service_id: NodeBSvc)
    NodeASvc.lru_delete_all()
    assert Cache.size(service_id: NodeBSvc) == 0
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :delete_all}}
    assert_receive {:telemetry, [:malla_lru, :cluster_receive], %{counter: 1}, %{op: :delete_all}}

    # Non-whitelisted instance :local_only does NOT broadcast
    NodeASvc.lru_del(:k1, name: :local_only)
    refute_received {:telemetry, [:malla_lru, :cluster_broadcast], _, %{name: :local_only}}

    # cluster_sync: false suppresses broadcast
    NodeASvc.lru_del(:k1, cluster_sync: false)
    refute_received {:telemetry, [:malla_lru, :cluster_broadcast], _, _}
  end

  test "on_put: :invalidate and live reconfigure work without restarting ETS" do
    test_pid = self()

    forward = fn nodes, _mod, :apply_remote, [_srv, name, op], opts ->
      send(test_pid, {:custom_rpc, nodes, name, op, opts})
      Cluster.apply_remote(NodeBSvc, name, op)
    end

    # Live entry persists across Cluster reconfigure
    NodeASvc.lru_put(:keep_me, :intact)
    assert :intact == NodeASvc.lru_get(:keep_me)

    :ok =
      Malla.Service.reconfigure(NodeASvc,
        malla_lru_cluster: [
          instances: :all,
          on_put: :invalidate,
          mode: :sync,
          timeout: 2_500,
          nodes_fun: {PeerHelpers, :nodes},
          transport_fun: forward
        ]
      )

    # ETS tables were NOT restarted
    assert :intact == NodeASvc.lru_get(:keep_me)

    # Writes now invalidate remote node B and forward sync mode opts
    Cache.put(:shared, :stale_on_b, service_id: NodeBSvc)
    NodeASvc.lru_put(:shared, :fresh_on_a)
    assert :error == Cache.lookup(:shared, service_id: NodeBSvc)
    assert :fresh_on_a == NodeASvc.lru_get(:shared)

    assert_receive {:custom_rpc, [:peer1@localhost, :peer2@localhost], :default, {:del, :shared},
                    [mode: :sync, timeout: 2_500]}

    # put_many, incr, decr also invalidate when on_put: :invalidate
    Cache.put(:pm, :old, service_id: NodeBSvc)
    NodeASvc.lru_put_many([{:pm, :new}])
    assert :error == Cache.lookup(:pm, service_id: NodeBSvc)

    NodeASvc.lru_put(:cnt, 10, cluster_sync: false)
    Cache.put(:cnt, 10, service_id: NodeBSvc)
    assert 11 == NodeASvc.lru_incr(:cnt)
    assert :error == Cache.lookup(:cnt, service_id: NodeBSvc)

    NodeASvc.lru_put(:cnt2, 10, cluster_sync: false)
    Cache.put(:cnt2, 10, service_id: NodeBSvc)
    assert 9 == NodeASvc.lru_decr(:cnt2)
    assert :error == Cache.lookup(:cnt2, service_id: NodeBSvc)
  end

  test "apply_remote/3 ignores unknown/stopped instances safely without telemetry" do
    test_pid = self()
    handler_id = "cluster-missing-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:malla_lru, :cluster_receive],
      &__MODULE__.handle_telemetry/4,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    assert :ok == Cluster.apply_remote(:nonexistent_srv, :default, {:del, :x})
    refute_received {:telemetry, [:malla_lru, :cluster_receive], _, _}
  end

  test "post-execution broadcasts: handles put_new, Stream put_many, skips failed put" do
    test_pid = self()
    handler_id = "cluster-post-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler_id,
      [[:malla_lru, :cluster_broadcast]],
      &__MODULE__.handle_telemetry/4,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    :ok =
      Malla.Service.reconfigure(NodeASvc,
        malla_lru_cluster: [
          instances: :all,
          on_put: :invalidate,
          mode: :async,
          nodes_fun: {PeerHelpers, :nodes},
          transport_fun: &__MODULE__.forward_to_b/5
        ]
      )

    # put_new broadcasts on insert, skips on existing key
    assert true == NodeASvc.lru_put_new(:pn, 1)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del}}
    assert false == NodeASvc.lru_put_new(:pn, 2)
    refute_received {:telemetry, [:malla_lru, :cluster_broadcast], _, _}

    # take on a key missing here still broadcasts: a peer may hold it
    assert :error == NodeASvc.lru_take(:missing_take)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del}}

    # Stream in put_many is enumerated once
    stream = Stream.map([{:s1, 1}, {:s2, 2}], & &1)
    assert :ok == NodeASvc.lru_put_many(stream)
    assert 1 == NodeASvc.lru_get(:s1)
    assert 2 == NodeASvc.lru_get(:s2)
    assert_receive {:telemetry, [:malla_lru, :cluster_broadcast], %{nodes: 2}, %{op: :del_many}}

    # Failed IndexCannotBeUpdated must not broadcast
    NodeASvc.lru_put(:idx_k, :v, index: :a, cluster_sync: false)
    Cache.put(:idx_k, :stale_b, service_id: NodeBSvc)

    assert_raise MallaLru.Cache.IndexCannotBeUpdated, fn ->
      NodeASvc.lru_put(:idx_k, :v2, index: :b)
    end

    refute_received {:telemetry, [:malla_lru, :cluster_broadcast], _, _}
    assert {:ok, :stale_b} == Cache.lookup(:idx_k, service_id: NodeBSvc)
  end

  def forward_to_b(_nodes, _mod, :apply_remote, [_srv, name, op], _opts) do
    Cluster.apply_remote(NodeBSvc, name, op)
  end

  @doc false
  def handle_telemetry(ev, meas, meta, parent), do: send(parent, {:telemetry, ev, meas, meta})
end
