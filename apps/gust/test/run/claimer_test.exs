defmodule Gust.Run.ClaimerTest do
  alias Gust.Flows
  alias Gust.PubSub
  use Gust.DataCase

  import ExUnit.CaptureLog

  import Gust.FlowsFixtures
  import Mox

  alias Gust.Run.Claimer

  setup :verify_on_exit!
  setup :set_mox_from_context

  setup do
    replace_env(:run_dispatcher, Gust.Run.Pooler)
    replace_env(:claim_runs_tick, 9_999_999)
    replace_env(:claim_runs_batch_size, 50)

    start_supervised!(Gust.Run.Pooler)

    :ok
  end

  describe "handle_info/2 when the dispatcher initializes" do
    test "claims enqueued runs" do
      dag = dag_fixture(%{name: "restart_me"})
      sec_dag = dag_fixture(%{name: "other_dag"})

      restart_run = run_fixture(%{dag_id: dag.id, status: :enqueued})
      restart_run_2 = run_fixture(%{dag_id: dag.id, status: :enqueued})
      restart_run_with_error = run_fixture(%{dag_id: sec_dag.id, status: :enqueued})

      dag_def = %Gust.DAG.Definition{name: dag.name}
      dag_def_error = %Gust.DAG.Definition{name: sec_dag.name, error: %{name: "Ops.."}}

      dag_id = dag.id
      sec_dag_id = sec_dag.id

      Gust.DAGLoaderMock
      |> expect(:get_definition, fn ^dag_id -> {:ok, dag_def} end)
      |> expect(:get_definition, fn ^dag_id -> {:ok, dag_def} end)
      |> expect(:get_definition, fn ^sec_dag_id -> {:ok, dag_def_error} end)

      Gust.RunClaimMock
      |> expect(:next_run, fn -> restart_run end)
      |> expect(:next_run, fn -> restart_run_2 end)
      |> expect(:next_run, fn -> restart_run_with_error end)
      |> expect(:next_run, fn -> nil end)

      Gust.DAGRunnerSupervisorMock
      |> expect(:start_child, 2, fn %Flows.Run{dag_id: ^dag_id} = run, ^dag_def ->
        Flows.update_run_status(run, :running)
        {:ok, spawn(fn -> :ok end)}
      end)

      {_, logs} =
        with_log(fn ->
          PubSub.subscribe_runs_claimed()

          start_link_supervised!(Claimer)

          assert_receive {:runs_claimed, %{node: _node}}, 200
        end)

      assert logs =~ "Not starting DAG: #{sec_dag.name} because contains errors"
      assert logs =~ "Runs claimed: 3"
    end
  end

  test "defers a collided claim and starts other work in the same batch" do
    dag = dag_fixture(%{name: "claim_collision"})
    first = run_fixture(%{dag_id: dag.id, status: :starting})
    second = run_fixture(%{dag_id: dag.id, status: :starting})
    definition = %Gust.DAG.Definition{name: dag.name}
    occupied = self()

    Gust.RunClaimMock
    |> expect(:next_run, 2, fn -> first end)
    |> expect(:next_run, fn -> second end)
    |> expect(:next_run, fn -> nil end)
    |> expect(:defer_start, fn ^first, 5 -> :ok end)
    |> expect(:defer_start, fn ^first, 10 -> :ok end)

    Gust.DAGLoaderMock
    |> expect(:get_definition, 3, fn _ -> {:ok, definition} end)

    Gust.DAGRunnerSupervisorMock
    |> expect(:start_child, 2, fn ^first, ^definition ->
      {:error, {:already_started, occupied}}
    end)
    |> expect(:start_child, fn ^second, ^definition -> {:ok, occupied} end)

    PubSub.subscribe_runs_claimed()
    claimer = start_link_supervised!(Claimer)
    assert_receive {:runs_claimed, %{node: _node}}, 1_000
    assert Process.alive?(claimer)
  end

  describe "handle_info/2 when a dispatch event arrives" do
    test "claims enqueued runs" do
      dag = dag_fixture(%{name: "restart_me"})

      run = run_fixture(%{dag_id: dag.id, status: :created})

      Gust.RunClaimMock |> expect(:next_run, fn -> run end)
      Gust.RunClaimMock |> expect(:next_run, fn -> nil end)

      dag_def = %Gust.DAG.Definition{name: dag.name}
      dag_id = dag.id

      Gust.DAGLoaderMock
      |> expect(:get_definition, fn ^dag_id ->
        {:ok, dag_def}
      end)

      Gust.DAGRunnerSupervisorMock
      |> expect(:start_child, 1, fn %Flows.Run{dag_id: ^dag_id} = run, ^dag_def ->
        Flows.update_run_status(run, :running)
        {:ok, spawn(fn -> :ok end)}
      end)

      {_, logs} =
        with_log(fn ->
          PubSub.subscribe_runs_claimed()

          start_link_supervised!(Claimer)
          Process.sleep(200)
          Gust.PubSub.broadcast_run_dispatch_wake()

          assert_receive {:runs_claimed, %{node: _node}}, 200
        end)

      assert logs =~ "Runs claimed: 1"
    end

    test "continues claiming when a batch is full" do
      Application.put_env(:gust, :claim_runs_batch_size, 2)

      dag = dag_fixture(%{name: "drain_full_batch"})
      runs = Enum.map(1..3, fn _ -> run_fixture(%{dag_id: dag.id, status: :enqueued}) end)
      dag_def = %Gust.DAG.Definition{name: dag.name}

      Gust.RunClaimMock
      |> expect(:next_run, fn -> Enum.at(runs, 0) end)
      |> expect(:next_run, fn -> Enum.at(runs, 1) end)
      |> expect(:next_run, fn -> Enum.at(runs, 2) end)
      |> expect(:next_run, fn -> nil end)

      Gust.DAGLoaderMock
      |> expect(:get_definition, 3, fn _dag_id -> {:ok, dag_def} end)

      Gust.DAGRunnerSupervisorMock
      |> expect(:start_child, 3, fn _run, ^dag_def ->
        {:ok, spawn(fn -> :ok end)}
      end)

      PubSub.subscribe_runs_claimed()
      start_link_supervised!(Claimer)

      assert_receive {:runs_claimed, %{node: _node}}, 200
      assert_receive {:runs_claimed, %{node: _node}}, 200
    end
  end
end
