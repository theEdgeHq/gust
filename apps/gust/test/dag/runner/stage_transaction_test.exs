defmodule Gust.DAG.Runner.StageTransactionTest do
  use ExUnit.Case, async: false

  import Gust.ApplicationEnvHelpers
  import Gust.FlowsFixtures
  import Mox

  alias Ecto.Adapters.SQL.Sandbox
  alias Gust.DAG.Definition
  alias Gust.DAG.Runner.DAGWorker
  alias Gust.DAG.StageCoordinator.RetryingTask
  alias Gust.DAG.TaskExpander.MapOver
  alias Gust.{Flows, Repo}

  setup :set_mox_global
  setup :verify_on_exit!

  setup do
    :ok = Sandbox.mode(Repo, :auto)
    on_exit(fn -> Sandbox.mode(Repo, :manual) end)

    replace_env(:dag_adapter, elixir: %{runtime: Gust.RuntimeAdapterMock})
    replace_env(:dag_stage_coordinator, RetryingTask)
    replace_env(:dag_task_expander, Gust.DAGTaskExpanderMock)
    replace_env(:reclaim_run_delay, 60_000)

    stub(Gust.RuntimeAdapterMock, :setup, fn definition, _runtime_id -> definition end)
    stub(Gust.RuntimeAdapterMock, :teardown, fn _definition, _runtime_id -> :ok end)
    stub_with(Gust.DAGTaskExpanderMock, MapOver)

    name = "stage_transaction_" <> String.replace(Ecto.UUID.generate(), "-", "")
    dag = dag_fixture(%{name: name})
    on_exit(fn -> Flows.delete_dag!(dag) end)

    run =
      run_fixture(%{
        dag_id: dag.id,
        status: :starting,
        claim_token: Ecto.UUID.generate(),
        claim_expires_at: DateTime.add(DateTime.utc_now(), 60)
      })

    run = %{run | claim_deadline_ms: System.monotonic_time(:millisecond) + 60_000}

    task_fixture(%{
      run_id: run.id,
      name: "source",
      status: :succeeded,
      result: %{"gust_task_items" => [%{"item" => 0}, %{"item" => 1}]}
    })

    %{run: run}
  end

  test "the expander owns the transaction deadline and a timed out mapping rolls back", %{
    run: run
  } do
    expect(Gust.DAGTaskExpanderMock, :expand_over, fn items, head, run_id, create ->
      {:ok, tasks} =
        Repo.transaction(
          fn ->
            tasks = MapOver.expand_over(items, head, run_id, create)
            Repo.query!("SELECT pg_sleep(1)")
            tasks
          end,
          timeout: 300
        )

      tasks
    end)

    runner = start_runner(run)
    monitor = Process.monitor(runner)

    assert_receive {:DOWN, ^monitor, :process, ^runner, {error, _stacktrace}}, 5_000

    assert match?(%DBConnection.ConnectionError{reason: :closed}, error) or
             match?(%Postgrex.Error{postgres: %{code: :query_canceled}}, error)

    assert_unmapped(run)
    assert %{status: :running, claim_token: token} = Flows.get_run!(run.id)
    assert token == run.claim_token
  end

  test "a claim replaced before the expander writes cannot publish a mapping", %{run: run} do
    parent = self()
    run_id = run.id

    expect(Gust.DAGTaskExpanderMock, :expand_over, fn items, head, ^run_id, create ->
      send(parent, {:ready_to_expand, self()})

      receive do
        :expand -> MapOver.expand_over(items, head, run_id, create)
      after
        5_000 -> flunk("did not receive the expansion signal")
      end
    end)

    runner = start_runner(run)
    monitor = Process.monitor(runner)
    assert_receive {:ready_to_expand, ^runner}, 5_000

    token = Ecto.UUID.generate()

    assert {:ok, %{id: ^run_id}} =
             run_id
             |> Flows.get_run!()
             |> Flows.Run.changeset(%{status: :starting, claim_token: token})
             |> Repo.update(timeout: 1_000)

    send(runner, :expand)
    assert_receive {:DOWN, ^monitor, :process, ^runner, :normal}, 5_000
    assert_unmapped(run)
    assert %{status: :starting, claim_token: ^token} = Flows.get_run!(run.id)
  end

  test "a write waiting for the claim lock checks expiry after acquiring it", %{run: run} do
    parent = self()

    Repo.query!(
      """
      UPDATE gust_runs SET claim_expires_at =
        (clock_timestamp() AT TIME ZONE 'UTC') + interval '1 second'
      WHERE id = $1
      """,
      [run.id]
    )

    lock =
      Task.async(fn ->
        Repo.transaction(fn ->
          Repo.query!("SELECT id FROM gust_runs WHERE id = $1 FOR UPDATE", [run.id])
          send(parent, :claim_locked)

          receive do
            :release_claim -> :ok
          after
            5_000 -> flunk("test did not release the claim row")
          end
        end)
      end)

    assert_receive :claim_locked, 1_000

    writer =
      Task.async(fn ->
        # The PID must describe the same connection as the write under test.
        Repo.checkout(fn ->
          %{rows: [[backend]]} = Repo.query!("SELECT pg_backend_pid()")
          send(parent, {:claim_writer, backend})

          Flows.with_run_claim(run.id, run.claim_token, fn ->
            send(parent, :expired_write_admitted)
          end)
        end)
      end)

    assert_receive {:claim_writer, backend}, 1_000
    assert waiting_for_lock?(backend, 30)
    Repo.query!("SELECT pg_sleep(1)")
    send(lock.pid, :release_claim)

    assert {:ok, :ok} = Task.await(lock)
    assert {:error, :stale_claim} = Task.await(writer)
    refute_received :expired_write_admitted
  end

  defp waiting_for_lock?(_backend, 0), do: false

  defp waiting_for_lock?(backend, attempts) do
    case Repo.query!("SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1", [backend]) do
      %{rows: [["Lock"]]} ->
        true

      _ ->
        Process.sleep(10)
        waiting_for_lock?(backend, attempts - 1)
    end
  end

  defp start_runner(run) do
    definition = %Definition{
      adapter: :elixir,
      stages: [["mapped"]],
      tasks: %{
        "mapped" => %{upstream: MapSet.new(["source"]), map_over: :source}
      }
    }

    start_supervised!({DAGWorker, %{run: run, dag_def: definition}})
  end

  defp assert_unmapped(run) do
    assert [%{map_index: nil, params: params, status: :created}] =
             Flows.get_tasks_by_name("mapped", run.id)

    assert params == %{}
  end
end
