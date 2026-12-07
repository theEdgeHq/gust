defmodule Gust.DAG.Runner.LeaseScaleTest do
  use Gust.DataCase, async: false

  import Gust.FlowsFixtures
  import Mox

  alias Gust.DAG.{
    Definition,
    Runner.DAGWorker,
    Runner.TaskExecution,
    StageCoordinator.RetryingTask
  }

  alias Gust.Flows

  setup :set_mox_from_context
  setup :verify_on_exit!

  @tag timeout: 120_000
  test "resumes a stage with 100,000 persisted task results" do
    replace_env(:run_claim, Gust.Run.Claim.Repo)
    replace_env(:dag_stage_coordinator, RetryingTask)
    replace_env(:dag_adapter, elixir: %{runtime: Gust.RuntimeAdapterMock})
    replace_env(:claim_lease_seconds, 15)
    replace_env(:reclaim_run_delay, 50)

    dag = dag_fixture()

    run =
      run_fixture(%{
        dag_id: dag.id,
        status: :starting,
        claim_token: Ecto.UUID.generate(),
        claim_expires_at: DateTime.add(DateTime.utc_now(), 15)
      })

    Repo.query!(
      """
      INSERT INTO gust_tasks (run_id, name, status, map_index, params, result, error, attempt, inserted_at, updated_at)
      SELECT $1, 'profile', 'succeeded', i, '{}', '{"outcome":"published"}', '{}', 1, now(), now()
      FROM generate_series(1, 100000) AS i
      """,
      [run.id]
    )

    owner = self()

    Gust.RuntimeAdapterMock
    |> expect(:setup, fn dag_def, _ -> dag_def end)
    |> expect(:teardown, fn _, _ -> :ok end)

    Gust.DAGTaskRunnerSupervisorMock
    |> expect(:start_child, fn task, _, coordinator, _ ->
      task = TaskExecution.update_status!(task, :running)
      send(owner, {:started, coordinator, task})
      {:ok, self()}
    end)

    options = %{upstream: MapSet.new(), wait_for: nil, map_over: nil, store_result: true}

    defn = %Definition{
      name: dag.name,
      adapter: :elixir,
      stages: [["profile", "remaining"]],
      tasks: %{"profile" => options, "remaining" => options}
    }

    runner = start_supervised!({DAGWorker, %{run: run, dag_def: defn}})
    ref = Process.monitor(runner)
    assert_receive {:started, ^runner, %{name: "remaining"} = task}, 30_000
    send(runner, {:task_result, %{"outcome" => "published"}, task.id, :ok})
    assert_receive {:DOWN, ^ref, :process, ^runner, :normal}, 30_000
    assert :succeeded = Flows.get_run!(run.id).status

    assert %{rows: [[100_000]]} =
             Repo.query!(
               "SELECT count(*) FROM gust_tasks WHERE run_id=$1 AND name='profile' AND status='succeeded' AND result->>'outcome'='published'",
               [run.id]
             )
  end
end
