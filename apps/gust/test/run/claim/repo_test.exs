defmodule Run.Claim.RepoTest do
  alias Gust.Flows
  use Gust.DataCase
  import Gust.FlowsFixtures

  alias Gust.Run.Claim.Repo, as: Claim

  setup do
    node = to_string(Node.self())
    now = DateTime.utc_now()
    lease_seconds = 15
    expire_at = DateTime.add(now, lease_seconds)
    later_expiration = DateTime.add(now, lease_seconds + 10)

    dag = dag_fixture(%{name: "hungry_for_claim"})
    _created_run = run_fixture(%{dag_id: dag.id, status: :created})
    _failed_run = run_fixture(%{dag_id: dag.id, status: :failed})
    _succeeded_run = run_fixture(%{dag_id: dag.id, status: :succeeded})

    %{expire_at: expire_at, node: node, later_expiration: later_expiration, dag: dag}
  end

  describe "renew_run/2" do
    test "claim token is not found" do
      dag = dag_fixture(%{name: "hungry_for_renew"})
      run = run_fixture(%{dag_id: dag.id, status: :running, claim_token: Ecto.UUID.generate()})

      assert is_nil(Claim.renew_run(run.id, Ecto.UUID.generate()))
    end

    test "claim token is found" do
      dag = dag_fixture(%{name: "hungry_for_renew"})

      run =
        run_fixture(%{
          dag_id: dag.id,
          status: :running,
          claim_token: Ecto.UUID.generate(),
          claim_expires_at: DateTime.add(DateTime.utc_now(), 5)
        })

      run_id = run.id

      now = DateTime.utc_now()
      lease_seconds = 15

      assert %Flows.Run{id: ^run_id, claim_expires_at: new_expiration_date} =
               Claim.renew_run(run.id, run.claim_token)

      assert DateTime.diff(now, new_expiration_date) in [-(lease_seconds + 1), -lease_seconds]
    end
  end

  test "an expired token cannot renew or defer its replacement", %{dag: dag} do
    run =
      run_fixture(%{
        dag_id: dag.id,
        status: :starting,
        claim_token: Ecto.UUID.generate(),
        claim_expires_at: DateTime.add(DateTime.utc_now(), -1)
      })

    assert is_nil(Claim.renew_run(run.id, run.claim_token))
    replacement = Claim.next_run()
    assert replacement.id == run.id
    refute replacement.claim_token == run.claim_token
    assert :ok = Claim.defer_start(run, 5)
    assert Flows.get_run!(run.id).claim_expires_at == replacement.claim_expires_at

    assert :ok = Claim.defer_start(replacement, 5)
    deferred = Flows.get_run!(run.id)
    assert deferred.status == :starting
    assert deferred.claim_token == replacement.claim_token
    assert DateTime.compare(deferred.claim_expires_at, replacement.claim_expires_at) == :lt
  end

  test "claim, renewal and defer all use the database clock across session time zones", %{
    dag: dag
  } do
    Repo.query!("SET LOCAL TIME ZONE 'Pacific/Auckland'")
    run = run_fixture(%{dag_id: dag.id, status: :enqueued})

    before = database_time()
    claimed = Claim.next_run()
    assert claimed.id == run.id
    assert DateTime.diff(claimed.claim_expires_at, before, :second) in 14..16

    renewed = Claim.renew_run(run.id, claimed.claim_token)
    assert DateTime.diff(renewed.claim_expires_at, database_time(), :second) in 14..15

    assert :ok = Claim.defer_start(renewed, 30)

    assert DateTime.diff(Flows.get_run!(run.id).claim_expires_at, database_time(), :second) in 29..30

    assert is_nil(Claim.next_run())
  end

  test "expired claims cannot write even before another worker takes over", %{dag: dag} do
    run =
      run_fixture(%{
        dag_id: dag.id,
        status: :running,
        claim_token: Ecto.UUID.generate(),
        claim_expires_at: DateTime.add(DateTime.utc_now(), -1)
      })

    assert {:error, :stale_claim} = Flows.update_claimed_run_status(run, :succeeded)

    assert {:error, :stale_claim} =
             Flows.with_run_claim(run.id, run.claim_token, fn -> flunk("stale write") end)

    refute Flows.current_run_claim?(run.id, run.claim_token)
  end

  describe "next_run/0" do
    test "claim enqueued run", %{
      node: node,
      later_expiration: later_expiration,
      dag: dag,
      expire_at: expire_at
    } do
      _running_and_claimed =
        run_fixture(%{dag_id: dag.id, status: :running, claim_expires_at: later_expiration})

      run = run_fixture(%{dag_id: dag.id, status: :enqueued})
      _second_run = run_fixture(%{dag_id: dag.id, status: :enqueued})

      run_id = run.id

      assert %Flows.Run{
               id: ^run_id,
               status: :starting,
               claim_token: token,
               claimed_by: ^node,
               claim_expires_at: expiration_date
             } = Claim.next_run()

      refute is_nil(token)
      assert DateTime.diff(expiration_date, expire_at) == 0
    end

    test "claim expired running", %{
      node: node,
      dag: dag,
      expire_at: expire_at
    } do
      now = DateTime.utc_now()
      expired = DateTime.add(now, -10)

      running_and_expired =
        run_fixture(%{dag_id: dag.id, status: :running, claim_expires_at: expired})

      run_id = running_and_expired.id

      assert %Flows.Run{
               id: ^run_id,
               status: :starting,
               claim_token: token,
               claimed_by: ^node,
               claim_expires_at: expiration_date
             } = Claim.next_run()

      refute is_nil(token)
      assert DateTime.diff(expiration_date, expire_at) == 0
    end

    test "does not claim enqueued runs for disabled dags", %{
      node: node,
      dag: dag
    } do
      disabled_dag = dag_fixture(%{name: "disabled_for_claim", enabled: false})
      _disabled_run = run_fixture(%{dag_id: disabled_dag.id, status: :enqueued})
      enabled_run = run_fixture(%{dag_id: dag.id, status: :enqueued})
      enabled_run_id = enabled_run.id

      assert %Flows.Run{
               id: ^enabled_run_id,
               status: :starting,
               claimed_by: ^node
             } = Claim.next_run()
    end

    test "does not reclaim expired running runs for disabled dags", %{dag: dag} do
      now = DateTime.utc_now()
      expired = DateTime.add(now, -10)

      disabled_dag = dag_fixture(%{name: "disabled_expired_running", enabled: false})

      _disabled_run =
        run_fixture(%{
          dag_id: disabled_dag.id,
          status: :running,
          claim_expires_at: expired
        })

      enabled_run = run_fixture(%{dag_id: dag.id, status: :enqueued})
      enabled_run_id = enabled_run.id

      assert %Flows.Run{id: ^enabled_run_id} = Claim.next_run()
    end

    test "reclaims a starting run after its lease expires", %{dag: dag} do
      expired = DateTime.add(DateTime.utc_now(), -10)

      run =
        run_fixture(%{
          dag_id: dag.id,
          status: :starting,
          claim_expires_at: expired
        })

      assert %Flows.Run{id: run_id, status: :starting, claim_token: token} = Claim.next_run()
      assert run_id == run.id
      refute is_nil(token)
    end

    test "nothing to claim" do
      assert is_nil(Claim.next_run())
    end
  end

  defp database_time do
    %{rows: [[time]]} = Repo.query!("SELECT clock_timestamp() AT TIME ZONE 'UTC'")
    DateTime.from_naive!(time, "Etc/UTC")
  end
end
