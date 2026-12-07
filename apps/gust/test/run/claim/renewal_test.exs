defmodule Gust.Run.Claim.RenewalTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Gust.ApplicationEnvHelpers
  import Mox

  alias Gust.Flows.Run
  alias Gust.Run.Claim.Renewal
  alias Gust.RunClaimMock

  setup :set_mox_from_context
  setup :verify_on_exit!

  setup do
    replace_env(:reclaim_run_delay, 10)

    run = %Run{
      id: 1,
      claim_token: Ecto.UUID.generate(),
      claim_deadline_ms: System.monotonic_time(:millisecond) + 1_000
    }

    %{run: run}
  end

  test "retries connection and PostgreSQL failures within the same deadline", %{run: run} do
    id = run.id
    token = run.claim_token
    deadline = run.claim_deadline_ms
    expires_at = DateTime.utc_now()

    RunClaimMock
    |> expect(:renew_run, fn ^id, ^token, [deadline: ^deadline] ->
      raise DBConnection.ConnectionError, message: "pool timeout"
    end)
    |> expect(:renew_run, fn ^id, ^token, [deadline: ^deadline] ->
      raise Postgrex.Error, message: "database is recovering"
    end)
    |> expect(:renew_run, fn ^id, ^token, [deadline: ^deadline] ->
      %{run | claim_expires_at: expires_at, claim_deadline_ms: deadline + 1_000}
    end)
    |> stub(:renew_run, fn _, _, _ -> nil end)

    log =
      capture_log([level: :warning], fn ->
        assert :ok = Renewal.start_link(run, self())
        assert_receive {:claim_renewed, ^expires_at}, 1_000
        assert_receive :gust_claim_lost, 1_000
      end)

    refute log =~ "claim expired after renewal failed"
  end

  test "logs one sanitized warning when database errors exhaust the lease", %{run: run} do
    RunClaimMock
    |> expect(:renew_run, fn _, _, [deadline: _] ->
      raise DBConnection.ConnectionError, reason: :queue_timeout, message: "pool timeout"
    end)
    |> stub(:renew_run, fn _, _, [deadline: _] ->
      raise Postgrex.Error,
        postgres: %{code: "42501", message: "private database details"}
    end)

    log =
      capture_log([level: :warning], fn ->
        deadline = System.monotonic_time(:millisecond) + 200
        assert :ok = Renewal.start_link(%{run | claim_deadline_ms: deadline}, self())
        assert_receive :gust_claim_lost, 1_000
        assert System.monotonic_time(:millisecond) >= deadline
      end)

    warning = "Gust run #{run.id} claim expired after renewal failed"
    assert length(:binary.matches(log, warning)) == 1
    assert log =~ "PostgreSQL error (insufficient_privilege)"
    refute log =~ "private database details"
  end

  test "reports a superseded claim without retrying it", %{run: run} do
    RunClaimMock
    |> expect(:renew_run, fn _, _, _ -> nil end)

    assert :ok = Renewal.start_link(run, self())
    assert_receive :gust_claim_lost, 1_000
  end
end
