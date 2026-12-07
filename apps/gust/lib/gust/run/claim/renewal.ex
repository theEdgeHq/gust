defmodule Gust.Run.Claim.Renewal do
  @moduledoc false

  require Logger

  alias Gust.Run.Claim

  def start_link(%{claim_token: nil}, _owner), do: :ok

  def start_link(run, owner) do
    delay = Application.get_env(:gust, :reclaim_run_delay, 5_000)

    spawn_link(fn ->
      ref = Process.monitor(owner)
      wait = if run.claim_expires_at && !run.claim_deadline_ms, do: 0, else: delay
      renew(owner, ref, run, deadline(run), delay, wait)
    end)

    :ok
  end

  defp renew(owner, ref, run, deadline, delay, wait, last_failure \\ nil) do
    receive do
      {:DOWN, ^ref, :process, ^owner, _reason} -> :ok
    after
      max(0, min(wait, deadline - now())) ->
        renew_before_deadline(owner, ref, run, deadline, delay, last_failure)
    end
  end

  defp renew_before_deadline(owner, ref, run, deadline, delay, last_failure) do
    remaining = deadline - now()

    if remaining <= 0 do
      if last_failure do
        Logger.warning("Gust run #{run.id} claim expired after renewal failed: #{last_failure}",
          gust_run_id: run.id
        )
      end

      send(owner, :gust_claim_lost)
    else
      case renew_claim(run, deadline) do
        nil ->
          send(owner, :gust_claim_lost)

        {:retry, failure} ->
          renew(owner, ref, run, deadline, delay, delay, failure)

        renewed ->
          if deadline <= now() do
            send(owner, :gust_claim_lost)
          else
            send(owner, {:claim_renewed, renewed.claim_expires_at})
            renew(owner, ref, renewed, deadline(renewed), delay, delay)
          end
      end
    end
  end

  defp renew_claim(run, deadline) do
    Claim.renew_run(run.id, run.claim_token, deadline: deadline)
  rescue
    error in [DBConnection.ConnectionError, Postgrex.Error] ->
      Logger.debug("Could not renew Gust run claim",
        gust_run_id: run.id,
        error: inspect(error.__struct__)
      )

      {:retry, failure_reason(error)}
  end

  # Driver messages can contain SQL and database details. Use coded reasons.
  defp failure_reason(%Postgrex.Error{postgres: %{code: code}})
       when is_atom(code) and not is_nil(code),
       do: "PostgreSQL error (#{code})"

  defp failure_reason(%Postgrex.Error{}), do: "PostgreSQL error"

  defp failure_reason(%DBConnection.ConnectionError{reason: :queue_timeout}),
    do: "database connection pool checkout timed out"

  defp failure_reason(%DBConnection.ConnectionError{}), do: "database connection error"

  defp deadline(%{claim_deadline_ms: deadline}) when is_integer(deadline), do: deadline

  defp deadline(_run) do
    now() + :timer.seconds(Application.get_env(:gust, :claim_lease_seconds, 15))
  end

  defp now, do: System.monotonic_time(:millisecond)
end
