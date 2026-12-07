defmodule Gust.Run.Claim.Renewal do
  @moduledoc false

  alias Gust.Run.Claim

  def start_link(%{claim_token: nil}, _owner), do: :ok

  def start_link(%{id: id, claim_token: token}, owner) do
    delay = Application.get_env(:gust, :reclaim_run_delay, 5_000)

    # Stage reconstruction can occupy the coordinator past its lease deadline.
    spawn_link(fn -> renew(owner, Process.monitor(owner), id, token, delay) end)
    :ok
  end

  defp renew(owner, ref, id, token, delay) do
    receive do
      {:DOWN, ^ref, :process, ^owner, _reason} -> :ok
    after
      delay ->
        case renew_claim(id, token) do
          nil ->
            send(owner, :gust_claim_lost)

          :retry ->
            renew(owner, ref, id, token, delay)

          run ->
            send(owner, {:claim_renewed, run.claim_expires_at})
            renew(owner, ref, id, token, delay)
        end
    end
  end

  defp renew_claim(id, token) do
    Claim.renew_run(id, token)
  rescue
    DBConnection.ConnectionError -> :retry
  end
end
