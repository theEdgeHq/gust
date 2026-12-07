defmodule Gust.Run.Claim do
  @moduledoc """
  Behavior + facade for claiming/renewing run leases.

  Configure the implementation with:

      config :gust, Gust.Run.Claim, Gust.Run.Claim.Repo
  """

  @type run_id :: term()
  @type token :: Ecto.UUID.t()
  @type run :: Gust.Flows.Run.t()

  @type next_run_result ::
          nil
          | %{run: run(), token: token(), claimed_by: String.t(), claim_expires_at: DateTime.t()}

  @callback renew_run(run_id(), token()) :: run() | nil
  @callback next_run() :: next_run_result()
  @callback renew_run(run_id(), token(), keyword()) :: run() | nil
  @callback defer_start(run()) :: :ok
  @callback defer_start(run(), pos_integer()) :: :ok
  @optional_callbacks renew_run: 3, defer_start: 1, defer_start: 2

  def renew_run(run_id, token), do: impl().renew_run(run_id, token)
  def next_run, do: impl().next_run()

  def renew_run(run_id, token, opts) do
    implementation = impl()

    if optional?(implementation, :renew_run, 3),
      do: implementation.renew_run(run_id, token, opts),
      else: implementation.renew_run(run_id, token)
  end

  def defer_start(run, delay \\ 5) do
    implementation = impl()

    cond do
      optional?(implementation, :defer_start, 2) -> implementation.defer_start(run, delay)
      optional?(implementation, :defer_start, 1) -> implementation.defer_start(run)
      true -> :ok
    end
  end

  defp optional?(implementation, name, arity) do
    Code.ensure_loaded?(implementation) and function_exported?(implementation, name, arity)
  end

  defp impl do
    Application.get_env(:gust, :run_claim, Gust.Run.Claim.Repo)
  end
end
