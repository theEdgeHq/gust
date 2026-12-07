defmodule Gust.Run.Claimer do
  @moduledoc """
  Claims runnable DAG runs and starts their execution.

  Dispatch transports notify this process when work may be available. The
  claimer then drains a bounded batch from the durable run queue.
  """

  use GenServer
  require Logger
  alias Gust.DAG.Definition
  alias Gust.DAG.Loader
  alias Gust.DAG.RunnerSupervisor
  alias Gust.Flows
  alias Gust.PubSub
  alias Gust.Run.Claim
  alias Gust.Run.Dispatcher

  def start_link(args) do
    GenServer.start_link(__MODULE__, args, name: __MODULE__)
  end

  @impl true
  def init(_init_arg) do
    :ok = Dispatcher.setup()
    send(self(), :claim_runs)
    {:ok, %{}}
  end

  @impl true
  def handle_info(:claim_runs, state) do
    batch_size = batch_size()
    {claimed, state} = claim_runs(batch_size, state)

    if claimed == batch_size do
      send(self(), :claim_runs)
    end

    {:noreply, state}
  end

  defp claim_runs(batch_size, backoffs) do
    Logger.info("Claiming runs at #{Node.self()}")

    now = System.monotonic_time(:second)
    backoffs = Map.reject(backoffs, fn {_id, {_delay, retain_until}} -> retain_until <= now end)

    {claimed, backoffs} =
      Enum.reduce_while(1..batch_size, {0, backoffs}, fn _, {count, backoffs} ->
        case Claim.next_run() do
          nil -> {:halt, {count, backoffs}}
          run -> {:cont, {count + 1, maybe_start(run, backoffs)}}
        end
      end)

    Logger.warning("Runs claimed: #{claimed}")
    Logger.warning("Node list: #{inspect(Node.list())}")

    PubSub.broadcast_runs_claimed(Node.self())
    {claimed, backoffs}
  end

  defp batch_size, do: Application.get_env(:gust, :claim_runs_batch_size, 50)

  defp maybe_start(run, backoffs) do
    with {:ok, dag_def} <- Loader.get_definition(run.dag_id),
         true <- Definition.empty_errors?(dag_def) do
      case RunnerSupervisor.start_child(run, dag_def) do
        {:ok, _pid} ->
          Map.delete(backoffs, run.id)

        {:error, reason} ->
          defer_start(run, reason, backoffs)
      end
    else
      false ->
        dag = Flows.get_dag!(run.dag_id)
        Logger.error("Not starting DAG: #{dag.name} because contains errors")
        Map.delete(backoffs, run.id)
    end
  end

  defp defer_start(run, reason, backoffs) do
    {previous, _retain_until} = Map.get(backoffs, run.id, {0, 0})
    delay = previous |> Kernel.*(2) |> max(5) |> min(60)

    Logger.warning("Could not start Gust run, retrying in #{delay}s",
      gust_run_id: run.id,
      reason: inspect(reason)
    )

    :ok = Claim.defer_start(run, delay)
    # The notification dispatcher has no poll to pick up a deferred run.
    Process.send_after(self(), :claim_runs, :timer.seconds(delay))
    Map.put(backoffs, run.id, {delay, System.monotonic_time(:second) + 2 * delay + 5})
  end
end
