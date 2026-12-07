defmodule Gust.DAG.Runner.DAGWorker do
  @moduledoc false
  use GenServer

  require Logger

  alias Gust.DAG.{Adapter, Definition, TaskStatus}
  alias Gust.DAG.Runner.{StageBuilder, TaskExecution, TaskPager}
  alias Gust.DAG.StageCoordinator, as: Coord
  alias Gust.Flows
  alias Gust.PubSub
  alias Gust.Run.Claim

  alias __MODULE__, as: State

  defstruct run: nil,
            dag_def: %Definition{},
            stages: [],
            current_task_ids: MapSet.new(),
            coord: nil,
            pager: %TaskPager{},
            reclaim_run_delay: nil,
            runtime_id: nil

  @status_map %{
    ok: :succeeded,
    upstream_failed: :failed,
    skipped: :succeeded,
    error: :failed,
    non_recoverable_error: :failed,
    cancelled: :failed
  }

  def child_spec(args) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [args]},
      restart: :temporary,
      type: :worker
    }
  end

  def start_link(args) do
    GenServer.start_link(__MODULE__, struct!(State, args),
      name: via_tuple("dag_run_#{args[:run].id}")
    )
  end

  @impl true
  def init(%State{dag_def: dag_def, run: run} = state) do
    runtime_id = random_udid()

    dag_def =
      dag_def
      |> runtime_adapter()
      |> then(& &1.setup(dag_def, runtime_id))

    delay = Application.get_env(:gust, :reclaim_run_delay, 5_000)
    token = run.claim_token

    state = %{
      state
      | dag_def: dag_def,
        reclaim_run_delay: delay,
        runtime_id: runtime_id
    }

    Process.send_after(self(), {:renew_claim, token}, delay)
    {:ok, state, {:continue, :init_stage}}
  end

  @impl true
  def handle_continue(
        :init_stage,
        %State{run: run, dag_def: %Definition{stages: [stage | next_stages]}} = state
      ) do
    started = update_run_status!(run, :running)
    PubSub.broadcast_run_started(started.dag_id, started.id)
    PubSub.broadcast_run_status(started.id, started.status)
    {:noreply, transition_to_stage(state, stage, next_stages)}
  catch
    :gust_claim_lost -> stop_run(state)
  end

  def handle_continue({:start_released_tasks, task_ids}, state) do
    {:noreply, start_released_tasks(state, task_ids)}
  end

  @impl true
  def handle_call(message, from, state) do
    handle_run_call(message, from, state)
  catch
    :gust_claim_lost ->
      teardown(state.dag_def, state.runtime_id)
      {:stop, :normal, {:error, :stale_claim}, state}
  end

  defp handle_run_call({:restart_task_group, _task_name}, _from, %State{} = state) do
    {:reply, {:error, :cannot_restart_task_group_on_active_run}, state}
  end

  defp handle_run_call({:resize_mapped_task_group, name, size}, _from, state) do
    # Only the current claim owner may change which tasks the pager releases.
    case with_claim!(state.run, fn -> TaskPager.resize(state.pager, name, size) end) do
      {:ok, pager, %{previous_size: previous_size, size: size, task_ids: task_ids}} ->
        released = length(task_ids)

        Logger.info(
          "Resized Gust run #{state.run.id} mapped group #{inspect(name)} from #{previous_size} to #{size} (#{released} tasks released)",
          gust_run_id: state.run.id,
          task_group: name,
          previous_size: previous_size,
          size: size,
          released_tasks: released
        )

        {:reply, {:ok, released}, %{state | pager: pager},
         {:continue, {:start_released_tasks, task_ids}}}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  defp handle_run_call({:restart_mapped_task, task_id}, _from, %State{} = state) do
    with %Flows.Task{} = task <- Flows.get_task(task_id),
         :ok <- validate_mapped_task_restart(state, task),
         {:ok, coord} <- Coord.restart_task(state.coord, task.id),
         {:ok, task} <- with_claim!(state.run, fn -> Flows.prepare_task_restart(task) end) do
      state.pager
      |> TaskPager.admit(task)
      |> restart_admitted_task(task, coord, state)
    else
      nil ->
        {:reply, {:error, :task_not_found}, state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  defp handle_run_call({:cancel_task, task_id}, _from, %State{} = state) do
    with %Flows.Task{} = task <- Flows.get_task(task_id),
         :ok <- validate_cancel(state, task),
         {:ok, state} <- cancel_task(task, state) do
      send(self(), {:task_result, nil, task.id, :cancelled})
      {:reply, {:ok, task}, state}
    else
      nil ->
        {:reply, {:error, :task_not_found}, state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  defp handle_run_call(:stop, _from, %State{} = state) do
    case stop_active_tasks(state) do
      :ok ->
        teardown(state.dag_def, state.runtime_id)
        {:stop, :normal, {:ok, state.run}, state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_info(message, state) do
    handle_run_message(message, state)
  catch
    :gust_claim_lost -> stop_run(state)
  end

  defp handle_run_message(
         {:task_result, result, task_id, status},
         %State{coord: coord, dag_def: dag_def} = state
       ) do
    settled =
      with_claim!(state.run, fn ->
        task = TaskExecution.apply_result(dag_def, task_id, status, result)

        case Coord.apply_task_result(coord, task, status) do
          {:reschedule, coord, task, time} ->
            {:reschedule, coord, TaskExecution.schedule_retry(task, time, false), time}

          {action, coord} ->
            {action, coord, TaskExecution.finish(task, status, false), task}
        end
      end)

    case settled do
      {:reschedule, coord, task, time} ->
        TaskExecution.broadcast_status(task)
        ref = Process.send_after(self(), {:retry_task, task.id}, time)
        coord = Coord.update_restart_timer(coord, task, ref)
        {:noreply, %{state | coord: coord}}

      {action, coord, finished_task, task} ->
        TaskExecution.broadcast_status(finished_task)
        TaskExecution.maybe_report_error(task, status, result, dag_def.name)
        state = %{state | coord: coord}

        case action do
          :continue -> {:noreply, start_queued_tasks(state, task.id)}
          :finished -> finish_stage(TaskExecution.aggregate_status(state.current_task_ids), state)
          :waiting -> pause_run(state)
        end
    end
  end

  defp handle_run_message({:retry_task, task_id}, %State{dag_def: dag_def, coord: coord} = state) do
    task = Flows.get_task!(task_id)

    case TaskExecution.start(task, dag_def, self(), state.run.claim_token) do
      {:ok, task} ->
        {:noreply, %{state | coord: Coord.put_running(coord, task.id)}}

      {:error, reason} ->
        send(
          self(),
          {:task_result, TaskExecution.start_error(reason), task.id, :non_recoverable_error}
        )

        {:noreply, %{state | coord: Coord.put_running(coord, task.id)}}
    end
  end

  defp handle_run_message(
         {:renew_claim, token},
         %State{
           run: run,
           reclaim_run_delay: delay,
           dag_def: dag_def,
           runtime_id: runtime_id
         } = state
       ) do
    run = Claim.renew_run(run.id, token)

    if run do
      Process.send_after(self(), {:renew_claim, token}, delay)
      {:noreply, %{state | run: run}}
    else
      teardown(dag_def, runtime_id)
      {:stop, :normal, state}
    end
  end

  defp handle_run_message(:pause_run, state), do: pause_run(state)

  defp start_stage(%State{run: run, dag_def: dag_def} = state, stage_names) do
    stage = StageBuilder.build(stage_names, run.id, dag_def, run.claim_token)
    task_ids = StageBuilder.task_ids(stage)
    {pager, startable_stage} = TaskPager.new(stage)

    state = %{
      state
      | current_task_ids: MapSet.new(task_ids),
        coord: Coord.new(task_ids),
        pager: pager
    }

    process_stage(startable_stage, state)
  end

  defp restart_admitted_task({:queued, pager}, task, coord, state) do
    task = with_claim!(state.run, fn -> TaskExecution.update_status!(task, :created, false) end)
    TaskExecution.broadcast_status(task)

    {:reply, {:ok, task}, %{state | coord: coord, pager: pager}}
  end

  defp restart_admitted_task({:start, pager}, task, coord, state) do
    case TaskExecution.start(task, state.dag_def, self(), state.run.claim_token) do
      {:ok, restarted_task} ->
        {:reply, {:ok, restarted_task}, %{state | coord: coord, pager: pager}}

      {:error, reason} ->
        with_claim!(state.run, fn -> TaskExecution.fail_start(task, reason) end)
        {:reply, {:error, reason}, state}
    end
  end

  defp start_queued_tasks(%State{pager: pager} = state, settled_task_id) do
    {pager, task_ids} = TaskPager.settle(pager, settled_task_id)
    start_released_tasks(%{state | pager: pager}, task_ids)
  end

  defp start_released_tasks(state, task_ids) do
    Enum.reduce(task_ids, state, fn task_id, state ->
      {:continue, state} = process_stage_entry({:ok, Flows.get_task!(task_id)}, state)
      state
    end)
  end

  defp process_stage(stage, state) do
    Enum.reduce_while(stage, state, fn entry, state ->
      case process_stage_entry(entry, state) do
        {:continue, state} -> {:cont, state}
        {:waiting, state} -> {:halt, schedule_pause(state)}
      end
    end)
  end

  defp process_stage_entry({:ok, task}, %State{dag_def: dag_def} = state) do
    case TaskExecution.start(task, dag_def, self(), state.run.claim_token) do
      {:ok, _task} ->
        {:continue, state}

      {:error, reason} ->
        send(
          self(),
          {:task_result, TaskExecution.start_error(reason), task.id, :non_recoverable_error}
        )

        {:continue, state}
    end
  end

  defp process_stage_entry({status, task}, state)
       when status in [:already_processed, :skipped, :upstream_failed] do
    send(self(), {:task_result, nil, task.id, status})
    {:continue, state}
  end

  defp process_stage_entry({{:non_recoverable_error, error}, task}, state) do
    send(self(), {:task_result, error, task.id, :non_recoverable_error})
    {:continue, state}
  end

  defp process_stage_entry({{:wait_for, wait_for}, task}, %State{coord: coord} = state) do
    task =
      with_claim!(state.run, fn ->
        {:ok, task} =
          Flows.update_task_wait_state(task, %{
            waiting_for: to_string(wait_for),
            wait_satisfied_at: nil
          })

        TaskExecution.update_status!(task, :waiting, false)
      end)

    TaskExecution.broadcast_status(task)

    case Coord.put_waiting(coord, task.id) do
      {:continue, coord} -> {:continue, %{state | coord: coord}}
      {:waiting, coord} -> {:waiting, %{state | coord: coord}}
    end
  end

  defp finish_stage(status, %State{stages: []} = state), do: finish_run(status, state)

  defp finish_stage(_status, %State{stages: [stage | next_stages]} = state) do
    {:noreply, transition_to_stage(state, stage, next_stages)}
  end

  defp transition_to_stage(state, stage, next_stages) do
    state
    |> Map.put(:stages, next_stages)
    |> start_stage(stage)
  end

  defp finish_run(status, %State{dag_def: dag_def, run: run, runtime_id: runtime_id} = state) do
    settled = update_run_status!(run, Map.fetch!(@status_map, status))
    PubSub.broadcast_run_status(settled.id, settled.status)

    try do
      if callback_fn_name = dag_def.options[:on_finished_callback] do
        runtime_adapter(dag_def).on_finished_callback(dag_def, callback_fn_name, settled, status)
      end
    after
      teardown(dag_def, runtime_id)
    end

    {:stop, :normal, state}
  end

  defp pause_run(%State{run: run} = state) do
    waiting = update_run_status!(run, :waiting)
    PubSub.broadcast_run_status(waiting.id, waiting.status)
    stop_run(state)
  end

  defp schedule_pause(state) do
    send(self(), :pause_run)
    state
  end

  defp validate_mapped_task_restart(%State{current_task_ids: task_ids}, task) do
    cond do
      is_nil(task.map_index) -> {:error, :task_not_mapped}
      not MapSet.member?(task_ids, task.id) -> {:error, :task_not_on_current_stage}
      not TaskStatus.restartable?(task.status) -> {:error, :task_not_restartable}
      true -> :ok
    end
  end

  defp validate_cancel(%State{current_task_ids: task_ids} = state, task) do
    cond do
      not MapSet.member?(task_ids, task.id) -> {:error, :task_not_on_current_stage}
      TaskPager.queued?(state.pager, task.id) -> :ok
      not TaskStatus.cancellable?(task.status) -> {:error, :task_not_cancellable}
      true -> :ok
    end
  end

  defp cancel_task(%Flows.Task{} = task, %State{pager: pager} = state) do
    if TaskPager.queued?(pager, task.id) do
      {:ok, %{state | pager: TaskPager.drop(pager, task.id)}}
    else
      with :ok <- cancel_execution(task, state), do: {:ok, state}
    end
  end

  defp cancel_execution(%Flows.Task{status: :running} = task, %State{} = state) do
    TaskExecution.cancel(task, state.dag_def)
  end

  defp cancel_execution(%Flows.Task{status: :retrying} = task, %State{coord: coord}) do
    case coord.retrying[task.id] do
      %{restart_timer: ref} ->
        Process.cancel_timer(ref)
        :ok

      nil ->
        {:error, :retry_timer_not_found}
    end
  end

  defp cancel_execution(%Flows.Task{status: :waiting} = task, %State{run: run}) do
    {:ok, _task} =
      with_claim!(run, fn ->
        Flows.update_task_wait_state(task, %{waiting_for: nil, wait_satisfied_at: nil})
      end)

    :ok
  end

  defp stop_active_tasks(%State{} = state) do
    Enum.reduce_while(state.current_task_ids, :ok, fn task_id, :ok ->
      task_id
      |> Flows.get_task()
      |> stop_task(state)
    end)
  end

  defp stop_task(nil, _state), do: {:cont, :ok}

  defp stop_task(%Flows.Task{} = task, state) do
    case maybe_cancel_execution(task, state) do
      :ok -> {:cont, :ok}
      {:error, reason} -> {:halt, {:error, reason}}
    end
  end

  defp maybe_cancel_execution(%Flows.Task{status: status} = task, state) do
    if TaskStatus.cancellable?(status), do: cancel_execution(task, state), else: :ok
  end

  defp update_run_status!(run, status) do
    result =
      if run.claim_token do
        Flows.update_claimed_run_status(run, status)
      else
        Flows.update_run_status(run, status)
      end

    case result do
      {:ok, settled} ->
        settled

      {:error, :stale_claim} ->
        throw(:gust_claim_lost)
    end
  end

  defp with_claim!(%Flows.Run{id: id, claim_token: token}, fun) do
    Flows.with_run_claim!(id, token, fun)
  end

  defp stop_run(state) do
    teardown(state.dag_def, state.runtime_id)
    {:stop, :normal, state}
  end

  defp teardown(dag_def, runtime_id) do
    dag_def
    |> runtime_adapter()
    |> then(& &1.teardown(dag_def, runtime_id))
  end

  defp runtime_adapter(%Definition{adapter: adapter}) do
    Adapter.impl!(adapter, :runtime)
  end

  defp random_udid do
    timestamp = :os.system_time(:microsecond)
    random = :crypto.strong_rand_bytes(4) |> Base.encode16()
    "#{timestamp}-#{random}"
  end

  defp via_tuple(name), do: {:via, Registry, {Gust.Registry, name}}
end
