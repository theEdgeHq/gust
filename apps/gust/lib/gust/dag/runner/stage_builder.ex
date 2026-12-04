defmodule Gust.DAG.Runner.StageBuilder do
  @moduledoc false

  alias Gust.DAG.StageCoordinator, as: Coord
  alias Gust.DAG.TaskExpander
  alias Gust.Flows

  def build(stage_names, run_id, dag_def, claim_token \\ nil) do
    {:ok, tasks} =
      Flows.with_run_claim!(run_id, claim_token, fn ->
        Flows.reconcile_run_tasks(stage_names, run_id)
      end)

    tasks
    |> Enum.flat_map(fn {:ok, task} -> build_task(task, dag_def, claim_token) end)
    |> update_existing_mappings(run_id, claim_token)
  end

  def task_ids(stage), do: for({_status, task} <- stage, do: task.id)

  defp build_task(task, dag_def, claim_token) do
    case Coord.process_task(task, dag_def.tasks) do
      {:expand_task, []} ->
        [{:skipped, task}]

      {:expand_task, params_list} ->
        expand_task(%{task | mapping_claim_token: claim_token}, params_list)

      {:expand_task_error, error} ->
        [{{:non_recoverable_error, error}, task}]

      {:already_expanded, params} ->
        [{:update_mapping, task, params}]

      status ->
        [{status, task}]
    end
  end

  defp update_existing_mappings(entries, run_id, claim_token) do
    if Enum.any?(entries, &match?({:update_mapping, _, _}, &1)) do
      Flows.with_run_claim!(run_id, claim_token, fn ->
        Enum.map(entries, fn
          {:update_mapping, task, params} ->
            {:ok, task} = Flows.update_task_mapping(task, task.map_index, params)
            {:ok, task}

          entry ->
            entry
        end)
      end)
    else
      entries
    end
  end

  defp expand_task(%{run_id: run_id} = task, params_list) do
    params_list
    |> TaskExpander.expand_over(task, run_id, fn task_name, index ->
      {:ok, task} = reconcile_mapped_task(task_name, run_id, index)
      task
    end)
    |> Enum.map(fn {status, {task, _params}} -> {status, task} end)
  end

  defp reconcile_mapped_task(name, run_id, map_index) do
    case Flows.get_task_by_name(name, run_id, map_index) do
      nil ->
        Flows.create_task(%{run_id: run_id, name: name, map_index: map_index})

      %Flows.Task{status: :running} = task ->
        Flows.update_task_status(task, :created)

      %Flows.Task{} = task ->
        {:ok, task}
    end
  end
end
