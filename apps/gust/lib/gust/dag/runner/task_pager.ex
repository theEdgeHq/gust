defmodule Gust.DAG.Runner.TaskPager do
  @moduledoc false

  alias Gust.DAG.MappedTasks

  defstruct groups: %{}, task_groups: %{}, queued: MapSet.new()

  def new(stage) do
    pager =
      stage
      |> Enum.filter(fn {_status, task} -> not is_nil(task.map_index) end)
      |> Enum.group_by(fn {_status, task} -> task.name end)
      |> Enum.reduce(%__MODULE__{}, &add_group/2)

    {pager, Enum.reject(stage, fn {_status, task} -> queued?(pager, task.id) end)}
  end

  def queued?(%__MODULE__{queued: queued}, task_id), do: MapSet.member?(queued, task_id)

  def drop(%__MODULE__{queued: queued} = pager, task_id) do
    %{pager | queued: MapSet.delete(queued, task_id)}
  end

  def admit(%__MODULE__{} = pager, %{id: task_id, name: name}) do
    case pager.groups[name] do
      nil -> {:start, pager}
      group -> admit_to_group(pager, name, group, task_id)
    end
  end

  def settle(%__MODULE__{} = pager, task_id) do
    name = pager.task_groups[task_id]
    group = pager.groups[name]

    if group && MapSet.member?(group.active, task_id) do
      release(pager, name, %{group | active: MapSet.delete(group.active, task_id)})
    else
      {pager, []}
    end
  end

  def resize(%__MODULE__{} = pager, name, size) when is_integer(size) do
    case Map.fetch(pager.groups, name) do
      {:ok, group} ->
        size = max(size, 1)
        {pager, task_ids} = release(pager, name, %{group | size: size})
        {:ok, pager, %{previous_size: group.size, size: size, task_ids: task_ids}}

      :error ->
        {:error, :task_group_not_found}
    end
  end

  defp admit_to_group(pager, name, group, task_id) do
    pager = put_in(pager.task_groups[task_id], name)

    if MapSet.size(group.active) < group.size do
      active = MapSet.put(group.active, task_id)
      {:start, put_in(pager.groups[name], %{group | active: active})}
    else
      pending = [task_id | List.delete(group.pending, task_id)]
      pager = put_in(pager.groups[name], %{group | pending: pending})
      {:queued, %{pager | queued: MapSet.put(pager.queued, task_id)}}
    end
  end

  defp add_group({name, entries}, pager) do
    case MappedTasks.page_size(length(entries)) do
      nil -> pager
      size -> put_group(pager, name, startable_ids(entries), size)
    end
  end

  defp startable_ids(entries) do
    entries
    |> Enum.sort_by(fn {_status, task} -> task.map_index end)
    |> Enum.flat_map(fn
      {:ok, task} -> [task.id]
      _entry -> []
    end)
  end

  defp put_group(pager, name, ids, size) do
    {active, pending} = Enum.split(ids, size)

    %{
      pager
      | groups:
          Map.put(pager.groups, name, %{
            active: MapSet.new(active),
            pending: pending,
            size: size,
            scheduling: MappedTasks.scheduling()
          }),
        task_groups: Enum.reduce(ids, pager.task_groups, &Map.put(&2, &1, name)),
        queued: Enum.into(pending, pager.queued)
    }
  end

  defp release(pager, name, group) do
    active_count = MapSet.size(group.active)
    available = max(group.size - active_count, 0)

    capacity =
      if group.scheduling == :rolling or active_count == 0, do: available, else: 0

    {started, pending, queued} = take_queued(group.pending, pager.queued, capacity, [])
    group = %{group | active: Enum.into(started, group.active), pending: pending}

    {%{pager | groups: Map.put(pager.groups, name, group), queued: queued}, started}
  end

  defp take_queued(pending, queued, capacity, started) when capacity <= 0,
    do: {Enum.reverse(started), pending, queued}

  defp take_queued([], queued, _capacity, started), do: {Enum.reverse(started), [], queued}

  defp take_queued([id | pending], queued, capacity, started) do
    if MapSet.member?(queued, id) do
      take_queued(pending, MapSet.delete(queued, id), capacity - 1, [id | started])
    else
      take_queued(pending, queued, capacity, started)
    end
  end
end
