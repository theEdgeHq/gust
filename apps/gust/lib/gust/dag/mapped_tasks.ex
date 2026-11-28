defmodule Gust.DAG.MappedTasks do
  @moduledoc false

  require Logger

  def validate!(config \\ config()) do
    config = Keyword.validate!(config, [:max_parallel, scheduling: :paged])
    max_parallel = config[:max_parallel]

    unless config[:scheduling] in [:paged, :rolling] do
      raise ArgumentError, ":scheduling must be :paged or :rolling"
    end

    cond do
      is_nil(max_parallel) ->
        Logger.warning(
          "No :max_parallel configured: mapped tasks will run every instance at once. " <>
            "Limit them with `config :gust, :mapped_tasks, max_parallel: 20`."
        )

      is_integer(max_parallel) and max_parallel > 0 ->
        :ok

      true ->
        raise ArgumentError, ":max_parallel must be a positive integer"
    end
  end

  @spec page_size(non_neg_integer(), keyword()) :: pos_integer() | nil
  def page_size(count, config \\ config()) do
    max_parallel = config[:max_parallel]

    if max_parallel && count > max_parallel, do: max_parallel
  end

  def scheduling, do: Keyword.get(config(), :scheduling, :paged)

  defp config, do: Application.get_env(:gust, :mapped_tasks, [])
end
