defmodule Gust.Run.Claim.Repo do
  @behaviour Gust.Run.Claim

  alias Gust.Repo
  import Ecto.Query, warn: false
  alias Gust.Flows.Run

  @impl true
  def renew_run(run_id, token) do
    lease_seconds = lease_seconds()

    query =
      from r in Gust.Flows.Run,
        where: r.id == ^run_id and r.claim_token == ^token,
        where: r.status in [:starting, :running],
        where: r.claim_expires_at > fragment("clock_timestamp() AT TIME ZONE 'UTC'"),
        update: [
          set: [
            claim_expires_at:
              fragment(
                "(clock_timestamp() AT TIME ZONE 'UTC') + ?::integer * interval '1 second'",
                ^lease_seconds
              )
          ]
        ],
        select: r

    case Gust.Repo.update_all(query, [], returning: true) do
      {1, [run]} -> run
      {0, []} -> nil
    end
  end

  @impl true
  def defer_start(%Run{id: id, claim_token: token}) do
    retry_at = DateTime.add(DateTime.utc_now(), 5)

    from(r in Run,
      where: r.id == ^id and r.claim_token == ^token and r.status == :starting,
      where: r.claim_expires_at > ^retry_at
    )
    |> Repo.update_all(set: [claim_expires_at: retry_at])

    :ok
  end

  @impl true
  def next_run do
    node = to_string(Node.self())
    token = Ecto.UUID.generate()
    now = DateTime.utc_now()
    expires_at = expire_date(now)

    {:ok, run} =
      Repo.transaction(fn ->
        from(r in Run,
          join: d in assoc(r, :dag),
          where: d.enabled == true,
          where:
            r.status == :enqueued or
              (r.status in [:starting, :running] and r.claim_expires_at < ^now),
          order_by: [asc: r.inserted_at, asc: r.id],
          limit: 1,
          lock: "FOR UPDATE SKIP LOCKED"
        )
        |> Repo.one()
        |> maybe_update_claim(node, expires_at, token)
      end)

    run
  end

  defp maybe_update_claim(nil, _node, _expires_at, _token), do: nil

  defp maybe_update_claim(run, node, expires_at, token) do
    run
    |> Ecto.Changeset.change(
      status: :starting,
      claimed_by: node,
      claim_expires_at: expires_at,
      claim_token: token
    )
    |> Repo.update!()
  end

  defp lease_seconds, do: Application.get_env(:gust, :claim_lease_seconds, 15)

  defp expire_date(now) do
    DateTime.add(now, lease_seconds())
  end
end
