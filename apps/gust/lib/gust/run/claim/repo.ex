defmodule Gust.Run.Claim.Repo do
  @behaviour Gust.Run.Claim

  import Ecto.Query

  alias Gust.Flows.Run
  alias Gust.Repo

  defmacrop database_now do
    quote do: fragment("clock_timestamp() AT TIME ZONE 'UTC'")
  end

  defmacrop after_seconds(seconds) do
    quote do: fragment("? + ?::integer * interval '1 second'", database_now(), unquote(seconds))
  end

  @impl true
  def renew_run(run_id, token), do: renew_run(run_id, token, [])

  @impl true
  def renew_run(run_id, token, opts) do
    lease_seconds = lease_seconds()
    deadline = local_deadline(lease_seconds)

    query =
      from r in lock_active_claim(run_id, token),
        update: [set: [claim_expires_at: after_seconds(^lease_seconds)]],
        select: r

    case Repo.update_all(query, [], opts) do
      {1, [run]} -> %{run | claim_deadline_ms: deadline}
      {0, []} -> nil
    end
  end

  @impl true
  def defer_start(run), do: defer_start(run, 5)

  @impl true
  def defer_start(%Run{id: id, claim_token: token}, delay_seconds) do
    from(r in Run,
      where: r.id == ^id and r.claim_token == ^token and r.status == :starting,
      update: [set: [claim_expires_at: after_seconds(^delay_seconds)]]
    )
    |> Repo.update_all([])

    :ok
  end

  @doc false
  def lock_active_claim(id, token) do
    locked =
      from run in Run,
        where: run.id == ^id and run.claim_token == ^token,
        where: run.status in [:starting, :running],
        select: %{id: run.id, claim_expires_at: run.claim_expires_at},
        lock: "FOR UPDATE"

    # A lock wait can outlast the lease without changing the row. Check expiry
    # after acquiring the lock, rather than as part of the lock's row filter.
    from(run in Run,
      join: claim in "gust_locked_claim",
      on: claim.id == run.id,
      where: claim.claim_expires_at > database_now()
    )
    |> with_cte("gust_locked_claim", as: ^locked, materialized: true)
  end

  def active_lease?(id) do
    from(r in Run,
      where: r.id == ^id and r.status in [:starting, :running],
      where: r.claim_expires_at > database_now()
    )
    |> Repo.exists?()
  end

  @impl true
  def next_run do
    {:ok, run} =
      Repo.transaction(fn ->
        from(r in Run,
          join: d in assoc(r, :dag),
          where: d.enabled == true,
          where:
            r.status == :enqueued or
              (r.status in [:starting, :running] and
                 r.claim_expires_at <= fragment("statement_timestamp() AT TIME ZONE 'UTC'")),
          order_by: [asc: r.inserted_at, asc: r.id],
          limit: 1,
          lock: "FOR UPDATE SKIP LOCKED",
          select: r.id
        )
        |> Repo.one()
        |> maybe_claim()
      end)

    run
  end

  defp maybe_claim(nil), do: nil

  defp maybe_claim(id) do
    node = to_string(Node.self())
    token = Ecto.UUID.generate()
    lease_seconds = lease_seconds()
    deadline = local_deadline(lease_seconds)

    query =
      from r in Run,
        where: r.id == ^id,
        update: [
          set: [
            status: :starting,
            claimed_by: ^node,
            claim_token: ^token,
            claim_expires_at: after_seconds(^lease_seconds),
            updated_at: fragment("date_trunc('second', ?)", database_now())
          ]
        ],
        select: r

    {1, [run]} = Repo.update_all(query, [])
    %{run | claim_deadline_ms: deadline}
  end

  defp lease_seconds, do: Application.get_env(:gust, :claim_lease_seconds, 15)

  # Time starts before the SQL round trip, so a slow reply cannot extend the
  # client's deadline past the lease issued by PostgreSQL.
  defp local_deadline(lease_seconds),
    do: System.monotonic_time(:millisecond) + :timer.seconds(lease_seconds)
end
