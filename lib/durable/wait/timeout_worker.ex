defmodule Durable.Wait.TimeoutWorker do
  @moduledoc """
  Background worker that enforces timeouts for pending inputs and events.

  Periodically checks for timed-out waits and either:
  - Resumes the workflow with the timeout_value (if on_timeout: :resume)
  - Fails the workflow (if on_timeout: :fail)
  """

  use GenServer

  alias Durable.Executor
  alias Durable.Repo
  alias Durable.Storage.Schemas.{PendingEvent, PendingInput, WaitGroup, WorkflowExecution}

  import Ecto.Query

  require Logger

  @default_interval 60_000

  # ============================================================================
  # Client API
  # ============================================================================

  @doc """
  Starts the timeout worker.

  ## Options

  - `:config` - The Durable config (required)
  - `:interval` - Check interval in milliseconds (default: 60_000)
  """
  def start_link(opts) do
    config = Keyword.fetch!(opts, :config)
    interval = Keyword.get(opts, :interval, @default_interval)

    GenServer.start_link(
      __MODULE__,
      %{config: config, interval: interval},
      name: worker_name(config.name)
    )
  end

  @doc """
  Returns the process name for a given Durable instance.
  """
  def worker_name(durable_name) do
    Module.concat([durable_name, Wait, TimeoutWorker])
  end

  @doc """
  Manually triggers a timeout check.
  """
  def check_timeouts(durable_name \\ Durable) do
    GenServer.cast(worker_name(durable_name), :check_timeouts)
  end

  # ============================================================================
  # GenServer Callbacks
  # ============================================================================

  @impl true
  def init(state) do
    schedule_check(state.interval)
    {:ok, state}
  end

  @impl true
  def handle_info(:check_timeouts, state) do
    do_check_timeouts(state.config)
    schedule_check(state.interval)
    {:noreply, state}
  end

  @impl true
  def handle_cast(:check_timeouts, state) do
    do_check_timeouts(state.config)
    {:noreply, state}
  end

  # ============================================================================
  # Private Functions
  # ============================================================================

  defp schedule_check(interval) do
    Process.send_after(self(), :check_timeouts, interval)
  end

  defp do_check_timeouts(config) do
    now = DateTime.utc_now()

    process_timed_out_inputs(config, now)
    process_timed_out_events(config, now)
    process_timed_out_wait_groups(config, now)
  end

  defp process_timed_out_inputs(config, now) do
    # Find pending inputs that have timed out
    query =
      from(p in PendingInput,
        where:
          p.status == :pending and
            not is_nil(p.timeout_at) and
            p.timeout_at <= ^now,
        preload: [:workflow]
      )

    timed_out = Repo.all(config, query)

    Enum.each(timed_out, fn pending_input ->
      handle_input_timeout(config, pending_input)
    end)
  end

  defp handle_input_timeout(config, pending_input) do
    on_timeout = pending_input.on_timeout || :resume

    case on_timeout do
      :resume ->
        timeout_value = deserialize_timeout_value(pending_input.timeout_value)

        resume_data = %{
          pending_input.input_name => timeout_value,
          :__timeout__ => true
        }

        # Atomic: mark the input :timeout AND transition the workflow back
        # to :pending in a single transaction. Before this change, a crash
        # between the two updates left the input as :timeout but the workflow
        # stuck in :waiting forever (Bug M-2).
        pending_input
        |> atomic_claim_and_resume_input_timeout(config, resume_data)
        |> log_input_timeout(pending_input, "resume")

      :fail ->
        # Mark input :timeout then cancel — same Multi pattern.
        pending_input
        |> atomic_claim_and_cancel_input_timeout(
          config,
          "Timeout waiting for input: #{pending_input.input_name}"
        )
        |> log_input_timeout(pending_input, "fail")
    end
  end

  defp log_input_timeout({:ok, _}, pending_input, outcome) do
    Logger.info(
      "Timeout handled for pending input #{pending_input.input_name} " <>
        "in workflow #{pending_input.workflow_id} (#{outcome})"
    )
  end

  # The input was answered, cancelled or timed out by someone else after this
  # sweep read it: its outcome stands and nothing is written.
  defp log_input_timeout({:error, :pending, :not_found, _}, pending_input, _outcome) do
    Logger.debug(
      "Pending input #{pending_input.input_name} in workflow " <>
        "#{pending_input.workflow_id} was settled before its timeout; left as is"
    )
  end

  defp log_input_timeout({:error, stage, reason, _changes}, pending_input, _outcome) do
    Logger.error(
      "Failed input timeout transaction for #{pending_input.workflow_id}: " <>
        "#{stage} → #{inspect(reason)}"
    )
  end

  defp process_timed_out_events(config, now) do
    # Find pending events that have timed out (only single events, not in groups)
    query =
      from(p in PendingEvent,
        where:
          p.status == :pending and
            p.wait_type == :single and
            is_nil(p.wait_group_id) and
            not is_nil(p.timeout_at) and
            p.timeout_at <= ^now,
        preload: [:workflow]
      )

    timed_out = Repo.all(config, query)

    Enum.each(timed_out, fn pending_event ->
      handle_event_timeout(config, pending_event)
    end)
  end

  defp handle_event_timeout(config, pending_event) do
    case pending_event.on_timeout || :resume do
      :fail ->
        error = %{
          type: "event_timeout",
          message: "Timeout waiting for event: #{pending_event.event_name}",
          event_name: pending_event.event_name,
          step_name: pending_event.step_name
        }

        case atomic_claim_and_fail_event_timeout(config, pending_event, error) do
          {:ok, %{workflow: %WorkflowExecution{} = execution}} ->
            Executor.publish_workflow_failure(config, execution, error)

            Logger.info(
              "Timeout handled for pending event #{pending_event.event_name} " <>
                "in workflow #{pending_event.workflow_id} (fail)"
            )

          {:ok, _} ->
            :ok

          {:error, :pending, :not_found, _changes} ->
            :ok

          {:error, stage, reason, _changes} ->
            Logger.error(
              "Failed event timeout transaction for #{pending_event.workflow_id}: " <>
                "#{stage} → #{inspect(reason)}"
            )
        end

      :resume ->
        timeout_value = deserialize_timeout_value(pending_event.timeout_value)

        resume_data = %{
          pending_event.event_name => timeout_value,
          :__timeout__ => true
        }

        case atomic_claim_and_resume_event_timeout(config, pending_event, resume_data) do
          {:ok, _} ->
            Logger.info(
              "Timeout handled for pending event #{pending_event.event_name} " <>
                "in workflow #{pending_event.workflow_id} (resume)"
            )

            maybe_cancel_timed_out_child(config, pending_event.event_name)

          {:error, :pending, :not_found, _changes} ->
            :ok

          {:error, stage, reason, _changes} ->
            Logger.error(
              "Failed event timeout transaction for #{pending_event.workflow_id}: " <>
                "#{stage} → #{inspect(reason)}"
            )
        end
    end
  end

  # A `call_workflow` parent waits on a PendingEvent named
  # `__child_done:<child_id>`. When that wait times out the parent resumes with
  # its `timeout_value`, but the child keeps running — wasted work whose result
  # is then silently dropped (and which could mutate shared state the parent
  # has moved past). Cancel the abandoned child so the timeout actually stops
  # it. Best-effort: a child that already finished/cancelled is a harmless no-op.
  defp maybe_cancel_timed_out_child(config, "__child_done:" <> child_id)
       when byte_size(child_id) > 0 do
    Logger.warning(
      "[Durable] call_workflow wait timed out — cancelling abandoned child #{child_id}"
    )

    Executor.cancel_workflow(child_id, "parent_call_timeout", durable: config.name)
  rescue
    e ->
      Logger.warning("[Durable] failed to cancel timed-out child #{child_id}: #{inspect(e)}")
      :ok
  end

  defp maybe_cancel_timed_out_child(_config, _event_name), do: :ok

  # Atomically claim the pending input as :timeout and flip the run back to
  # :pending with the timeout value merged into its context. The claim is
  # `pending -> timeout` on the row itself: an input that was answered, cancelled
  # or timed out after this sweep read it is not claimed, and nothing else is
  # written. Input first, then the run: the order `Wait.provide_input/4` locks in.
  defp atomic_claim_and_resume_input_timeout(pending_input, config, resume_data) do
    safe_resume = Executor.sanitize_for_json(resume_data)

    claim_input_timeout_and_write_run(config, pending_input, fn exec ->
      Ecto.Changeset.change(exec,
        context: Map.merge(exec.context || %{}, safe_resume),
        status: :pending,
        locked_by: nil,
        locked_at: nil
      )
    end)
  end

  defp atomic_claim_and_cancel_input_timeout(pending_input, config, reason) do
    claim_input_timeout_and_write_run(config, pending_input, fn exec ->
      exec
      |> WorkflowExecution.status_changeset(:cancelled, %{
        error: %{"type" => "timeout", "message" => reason},
        completed_at: DateTime.utc_now()
      })
      |> Ecto.Changeset.change(locked_by: nil, locked_at: nil)
    end)
  end

  defp claim_input_timeout_and_write_run(config, pending_input, build_changeset) do
    multi =
      Ecto.Multi.new()
      |> Ecto.Multi.run(:pending, fn repo, _changes ->
        claim_pending_input_timeout(repo, pending_input)
      end)
      |> Ecto.Multi.run(:workflow, fn repo, _changes ->
        write_run_if_waiting_on(repo, pending_input, build_changeset)
      end)

    Repo.transaction(config, multi)
  end

  defp claim_pending_input_timeout(repo, pending_input) do
    now = DateTime.utc_now()
    query = from(p in PendingInput, where: p.id == ^pending_input.id and p.status == :pending)

    case repo.update_all(query, set: [status: :timeout, completed_at: now, updated_at: now]) do
      {1, _} -> {:ok, pending_input}
      {0, _} -> {:error, :not_found}
    end
  end

  # The run is written only if it is still waiting, and still in the step this
  # input was asked in. A run that moved on (answered, cancelled, finished, or
  # parked at a later wait) is left as it is. The row is locked and the update
  # is a compare-and-set on `:waiting`.
  defp write_run_if_waiting_on(repo, pending_input, build_changeset) do
    query =
      from(w in WorkflowExecution, where: w.id == ^pending_input.workflow_id, lock: "FOR UPDATE")

    case repo.one(query) do
      nil ->
        {:error, :workflow_not_found}

      %WorkflowExecution{status: :waiting, current_step: step} = exec
      when step == pending_input.step_name ->
        compare_and_set_run(repo, exec, build_changeset)

      %WorkflowExecution{status: status} ->
        {:ok, %{status: status, no_op: true}}
    end
  end

  defp compare_and_set_run(repo, exec, build_changeset) do
    changeset = build_changeset.(exec)
    guarded = %{changeset | filters: Map.put(changeset.filters, :status, :waiting)}

    case repo.update(guarded, stale_error_field: :status) do
      {:error, %Ecto.Changeset{errors: errors}} = error -> stale_or_error(errors, error)
      result -> result
    end
  end

  defp stale_or_error(errors, error) do
    if match?({_, [stale: true]}, errors[:status]),
      do: {:ok, %{status: :moved_on, no_op: true}},
      else: error
  end

  # Atomically claim the pending event as :timeout and flip the
  # owning workflow back to :pending with the timeout payload merged into
  # context. If either step fails the entire transaction rolls back, so the
  # workflow can never end up "input/event marked timeout but workflow still
  # stuck in :waiting".
  defp atomic_claim_and_resume_event_timeout(config, pending_event, resume_data) do
    safe_resume = Executor.sanitize_for_json(resume_data)

    multi =
      Ecto.Multi.new()
      |> Ecto.Multi.run(:pending, fn repo, _changes ->
        claim_pending_event_timeout(repo, pending_event)
      end)
      |> Ecto.Multi.run(:workflow, fn repo, _changes ->
        case repo.get(WorkflowExecution, pending_event.workflow_id) do
          nil ->
            {:error, :workflow_not_found}

          %WorkflowExecution{status: :waiting} = exec ->
            new_context = Map.merge(exec.context || %{}, safe_resume)

            exec
            |> Ecto.Changeset.change(
              context: new_context,
              status: :pending,
              locked_by: nil,
              locked_at: nil
            )
            |> repo.update()

          %WorkflowExecution{status: status} ->
            # The workflow already moved on (e.g. someone provided input
            # before the timeout sweep ran). Tolerate this — the pending
            # row is still marked :timeout via the Multi above, which is
            # the right outcome.
            {:ok, %{status: status, no_op: true}}
        end
      end)

    Repo.transaction(config, multi)
  end

  defp atomic_claim_and_fail_event_timeout(config, pending_event, error) do
    multi =
      Ecto.Multi.new()
      |> Ecto.Multi.run(:pending, fn repo, _changes ->
        claim_pending_event_timeout(repo, pending_event)
      end)
      |> Ecto.Multi.run(:workflow, fn repo, _changes ->
        case repo.get(WorkflowExecution, pending_event.workflow_id) do
          nil ->
            {:error, :workflow_not_found}

          %WorkflowExecution{status: :waiting} = exec ->
            exec
            |> WorkflowExecution.status_changeset(:failed, %{
              error: Executor.sanitize_for_json(error),
              completed_at: DateTime.utc_now()
            })
            |> Ecto.Changeset.change(locked_by: nil, locked_at: nil, scheduled_at: nil)
            |> repo.update()

          %WorkflowExecution{status: status} ->
            {:ok, %{status: status, no_op: true}}
        end
      end)

    Repo.transaction(config, multi)
  end

  defp claim_pending_event_timeout(repo, pending_event) do
    query = from(p in PendingEvent, where: p.id == ^pending_event.id and p.status == :pending)

    case repo.update_all(query,
           set: [
             status: :timeout,
             completed_at: DateTime.utc_now(),
             updated_at: DateTime.utc_now()
           ]
         ) do
      {1, _} -> {:ok, pending_event}
      {0, _} -> {:error, :not_found}
    end
  end

  defp process_timed_out_wait_groups(config, now) do
    # Find wait groups that have timed out
    query =
      from(w in WaitGroup,
        where:
          w.status == :pending and
            not is_nil(w.timeout_at) and
            w.timeout_at <= ^now,
        preload: [:workflow]
      )

    timed_out = Repo.all(config, query)

    Enum.each(timed_out, fn wait_group ->
      handle_wait_group_timeout(config, wait_group)
    end)
  end

  defp handle_wait_group_timeout(config, wait_group) do
    resume_data = build_wait_group_resume_data(wait_group)

    case atomic_resume_after_wait_group_timeout(config, wait_group, resume_data) do
      {:ok, _} ->
        log_wait_group_timeout_success(wait_group)

      {:error, stage, reason, _} ->
        Logger.error(
          "Failed wait_group timeout transaction for #{wait_group.workflow_id}: " <>
            "#{stage} → #{inspect(reason)}"
        )
    end
  end

  # Builds the resume context for a timed-out wait group.
  #
  # Bug M-4: include per-event status in the resume payload so user code
  # can distinguish events that were :received from events that :timed_out.
  defp build_wait_group_resume_data(wait_group) do
    timeout_value = deserialize_timeout_value(wait_group.timeout_value)
    received = wait_group.received_events || %{}

    per_event_status =
      Map.new(wait_group.event_names || [], fn name ->
        case Map.get(received, name) do
          nil -> {name, %{"status" => "timeout", "value" => nil}}
          payload -> {name, %{"status" => "received", "value" => payload}}
        end
      end)

    fallback_result =
      case wait_group.wait_type do
        :any -> {:timeout, nil}
        :all -> {:timeout, received}
      end

    %{
      :__wait_group_result__ => timeout_value || fallback_result,
      :__wait_group_status__ => per_event_status,
      :__timeout__ => true
    }
  end

  defp log_wait_group_timeout_success(wait_group) do
    received_count = map_size(wait_group.received_events || %{})
    expected_count = length(wait_group.event_names || [])

    Logger.info(
      "Timeout handled for wait group #{wait_group.id} " <>
        "(#{wait_group.wait_type}) in workflow #{wait_group.workflow_id} — " <>
        "received #{received_count} of #{expected_count} events"
    )
  end

  defp atomic_resume_after_wait_group_timeout(config, wait_group, resume_data) do
    safe_resume = Executor.sanitize_for_json(resume_data)
    now = DateTime.utc_now()

    multi =
      Ecto.Multi.new()
      |> Ecto.Multi.update(:wait_group, WaitGroup.timeout_changeset(wait_group))
      |> Ecto.Multi.update_all(
        :pending_events,
        from(p in PendingEvent,
          where: p.wait_group_id == ^wait_group.id and p.status == :pending
        ),
        set: [status: :timeout, completed_at: now]
      )
      |> Ecto.Multi.run(:workflow, fn repo, _changes ->
        case repo.get(WorkflowExecution, wait_group.workflow_id) do
          nil ->
            {:error, :workflow_not_found}

          %WorkflowExecution{status: :waiting} = exec ->
            new_context = Map.merge(exec.context || %{}, safe_resume)

            exec
            |> Ecto.Changeset.change(
              context: new_context,
              status: :pending,
              locked_by: nil,
              locked_at: nil
            )
            |> repo.update()

          %WorkflowExecution{status: status} ->
            {:ok, %{status: status, no_op: true}}
        end
      end)

    Repo.transaction(config, multi)
  end

  defp deserialize_timeout_value(nil), do: nil

  defp deserialize_timeout_value(%{"__atom__" => atom_string}) do
    String.to_existing_atom(atom_string)
  rescue
    ArgumentError -> String.to_atom(atom_string)
  end

  defp deserialize_timeout_value(%{"__value__" => value}), do: value
  defp deserialize_timeout_value(value) when is_map(value), do: value
end
