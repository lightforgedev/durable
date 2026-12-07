defmodule Durable.RetryTest do
  @moduledoc """
  Retry semantics, with emphasis on the *durable* budget: a step's retry
  count must survive a worker crash / stale-lock recovery rather than
  restarting at attempt 1 and re-running side effects past max_attempts.
  """
  use Durable.DataCase, async: false

  alias Durable.Config

  alias Durable.Storage.Schemas.{
    PendingEvent,
    PendingInput,
    StepExecution,
    WaitGroup,
    WorkflowExecution
  }

  alias Durable.Wait.TimeoutWorker

  import Durable.DataCase, only: [create_and_execute_workflow: 2]
  import Ecto.Query

  defp failed_attempts(repo, workflow_id) do
    repo.all(
      from(s in StepExecution,
        where: s.workflow_id == ^workflow_id and s.status == :failed,
        order_by: [asc: s.attempt],
        select: s.attempt
      )
    )
  end

  defp seed_failed_attempt!(repo, workflow_id, step_name, attempt) do
    %StepExecution{}
    |> Ecto.Changeset.change(%{
      workflow_id: workflow_id,
      step_name: step_name,
      step_type: "step",
      attempt: attempt,
      status: :failed,
      error: %{"type" => "error", "message" => "prior crash"}
    })
    |> repo.insert!()
  end

  test "the in-process retry loop still drives a flaky step to success" do
    config = Config.get(Durable)
    repo = config.repo

    {:ok, execution} = create_and_execute_workflow(FlakyOnceWorkflow, %{"fail_times" => 2})

    assert execution.status == :completed

    # 2 failed attempts + 1 completed = 3 rows; attempts 1,2 failed, 3 ok.
    assert failed_attempts(repo, execution.id) == [1, 2]
  end

  test "retry budget is durable: resume continues at the next attempt, not 1" do
    config = Config.get(Durable)
    repo = config.repo

    # A run that crashed mid-retry: 2 failed attempts already recorded, and
    # current_step still points at the failing step.
    {:ok, execution} =
      %WorkflowExecution{}
      |> Ecto.Changeset.change(%{
        workflow_module: Atom.to_string(AlwaysFailsWorkflow),
        workflow_name: "always_fails_wf",
        status: :pending,
        queue: "default",
        priority: 0,
        input: %{},
        context: %{},
        current_step: "always_fails"
      })
      |> repo.insert()

    seed_failed_attempt!(repo, execution.id, "always_fails", 1)
    seed_failed_attempt!(repo, execution.id, "always_fails", 2)

    Durable.Executor.execute_workflow(execution.id, config)

    # max_attempts is 3. With the budget seeded from the 2 prior failures the
    # resume runs ONLY attempt 3 and then terminally fails — it does NOT
    # restart at 1 and burn attempts 1,2,3 again (which the old behaviour did,
    # yielding [1,2,1,2,3] and 5 total invocations).
    assert failed_attempts(repo, execution.id) == [1, 2, 3]

    execution = repo.get!(WorkflowExecution, execution.id)
    assert execution.status == :failed
  end

  describe "Durable.retry/2 input and retry epoch preservation" do
    test "a run that failed on step 1 before saving context receives execution.input and retry epoch 1" do
      config = Config.get(Durable)
      repo = config.repo

      Process.put(:retry_input_test_pid, self())
      Process.put(:retry_first_step_fail, false)

      on_exit(fn ->
        Process.delete(:retry_input_test_pid)
        Process.delete(:retry_first_step_fail)
      end)

      input = %{"org" => "org-1", "repo" => "acme/api"}

      {:ok, failed} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :failed,
          queue: "default",
          priority: 0,
          input: input,
          context: %{},
          current_step: "ingest",
          error: %{"type" => "exit", "message" => "{:shutdown, :quit}"}
        })
        |> repo.insert()

      seed_failed_attempt!(repo, failed.id, "ingest", 1)

      assert {:ok, id} = Durable.retry(failed.id, inline: true)
      assert id == failed.id

      assert_received {:first_step_seen, seen_data, 1}
      assert seen_data == input

      reloaded = repo.get!(WorkflowExecution, failed.id)
      assert reloaded.status == :completed
      assert reloaded.retry_count == 1
      assert reloaded.context["__durable_retry_epoch"] == 1
      assert reloaded.context["seen_repo"] == "acme/api"
    end

    test "a run failed at step 1 with zero step rows still receives input and retry epoch 1" do
      config = Config.get(Durable)
      repo = config.repo

      Process.put(:retry_input_test_pid, self())
      Process.put(:retry_first_step_fail, false)

      on_exit(fn ->
        Process.delete(:retry_input_test_pid)
        Process.delete(:retry_first_step_fail)
      end)

      input = %{"org" => "org-2", "repo" => "acme/zero-steps"}

      {:ok, failed} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :failed,
          queue: "default",
          priority: 0,
          input: input,
          context: %{},
          current_step: "ingest",
          error: %{"type" => "exit", "message" => "{:shutdown, :quit}"}
        })
        |> repo.insert()

      assert {:ok, id} = Durable.retry(failed.id, inline: true)
      assert id == failed.id

      assert_received {:first_step_seen, seen_data, 1}
      assert seen_data == input

      reloaded = repo.get!(WorkflowExecution, failed.id)
      assert reloaded.status == :completed
      assert reloaded.retry_count == 1
      assert reloaded.context["__durable_retry_epoch"] == 1
    end

    test "a run that saved context in step 1 and failed in step 2 restores saved context and epoch 1 without re-running step 1" do
      config = Config.get(Durable)
      repo = config.repo

      Process.put(:retry_step2_test_pid, self())
      Process.put(:retry_step1_runs, 0)
      Process.put(:retry_step2_fail, true)

      on_exit(fn ->
        Process.delete(:retry_step2_test_pid)
        Process.delete(:retry_step1_runs)
        Process.delete(:retry_step2_fail)
      end)

      {:ok, failed} =
        create_and_execute_workflow(SecondStepRetryContextWorkflow, %{"org" => "org-3"})

      assert failed.status == :failed
      assert failed.current_step == "publish"
      assert failed.context["prepared"] == "from-step-1"
      assert Process.get(:retry_step1_runs) == 1

      Process.put(:retry_step2_fail, false)
      assert {:ok, _} = Durable.retry(failed.id, inline: true)

      assert Process.get(:retry_step1_runs) == 1
      assert_received {:step2_seen, %{prepared: "from-step-1", org: "org-3"}, 1}

      reloaded = repo.get!(WorkflowExecution, failed.id)
      assert reloaded.status == :completed
      assert reloaded.retry_count == 1
      assert reloaded.context["__durable_retry_epoch"] == 1
      assert reloaded.context["published"] == true
    end

    test "refused retries do not mutate context or retry epoch" do
      config = Config.get(Durable)
      repo = config.repo

      Process.put(:retry_input_test_pid, self())
      Process.put(:retry_first_step_fail, false)

      on_exit(fn ->
        Process.delete(:retry_input_test_pid)
        Process.delete(:retry_first_step_fail)
      end)

      # 1. Completed run -> :not_failed
      {:ok, completed} =
        create_and_execute_workflow(FirstStepRetryInputWorkflow, %{"repo" => "acme/done"})

      assert completed.status == :completed
      assert Durable.retry(completed.id, inline: true) == {:error, :not_failed}

      reloaded_completed = repo.get!(WorkflowExecution, completed.id)
      assert reloaded_completed.retry_count == 0
      refute Map.has_key?(reloaded_completed.context, "__durable_retry_epoch")

      # 2. Failed run with nil current_step -> :no_failed_step
      {:ok, no_step} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :failed,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/none"},
          context: %{},
          current_step: nil,
          error: %{"type" => "error", "message" => "no step"}
        })
        |> repo.insert()

      assert Durable.retry(no_step.id, inline: true) == {:error, :no_failed_step}
      reloaded_no_step = repo.get!(WorkflowExecution, no_step.id)
      assert reloaded_no_step.context == %{}
      assert reloaded_no_step.retry_count == 0

      # 3. Failed run at retry limit -> :retry_limit_reached
      {:ok, exhausted} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :failed,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/exhausted"},
          context: %{"__durable_retry_epoch" => 3},
          current_step: "ingest",
          retry_count: 3,
          error: %{"type" => "error", "message" => "exhausted"}
        })
        |> repo.insert()

      assert Durable.retry(exhausted.id, inline: true) == {:error, :retry_limit_reached}
      reloaded_exhausted = repo.get!(WorkflowExecution, exhausted.id)
      assert reloaded_exhausted.context == %{"__durable_retry_epoch" => 3}
      assert reloaded_exhausted.retry_count == 3
    end

    test "authoritative retry epoch survives checkpoint persistence when step data returns atom or string reserved keys" do
      config = Config.get(Durable)
      repo = config.repo

      Process.put(:retry_epoch_persist_test_pid, self())
      Process.put(:retry_epoch_persist_repo, repo)

      on_exit(fn ->
        Process.delete(:retry_epoch_persist_test_pid)
        Process.delete(:retry_epoch_persist_repo)
      end)

      for {label, forged_payload} <- [
            {"atom_key", %{__durable_retry_epoch: 0, step1_done: true}},
            {"string_key", %{"__durable_retry_epoch" => 0, "step1_done" => true}},
            {"mixed_keys",
             %{
               :__durable_retry_epoch => 0,
               "__durable_retry_epoch" => 99,
               "step1_done" => true
             }}
          ] do
        Process.put(:retry_epoch_forged_payload, forged_payload)

        {:ok, failed} =
          %WorkflowExecution{}
          |> Ecto.Changeset.change(%{
            workflow_module: Atom.to_string(EpochOverwriteAttemptWorkflow),
            workflow_name: "epoch_overwrite_attempt_wf",
            status: :failed,
            queue: "default",
            priority: 0,
            input: %{"label" => label, "__durable_retry_epoch" => 77},
            context: %{},
            current_step: "step1",
            error: %{"type" => "exit", "message" => "{:shutdown, :quit}"}
          })
          |> repo.insert()

        seed_failed_attempt!(repo, failed.id, "step1", 1)

        assert {:ok, _} = Durable.retry(failed.id, inline: true)

        assert_received {:step1_input_and_epoch, step1_input, 1}
        assert step1_input == %{"label" => label}

        # Mid-run persisted checkpoint right after step1 saved context must still hold epoch 1
        assert_received {:step2_saw, 1, persisted_after_step1}
        assert persisted_after_step1["__durable_retry_epoch"] == 1
        assert persisted_after_step1["step1_done"] == true
        refute Map.has_key?(persisted_after_step1, :__durable_retry_epoch)

        # Final persisted checkpoint after step2 completes must also hold authoritative epoch 1
        reloaded = repo.get!(WorkflowExecution, failed.id)
        assert reloaded.status == :completed
        assert reloaded.retry_count == 1
        assert reloaded.context["__durable_retry_epoch"] == 1
        assert reloaded.context["step1_done"] == true
        assert reloaded.context["step2_done"] == true
        refute Map.has_key?(reloaded.context, :__durable_retry_epoch)
      end

      # Non-retried run (retry_count == 0) strips user-forged reserved keys at input and checkpoint
      Process.put(:retry_epoch_forged_payload, %{
        :__durable_retry_epoch => 42,
        "__durable_retry_epoch" => 42,
        "step1_done" => true
      })

      {:ok, fresh} =
        create_and_execute_workflow(EpochOverwriteAttemptWorkflow, %{
          "label" => "fresh",
          "__durable_retry_epoch" => 42
        })

      assert_received {:step1_input_and_epoch, %{"label" => "fresh"}, 0}
      assert_received {:step2_saw, 0, fresh_mid_checkpoint}
      refute Map.has_key?(fresh_mid_checkpoint, "__durable_retry_epoch")

      reloaded_fresh = repo.get!(WorkflowExecution, fresh.id)
      assert reloaded_fresh.status == :completed
      assert reloaded_fresh.retry_count == 0
      refute Map.has_key?(reloaded_fresh.context, "__durable_retry_epoch")
    end

    test "wait admission rejects reserved retry epoch key across primitives, external APIs, and schemas" do
      assert_raise ArgumentError, ~r/reserved wait name/, fn ->
        Durable.Wait.wait_for_input("__durable_retry_epoch")
      end

      assert_raise ArgumentError, ~r/reserved wait name/, fn ->
        Durable.Wait.wait_for_event("__durable_retry_epoch")
      end

      assert_raise ArgumentError, ~r/reserved wait name/, fn ->
        Durable.Wait.wait_for_any(["ok", "__durable_retry_epoch"])
      end

      assert_raise ArgumentError, ~r/reserved wait name/, fn ->
        Durable.Wait.wait_for_all(["ok", "__durable_retry_epoch"])
      end

      wf_id = Ecto.UUID.generate()

      assert Durable.Wait.provide_input(wf_id, "__durable_retry_epoch", %{}) ==
               {:error, :reserved_wait_name}

      assert Durable.Wait.send_event(wf_id, "__durable_retry_epoch", %{}) ==
               {:error, :reserved_wait_name}

      refute PendingInput.changeset(%PendingInput{}, %{
               workflow_id: wf_id,
               input_name: "__durable_retry_epoch",
               step_name: "wait"
             }).valid?

      refute PendingEvent.changeset(%PendingEvent{}, %{
               workflow_id: wf_id,
               event_name: "__durable_retry_epoch",
               step_name: "wait"
             }).valid?

      refute WaitGroup.changeset(%WaitGroup{}, %{
               workflow_id: wf_id,
               step_name: "wait",
               wait_type: :any,
               event_names: ["ok", "__durable_retry_epoch"]
             }).valid?
    end

    test "timeout resume cannot inject a forged retry epoch on a never-retried root run and preserves epoch on a retried run" do
      config = Config.get(Durable)
      repo = config.repo

      start_supervised!({TimeoutWorker, config: config, interval: 60_000})

      Process.put(:retry_input_test_pid, self())
      Process.put(:retry_first_step_fail, false)

      on_exit(fn ->
        Process.delete(:retry_input_test_pid)
        Process.delete(:retry_first_step_fail)
      end)

      past = DateTime.add(DateTime.utc_now(), -60, :second)

      # 1. Never-retried root run with legacy/bypassed PendingInput on reserved key timing out with 7
      {:ok, input_exec} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :waiting,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/tmo-input"},
          context: %{},
          current_step: "ingest",
          retry_count: 0
        })
        |> repo.insert()

      %PendingInput{}
      |> Ecto.Changeset.change(%{
        workflow_id: input_exec.id,
        input_name: "__durable_retry_epoch",
        step_name: "ingest",
        status: :pending,
        timeout_at: past,
        timeout_value: %{"__value__" => 7},
        on_timeout: :resume
      })
      |> repo.insert!()

      # 2. Never-retried root run with legacy/bypassed PendingEvent on reserved key timing out with 7
      {:ok, event_exec} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :waiting,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/tmo-event"},
          context: %{},
          current_step: "ingest",
          retry_count: 0
        })
        |> repo.insert()

      %PendingEvent{}
      |> Ecto.Changeset.change(%{
        workflow_id: event_exec.id,
        event_name: "__durable_retry_epoch",
        step_name: "ingest",
        status: :pending,
        wait_type: :single,
        timeout_at: past,
        timeout_value: %{"__value__" => 7},
        on_timeout: :resume
      })
      |> repo.insert!()

      # 3. Genuinely retried run (retry_count == 1) waiting on normal event timing out -> keeps epoch 1
      {:ok, retried_wait_exec} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :waiting,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/tmo-retried"},
          context: %{"__durable_retry_epoch" => 1, "repo" => "acme/tmo-retried"},
          current_step: "ingest",
          retry_count: 1
        })
        |> repo.insert()

      %PendingEvent{}
      |> Ecto.Changeset.change(%{
        workflow_id: retried_wait_exec.id,
        event_name: "approval",
        step_name: "ingest",
        status: :pending,
        wait_type: :single,
        timeout_at: past,
        timeout_value: %{"__value__" => "timed_out"},
        on_timeout: :resume
      })
      |> repo.insert!()

      TimeoutWorker.check_timeouts(Durable)
      _ = :sys.get_state(TimeoutWorker.worker_name(Durable))

      # Both never-retried runs must have NO forged epoch in persisted SQLite checkpoint and observe epoch 0
      for exec <- [input_exec, event_exec] do
        resumed = repo.get!(WorkflowExecution, exec.id)
        assert resumed.status == :pending
        assert resumed.retry_count == 0
        assert resumed.context["__timeout__"] == true
        refute Map.has_key?(resumed.context, "__durable_retry_epoch")

        Durable.Executor.execute_workflow(exec.id, config)
        assert_received {:first_step_seen, _data, 0}

        final = repo.get!(WorkflowExecution, exec.id)
        assert final.status == :completed
        refute Map.has_key?(final.context, "__durable_retry_epoch")
      end

      # Retried run preserves authoritative epoch 1 across timeout resume and completion
      resumed_retried = repo.get!(WorkflowExecution, retried_wait_exec.id)
      assert resumed_retried.status == :pending
      assert resumed_retried.retry_count == 1
      assert resumed_retried.context["__durable_retry_epoch"] == 1
      assert resumed_retried.context["approval"] == "timed_out"

      Durable.Executor.execute_workflow(retried_wait_exec.id, config)
      assert_received {:first_step_seen, _data, 1}

      final_retried = repo.get!(WorkflowExecution, retried_wait_exec.id)
      assert final_retried.status == :completed
      assert final_retried.context["__durable_retry_epoch"] == 1
    end

    test "root runs with retry_count 0 ignore forged context epoch while parallel children preserve inherited parent epoch" do
      config = Config.get(Durable)
      repo = config.repo

      Process.put(:retry_input_test_pid, self())
      Process.put(:retry_first_step_fail, false)

      on_exit(fn ->
        Process.delete(:retry_input_test_pid)
        Process.delete(:retry_first_step_fail)
      end)

      # Root execution with retry_count == 0 and a forged context epoch 7 -> stripped, sees 0
      {:ok, forged_root} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :pending,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/forged-root"},
          context: %{"__durable_retry_epoch" => 7},
          current_step: "ingest",
          retry_count: 0
        })
        |> repo.insert()

      Durable.Executor.execute_workflow(forged_root.id, config)
      assert_received {:first_step_seen, %{"repo" => "acme/forged-root"}, 0}

      final_root = repo.get!(WorkflowExecution, forged_root.id)
      assert final_root.status == :completed
      refute Map.has_key?(final_root.context, "__durable_retry_epoch")

      # Explicit parallel child preserves inherited parent epoch 2 even with child retry_count == 0
      {:ok, parent} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :waiting,
          queue: "default",
          priority: 0,
          input: %{},
          context: %{"__durable_retry_epoch" => 2},
          retry_count: 2
        })
        |> repo.insert()

      {:ok, child} =
        %WorkflowExecution{}
        |> Ecto.Changeset.change(%{
          workflow_module: Atom.to_string(FirstStepRetryInputWorkflow),
          workflow_name: "first_step_retry_input_wf",
          status: :pending,
          queue: "default",
          priority: 0,
          input: %{"repo" => "acme/parallel-child"},
          context: %{"__parallel_step" => "ingest", "__durable_retry_epoch" => 2},
          parent_workflow_id: parent.id,
          current_step: "ingest",
          retry_count: 0
        })
        |> repo.insert()

      Durable.Executor.execute_workflow(child.id, config)
      assert_received {:first_step_seen, _data, 2}

      final_child = repo.get!(WorkflowExecution, child.id)
      assert final_child.status == :completed
      assert final_child.context["__durable_retry_epoch"] == 2
    end
  end
end

defmodule EpochOverwriteAttemptWorkflow do
  use Durable
  use Durable.Helpers
  use Durable.Context

  alias Durable.Storage.Schemas.WorkflowExecution

  workflow "epoch_overwrite_attempt_wf" do
    step(:step1, [retry: [max_attempts: 1]], fn data ->
      epoch = get_context(:__durable_retry_epoch, 0)
      send(Process.get(:retry_epoch_persist_test_pid), {:step1_input_and_epoch, data, epoch})

      # Attempt to overwrite the reserved key via both put_context and returned step data
      put_context(:__durable_retry_epoch, 0)
      {:ok, Process.get(:retry_epoch_forged_payload)}
    end)

    step(:step2, [retry: [max_attempts: 1]], fn _data ->
      epoch = get_context(:__durable_retry_epoch, 0)
      repo = Process.get(:retry_epoch_persist_repo)
      persisted = repo.get!(WorkflowExecution, workflow_id()).context
      send(Process.get(:retry_epoch_persist_test_pid), {:step2_saw, epoch, persisted})

      {:ok, %{:__durable_retry_epoch => 0, "__durable_retry_epoch" => 0, "step2_done" => true}}
    end)
  end
end

defmodule FirstStepRetryInputWorkflow do
  use Durable
  use Durable.Helpers
  use Durable.Context

  workflow "first_step_retry_input_wf" do
    step(:ingest, [retry: [max_attempts: 1]], fn data ->
      if Process.get(:retry_first_step_fail, false) do
        {:error, %{type: "exit", message: "{:shutdown, :quit}"}}
      else
        epoch = get_context(:__durable_retry_epoch, 0)
        send(Process.get(:retry_input_test_pid), {:first_step_seen, data, epoch})
        {:ok, assign(data, :seen_repo, data["repo"] || data[:repo])}
      end
    end)
  end
end

defmodule SecondStepRetryContextWorkflow do
  use Durable
  use Durable.Helpers
  use Durable.Context

  workflow "second_step_retry_context_wf" do
    step(:prepare, fn data ->
      Process.put(:retry_step1_runs, Process.get(:retry_step1_runs, 0) + 1)
      {:ok, assign(data, :prepared, "from-step-1")}
    end)

    step(:publish, [retry: [max_attempts: 1]], fn data ->
      if Process.get(:retry_step2_fail, false) do
        {:error, %{type: "exit", message: "{:shutdown, :quit}"}}
      else
        epoch = get_context(:__durable_retry_epoch, 0)
        send(Process.get(:retry_step2_test_pid), {:step2_seen, data, epoch})
        {:ok, assign(data, :published, true)}
      end
    end)
  end
end

defmodule FlakyOnceWorkflow do
  use Durable
  use Durable.Helpers
  use Durable.Context

  # Fails the first `fail_times` attempts (tracked per-attempt via the durable
  # step_executions row count), then succeeds — exercises the in-process loop.
  workflow "flaky_once_wf" do
    step(:flaky, [retry: [max_attempts: 5, backoff: :constant, base: 1]], fn data ->
      fail_times = data["fail_times"] || 0
      attempt = Durable.RetryTestHelper.attempt_for(:flaky)

      if attempt <= fail_times do
        {:error, %{reason: "transient", attempt: attempt}}
      else
        {:ok, assign(data, :done, true)}
      end
    end)
  end
end

defmodule AlwaysFailsWorkflow do
  use Durable
  use Durable.Helpers

  workflow "always_fails_wf" do
    step(:always_fails, [retry: [max_attempts: 3, backoff: :constant, base: 1]], fn _data ->
      {:error, %{reason: "permanent"}}
    end)
  end
end

defmodule Durable.RetryTestHelper do
  @moduledoc false
  # Per-step in-memory attempt counter for FlakyOnceWorkflow. The workflow
  # body can't see the runner's attempt number directly, so we count calls.
  def attempt_for(step) do
    key = {__MODULE__, step}
    n = (Process.get(key) || 0) + 1
    Process.put(key, n)
    n
  end
end
