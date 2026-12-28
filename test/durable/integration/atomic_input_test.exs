defmodule Durable.Integration.AtomicInputTest do
  @moduledoc """
  An answer to a wait and the run's move out of `:waiting` are one write: both
  land or neither does (aegis-ie3nn.102). Taking the answer used to be its own
  commit, so a failure before the run was resumed left the input `:completed`
  and the run `:waiting` for good, and the decision was never delivered.

  Real, committed connections (`Sandbox.unboxed_run/2`), so the row lock is
  actually contended. Tagged `:integration`: `mix test --only integration`.
  """
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag :capture_log
  @moduletag timeout: 60_000

  import Durable.DataCase, only: [assert_eventually: 3]
  import Ecto.Query

  alias Durable.Config
  alias Durable.Executor
  alias Durable.Storage.Schemas.{PendingInput, StepExecution, WorkflowExecution}
  alias Durable.Wait.TimeoutWorker
  alias Ecto.Adapters.SQL.Sandbox

  @repo Durable.TestRepo

  defmodule Asks do
    use Durable
    use Durable.Wait

    workflow "atomic_input_asks" do
      step(:wait, fn data ->
        got = wait_for_input("answer", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "got", got)}
      end)
    end
  end

  # Two waits one after the other, under different names.
  defmodule AsksTwice do
    use Durable
    use Durable.Wait

    workflow "atomic_input_asks_twice" do
      step(:first, fn data ->
        got = wait_for_input("first", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "first", got)}
      end)

      step(:second, fn data ->
        got = wait_for_input("second", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "second", got)}
      end)
    end
  end

  # The same two waits, the first of which fails the run on timeout.
  defmodule FailsOnTimeout do
    use Durable
    use Durable.Wait

    workflow "atomic_input_fails_on_timeout" do
      step(:first, fn data ->
        got =
          wait_for_input("first",
            timeout: 3_600_000,
            on_timeout: :fail,
            timeout_value: "timed out"
          )

        {:ok, Map.put(data, "first", got)}
      end)

      step(:second, fn data ->
        got = wait_for_input("second", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "second", got)}
      end)
    end
  end

  setup do
    start_supervised!({Durable, repo: @repo, queue_enabled: false, pubsub: :start})
    truncate!()
    on_exit(&truncate!/0)
    %{config: Config.get(Durable)}
  end

  defp truncate! do
    committed(fn ->
      @repo.query!("TRUNCATE durable.workflow_executions RESTART IDENTITY CASCADE")

      @repo.query!(
        "DROP TRIGGER IF EXISTS refuse_resume_atomic_input ON durable.workflow_executions"
      )

      @repo.query!("DROP FUNCTION IF EXISTS durable.refuse_resume_atomic_input()")

      @repo.query!(
        "DROP TRIGGER IF EXISTS hold_resume_atomic_input ON durable.workflow_executions"
      )

      @repo.query!("DROP FUNCTION IF EXISTS durable.hold_resume_atomic_input()")
    end)
  end

  defp committed(fun), do: Sandbox.unboxed_run(@repo, fun)

  # Starts the workflow and runs it to its first wait, as the queue would.
  defp waiting(module, config) do
    committed(fn ->
      {:ok, workflow_def} = module.__default_workflow__()

      {:ok, run} =
        %WorkflowExecution{}
        |> WorkflowExecution.changeset(%{
          workflow_module: Atom.to_string(module),
          workflow_name: workflow_def.name,
          status: :pending,
          queue: "default",
          priority: 0,
          input: %{},
          context: %{}
        })
        |> @repo.insert()

      Executor.execute_workflow(run.id, config)
      assert @repo.get!(WorkflowExecution, run.id).status == :waiting
      run.id
    end)
  end

  # What the queue does with a resumed (now :pending) run.
  defp run_on(id, config) do
    committed(fn ->
      Executor.execute_workflow(id, config)
      @repo.get!(WorkflowExecution, id)
    end)
  end

  defp run(id), do: committed(fn -> @repo.get!(WorkflowExecution, id) end)

  defp inputs(id, name) do
    committed(fn ->
      @repo.all(from(p in PendingInput, where: p.workflow_id == ^id and p.input_name == ^name))
    end)
  end

  describe "a failure between taking the answer and resuming the run" do
    test "leaves the input pending and the run waiting, so a retry delivers", %{config: config} do
      id = waiting(Asks, config)

      # The database refuses the write that would move this run out of :waiting.
      committed(fn ->
        @repo.query!("""
        CREATE FUNCTION durable.refuse_resume_atomic_input() RETURNS trigger AS $$
        BEGIN RAISE EXCEPTION 'resume refused'; END $$ LANGUAGE plpgsql
        """)

        @repo.query!("""
        CREATE TRIGGER refuse_resume_atomic_input BEFORE UPDATE ON durable.workflow_executions
        FOR EACH ROW
        WHEN (OLD.id = '#{id}' AND OLD.status = 'waiting' AND NEW.status = 'pending')
        EXECUTE FUNCTION durable.refuse_resume_atomic_input()
        """)
      end)

      assert_raise Postgrex.Error, ~r/resume refused/, fn ->
        committed(fn -> Durable.provide_input(id, "answer", %{"approved" => true}) end)
      end

      # Nothing of the answer was kept.
      assert [%{status: :pending, response: nil}] = inputs(id, "answer")
      assert run(id).status == :waiting
      refute Map.has_key?(run(id).context, "answer")

      committed(fn ->
        @repo.query!("DROP TRIGGER refuse_resume_atomic_input ON durable.workflow_executions")
      end)

      # The same answer, sent again, now gets through.
      assert committed(fn -> Durable.provide_input(id, "answer", %{"approved" => true}) end) ==
               :ok

      assert run(id).status == :pending
      assert [%{status: :completed, response: %{"approved" => true}}] = inputs(id, "answer")

      done = run_on(id, config)
      assert done.status == :completed
      assert done.context["got"] == %{"approved" => true}
    end
  end

  describe "the same answer many times at once" do
    test "resumes the run once", %{config: config} do
      id = waiting(Asks, config)

      results =
        1..6
        |> Enum.map(fn n ->
          Task.async(fn ->
            committed(fn -> Durable.provide_input(id, "answer", %{"n" => n}) end)
          end)
        end)
        |> Task.await_many(15_000)

      assert Enum.frequencies(results) == %{:ok => 1, {:error, :not_found} => 5}

      done = run_on(id, config)
      assert done.status == :completed
      assert [%{status: :completed, response: response}] = inputs(id, "answer")
      assert response == done.context["got"]

      # One resume: the step that waited ran to its end once.
      completed =
        committed(fn ->
          @repo.aggregate(
            from(s in StepExecution, where: s.workflow_id == ^id and s.status == :completed),
            :count
          )
        end)

      assert completed == 1
    end
  end

  describe "an answer for a wait the run has left" do
    test "doesn't touch the wait it is on now", %{config: config} do
      id = waiting(AsksTwice, config)

      assert committed(fn -> Durable.provide_input(id, "first", %{"n" => 1}) end) == :ok
      assert run_on(id, config).status == :waiting
      assert [%{status: :pending}] = inputs(id, "second")

      # The first answer, sent again by a slow or retrying caller.
      stale = committed(fn -> Durable.provide_input(id, "first", %{"n" => "stale"}) end)
      assert stale == {:error, :not_found}

      assert [%{status: :completed, response: %{"n" => 1}}] = inputs(id, "first")
      assert [%{status: :pending, response: nil}] = inputs(id, "second")
      assert run(id).status == :waiting
      refute Map.has_key?(run(id).context, "second")

      # The wait it is on is still open, and gets its own answer.
      assert committed(fn -> Durable.provide_input(id, "second", %{"n" => 2}) end) == :ok
      done = run_on(id, config)
      assert done.status == :completed
      assert done.context["first"] == %{"n" => 1}
      assert done.context["second"] == %{"n" => 2}
    end
  end

  describe "an answer for a run that is no longer waiting" do
    test "is refused whole: the input stays pending, the run stays as it is", %{config: config} do
      id = waiting(Asks, config)

      # The run moved on (here: cancelled) while its input row is still open.
      committed(fn ->
        @repo.update_all(from(w in WorkflowExecution, where: w.id == ^id),
          set: [status: :cancelled]
        )
      end)

      assert committed(fn -> Durable.provide_input(id, "answer", %{"late" => true}) end) ==
               {:error, :not_waiting}

      assert [%{status: :pending, response: nil}] = inputs(id, "answer")
      assert run(id).status == :cancelled
      refute Map.has_key?(run(id).context, "answer")
    end
  end

  describe "an answer against the timeout sweep" do
    # The sweep writes the input, then the run. An answer that took the run
    # first and then the input would deadlock with it; taking the input first,
    # it waits for the sweep and finds the input closed.
    test "waits for the sweep's transaction and is told the wait is closed", %{config: config} do
      id = waiting(Asks, config)
      test = self()

      sweep =
        Task.async(fn ->
          committed(fn ->
            @repo.transaction(fn ->
              @repo.update_all(
                from(p in PendingInput, where: p.workflow_id == ^id),
                set: [status: :timeout]
              )

              send(test, :input_closed)
              Process.sleep(1_500)

              @repo.update_all(
                from(w in WorkflowExecution, where: w.id == ^id),
                set: [status: :pending]
              )
            end)
          end)
        end)

      assert_receive :input_closed, 5_000

      answer = committed(fn -> Durable.provide_input(id, "answer", %{"late" => true}) end)
      Task.await(sweep, 10_000)

      assert answer == {:error, :not_found}
      assert [%{status: :timeout, response: nil}] = inputs(id, "answer")
    end
  end

  # The real timeout sweep, against an answer that commits after the sweep read
  # the input. The answer is held inside its transaction (a trigger sleeps on
  # the run's resume write, with the input row locked and answered but not yet
  # committed); the sweep reads the input as still pending, and blocks on that
  # row. When the answer commits, the sweep gets the row: it must find it
  # answered and write nothing.
  describe "the timeout sweep against an answer that commits first" do
    setup %{config: config} do
      # The sweep is its own process: it needs a real connection too.
      Sandbox.mode(@repo, :auto)
      on_exit(fn -> Sandbox.mode(@repo, :manual) end)
      start_supervised!({TimeoutWorker, config: config, interval: 3_600_000})
      :ok
    end

    defp expire(id, name) do
      past = DateTime.add(DateTime.utc_now(), -60, :second)

      committed(fn ->
        @repo.update_all(
          from(p in PendingInput, where: p.workflow_id == ^id and p.input_name == ^name),
          set: [timeout_at: past]
        )
      end)
    end

    defp hold_resume(id, millis) do
      committed(fn ->
        @repo.query!("""
        CREATE FUNCTION durable.hold_resume_atomic_input() RETURNS trigger AS $$
        BEGIN PERFORM pg_sleep(#{millis} / 1000.0); RETURN NEW; END $$ LANGUAGE plpgsql
        """)

        @repo.query!("""
        CREATE TRIGGER hold_resume_atomic_input BEFORE UPDATE ON durable.workflow_executions
        FOR EACH ROW
        WHEN (OLD.id = '#{id}' AND OLD.status = 'waiting' AND NEW.status = 'pending')
        EXECUTE FUNCTION durable.hold_resume_atomic_input()
        """)
      end)
    end

    defp backends(condition) do
      committed(fn ->
        %{rows: [[count]]} =
          @repo.query!("""
          SELECT count(*) FROM pg_stat_activity
          WHERE datname = current_database() AND #{condition}
          """)

        count
      end)
    end

    # The sweep, run to its end while an answer to `name` is held in its
    # transaction and then let go.
    defp sweep_during_answer(id, name, answer, config) do
      expire(id, name)
      hold_resume(id, 2_000)

      answering =
        Task.async(fn -> committed(fn -> Durable.provide_input(id, name, answer) end) end)

      assert_eventually(fn -> backends("wait_event = 'PgSleep'") >= 1 end, 5_000, 10)

      TimeoutWorker.check_timeouts(config.name)
      assert_eventually(fn -> backends("wait_event_type = 'Lock'") >= 1 end, 5_000, 10)

      assert Task.await(answering, 15_000) == :ok
      # The sweep is a cast: this call returns once it has finished.
      :sys.get_state(TimeoutWorker.worker_name(config.name))
    end

    test "an answered input stays answered, and the run isn't resumed by the timeout", %{
      config: config
    } do
      id = waiting(AsksTwice, config)
      answer = %{"approved" => true}

      sweep_during_answer(id, "first", answer, config)

      assert [%{status: :completed, response: ^answer}] = inputs(id, "first")
      pending = run(id)
      assert pending.status == :pending
      assert pending.context["first"] == answer

      # The run goes on to the second gate; a later sweep leaves it alone.
      assert run_on(id, config).status == :waiting
      assert [%{status: :pending}] = inputs(id, "second")
      expire(id, "second")
      committed(fn -> @repo.update_all(PendingInput, set: [timeout_at: nil]) end)

      TimeoutWorker.check_timeouts(config.name)
      :sys.get_state(TimeoutWorker.worker_name(config.name))

      assert [%{status: :completed, response: ^answer}] = inputs(id, "first")
      assert [%{status: :pending, response: nil}] = inputs(id, "second")
      waiting = run(id)
      assert waiting.status == :waiting
      assert waiting.context["first"] == answer
    end

    test "the fail outcome doesn't cancel a run whose input was answered", %{config: config} do
      id = waiting(FailsOnTimeout, config)
      answer = %{"approved" => true}

      sweep_during_answer(id, "first", answer, config)

      assert [%{status: :completed, response: ^answer}] = inputs(id, "first")
      resumed = run(id)
      assert resumed.status == :pending
      assert resumed.error == nil
      assert resumed.context["first"] == answer

      done = run_on(id, config)
      assert done.status == :waiting
      assert [%{status: :pending}] = inputs(id, "second")
    end

    # An input still open on a run that is waiting at a later gate: the sweep
    # closes the input, but the run's wait isn't that one, so the run is left.
    test "a timeout of an earlier gate's input doesn't touch the run's current wait", %{
      config: config
    } do
      id = waiting(AsksTwice, config)
      assert committed(fn -> Durable.provide_input(id, "first", %{"n" => 1}) end) == :ok
      assert run_on(id, config).status == :waiting
      before = run(id)

      # Re-open the first input, expired.
      committed(fn ->
        @repo.update_all(
          from(p in PendingInput, where: p.workflow_id == ^id and p.input_name == "first"),
          set: [status: :pending, timeout_at: DateTime.add(DateTime.utc_now(), -60, :second)]
        )
      end)

      TimeoutWorker.check_timeouts(config.name)
      :sys.get_state(TimeoutWorker.worker_name(config.name))

      assert [%{status: :timeout}] = inputs(id, "first")
      assert [%{status: :pending, response: nil}] = inputs(id, "second")
      after_sweep = run(id)
      assert after_sweep.status == :waiting
      assert after_sweep.context == before.context
      assert after_sweep.current_step == before.current_step
    end
  end
end
