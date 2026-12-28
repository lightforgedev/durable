defmodule Durable.Integration.AtomicInputTest do
  @moduledoc """
  An answer to a wait and the run's move out of `:waiting` are one write: either
  both land or neither does (aegis-ie3nn.102). Taking the answer used to be its
  own commit, so a failure before the run was resumed left the input
  `:completed` and the run `:waiting` for good, and the decision was never
  delivered.
  """
  use Durable.IntegrationCase, async: false

  @moduletag :capture_log
  @moduletag timeout: 60_000

  alias Durable.Storage.Schemas.PendingInput
  alias Durable.Wait

  defmodule Asks do
    use Durable
    use Durable.Wait

    workflow "atomic_input_asks" do
      step :wait, fn data ->
        got = wait_for_input("answer", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "got", got)}
      end
    end
  end

  # Two waits one after the other, under different names.
  defmodule AsksTwice do
    use Durable
    use Durable.Wait

    workflow "atomic_input_asks_twice" do
      step :first, fn data ->
        got = wait_for_input("first", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "first", got)}
      end

      step :second, fn data ->
        got = wait_for_input("second", timeout: 3_600_000, timeout_value: "timed out")
        {:ok, Map.put(data, "second", got)}
      end
    end
  end

  setup do
    start_durable!(%{default: 4})
    :ok
  end

  defp waiting(workflow) do
    {:ok, id} = Durable.start(workflow, %{})
    await_status(id, :waiting)
    id
  end

  defp inputs(id, name),
    do:
      IntegrationRepo.all(
        from(p in PendingInput, where: p.workflow_id == ^id and p.input_name == ^name)
      )

  # The next wait is written once the run has moved on, a moment after the
  # answer that released it.
  defp await_input(id, name) do
    assert_eventually(fn -> match?([%{status: :pending}], inputs(id, name)) end, 5_000, 10)
  end

  describe "a failure between taking the answer and resuming the run" do
    test "leaves the input pending and the run waiting, so a retry delivers" do
      id = waiting(Asks)

      # The database refuses the write that would move this run out of :waiting.
      before_update!(
        "refuse_resume_atomic_input",
        "workflow_executions",
        "OLD.id = '#{id}' AND OLD.status = 'waiting' AND NEW.status = 'pending'",
        "RAISE EXCEPTION 'resume refused'"
      )

      assert_raise Postgrex.Error, ~r/resume refused/, fn ->
        Durable.provide_input(id, "answer", %{"approved" => true})
      end

      # Nothing of the answer was kept.
      assert [%{status: :pending, response: nil}] = inputs(id, "answer")
      run = get(id)
      assert run.status == :waiting
      refute Map.has_key?(run.context, "answer")

      IntegrationRepo.query!(
        "DROP TRIGGER refuse_resume_atomic_input ON durable.workflow_executions"
      )

      # The same answer, sent again, now gets through.
      assert Durable.provide_input(id, "answer", %{"approved" => true}) == :ok
      done = await_status(id, :completed)
      assert done.context["got"] == %{"approved" => true}
      assert [%{status: :completed, response: %{"approved" => true}}] = inputs(id, "answer")
    end
  end

  describe "the same answer many times at once" do
    test "resumes the run once" do
      id = waiting(Asks)

      results =
        1..6
        |> Enum.map(fn n ->
          Task.async(fn -> Durable.provide_input(id, "answer", %{"n" => n}) end)
        end)
        |> Task.await_many(10_000)

      run = await_status(id, :completed)

      assert Enum.frequencies(results) == %{:ok => 1, {:error, :not_found} => 5}
      assert [%{status: :completed, response: response}] = inputs(id, "answer")
      assert response == run.context["got"]

      # One resume: the step that waited ran to its end once.
      assert IntegrationRepo.aggregate(
               from(s in StepExecution, where: s.workflow_id == ^id and s.status == :completed),
               :count
             ) == 1
    end
  end

  describe "an answer for a wait the run has left" do
    test "doesn't touch the wait it is on now" do
      id = waiting(AsksTwice)
      await_input(id, "first")

      assert Wait.provide_input(id, "first", %{"n" => 1}) == :ok
      await_input(id, "second")
      assert get(id).status == :waiting

      # The first answer, sent again by a slow or retrying caller.
      assert Wait.provide_input(id, "first", %{"n" => "stale"}) == {:error, :not_found}

      assert [%{status: :completed, response: %{"n" => 1}}] = inputs(id, "first")
      assert [%{status: :pending, response: nil}] = inputs(id, "second")
      run = get(id)
      assert run.status == :waiting
      refute Map.has_key?(run.context, "second")

      # The wait it is on is still open, and gets its own answer.
      assert Wait.provide_input(id, "second", %{"n" => 2}) == :ok
      done = await_status(id, :completed)
      assert done.context["first"] == %{"n" => 1}
      assert done.context["second"] == %{"n" => 2}
    end
  end
end
