# frozen_string_literal: true

require 'temporalio/client'
require 'temporalio/error'
require 'temporalio/testing'
require 'temporalio/worker'
require 'temporalio/worker/workflow_replayer'
require 'temporalio/workflow'
require 'test'
require 'timeout'

# Tests for workflow fibers hitting thread-level blocking primitives (e.g. a process-global mutex shared with
# non-workflow threads such as Google Protobuf's object cache mutex which the default illegal call tracer allows).
# Such a contended blocker must not cause the fiber to be parked across an activation boundary, otherwise the
# activation completes with a partial command set which corrupts history (commands land in a later workflow task,
# where no replay can ever produce the same boundary) or hangs the workflow entirely.
class WorkerWorkflowSchedulerBlockTest < Test
  class SchedulerBlockActivity < Temporalio::Activity::Definition
    def execute(index)
      "act-#{index}"
    end
  end

  class SchedulerBlockWorkflow < Temporalio::Workflow::Definition
    # Process-global state shared with non-workflow threads, standing in for things like Google Protobuf's
    # process-global object cache mutex, which the default illegal call tracer explicitly allows in workflow code.
    SHARED_MUTEX = ::Mutex.new
    REACHED_MUTEX = ::Queue.new

    def execute(count)
      futures = Array.new(count) do |i|
        Temporalio::Workflow::Future.new do
          # Tracing disabled to simulate an allowed foreign sync primitive (like the protobuf mutex whitelist)
          Temporalio::Workflow::Unsafe.illegal_call_tracing_disabled do
            REACHED_MUTEX << i
            SHARED_MUTEX.synchronize {} # rubocop:disable Lint/EmptyBlock
          end
          Temporalio::Workflow.execute_activity(SchedulerBlockActivity, i, start_to_close_timeout: 30)
        end
      end
      futures.map(&:wait)
    end

    workflow_signal
    def poke
      # No-op, used only to force a new workflow task
    end
  end

  def setup
    SchedulerBlockWorkflow::REACHED_MUTEX.clear
  end

  # Holds SHARED_MUTEX from a dedicated thread (mutex ownership is per-thread and test blocks may run on other
  # threads). Yields a release proc that unblocks the holder thread and waits for it to release the mutex.
  def with_held_mutex(&)
    acquired = ::Queue.new
    release = ::Queue.new
    holder = Thread.new do
      SchedulerBlockWorkflow::SHARED_MUTEX.synchronize do
        acquired << true
        release.pop
      end
    end
    acquired.pop
    releaser = lambda do
      release << true
      holder.join
    end
    begin
      yield releaser
    ensure
      release << true unless release.closed?
      holder.join
    end
  end

  # A workflow fiber blocking on a foreign mutex contended by another thread must stay within its workflow task:
  # all activity commands appear in the first workflow task, the workflow completes, and the history replays
  # cleanly.
  def test_foreign_mutex_contention_keeps_commands_in_same_task
    history = with_held_mutex do |release_mutex|
      # Cache disabled so every workflow task fully replays, like a worker fleet restart/eviction would
      execute_workflow(
        SchedulerBlockWorkflow, 3,
        activities: [SchedulerBlockActivity],
        max_cached_workflows: 0
      ) do |handle|
        # Wait until the first workflow fiber is about to hit the contended mutex, keep it held briefly so the
        # workflow task is processed while the fiber is blocked, then release from the holder thread. The hold
        # cannot be event-driven (there is no signal for "fiber is now blocked on the mutex") and must stay well
        # below the 2s deadlock detection timeout.
        Timeout.timeout(10) { SchedulerBlockWorkflow::REACHED_MUTEX.pop }
        sleep(0.5)
        release_mutex.call

        # Wait for the first workflow task to complete, then check whether it carried the activity commands
        assert_eventually do
          assert handle.fetch_history_events.any?(&:workflow_task_completed_event_attributes)
        end
        if handle.fetch_history_events.none?(&:activity_task_scheduled_event_attributes)
          # The blocked fiber was parked across the activation boundary: its commands were flushed partially or
          # not at all, and the cross-thread unblock cannot wake it, so the workflow is hung. Demonstrate the
          # resulting history corruption by forcing a new workflow task: the lost activity commands land in the
          # wrong task (or replay diverges), which no replay can ever match, permanently failing workflow tasks.
          handle.signal(SchedulerBlockWorkflow.poke)
          failed_event = assert_eventually_task_fail(handle:)
          flunk(
            'Workflow hung: first workflow task completed without scheduling any of the 3 activities. ' \
            'Forcing a new workflow task surfaced the history corruption: ' \
            "#{failed_event.workflow_task_failed_event_attributes.failure.message}"
          )
        end

        assert_equal %w[act-0 act-1 act-2], Timeout.timeout(20) { handle.result }

        # All activities must have been scheduled by the first workflow task, before any later events
        events = handle.fetch_history_events.to_a
        first_task_completed_id = events.find(&:workflow_task_completed_event_attributes)&.event_id || raise
        scheduled = events.select(&:activity_task_scheduled_event_attributes)
        assert_equal 3, scheduled.size
        scheduled.each { |e| assert_equal first_task_completed_id + scheduled.index(e) + 1, e.event_id }

        handle.fetch_history
      end
    end

    # History must replay without nondeterminism
    assert_nil Temporalio::Worker::WorkflowReplayer
      .new(workflows: [SchedulerBlockWorkflow])
      .replay_workflow(history, raise_on_replay_failure: false)
      .replay_failure
  end

  # A foreign blocker that stays contended past the deadlock detection timeout must surface as a visible,
  # retryable workflow task failure (not a completed task with partial commands), and the workflow must recover
  # once the blocker is released.
  def test_foreign_mutex_held_past_deadlock_timeout_fails_task_then_recovers
    history = with_held_mutex do |release_mutex|
      execute_workflow(
        SchedulerBlockWorkflow, 3,
        activities: [SchedulerBlockActivity]
      ) do |handle|
        # Wait until the first workflow fiber is about to hit the contended mutex, then keep the mutex held until
        # deadlock detection fails the workflow task
        Timeout.timeout(10) { SchedulerBlockWorkflow::REACHED_MUTEX.pop }
        assert_eventually_task_fail(handle:, message_contains: 'Potential deadlock detected')

        # No partial command set may have been flushed by the failed tasks
        refute handle.fetch_history_events.any?(&:activity_task_scheduled_event_attributes)

        # After release, a workflow task retry must complete the workflow normally
        release_mutex.call
        assert_equal %w[act-0 act-1 act-2], Timeout.timeout(30) { handle.result }
        handle.fetch_history
      end
    end

    # History must replay without nondeterminism
    assert_nil Temporalio::Worker::WorkflowReplayer
      .new(workflows: [SchedulerBlockWorkflow])
      .replay_workflow(history, raise_on_replay_failure: false)
      .replay_failure
  end
end
