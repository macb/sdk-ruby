# frozen_string_literal: true

require 'temporalio'
require 'temporalio/cancellation'
require 'temporalio/error'
require 'temporalio/internal/worker/workflow_instance'
require 'temporalio/workflow'
require 'timeout'

module Temporalio
  module Internal
    module Worker
      class WorkflowInstance
        # Deterministic {::Fiber::Scheduler} implementation.
        class Scheduler
          # Instance variable set on objects (e.g. the targets wrapped by {Workflow::Mutex} and similar) whose
          # blocking is known to be workflow safe and therefore may durably park a workflow fiber across activations
          # (their unblock always comes from another workflow fiber). Blocking on any other (i.e. foreign,
          # potentially cross-thread) object blocks the thread natively instead, see {#block}.
          DURABLE_BLOCKER_IVAR = :@__temporalio_workflow_durable_blocker

          def initialize(instance)
            @instance = instance
            @fibers = []
            @ready = []
            @wait_conditions = {}
            @wait_condition_counter = 0
            # State for native thread blocking on foreign blockers. Unlike everything above, these may be accessed
            # from other threads (the thread releasing a contended foreign mutex calls unblock), so access is
            # guarded by a real mutex.
            @native_blocks_mutex = ::Mutex.new
            @native_block_signals = {}
            @native_block_pending_unblocks = []
          end

          def context
            @instance.context
          end

          def run_until_all_yielded
            # Clear any interrupt state possibly left over from a previous event loop run
            @native_block_interrupt = nil
            loop do
              # Run all fibers until all yielded
              while (fiber = @ready.shift)
                fiber.resume
                check_native_block_interrupt
              end

              # Find the _first_ resolvable wait condition and if there, resolve it, and loop again, otherwise return.
              # It is important that we both let fibers get all settled _before_ this and only allow a _single_ wait
              # condition to be satisfied before looping. This allows wait condition users to trust that the line of
              # code after the wait condition still has the condition satisfied.
              # @type var cond_fiber: Fiber?
              cond_fiber = nil
              cond_result = nil
              @wait_conditions.each do |seq, cond|
                # Evaluate condition or skip if not true
                next unless (cond_result = cond.first.call)

                # There have been reports of this fiber being completed already, so we make sure not to process if it
                # has, but we still delete it
                deleted_cond = @wait_conditions.delete(seq)
                next unless deleted_cond&.last&.alive?

                cond_fiber = deleted_cond.last
                break
              end
              return unless cond_fiber

              cond_fiber.resume(cond_result)
              check_native_block_interrupt
            end
          end

          def wait_condition(cancellation:, &block)
            raise Workflow::InvalidWorkflowStateError, 'Cannot wait in this context' if @instance.context_frozen

            if cancellation&.canceled?
              raise Error::CanceledError,
                    cancellation.canceled_reason || 'Wait condition canceled before started'
            end

            seq = (@wait_condition_counter += 1)
            @wait_conditions[seq] = [block, Fiber.current]

            # Add a cancellation callback
            cancel_callback_key = cancellation&.add_cancel_callback do
              # Only if the condition is still present
              cond = @wait_conditions.delete(seq)
              if cond&.last&.alive?
                cond&.last&.raise(Error::CanceledError.new(cancellation&.canceled_reason || 'Wait condition canceled'))
              end
            end

            # This blocks until a resume is called on this fiber
            result = begin
              Fiber.yield
            ensure
              # Remove pending
              @wait_conditions.delete(seq)
            end

            # Remove cancellation callback (only needed on success)
            cancellation&.remove_cancel_callback(cancel_callback_key) if cancel_callback_key

            result
          end

          def stack_trace
            # Collect backtraces of known fibers, separating with a blank line. We make sure to remove any lines that
            # reference Temporal paths, and we remove any empty backtraces.
            dir_path = @instance.illegal_call_tracing_disabled { File.dirname(Temporalio._root_file_path) }
            @fibers.map do |fiber|
              fiber.backtrace.reject { |s| s.start_with?(dir_path) }.join("\n")
            end.reject(&:empty?).join("\n\n")
          end

          ###
          # Fiber::Scheduler methods
          #
          # Note, we do not implement many methods here such as io_read and
          # such. While it might seem to make sense to implement them and
          # raise, we actually want to default to the blocking behavior of them
          # not being present. This is so advanced things like logging still
          # work inside of workflows. So we only implement the bare minimum.
          ###

          def block(blocker, timeout = nil)
            # TODO(cretz): Make the blocker visible in the stack trace?

            # Only blockers explicitly marked workflow safe (e.g. Workflow::Mutex/Queue/SizedQueue targets) may
            # durably park the fiber, because their unblock deterministically comes from another workflow fiber
            # (possibly in a later activation). Any other blocker is a foreign thread-level primitive (e.g. a
            # process-global mutex such as Google Protobuf's object cache mutex) whose unblock can come from a
            # non-workflow thread at any time. Parking the fiber for those is dangerous: if the unblock arrives
            # after the event loop drains, the activation completes with a partial command set which corrupts
            # history (nondeterminism on replay) or hangs the workflow. Instead we block the thread natively, which
            # is the same behavior as without a fiber scheduler and keeps command generation deterministic. A
            # never-released foreign blocker is then surfaced by deadlock detection as a retryable task failure.
            if blocker&.instance_variable_defined?(DURABLE_BLOCKER_IVAR)
              # We just yield because unblock will resume this. We will just wrap in timeout if needed.
              if timeout
                begin
                  Workflow.timeout(timeout) { Fiber.yield }
                  return true
                rescue Timeout::Error
                  return false
                end
              else
                Fiber.yield
                return true
              end
            end

            # Native thread-level block. Tracing is disabled since we use otherwise-illegal synchronization
            # primitives, and Fiber.blocking ensures none of the blocking calls herein re-enter this scheduler.
            @instance.illegal_call_tracing_disabled do
              Fiber.blocking do
                fiber = Fiber.current
                signal = @native_blocks_mutex.synchronize do
                  # An unblock may have raced ahead of us (e.g. a mutex can be released between waiter registration
                  # and the block call), in which case do not wait at all
                  if @native_block_pending_unblocks.delete(fiber)
                    nil
                  else
                    @native_block_signals[fiber] = ::Queue.new
                  end
                end
                if signal
                  begin
                    # Timeout pop returns nil on timeout, meaning the blocker did not unblock us in time
                    !signal.pop(timeout:).nil?
                  rescue Exception => e # rubocop:disable Lint/RescueException
                    # The only way this pop raises is an external interrupt on this thread (e.g. the deadlock
                    # detector's Thread#raise). Such an interrupt must abort the whole event loop, but user code in
                    # this fiber may swallow the exception as it unwinds (e.g. a future captures all exceptions as
                    # its failure), so it is recorded here and re-raised by the event loop after the fiber settles,
                    # see run_until_all_yielded.
                    @native_block_interrupt ||= e
                    raise
                  ensure
                    @native_blocks_mutex.synchronize { @native_block_signals.delete(fiber) }
                  end
                else
                  true
                end
              end
            end
          end

          def close
            # Nothing to do here, lifetime of scheduler is controlled by the instance
          end

          def fiber(&block)
            if @instance.context_frozen
              raise Workflow::InvalidWorkflowStateError, 'Cannot schedule fibers in this context'
            end

            fiber = Fiber.new do
              block.call # steep:ignore
            ensure
              @fibers.delete(Fiber.current)
            end
            @fibers << fiber
            @ready << fiber
            fiber
          end

          def fiber_interrupt(fiber, exception)
            fiber.raise(exception) if fiber.alive?
          end

          def io_wait(io, events, timeout)
            # Do not allow if IO disabled
            unless @instance.io_enabled
              raise Workflow::NondeterminismError,
                    'Cannot perform IO from inside a workflow. If this is known to be safe, ' \
                    'the code can be run in a Temporalio::Workflow::Unsafe.durable_scheduler_disabled ' \
                    'or Temporalio::Workflow::Unsafe.io_enabled block.'
            end

            # Use regular Ruby behavior of blocking this thread. There is no Ruby implementation of io_wait we can just
            # delegate to at this time (or default scheduler or anything like that), so we had to implement this
            # ourselves.
            readers = events.nobits?(IO::READABLE) ? nil : [io]
            writers = events.nobits?(IO::WRITABLE) ? nil : [io]
            priority = events.nobits?(IO::PRIORITY) ? nil : [io]
            ready = IO.select(readers, writers, priority, timeout) # steep:ignore

            result = 0
            unless ready.nil?
              result |= IO::READABLE if ready[0]&.include?(io)
              result |= IO::WRITABLE if ready[1]&.include?(io)
              result |= IO::PRIORITY if ready[2]&.include?(io)
            end
            result
          end

          def kernel_sleep(duration = nil)
            Workflow.sleep(duration)
          end

          def process_wait(pid, flags)
            raise NotImplementedError, 'Cannot wait on other processes in workflows'
          end

          def timeout_after(duration, exception_class, *exception_arguments, &)
            context.timeout(duration, exception_class, *exception_arguments, summary: 'Timeout timer', &)
          end

          def unblock(blocker, fiber)
            # See block: durable blockers park the fiber and are always unblocked from this thread, foreign blockers
            # block natively and may be unblocked from any thread
            if blocker&.instance_variable_defined?(DURABLE_BLOCKER_IVAR)
              @ready << fiber
            else
              signal_native_unblock = lambda do
                Fiber.blocking do
                  @native_blocks_mutex.synchronize do
                    signal = @native_block_signals[fiber]
                    if signal
                      signal << true
                    else
                      @native_block_pending_unblocks << fiber
                    end
                  end
                end
              end
              # This may be invoked on a different workflow thread than the blocked fiber's (e.g. that thread
              # releasing a contended foreign mutex), in which case that thread's own illegal call tracing must be
              # disabled around our use of thread synchronization primitives
              calling_scheduler = Fiber.scheduler
              if calling_scheduler.is_a?(Scheduler) # steep:ignore
                calling_scheduler._illegal_call_tracing_disabled(&signal_native_unblock) # steep:ignore
              else
                signal_native_unblock.call
              end
            end
          end

          # @!visibility private
          def _illegal_call_tracing_disabled(&)
            @instance.illegal_call_tracing_disabled(&)
          end

          private

          # Re-raise an interrupt that was delivered to a natively blocked fiber but possibly swallowed by user code
          # while unwinding that fiber
          def check_native_block_interrupt
            interrupt = @native_block_interrupt
            return unless interrupt

            @native_block_interrupt = nil
            raise interrupt
          end
        end
      end
    end
  end
end
