# frozen_string_literal: true

# CRuby / Puma helper: runs one SpinCast::Listener on a background thread per worker,
# with its own database connection, stopped and closed cleanly at shutdown.
# Kept out of lib/spin_cast.rb so native Road binaries never link a threaded runtime.

require_relative "../spin_cast"

module SpinCast
  module Puma
    # Background listener thread with its own database connection.
    class ThreadListener
      def initialize(interval: DEFAULT_INTERVAL, batch_size: DEFAULT_BATCH_SIZE,
                     gap_window: DEFAULT_GAP_WINDOW, retain: DEFAULT_RETAIN,
                     prune_every: DEFAULT_PRUNE_EVERY, &connect)
        raise ArgumentError, "ThreadListener needs a block that opens a database connection" if connect.nil?
        raise ArgumentError, "interval must be positive" unless interval.is_a?(Numeric) && interval > 0

        @interval = interval.to_f
        @batch_size = batch_size
        @gap_window = gap_window
        @retain = retain
        @prune_every = prune_every
        @connect = connect
        @mutex = Mutex.new
        @cond = ConditionVariable.new
        @stopping = false
        @ready = Queue.new
        @thread = nil
      end

      def start
        @mutex.synchronize do
          return self if @thread&.alive?

          @stopping = false
          @ready = Queue.new
          @thread = Thread.new { run_loop }
          @thread.name = "spin-cast-listener" if @thread.respond_to?(:name=)
        end
        err = @ready.pop
        raise err if err.is_a?(Exception)
        self
      end

      def alive?
        @mutex.synchronize { !@thread.nil? && @thread.alive? }
      end

      def stop(timeout: 5.0)
        thread = @mutex.synchronize do
          @stopping = true
          @cond.broadcast
          @thread
        end
        return nil if thread.nil?

        thread.join(timeout)
        @mutex.synchronize { @thread = nil }
        nil
      end

      private

      # start returns after the first attempt. A database that is down or has no table yet
      # is tried again, so the worker gets its updates later instead of never.
      def run_loop
        db = nil
        listener = nil
        failing = false
        told = false
        until stopping?
          begin
            db ||= @connect.call
            listener ||= Listener.new(
              db,
              batch_size: @batch_size,
              gap_window: @gap_window,
              retain: @retain,
              prune_every: @prune_every
            )
            listener.poll
            failing = false
          rescue Spinoff::DatabaseBusy
            nil
          rescue Spinoff::Error => e
            warn "spin-cast: poll failed, trying again: #{e.class}: #{e.message}" unless failing
            failing = true
          end
          @ready << :ok unless told
          told = true
          wait_interval
        end
      rescue StandardError => e
        @ready << e
        warn "spin-cast: listener thread failed: #{e.class}: #{e.message}"
      ensure
        begin
          db&.close
        rescue StandardError
          nil
        end
      end

      def stopping?
        @mutex.synchronize { @stopping }
      end

      def wait_interval
        @mutex.synchronize do
          @cond.wait(@mutex, @interval) unless @stopping
        end
      end
    end

    # Starts a ThreadListener and returns it. Call listener.stop at shutdown.
    def self.start(interval: DEFAULT_INTERVAL, batch_size: DEFAULT_BATCH_SIZE,
                   gap_window: DEFAULT_GAP_WINDOW, retain: DEFAULT_RETAIN,
                   prune_every: DEFAULT_PRUNE_EVERY, &connect)
      ThreadListener.new(
        interval: interval,
        batch_size: batch_size,
        gap_window: gap_window,
        retain: retain,
        prune_every: prune_every,
        &connect
      ).start
    end

    # Wires start/stop into a Puma config DSL (`config/puma.rb`):
    #
    #   require "spin_cast/puma"
    #   SpinCast::Puma.configure(self) { Spinoff.postgres(ENV.fetch("DATABASE_URL")) }
    #
    # Puma calls these hooks in cluster mode only. With `workers 0`, call SpinCast::Puma.start.
    def self.configure(puma_dsl, interval: DEFAULT_INTERVAL, batch_size: DEFAULT_BATCH_SIZE,
                       gap_window: DEFAULT_GAP_WINDOW, retain: DEFAULT_RETAIN,
                       prune_every: DEFAULT_PRUNE_EVERY, &connect)
      raise ArgumentError, "SpinCast::Puma.configure needs a block that opens a database connection" if connect.nil?

      listener = nil
      boot_hook = puma_dsl.respond_to?(:before_worker_boot) ? :before_worker_boot : :on_worker_boot
      shutdown_hook = puma_dsl.respond_to?(:before_worker_shutdown) ? :before_worker_shutdown : :on_worker_shutdown
      puma_dsl.public_send(boot_hook) do
        listener = SpinCast::Puma.start(
          interval: interval,
          batch_size: batch_size,
          gap_window: gap_window,
          retain: retain,
          prune_every: prune_every,
          &connect
        )
      end
      puma_dsl.public_send(shutdown_hook) do
        listener&.stop
        listener = nil
      end
      nil
    end
  end
end
