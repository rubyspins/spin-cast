# frozen_string_literal: true

require "spinoff"
require "road/broadcast"
require_relative "spin_cast/version"

module SpinCast
  TABLE = :spin_cast_messages
  DEFAULT_INTERVAL = 0.05
  DEFAULT_BATCH_SIZE = 100
  DEFAULT_GAP_WINDOW = 30.0
  DEFAULT_RETAIN = 300.0
  DEFAULT_PRUNE_EVERY = 30.0
  MAX_GAPS = 256
  MAX_BATCHES_PER_POLL = 10

  @init_count = (@init_count || 0) + 1

  def self.init_count = @init_count

  # Creates the spin_cast_messages table and its index if they do not exist.
  # Safe to call from migrations or at boot on both SQLite and PostgreSQL.
  def self.install(db)
    return if db.table_exists?(TABLE)

    db.create_table?(TABLE) do |t|
      t.primary_key :id
      t.string :channel, null: false
      t.text :message, null: false
      t.string :event
      t.string :event_id
      t.integer :created_ms, null: false
      t.index :created_ms
    end
    nil
  end

  # Validates channel, message, event, id and wire size against Road::Broadcast::MAX.
  # Raises ArgumentError when invalid or too large.
  def self.validate!(channel, message, event: nil, id: nil)
    unless channel.is_a?(String) && !channel.empty?
      raise ArgumentError, "broadcast channel must be a non-empty String"
    end
    raise ArgumentError, "broadcast channel must not contain a newline" if channel.include?("\n")
    raise ArgumentError, "broadcast message must be a String" unless message.is_a?(String)

    event_str = event.nil? ? nil : event.to_s
    id_str = id.nil? ? nil : id.to_s
    if event_str && (event_str.include?("\r") || event_str.include?("\n"))
      raise ArgumentError, "broadcast event must not contain CR or LF"
    end
    if id_str && (id_str.include?("\r") || id_str.include?("\n") || id_str.include?("\0"))
      raise ArgumentError, "broadcast id must not contain CR, LF or NUL"
    end

    packet_bytes = if event_str.nil? && id_str.nil?
                     2 + channel.bytesize + message.bytesize
                   else
                     4 + channel.bytesize + (event_str ? event_str.bytesize : 0) +
                       (id_str ? id_str.bytesize : 0) + message.bytesize
                   end
    raise ArgumentError, "broadcast over #{Road::Broadcast::MAX} bytes" if packet_bytes > Road::Broadcast::MAX

    nil
  end

  # Inserts one broadcast row via Spinoff. Inside a transaction it commits with the
  # caller's changes and sends nothing on rollback. Refuses invalid or oversized
  # messages before writing. Returns the inserted row id.
  def self.broadcast(db, channel, message, event: nil, id: nil)
    validate!(channel, message, event: event, id: id)
    event_str = event.nil? ? nil : event.to_s
    id_str = id.nil? ? nil : id.to_s
    now_ms = (Process.clock_gettime(Process::CLOCK_REALTIME) * 1000).to_i
    db[TABLE].insert(
      channel: channel,
      message: message,
      event: event_str,
      event_id: id_str,
      created_ms: now_ms
    ).to_i
  end

  # Deletes rows older than older_than seconds. Returns the number of rows deleted.
  def self.prune(db, older_than: DEFAULT_RETAIN, now_ms: nil)
    current_ms = now_ms.nil? ? (Process.clock_gettime(Process::CLOCK_REALTIME) * 1000).to_i : now_ms.to_i
    cutoff_ms = current_ms - (older_than * 1000).to_i
    db[TABLE].where(Spinoff[:created_ms] < cutoff_ms).delete.to_i
  end

  # Attaches one listener to a Road::Server in its single jobs process (server.every).
  # The connect block runs lazily after fork so no database connection crosses fork.
  def self.listen(server, interval: DEFAULT_INTERVAL, batch_size: DEFAULT_BATCH_SIZE,
                  gap_window: DEFAULT_GAP_WINDOW, retain: DEFAULT_RETAIN,
                  prune_every: DEFAULT_PRUNE_EVERY, &connect)
    raise ArgumentError, "SpinCast.listen needs a block that opens a database connection" if connect.nil?
    raise ArgumentError, "interval must be positive" unless interval.is_a?(Numeric) && interval > 0

    db = nil
    listener = nil
    bs = batch_size.to_i
    gw = gap_window.to_f
    rt = retain.to_f
    pe = prune_every.to_f
    server.every(interval.to_f) do
      begin
        if listener.nil?
          db = connect.call
          at_exit do
            begin
              db&.close
            rescue StandardError
              nil
            end
          end
          listener = Listener.new(
            db,
            batch_size: bs,
            gap_window: gw,
            retain: rt,
            prune_every: pe
          )
        end
        listener.poll
      rescue Spinoff::DatabaseBusy
        nil
      rescue Spinoff::Error => e
        warn "spin-cast: poll failed: #{e.class}: #{e.message}"
      end
    end
    server
  end

  # An open range of sequence ids that were skipped while an earlier transaction
  # had not committed yet (PostgreSQL).
  class Gap
    attr_reader :from_id, :to_id, :expires_at

    def initialize(from_id, to_id, expires_at)
      @from_id = from_id
      @to_id = to_id
      @expires_at = expires_at
    end
  end

  # Polls spin_cast_messages and delivers each committed row once through Road.broadcast
  # (or a custom block). Starts at the newest existing row so nothing is replayed.
  class Listener
    attr_reader :high_water, :skipped

    def initialize(db, batch_size: DEFAULT_BATCH_SIZE, gap_window: DEFAULT_GAP_WINDOW,
                   retain: DEFAULT_RETAIN, prune_every: DEFAULT_PRUNE_EVERY, &deliver)
      raise ArgumentError, "batch_size must be positive" unless batch_size.is_a?(Integer) && batch_size > 0

      @db = db
      @batch_size = batch_size
      @gap_window = gap_window.to_f
      @retain = retain.to_f
      @prune_every = prune_every.to_f
      @deliver = deliver
      @high_water = @db[TABLE].max(:id).to_i
      @gaps = []
      @skipped = 0
      @next_prune_at = Process.clock_gettime(Process::CLOCK_MONOTONIC) + @prune_every
      @new_query = @db[TABLE].where(Spinoff[:id] > Spinoff::ARG).order(:id).limit(@batch_size).query
      @gap_query = @db[TABLE].where((Spinoff[:id] >= Spinoff::ARG) & (Spinoff[:id] <= Spinoff::ARG)).order(:id).limit(@batch_size).query
    end

    def gap_count = @gaps.length

    def poll
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      delivered = check_gaps(now)
      delivered += read_new(now)
      maybe_prune(now)
      delivered
    end

    private

    def check_gaps(now)
      return 0 if @gaps.empty?

      delivered = 0
      remaining = []
      @gaps.each do |gap|
        next if now >= gap.expires_at

        rows = @gap_query.all(@db, gap.from_id, gap.to_id)
        if rows.empty?
          remaining << gap
          next
        end

        cursor = gap.from_id
        rows.each do |row|
          row_id = row["id"].to_i
          remaining << Gap.new(cursor, row_id - 1, gap.expires_at) if row_id > cursor
          cursor = row_id + 1
          delivered += 1 if deliver_row(row, row_id)
        end
        remaining << Gap.new(cursor, gap.to_id, gap.expires_at) if cursor <= gap.to_id
      end
      @gaps = remaining.length > MAX_GAPS ? remaining.last(MAX_GAPS) : remaining
      delivered
    end

    def read_new(now)
      delivered = 0
      batches = 0
      while batches < MAX_BATCHES_PER_POLL
        rows = @new_query.all(@db, @high_water)
        break if rows.empty?

        rows.each do |row|
          row_id = row["id"].to_i
          if @gap_window > 0.0 && row_id > @high_water + 1
            @gaps << Gap.new(@high_water + 1, row_id - 1, now + @gap_window)
            @gaps.shift if @gaps.length > MAX_GAPS
          end
          @high_water = row_id
          delivered += 1 if deliver_row(row, row_id)
        end
        batches += 1
        break if rows.length < @batch_size
      end
      delivered
    end

    def deliver_row(row, row_id)
      channel = row["channel"]
      message = row["message"]
      event = row["event"]
      event_id = row["event_id"]
      SpinCast.validate!(channel, message, event: event, id: event_id)
      ch = channel.to_s
      msg = message.to_s
      ev = event.nil? ? nil : event.to_s
      ev_id = event_id.nil? ? nil : event_id.to_s
      if @deliver
        @deliver.call(ch, msg, ev, ev_id)
      else
        Road.broadcast(ch, msg, event: ev, id: ev_id)
      end
      true
    rescue StandardError => e
      @skipped += 1
      warn "spin-cast: skipped row #{row_id}: #{e.class}: #{e.message}"
      false
    end

    def maybe_prune(now)
      return unless @retain > 0.0 && @prune_every > 0.0 && now >= @next_prune_at

      @next_prune_at = now + @prune_every
      SpinCast.prune(@db, older_than: @retain)
    rescue StandardError => e
      warn "spin-cast: prune failed: #{e.class}: #{e.message}"
    end
  end
end
