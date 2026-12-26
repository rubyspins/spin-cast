# frozen_string_literal: true

# Benchmarks SpinCast on SQLite and PostgreSQL:
# 1. Idle listener.poll cost (us/poll, queries/sec, ms/sec at 50ms default interval)
# 2. Cost of one SpinCast.broadcast:
#    - SQLite standalone vs inside an existing transaction
#    - SQLite while a separate process is actively writing to another table
#    - PostgreSQL standalone vs inside an existing transaction
# 3. End-to-end delivery delay (median and p95, n=80 staggered messages, 50ms poll)
#    on SQLite and PostgreSQL, CRuby and native Spinel.

require "socket"
require "timeout"
require "fileutils"
require "open3"
require "spinoff"
require "spinoff/postgres"
require "spin_cast"

ROOT = File.expand_path("..", __dir__)
ROAD_LIB = ENV.fetch("ROAD_LIB", File.expand_path("../spin-road/lib", ROOT))
SPINOFF_LIB = ENV.fetch("SPINOFF_LIB", File.expand_path("../gems/rubyspins/spinoff/lib", ROOT))
SPINEL_ROOT = ENV.fetch("SPINEL_ROOT", File.expand_path("~/.cache/spin-road/spinel/darwin-arm64-7783a8c658624987a17529aa9d43abe7e44e7f15"))
PG_URL = ENV.fetch("SPIN_CAST_PG_URL", "postgres://postgres:postgres@127.0.0.1:55449/spin_cast_test")

def pct(sorted, p)
  sorted[((sorted.length - 1) * p).ceil]
end

def stats_us(times_ns)
  s = times_ns.map { |ns| ns / 1_000.0 }.sort
  format("min=%.1fus median=%.1fus p95=%.1fus max=%.1fus", s.first, pct(s, 0.5), pct(s, 0.95), s.last)
end

def stats_ms(times_ms)
  s = times_ms.sort
  format("min=%.2fms median=%.2fms p95=%.2fms max=%.2fms", s.first, pct(s, 0.5), pct(s, 0.95), s.last)
end

def free_port
  TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
end

def connect(port)
  Timeout.timeout(10) do
    loop do
      break TCPSocket.new("127.0.0.1", port)
    rescue Errno::ECONNREFUSED
      sleep 0.02
    end
  end
end

def upgrade_ws(sock, path)
  sock.write("GET #{path} HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n" \
             "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n" \
             "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
  status = sock.gets
  nil while (line = sock.gets) && line != "\r\n"
  raise "no upgrade: #{status.inspect}" unless status&.start_with?("HTTP/1.1 101")
end

def read_text(sock)
  head = sock.read(2)
  opcode, length = head.unpack("CC")
  length = sock.read(2).unpack1("n") if length == 126
  length = sock.read(8).unpack1("Q>") if length == 127
  payload = sock.read(length)
  opcode == 129 ? payload : read_text(sock)
end

FileUtils.mkdir_p(File.join(ROOT, "build"))
sqlite_path = File.join(ROOT, "build/bench-#{Process.pid}.sqlite3")
FileUtils.rm_f([sqlite_path, "#{sqlite_path}-wal", "#{sqlite_path}-shm"])

sq = Spinoff.sqlite(sqlite_path, busy_timeout: 5000)
SpinCast.install(sq)
sq.create_table?(:busy_work) do |t|
  t.primary_key :id
  t.text :payload, null: false
end

pg = Spinoff.postgres(PG_URL)
SpinCast.install(pg)
pg[SpinCast::TABLE].delete

puts "=== 1. Idle listener.poll cost (50 ms default interval = 20 queries/sec) ==="
[
  ["SQLite", sq, 5_000],
  ["PostgreSQL", pg, 1_000],
].each do |name, db, iters|
  listener = SpinCast::Listener.new(db, retain: 0, prune_every: 0) { |*| nil }
  100.times { listener.poll }
  times = Array.new(iters) do
    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond)
    listener.poll
    Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond) - t0
  end
  med_us = pct(times.sort, 0.5) / 1_000.0
  puts format("  %-12s: %s  (at 20 qps = %.3f ms/s)", name, stats_us(times), med_us * 20.0 / 1000.0)
end

puts "\n=== 2. Cost of one SpinCast.broadcast ==="
payload = %(<turbo-stream action="append" target="items"><template><li id="i_1">Hello world</li></template></turbo-stream>)

# SQLite standalone (auto-commit)
50.times { SpinCast.broadcast(sq, "room", payload) }
sq_alone = Array.new(500) do
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond)
  SpinCast.broadcast(sq, "room", payload)
  Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond) - t0
end
puts "  SQLite standalone (autocommit)        : #{stats_us(sq_alone)}"

# SQLite inside an existing transaction (just the extra INSERT, no extra fsync/commit)
sq_in_tx = Array.new(500) do |i|
  elapsed = 0
  sq.transaction do
    sq[:busy_work].insert(payload: "row-#{i}")
    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond)
    SpinCast.broadcast(sq, "room", payload)
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond) - t0
  end
  elapsed
end
puts "  SQLite inside existing tx (extra row) : #{stats_us(sq_in_tx)}"

# SQLite with a busy competing writer in another process
writer_script = File.join(ROOT, "build/busy_writer.rb")
File.write(writer_script, <<~RUBY)
  require "spinoff"
  db = Spinoff.sqlite(ENV.fetch("DB_PATH"), busy_timeout: 5000)
  stop = false
  Signal.trap("TERM") { stop = true }
  n = 0
  until stop
    begin
      db.transaction(immediate: true) do
        db[:busy_work].insert(payload: "busy-\#{n}-" + ("x" * 200))
      end
      n += 1
    rescue Spinoff::DatabaseBusy
      sleep 0.001
    end
  end
  puts "writer_commits=\#{n}"
  db.close
RUBY

wr_out_r, wr_out_w = IO.pipe
writer_pid = Process.spawn(
  { "DB_PATH" => sqlite_path },
  "ruby", "-I", SPINOFF_LIB, writer_script,
  out: wr_out_w, err: $stderr
)
wr_out_w.close
sleep 0.15 # let busy writer ramp up

busy_errors = 0
sq_busy = []
300.times do
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond)
  begin
    SpinCast.broadcast(sq, "room", payload)
    sq_busy << (Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond) - t0)
  rescue Spinoff::DatabaseBusy
    busy_errors += 1
  end
end

Process.kill("TERM", writer_pid)
Process.wait(writer_pid)
writer_summary = wr_out_r.read.strip
wr_out_r.close
puts "  SQLite under busy other-proc writer   : #{stats_us(sq_busy)} (busy_errors=#{busy_errors}, #{writer_summary})"

# PostgreSQL standalone
50.times { SpinCast.broadcast(pg, "room", payload) }
pg_alone = Array.new(500) do
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond)
  SpinCast.broadcast(pg, "room", payload)
  Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond) - t0
end
puts "  PostgreSQL standalone (autocommit)    : #{stats_us(pg_alone)}"

# PostgreSQL inside an existing transaction
pg_in_tx = Array.new(500) do
  elapsed = 0
  pg.transaction do
    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond)
    SpinCast.broadcast(pg, "room", payload)
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC, :nanosecond) - t0
  end
  elapsed
end
puts "  PostgreSQL inside existing tx         : #{stats_us(pg_in_tx)}"

# --- 3. End-to-end delivery delay (n=80 staggered messages, 50ms poll) ---
puts "\n=== 3. End-to-end delivery delay (50 ms poll, n=80 staggered messages) ==="

def measure_e2e(label:, server_cmd:, server_env:, channel:, count: 80, &send_one)
  port = free_port
  pid = Process.spawn(server_env.merge("BIND" => "127.0.0.1", "PORT" => port.to_s, "POLL_INTERVAL" => "0.05"),
                      *server_cmd, out: File::NULL, err: $stderr)
  sock = nil
  begin
    Timeout.timeout(30) do
      sock = connect(port)
      upgrade_ws(sock, "/ws")
      read_text(sock) # hello
      sleep 0.12 # let listener start

      delays = []
      reader_thread = Thread.new do
        count.times do
          msg = read_text(sock)
          recv_ns = Process.clock_gettime(Process::CLOCK_REALTIME, :nanosecond)
          sent_ns = msg[/sent_ns=(\d+)/, 1].to_i
          delays << (recv_ns - sent_ns) / 1_000_000.0
        end
      end

      count.times do |i|
        sleep((17 + ((i * 11) % 29)) / 1000.0) if i > 0
        sent_ns = Process.clock_gettime(Process::CLOCK_REALTIME, :nanosecond)
        send_one.call(channel, "seq=#{i} sent_ns=#{sent_ns}")
      end

      reader_thread.join
      puts format("  %-24s: %s", label, stats_ms(delays))
    end
  ensure
    sock&.close rescue nil
    Process.kill("TERM", pid) rescue nil
    Process.wait(pid) rescue nil
  end
end

measure_e2e(
  label: "SQLite CRuby (W=2)",
  server_cmd: ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_server.rb")],
  server_env: { "WORKERS" => "2", "DB_PATH" => sqlite_path },
  channel: "room"
) { |ch, msg| SpinCast.broadcast(sq, ch, msg) }

measure_e2e(
  label: "SQLite Native (W=2)",
  server_cmd: [File.join(ROOT, "build/road_server_native")],
  server_env: { "WORKERS" => "2", "DB_PATH" => sqlite_path },
  channel: "room"
) { |ch, msg| SpinCast.broadcast(sq, ch, msg) }

measure_e2e(
  label: "PostgreSQL CRuby",
  server_cmd: ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/pg_server.rb")],
  server_env: { "WORKERS" => "1", "SPIN_CAST_PG_URL" => PG_URL },
  channel: "shared"
) { |ch, msg| SpinCast.broadcast(pg, ch, msg) }

measure_e2e(
  label: "PostgreSQL Native",
  server_cmd: [File.join(ROOT, "build/pg_server_native")],
  server_env: { "WORKERS" => "1", "SPIN_CAST_PG_URL" => PG_URL },
  channel: "shared"
) { |ch, msg| SpinCast.broadcast(pg, ch, msg) }

sq.close
pg.close
FileUtils.rm_f([sqlite_path, "#{sqlite_path}-wal", "#{sqlite_path}-shm", writer_script])
