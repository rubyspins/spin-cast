# frozen_string_literal: true

# Verifies:
# 1. Puma with 2 workers: a POST on worker B reaches a WebSocket on worker A, exact-once.
#    Prints both process ids.
# 2. ThreadListener clean shutdown leaves no thread or open database connection behind.

require "json"
require "fileutils"
require "spinoff"
require "spin_cast/puma"
require_relative "../support/ws_client"

include WsTestClient

ROOT = File.expand_path("../..", __dir__)
ROAD_LIB = ENV.fetch("ROAD_LIB") { File.join(Gem::Specification.find_by_name("spin-road").full_gem_path, "lib") }
SPINOFF_LIB = ENV.fetch("SPINOFF_LIB") { File.join(Gem::Specification.find_by_name("spin-off").full_gem_path, "lib") }

def post_msg(port, msg)
  s = TCPSocket.new("127.0.0.1", port)
  s.write("POST /broadcast?msg=#{msg} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
  body = s.read.split("\r\n\r\n", 2).last
  JSON.parse(body)["pid"]
ensure
  s&.close
end

db_path = File.join(ROOT, "build", "puma-test-#{Process.pid}.sqlite3")
FileUtils.mkdir_p(File.dirname(db_path))
FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])

boot_db = Spinoff.sqlite(db_path, journal_mode: "wal", busy_timeout: 5000)
SpinCast.install(boot_db)
boot_db.close

# Part 1: ThreadListener clean shutdown check (no leaked thread or open connection)
threads_before = Thread.list.count(&:alive?)
opened_db = nil
tl = SpinCast::Puma.start(interval: 0.02) do
  opened_db = Spinoff.sqlite(db_path)
end
raise "expected listener thread alive" unless tl.alive?
raise "expected 1 additional thread" unless Thread.list.count(&:alive?) == threads_before + 1

tl.stop
raise "expected listener thread stopped" if tl.alive?
raise "expected thread count back to #{threads_before}, got #{Thread.list.count(&:alive?)}" unless Thread.list.count(&:alive?) == threads_before

closed = false
begin
  opened_db.data_version
rescue StandardError
  closed = true
end
raise "expected database closed on stop" unless closed

puts "PASS [puma-thread] start/stop leaves 0 threads and closes DB connection"

# A database that cannot be opened yet, then has no table yet: the listener keeps trying on one connection
late_path = File.join(ROOT, "build", "puma-late-#{Process.pid}.sqlite3")
FileUtils.rm_f(Dir["#{late_path}*"])
attempts = 0
tl = SpinCast::Puma.start(interval: 0.01) do
  attempts += 1
  Spinoff.sqlite(attempts == 1 ? File.join(ROOT, "build", "no-such-folder", "x.sqlite3") : late_path)
end
sleep 0.2
raise "expected the listener to keep trying" unless tl.alive?

late_db = Spinoff.sqlite(late_path)
heard = Queue.new
Road::BROADCAST.subscribe("late", Class.new do
  define_method(:closed?) { false }
  define_method(:deliver_broadcast) do |m, *_|
    heard << m
    true
  end
end.new)
SpinCast.install(late_db)
sleep 0.1
SpinCast.broadcast(late_db, "late", "after-install")
sleep 0.1
tl.stop
late_db.close
raise "expected 2 connection attempts, got #{attempts}" unless attempts == 2
raise "expected one message, got #{heard.size}" unless heard.size == 1 && heard.pop == "after-install"

FileUtils.rm_f(Dir["#{late_path}*"])
puts "PASS [puma-late-database] the listener waited for the database and its table on one connection"

# Part 2: Real Puma cluster with 2 workers
port = free_port
rubylib = [File.join(ROOT, "lib"), ROAD_LIB, SPINOFF_LIB, ENV["RUBYLIB"]].compact.join(File::PATH_SEPARATOR)
puma_pid = Process.spawn(
  {
    "PORT" => port.to_s,
    "DB_PATH" => db_path,
    "RUBYLIB" => rubylib,
    "BUNDLE_GEMFILE" => nil,
    "RUBYOPT" => nil
  },
  "puma",
  "-C", File.join(ROOT, "test/support/puma_config.rb"),
  File.join(ROOT, "test/support/puma_app.ru"),
  out: File::NULL,
  err: $stderr
)

ws_sock = nil
begin
  Timeout.timeout(25) do
    # Wait until Puma is accepting requests
    loop do
      s = connect(port)
      s.write("GET /up HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
      resp = s.read
      s.close
      break if resp.include?("200 OK")

      sleep 0.05
    end

    ws_sock = connect(port)
    upgrade_ws(ws_sock, "/ws")
    ws_pid = read_text(ws_sock).sub("worker:", "").to_i

    # Send POSTs concurrently in small bursts until one hits the OTHER Puma worker
    post_pid = nil
    sent_label = nil
    20.times do |round|
      labels = Array.new(6) { |i| "puma-msg-#{round}-#{i}" }
      pids = labels.map { |lbl| Thread.new { [lbl, post_msg(port, lbl)] } }.map(&:value)
      hit = pids.find { |_lbl, pid| pid && pid != ws_pid }
      # Drain all frames sent in this round
      received = []
      labels.length.times { received << read_text(ws_sock) }
      # Verify exact-once for every label in this round
      raise "Puma delivery mismatch: expected #{labels.sort.inspect}, got #{received.sort.inspect}" unless received.sort == labels.sort

      if hit
        sent_label, post_pid = hit
        break
      end
    end

    raise "Could not hit a different Puma worker than ws_pid=#{ws_pid}" unless post_pid && post_pid != ws_pid

    # Ensure no duplicate arrives after 200ms
    extra = IO.select([ws_sock], nil, nil, 0.2)
    raise "Unexpected duplicate frame on Puma WebSocket!" if extra

    puts "PASS [puma-2-workers] POST on worker pid=#{post_pid} reached WebSocket on worker pid=#{ws_pid} exact-once (#{sent_label})"
  end
ensure
  begin
    ws_sock&.close
  rescue StandardError
    nil
  end
  begin
    Process.kill("TERM", puma_pid)
  rescue StandardError
    nil
  end
  begin
    Process.wait(puma_pid)
  rescue StandardError
    nil
  end
  FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])
end
