# frozen_string_literal: true

# Comprehensive PostgreSQL verification:
# 1. Real multi-connection out-of-order commits (2-way, 3-way, rolled-back gap + 150-row burst)
# 2. Rollback sends nothing, 60 KB UTF-8 arrives whole, bad row skipped, restart replays nothing, prune deletes old rows
# 3. Two separate Road servers sharing one PostgreSQL database both hear one message exact-once (CRuby AND native Spinel!)
# 4. No PostgreSQL connections leaked after server shutdown or ThreadListener stop

require "socket"
require "timeout"
require "open3"
require "fileutils"
require "spinoff"
require "spinoff/postgres"
require "spin_cast"
require "spin_cast/puma"

ROOT = File.expand_path("../..", __dir__)
ROAD_LIB = ENV.fetch("ROAD_LIB") { File.join(Gem::Specification.find_by_name("spin-road").full_gem_path, "lib") }
SPINOFF_LIB = ENV.fetch("SPINOFF_LIB") { File.join(Gem::Specification.find_by_name("spin-off").full_gem_path, "lib") }
SPINEL_BIN = if ENV["SPINEL_ROOT"] && !ENV["SPINEL_ROOT"].empty?
               File.join(ENV["SPINEL_ROOT"], "bin/spinel")
             else
               "spinel"
             end
PG_URL = ENV.fetch("SPIN_CAST_PG_URL", "postgres://postgres:postgres@127.0.0.1:55449/spin_cast_test")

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
  raise "unexpected EOF on websocket" unless head && head.bytesize == 2

  opcode, length = head.unpack("CC")
  length = sock.read(2).unpack1("n") if length == 126
  length = sock.read(8).unpack1("Q>") if length == 127
  payload = sock.read(length)
  opcode == 129 ? payload : read_text(sock)
end

def pg_conn_count(db)
  db[:pg_stat_activity].where(datname: "spin_cast_test").count
end

setup = Spinoff.postgres(PG_URL)
SpinCast.install(setup)
setup[SpinCast::TABLE].delete
baseline_conns = pg_conn_count(setup)

# --- 1. Multi-connection out-of-order commits + rolled-back gap + 150-row burst ---
reader = Spinoff.postgres(PG_URL)
tx1 = Spinoff.postgres(PG_URL)
tx2 = Spinoff.postgres(PG_URL)
tx3 = Spinoff.postgres(PG_URL)

received = []
listener = SpinCast::Listener.new(reader, batch_size: 50, gap_window: 5.0, retain: 0, prune_every: 0) do |ch, msg, _ev, _id|
  received << "#{ch}:#{msg}"
end

q1_in = Queue.new; q1_go = Queue.new
q2_in = Queue.new; q2_go = Queue.new
q3_in = Queue.new; q3_go = Queue.new

t1 = Thread.new { tx1.transaction { q1_in << SpinCast.broadcast(tx1, "pg", "tx1-slow"); q1_go.pop } }
id1 = q1_in.pop
t2 = Thread.new { tx2.transaction(rollback: true) { q2_in << SpinCast.broadcast(tx2, "pg", "tx2-rollback"); q2_go.pop } }
id2 = q2_in.pop
t3 = Thread.new { tx3.transaction { q3_in << SpinCast.broadcast(tx3, "pg", "tx3-mid"); q3_go.pop } }
id3 = q3_in.pop

# tx4 commits immediately (highest id)
id4 = SpinCast.broadcast(setup, "pg", "tx4-fast")
raise "expected id1 < id2 < id3 < id4" unless id1 < id2 && id2 < id3 && id3 < id4

listener.poll
raise "expected tx4-fast, got #{received.inspect}" unless received == ["pg:tx4-fast"]

# Roll back tx2 (burns id2 forever), commit tx3, AND send 120 more rows (> batch_size=50) while id1 is STILL open!
q2_go << true; t2.join
q3_go << true; t3.join
120.times { |i| SpinCast.broadcast(setup, "burst", "b#{i}") }

listener.poll
raise "expected tx3-mid delivered" unless received.include?("pg:tx3-mid")
raise "rollback leaked!" if received.include?("pg:tx2-rollback")
raise "burst stalled behind open gap! got #{received.count { |m| m.start_with?("burst:") }}" unless received.count { |m| m.start_with?("burst:") } == 120

# Now commit tx1 (lowest id)
q1_go << true; t1.join
listener.poll
raise "tx1-slow lost!" unless received.include?("pg:tx1-slow")
raise "duplicates detected!" unless received.length == received.uniq.length
# Poll again: nothing duplicated
before_len = received.length
listener.poll
raise "duplicate on re-poll!" unless received.length == before_len

# Verify rolled-back gap expires after gap_window on a short-window listener
exp_listener = SpinCast::Listener.new(reader, gap_window: 0.2, retain: 0, prune_every: 0) { |*| nil }
rb_tx = Spinoff.postgres(PG_URL)
rb_tx.transaction(rollback: true) { SpinCast.broadcast(rb_tx, "pg", "short-rb") }
rb_tx.close
SpinCast.broadcast(setup, "pg", "after-short-rb")
exp_listener.poll
raise "expected short rolled-back gap open, got #{exp_listener.gap_count}" unless exp_listener.gap_count == 1
sleep 0.25
exp_listener.poll
raise "expected rolled-back gap expired, got #{exp_listener.gap_count}" unless exp_listener.gap_count == 0
puts "PASS [pg-ooo] 3-way out-of-order + rollback + 120-row burst all exact-once, gap expired cleanly"

# --- 2. 60 KB UTF-8, bad row, restart, prune on PostgreSQL ---
listener.poll
received.clear
big = "雪x" * 15_000
SpinCast.broadcast(setup, "big", big)
now_ms = (Process.clock_gettime(Process::CLOCK_REALTIME) * 1000).to_i
setup[SpinCast::TABLE].insert(channel: "bad\npg", message: "poison", event: nil, event_id: nil, created_ms: now_ms)
SpinCast.broadcast(setup, "ok", "after-poison")
listener.poll
raise "60 KB PG mismatch" unless received[0] == "big:#{big}"
raise "after-poison missing on PG" unless received[1] == "ok:after-poison"
raise "expected 1 skipped on PG" unless listener.skipped == 1

# Restarted listener
restarted_got = []
restarted = SpinCast::Listener.new(reader, retain: 0, prune_every: 0) { |c, m, _, _| restarted_got << "#{c}:#{m}" }
raise "restarted replayed old rows!" unless restarted.poll == 0
SpinCast.broadcast(setup, "ok", "after-restart")
restarted.poll
raise "restarted missed new row!" unless restarted_got == ["ok:after-restart"]

# Prune old rows
setup[SpinCast::TABLE].insert(channel: "old", message: "stale", event: nil, event_id: nil, created_ms: now_ms - 600_000)
pruned = SpinCast.prune(setup, older_than: 300, now_ms: now_ms)
raise "expected pruned >= 1" unless pruned >= 1
raise "old row not pruned" unless setup[SpinCast::TABLE].where(channel: "old").count == 0
puts "PASS [pg-core] 60 KB, poison row skip, restart, and prune verified on PostgreSQL"

tx1.close; tx2.close; tx3.close; reader.close

# Verify ThreadListener on PostgreSQL closes its connection cleanly
tl = SpinCast::Puma.start(interval: 0.05) { Spinoff.postgres(PG_URL) }
tl.stop
sleep 0.1
after_tl_conns = pg_conn_count(setup)
raise "PG connection leak after ThreadListener#stop: baseline=#{baseline_conns} now=#{after_tl_conns}" unless after_tl_conns <= baseline_conns
puts "PASS [pg-thread] ThreadListener closed its PG connection cleanly (conns=#{after_tl_conns})"

# --- 3. Two separate Road servers sharing one PostgreSQL database ---
def run_two_servers(label, server_cmd, setup_db, baseline)
  p1 = free_port
  p2 = free_port
  env1 = { "BIND" => "127.0.0.1", "PORT" => p1.to_s, "WORKERS" => "1", "SPIN_CAST_PG_URL" => PG_URL, "POLL_INTERVAL" => "0.05" }
  env2 = { "BIND" => "127.0.0.1", "PORT" => p2.to_s, "WORKERS" => "1", "SPIN_CAST_PG_URL" => PG_URL, "POLL_INTERVAL" => "0.05" }
  pid1 = Process.spawn(env1, *server_cmd, out: File::NULL, err: $stderr)
  pid2 = Process.spawn(env2, *server_cmd, out: File::NULL, err: $stderr)
  s1 = nil; s2 = nil
  begin
    Timeout.timeout(20) do
      s1 = connect(p1); upgrade_ws(s1, "/ws"); srv1_pid = read_text(s1).sub("server:", "").to_i
      s2 = connect(p2); upgrade_ws(s2, "/ws"); srv2_pid = read_text(s2).sub("server:", "").to_i
      raise "expected distinct server pids" if srv1_pid == srv2_pid
      sleep 0.12 # let both servers' listeners initialize

      # POST to server 1 -> both server 1 and server 2 hear it exact-once
      http = TCPSocket.new("127.0.0.1", p1)
      http.write("POST /say?msg=hello-two-servers HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
      http.read
      http.close

      # Also broadcast a 60 KB message directly via PG
      big = "pg60k:#{"雪x" * 15_000}"
      SpinCast.broadcast(setup_db, "shared", big)

      [s1, s2].each_with_index do |sock, idx|
        m1 = read_text(sock)
        m2 = read_text(sock).b
        raise "#{label} server#{idx + 1} got #{m1.inspect}" unless m1 == "hello-two-servers"
        raise "#{label} server#{idx + 1} 60KB mismatch (#{m2.bytesize})" unless m2 == big.b
        extra = IO.select([sock], nil, nil, 0.2)
        raise "#{label} server#{idx + 1} got duplicate frame!" if extra
      end
      puts "PASS [pg-two-servers-#{label}] server1 pid=#{srv1_pid} & server2 pid=#{srv2_pid} both heard 1 small + 1 60KB broadcast exact-once"
    end
  ensure
    s1&.close rescue nil
    s2&.close rescue nil
    Process.kill("TERM", pid1) rescue nil
    Process.kill("TERM", pid2) rescue nil
    Process.wait(pid1) rescue nil
    Process.wait(pid2) rescue nil
  end
  sleep 0.15
  conns_after = pg_conn_count(setup_db)
  raise "PG connection leak after #{label} two-server shutdown: baseline=#{baseline} now=#{conns_after}" unless conns_after <= baseline
end

run_two_servers(
  "cruby",
  ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/pg_server.rb")],
  setup,
  baseline_conns
)

pg_server_bin = File.join(ROOT, "build/pg_server_native")
out, err, st = Open3.capture3(
  SPINEL_BIN, "--strict-require",
  "-I", File.join(ROOT, "lib"),
  "-I", ROAD_LIB,
  "-I", SPINOFF_LIB,
  File.join(ROOT, "test/support/pg_server.rb"),
  "-o", pg_server_bin
)
raise "compile pg_server failed:\n#{out}\n#{err}" unless st.success?

run_two_servers("native", [pg_server_bin], setup, baseline_conns)

setup.close
