# frozen_string_literal: true

# Verifies that a separate worker process reaches sockets on BOTH workers of a
# Road::Server (WORKERS=2), each message arriving exact-once (including a 60 KB UTF-8
# message and an SSE event), on CRuby and as a compiled native Spinel binary.

require "socket"
require "timeout"
require "fileutils"
require "open3"

ROOT = File.expand_path("../..", __dir__)
ROAD_LIB = ENV.fetch("ROAD_LIB") { File.join(Gem::Specification.find_by_name("spin-road").full_gem_path, "lib") }
SPINOFF_LIB = ENV.fetch("SPINOFF_LIB") { File.join(Gem::Specification.find_by_name("spin-off").full_gem_path, "lib") }
SPINEL_BIN = if ENV["SPINEL_ROOT"] && !ENV["SPINEL_ROOT"].empty?
               File.join(ENV["SPINEL_ROOT"], "bin/spinel")
             else
               "spinel"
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
  raise "unexpected EOF on websocket" unless head && head.bytesize == 2

  opcode, length = head.unpack("CC")
  length = sock.read(2).unpack1("n") if length == 126
  length = sock.read(8).unpack1("Q>") if length == 127
  payload = sock.read(length)
  opcode == 129 ? payload : read_text(sock)
end

def run_check(label, server_cmd, worker_cmd)
  db_path = File.join(ROOT, "build", "road-multi-#{label}-#{Process.pid}.sqlite3")
  FileUtils.mkdir_p(File.dirname(db_path))
  FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])
  port = free_port

  server_pid = Process.spawn(
    {
      "BIND" => "127.0.0.1",
      "PORT" => port.to_s,
      "WORKERS" => "2",
      "DB_PATH" => db_path,
      "POLL_INTERVAL" => "0.05",
    },
    *server_cmd,
    out: File::NULL,
    err: $stderr
  )

  sockets = []
  ws_pids = []
  sse_sock = nil

  begin
    Timeout.timeout(20) do
      # Open sockets until both workers hold at least one
      20.times do
        sock = connect(port)
        upgrade_ws(sock, "/ws")
        hello = read_text(sock)
        pid = hello.sub("worker:", "").to_i
        sockets << sock
        ws_pids << pid
        break if ws_pids.uniq.length >= 2
      end
      raise "expected 2 distinct worker pids, got #{ws_pids.uniq.inspect}" unless ws_pids.uniq.length == 2

      # Open one SSE connection to verify event: and id:
      sse_sock = connect(port)
      sse_sock.write("GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n")
      status = sse_sock.gets
      raise "SSE failed: #{status.inspect}" unless status&.start_with?("HTTP/1.1 200")
      nil while (line = sse_sock.gets) && line != "\r\n"
      # Wait for ready event chunk
      ready_buf = +""
      ready_buf << sse_sock.readpartial(512) until ready_buf.include?("event: ready")

      # Give server.every one tick so listener starts before worker broadcasts
      sleep 0.12

      # Run separate worker process
      w_out, w_err, w_st = Open3.capture3({ "DB_PATH" => db_path }, *worker_cmd)
      raise "worker failed: #{w_out}\n#{w_err}" unless w_st.success?
      worker_pid = w_out[/worker_pid=(\d+)/, 1].to_i

      expected = [
        "from-worker:#{worker_pid}:one",
        "from-worker:#{worker_pid}:two",
        "big:#{"雪x" * 15_000}".b,
        "from-worker:#{worker_pid}:done",
      ]

      sockets.each_with_index do |sock, idx|
        got = expected.length.times.map { read_text(sock).b }
        unless got == expected.map(&:b)
          raise "#{label}: socket #{idx} mismatch (lengths #{got.map(&:bytesize)} vs #{expected.map(&:bytesize)})"
        end
        # Ensure no duplicate arrives during another 200ms
        extra = IO.select([sock], nil, nil, 0.2)
        raise "#{label}: socket #{idx} received unexpected extra frame!" if extra
      end

      # Read SSE event
      sse_buf = ready_buf.dup
      sse_buf << sse_sock.readpartial(512) until sse_buf.include?("sse-from-worker:#{worker_pid}")
      raise "#{label}: SSE missing event: notice" unless sse_buf.include?("event: notice")
      raise "#{label}: SSE missing id: 77" unless sse_buf.include?("id: 77")

      puts "PASS [#{label}] separate worker pid=#{worker_pid} reached Road workers=#{ws_pids.uniq.sort.join(",")} " \
           "(4 WS msgs incl 60 KB + 1 SSE event, exact-once)"
    end
  ensure
    sockets.each { |s| s.close rescue nil }
    sse_sock&.close rescue nil
    Process.kill("TERM", server_pid) rescue nil
    Process.wait(server_pid) rescue nil
    FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])
  end
end

run_check(
  "cruby",
  ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_server.rb")],
  ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_worker.rb")]
)

server_bin = File.join(ROOT, "build/road_server_native")
worker_bin = File.join(ROOT, "build/road_worker_native")

[
  ["road_server", [SPINEL_BIN, "--strict-require", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_server.rb"), "-o", server_bin]],
  ["road_worker", [SPINEL_BIN, "--strict-require", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_worker.rb"), "-o", worker_bin]],
].each do |name, cmd|
  out, err, st = Open3.capture3(*cmd)
  raise "compile #{name} failed:\n#{out}\n#{err}" unless st.success?
end

run_check("native", [server_bin], [worker_bin])
