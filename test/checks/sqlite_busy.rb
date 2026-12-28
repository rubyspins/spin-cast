# frozen_string_literal: true

# Verifies that with WAL and busy_timeout: 5000, a separate busy writer hammering
# SQLite causes zero Spinoff::DatabaseBusy refusals across 300 broadcasts and every
# broadcast is delivered once, on CRuby and as a compiled native Spinel binary.

require "fileutils"
require "open3"
require_relative "../support/ws_client"

include WsTestClient

ROOT = File.expand_path("../..", __dir__)
ROAD_LIB = ENV.fetch("ROAD_LIB") { File.join(Gem::Specification.find_by_name("spin-road").full_gem_path, "lib") }
SPINOFF_LIB = ENV.fetch("SPINOFF_LIB") { File.join(Gem::Specification.find_by_name("spin-off").full_gem_path, "lib") }
SPINEL_BIN = if ENV["SPINEL_ROOT"] && !ENV["SPINEL_ROOT"].empty?
               File.join(ENV["SPINEL_ROOT"], "bin/spinel")
             else
               "spinel"
             end

COUNT = 300

def run_check(label, server_cmd, writer_cmd, sender_cmd)
  db_path = File.join(ROOT, "build", "sqlite-busy-#{label}-#{Process.pid}.sqlite3")
  FileUtils.mkdir_p(File.dirname(db_path))
  FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])
  port = free_port

  server_pid = Process.spawn(
    {
      "BIND" => "127.0.0.1",
      "PORT" => port.to_s,
      "WORKERS" => "1",
      "DB_PATH" => db_path,
      "POLL_INTERVAL" => "0.02"
    },
    *server_cmd,
    out: File::NULL,
    err: $stderr
  )

  sock = nil
  writer_pid = nil
  wr_out_r = nil

  begin
    Timeout.timeout(20) do
      sock = connect(port)
      upgrade_ws(sock, "/ws")
      read_text(sock) # worker hello
      sleep 0.08 # let listener open its connection and set high_water

      wr_out_r, wr_out_w = IO.pipe
      writer_pid = Process.spawn({ "DB_PATH" => db_path }, *writer_cmd, out: wr_out_w, err: $stderr)
      wr_out_w.close
      sleep 0.08 # let busy writer ramp up

      received = []
      reader = Thread.new do
        COUNT.times { received << read_text(sock) }
      end

      t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      s_out, s_err, s_st = Open3.capture3({ "DB_PATH" => db_path, "COUNT" => COUNT.to_s }, *sender_cmd)
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      raise "#{label}: sender failed: #{s_out}\n#{s_err}" unless s_st.success?

      sent = s_out[/sent=(\d+)/, 1].to_i
      refused = s_out[/refused=(\d+)/, 1].to_i
      raise "#{label}: expected sent=#{COUNT} refused=0, got #{s_out.strip}" unless sent == COUNT && refused == 0

      reader.join
      expected = Array.new(COUNT) { |i| "busy:#{i}" }
      raise "#{label}: delivered mismatch (got #{received.length}, unique #{received.uniq.length})" unless received == expected

      extra = IO.select([sock], nil, nil, 0.15)
      raise "#{label}: received unexpected extra frame" if extra

      Process.kill("TERM", writer_pid)
      Process.wait(writer_pid)
      writer_pid = nil
      writer_summary = wr_out_r.read.strip
      commits = writer_summary[/writer_commits=(\d+)/, 1].to_i
      raise "#{label}: busy writer made no commits (#{writer_summary.inspect})" unless commits > 0

      puts format("PASS [%s] %d broadcasts, 0 refused, all delivered once in %.2fs (%s)",
        label, COUNT, elapsed, writer_summary)
    end
  ensure
    begin
      sock&.close
    rescue StandardError
      nil
    end
    if writer_pid
      begin
        Process.kill("TERM", writer_pid)
      rescue StandardError
        nil
      end
      begin
        Process.wait(writer_pid)
      rescue StandardError
        nil
      end
    end
    begin
      wr_out_r&.close
    rescue StandardError
      nil
    end
    begin
      Process.kill("TERM", server_pid)
    rescue StandardError
      nil
    end
    begin
      Process.wait(server_pid)
    rescue StandardError
      nil
    end
    FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])
  end
end

run_check(
  "cruby",
  ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_server.rb")],
  ["ruby", "-I", SPINOFF_LIB, File.join(ROOT, "test/support/busy_writer.rb")],
  ["ruby", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/busy_sender.rb")]
)

server_bin = File.join(ROOT, "build/road_server_native")
writer_bin = File.join(ROOT, "build/busy_writer_native")
sender_bin = File.join(ROOT, "build/busy_sender_native")

targets = [
  ["busy_writer", [SPINEL_BIN, "--strict-require", "-I", SPINOFF_LIB, File.join(ROOT, "test/support/busy_writer.rb"), "-o", writer_bin]],
  ["busy_sender", [SPINEL_BIN, "--strict-require", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/busy_sender.rb"), "-o", sender_bin]]
]
unless File.executable?(server_bin)
  targets.unshift(["road_server", [SPINEL_BIN, "--strict-require", "-I", File.join(ROOT, "lib"), "-I", ROAD_LIB, "-I", SPINOFF_LIB, File.join(ROOT, "test/support/road_server.rb"), "-o", server_bin]])
end

targets.each do |name, cmd|
  out, err, st = Open3.capture3(*cmd)
  raise "compile #{name} failed:\n#{out}\n#{err}" unless st.success?
end

run_check("native", [server_bin], [writer_bin], [sender_bin])
