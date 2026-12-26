# frozen_string_literal: true

require "spinoff"
require "spin_cast"

DB_PATH = ENV.fetch("DB_PATH")
db = Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000)
SpinCast.install(db)

# Send normal messages, a 60 KB UTF-8 message, and an SSE message with event + id
SpinCast.broadcast(db, "room", "from-worker:#{Process.pid}:one")
SpinCast.broadcast(db, "room", "from-worker:#{Process.pid}:two")
SpinCast.broadcast(db, "room", "big:#{"雪x" * 15_000}")
SpinCast.broadcast(db, "sse", "sse-from-worker:#{Process.pid}", event: "notice", id: "77")

# Rolled-back transaction must never arrive
db.transaction(rollback: true) do
  SpinCast.broadcast(db, "room", "never-sent")
end

SpinCast.broadcast(db, "room", "from-worker:#{Process.pid}:done")

puts "worker_pid=#{Process.pid}"
db.close
