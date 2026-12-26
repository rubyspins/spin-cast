# frozen_string_literal: true

require "spinoff"
require "spin_cast"

db_path = ARGV[0] || "/tmp/spin_cast_parity_#{Process.pid}.sqlite3"
File.delete(db_path) if File.exist?(db_path)
File.delete("#{db_path}-wal") if File.exist?(db_path)
File.delete("#{db_path}-shm") if File.exist?(db_path)

db = Spinoff.sqlite(db_path)
reader = Spinoff.sqlite(db_path)

# 1. Idempotent install
SpinCast.install(db)
SpinCast.install(db)
puts "install=ok"

# 2. Pre-existing row is NOT replayed by a newly started listener
SpinCast.broadcast(db, "news", "before-start")
delivered = []
listener = SpinCast::Listener.new(reader, gap_window: 0.2, retain: 0, prune_every: 0) do |ch, msg, ev, id|
  delivered << "#{ch}|#{ev}|#{id}|#{msg}"
end
puts "replay_count=#{listener.poll}"

# 3. Basic broadcast with and without event/id
SpinCast.broadcast(db, "news", "hello")
SpinCast.broadcast(db, "news", "item-1", event: "created", id: "42")
puts "basic_poll=#{listener.poll}"
puts "basic_delivered=#{delivered.join(",")}"
delivered.clear

# 4. Transaction commit vs rollback
db.transaction(rollback: true) do
  SpinCast.broadcast(db, "news", "rolled-back")
end
begin
  db.transaction do
    SpinCast.broadcast(db, "news", "raised-rollback")
    raise "boom"
  end
rescue RuntimeError
  nil
end
puts "after_rollback=#{listener.poll} delivered=#{delivered.length}"

db.transaction do
  SpinCast.broadcast(db, "news", "committed")
end
puts "after_commit=#{listener.poll} delivered=#{delivered.join(",")}"
delivered.clear

# 5. Validation at send time (oversized and control chars refused before write)
errors = []
begin
  SpinCast.broadcast(db, "", "msg")
rescue ArgumentError
  errors << "empty_channel"
end
begin
  SpinCast.broadcast(db, "bad\nchan", "msg")
rescue ArgumentError
  errors << "nl_channel"
end
begin
  SpinCast.broadcast(db, "ok", "msg", event: "bad\nevent")
rescue ArgumentError
  errors << "nl_event"
end
begin
  SpinCast.broadcast(db, "ok", "msg", id: "bad\0id")
rescue ArgumentError
  errors << "nul_id"
end
begin
  SpinCast.broadcast(db, "ok", "x" * 70_000)
rescue ArgumentError
  errors << "too_big"
end
puts "refused=#{errors.join(",")}"
puts "after_refused=#{listener.poll}"

# 6. 60 KB UTF-8 message arrives whole
large_msg = "雪x" * 15_000 # 60,000 bytes
SpinCast.broadcast(db, "big", large_msg)
puts "large_poll=#{listener.poll}"
got_large = delivered.first.sub("big|||", "")
puts "large_match=#{got_large == large_msg} bytes=#{got_large.bytesize}"
delivered.clear

# 7. Poison/bad rows inserted bypassing SpinCast.broadcast are skipped cleanly
now_ms = (Process.clock_gettime(Process::CLOCK_REALTIME) * 1000).to_i
db[SpinCast::TABLE].insert(channel: "bad\nchan", message: "poison-1", event: nil, event_id: nil, created_ms: now_ms)
db[SpinCast::TABLE].insert(channel: "ok", message: "z" * 70_000, event: nil, event_id: nil, created_ms: now_ms)
SpinCast.broadcast(db, "news", "after-poison")

saved_err = $stderr.dup
$stderr.reopen(File::NULL)
poison_count = begin
  listener.poll
ensure
  $stderr.reopen(saved_err)
  saved_err.close
end
puts "poison_poll=#{poison_count} skipped=#{listener.skipped} delivered=#{delivered.join(",")}"
delivered.clear

# 8. Out-of-order ID commit handling (gap detection, delivery, exact-once, expiry)
next_id = db[SpinCast::TABLE].max(:id).to_i
# Higher id commits first (next_id + 2), leaving next_id + 1 missing
db[SpinCast::TABLE].insert(id: next_id + 2, channel: "ooo", message: "second", event: nil, event_id: nil, created_ms: now_ms)
puts "ooo_poll1=#{listener.poll} gaps=#{listener.gap_count} delivered=#{delivered.join(",")}"
delivered.clear
# Poll again before gap arrives: nothing duplicated
puts "ooo_poll2=#{listener.poll} gaps=#{listener.gap_count}"
# Lower id commits later
db[SpinCast::TABLE].insert(id: next_id + 1, channel: "ooo", message: "first", event: nil, event_id: nil, created_ms: now_ms)
puts "ooo_poll3=#{listener.poll} gaps=#{listener.gap_count} delivered=#{delivered.join(",")}"
delivered.clear
# Poll again: nothing duplicated
puts "ooo_poll4=#{listener.poll} gaps=#{listener.gap_count}"

# Rolled-back gap expires after gap_window (0.2s)
after_ooo = db[SpinCast::TABLE].max(:id).to_i
db[SpinCast::TABLE].insert(id: after_ooo + 2, channel: "ooo", message: "after-rb", event: nil, event_id: nil, created_ms: now_ms)
listener.poll
delivered.clear
puts "rb_gap_open=#{listener.gap_count}"
sleep 0.25
listener.poll
puts "rb_gap_expired=#{listener.gap_count}"

# An error after a late row went out must not send that row again
top = db[SpinCast::TABLE].max(:id).to_i
once = []
broken = false
careful = SpinCast::Listener.new(db, retain: 0, prune_every: 0) do |_ch, msg, _ev, _id|
  once << msg
  if msg == "late-1" && !broken
    broken = true
    db.drop_table(SpinCast::TABLE)
  end
end
[2, 4].each { |n| db[SpinCast::TABLE].insert(id: top + n, channel: "ooo", message: "on-time-#{n}", event: nil, event_id: nil, created_ms: now_ms) }
careful.poll
[1, 3].each { |n| db[SpinCast::TABLE].insert(id: top + n, channel: "ooo", message: "late-#{n}", event: nil, event_id: nil, created_ms: now_ms) }
begin
  careful.poll
rescue Spinoff::Error
  puts "poll_error=raised"
end
SpinCast.install(db)
(1..4).each { |n| db[SpinCast::TABLE].insert(id: top + n, channel: "ooo", message: n.odd? ? "late-#{n}" : "on-time-#{n}", event: nil, event_id: nil, created_ms: now_ms) }
careful.poll
puts "after_error=#{once.sort.join(",")} gaps=#{careful.gap_count}"

# A late transaction with more messages than one batch
top = db[SpinCast::TABLE].max(:id).to_i
many = []
batched = SpinCast::Listener.new(db, batch_size: 10, retain: 0, prune_every: 0) { |_ch, msg, _ev, _id| many << msg }
db[SpinCast::TABLE].insert(id: top + 41, channel: "ooo", message: "last", event: nil, event_id: nil, created_ms: now_ms)
batched.poll
db.transaction do
  (1..40).each { |n| db[SpinCast::TABLE].insert(id: top + n, channel: "ooo", message: "m#{n}", event: nil, event_id: nil, created_ms: now_ms) }
end
puts "late_batch=#{batched.poll} unique=#{many.uniq.length} gaps=#{batched.gap_count}"
listener.poll
delivered.clear

# 9. Restarted listener replays nothing and misses nothing new
restarted_delivered = []
restarted = SpinCast::Listener.new(reader, retain: 0, prune_every: 0) do |ch, msg, _ev, _id|
  restarted_delivered << "#{ch}:#{msg}"
end
puts "restarted_initial=#{restarted.poll}"
SpinCast.broadcast(db, "news", "fresh-after-restart")
puts "restarted_new=#{restarted.poll} delivered=#{restarted_delivered.join(",")}"

# 10. Pruning old rows
old_ms = now_ms - 600_000 # 10 minutes ago
db[SpinCast::TABLE].insert(channel: "old", message: "stale-1", event: nil, event_id: nil, created_ms: old_ms)
db[SpinCast::TABLE].insert(channel: "old", message: "stale-2", event: nil, event_id: nil, created_ms: old_ms)
pruned = SpinCast.prune(db, older_than: 300, now_ms: now_ms)
remaining_old = db[SpinCast::TABLE].where(channel: "old").count
puts "pruned=#{pruned} remaining_old=#{remaining_old}"

# Automatic prune inside Listener#poll
db[SpinCast::TABLE].insert(channel: "auto_old", message: "stale-auto", event: nil, event_id: nil, created_ms: old_ms)
auto_listener = SpinCast::Listener.new(db, retain: 60, prune_every: 0.05) { |_ch, _msg, _ev, _id| nil }
sleep 0.08
auto_listener.poll
puts "auto_pruned_remaining=#{db[SpinCast::TABLE].where(channel: "auto_old").count}"

reader.close
db.close
File.delete(db_path) if File.exist?(db_path)
File.delete("#{db_path}-wal") if File.exist?("#{db_path}-wal")
File.delete("#{db_path}-shm") if File.exist?("#{db_path}-shm")
