# frozen_string_literal: true

# Proves that PostgreSQL transactions acquiring sequential ids and committing out of order
# both arrive on the listener (naive `id > last_seen` loses the lower id forever).

require "spinoff"
require "spinoff/postgres"
require "spin_cast"

PG_URL = ENV.fetch("SPIN_CAST_PG_URL", "postgres://postgres:postgres@127.0.0.1:55449/spin_cast_test")

setup = Spinoff.postgres(PG_URL)
SpinCast.install(setup)
setup[SpinCast::TABLE].delete
setup.close

reader = Spinoff.postgres(PG_URL)
tx_a = Spinoff.postgres(PG_URL)
tx_b = Spinoff.postgres(PG_URL)

received = []
listener = SpinCast::Listener.new(reader) do |channel, message, _event, _id|
  received << "#{channel}:#{message}"
end

# Tx A acquires the lower sequence id first, stays open.
a_inserted = Queue.new
a_commit = Queue.new
a_done = Queue.new
a_id = nil

t_a = Thread.new do
  tx_a.transaction do
    a_id = SpinCast.broadcast(tx_a, "room", "slow-first")
    a_inserted << a_id
    a_commit.pop
  end
  a_done << true
end

a_id = a_inserted.pop

# Tx B acquires the higher sequence id and commits immediately.
b_id = nil
tx_b.transaction do
  b_id = SpinCast.broadcast(tx_b, "room", "fast-second")
end

raise "expected a_id (#{a_id}) < b_id (#{b_id})" unless a_id < b_id

# Listener polls while Tx A is still uncommitted: sees and delivers Tx B.
listener.poll
raise "expected fast-second after first poll, got #{received.inspect}" unless received == ["room:fast-second"]

# Now Tx A commits its lower id.
a_commit << true
a_done.pop
t_a.join

# Listener polls again: MUST receive slow-first too, and NOT duplicate fast-second.
listener.poll

reader.close
tx_a.close
tx_b.close

expected = ["room:fast-second", "room:slow-first"]
unless received == expected
  warn "FAIL: out-of-order commit lost or duplicated messages!"
  warn "  a_id=#{a_id} (committed second), b_id=#{b_id} (committed first)"
  warn "  expected: #{expected.inspect}"
  warn "  received: #{received.inspect}"
  exit 1
end

puts "PASS: out-of-order PostgreSQL commits (a_id=#{a_id}, b_id=#{b_id}) both delivered once: #{received.inspect}"
