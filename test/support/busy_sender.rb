# frozen_string_literal: true

require "spinoff"
require "spin_cast"

db_path = ENV.fetch("DB_PATH")
count = ENV.fetch("COUNT", "300").to_i

db = Spinoff.sqlite(db_path, journal_mode: "wal", synchronous: "normal", busy_timeout: 5000, write_lock: :file)
SpinCast.install(db)

sent = 0
refused = 0
i = 0
while i < count
  begin
    SpinCast.broadcast(db, "room", "busy:#{i}")
    sent += 1
  rescue Spinoff::DatabaseBusy
    refused += 1
  end
  i += 1
end

puts "sent=#{sent} refused=#{refused}"
db.close
