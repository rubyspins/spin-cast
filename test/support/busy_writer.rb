# frozen_string_literal: true

require "spinoff"

db_path = ENV.fetch("DB_PATH")
db = Spinoff.sqlite(db_path, journal_mode: "wal", synchronous: "normal", busy_timeout: 5000, write_lock: :file)
db.create_table?(:busy_work) do |t|
  t.primary_key :id
  t.text :payload, null: false
end

stop = false
Signal.trap("TERM") { stop = true }

n = 0
until stop
  begin
    db.transaction(immediate: true) do
      db[:busy_work].insert(payload: "busy-#{n}")
    end
    n += 1
  rescue Spinoff::DatabaseBusy
    sleep 0.001
  end
end

puts "writer_commits=#{n}"
db.close
