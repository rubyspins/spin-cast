# frozen_string_literal: true

# Separate job worker process that adds an item and broadcasts a Turbo Stream
# through SpinCast inside the same database transaction.

require "road"
require "spinoff"
require "spin_turbo"
require "spin_cast"

DB_PATH = ENV.fetch("DB_PATH", "build/turbo_example.sqlite3")
TITLE = ENV.fetch("ITEM_TITLE", "Added by job worker #{Process.pid}")

db = Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000)
SpinCast.install(db)
db.create_table?(:items) do |t|
  t.primary_key :id
  t.string :title, null: false
end

SpinTurbo.publisher = ->(channel, element) { SpinCast.broadcast(db, channel, element) }

item_id = nil
db.transaction do
  item_id = db[:items].insert(title: TITLE)
  html = %(<li id="item_#{item_id}">#{Road.h(TITLE)}</li>)
  SpinTurbo.broadcast_append("items", target: "items", html: html)
end

puts "worker_pid=#{Process.pid} item_id=#{item_id}"
db.close
