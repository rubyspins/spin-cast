# frozen_string_literal: true

# Minimal Road + SpinTurbo + SpinCast app.
# Run with a separate job worker (examples/turbo_worker.rb) sharing DB_PATH.

require "road/server"
require "road/session"
require "spinoff"
require "spin_turbo"
require "spin_cast"

SECRET = ENV.fetch("SESSION_SECRET") # 32 bytes or more: openssl rand -hex 32
DB_PATH = ENV.fetch("DB_PATH", "build/turbo_example.sqlite3")
POLL_INTERVAL = ENV.fetch("POLL_INTERVAL", "0.05").to_f

boot_db = Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000)
SpinCast.install(boot_db)
boot_db.create_table?(:items) do |t|
  t.primary_key :id
  t.string :title, null: false
end
boot_db.close

class TurboItemsApp < Road
  sessions secret: SECRET
  content_security_policy default_src: :self, style_src: [:self, :unsafe_inline], connect_src: [:self, "ws:", "wss:"]
  mount "/spin-turbo", SpinTurbo::Assets

  after do
    set_header "x-worker-pid", Process.pid.to_s
  end

  get "/cable" do
    SpinTurbo.cable(secret: SECRET)
  end

  get "/" do
    db = Spinoff.sqlite(DB_PATH, readonly: true, busy_timeout: 5000)
    rows = begin
      db[:items].order(:id).all
    ensure
      db.close
    end
    list_html = rows.map { |r| %(<li id="item_#{r["id"]}">#{Road.h(r["title"].to_s)}</li>) }.join
    html <<~HTML
      <!DOCTYPE html>
      <html>
      <head>
        <meta charset="utf-8">
        <meta name="csrf-token" content="#{Road.h(csrf_token)}">
        #{SpinTurbo.script_tag}
      </head>
      <body>
        #{SpinTurbo.stream_from("items", secret: SECRET)}
        <ul id="items">#{list_html}</ul>
      </body>
      </html>
    HTML
  end
end

server = Road::Server.from_env(TurboItemsApp.handler)
SpinCast.listen(server, interval: POLL_INTERVAL) { Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000) }
server.run
