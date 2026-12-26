# frozen_string_literal: true

require "road/server"
require "spinoff"
require "spinoff/postgres"
require "spin_cast"

PG_URL = ENV.fetch("SPIN_CAST_PG_URL")
POLL_INTERVAL = ENV.fetch("POLL_INTERVAL", "0.05").to_f

boot_db = Spinoff.postgres(PG_URL)
SpinCast.install(boot_db)
boot_db.close

class PgRoomSocket
  def opened(socket)
    socket.subscribe("shared")
    socket.send_text("server:#{Process.pid}")
  end

  def received(_socket, _data) = nil
  def closed(_socket) = nil
  def tick(_socket) = nil
end

class PgServerApp < Road
  get "/up" do
    { ok: true, pid: Process.pid }
  end

  get "/ws" do
    websocket(PgRoomSocket.new)
  end

  post "/say" do
    db = Spinoff.postgres(PG_URL)
    begin
      SpinCast.broadcast(db, "shared", query["msg"].to_s)
    ensure
      db.close
    end
    { ok: true, pid: Process.pid }
  end
end

server = Road::Server.from_env(PgServerApp.handler)
SpinCast.listen(server, interval: POLL_INTERVAL) { Spinoff.postgres(PG_URL) }
server.run
