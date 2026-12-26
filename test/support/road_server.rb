# frozen_string_literal: true

require "road/server"
require "spinoff"
require "spin_cast"

DB_PATH = ENV.fetch("DB_PATH")
POLL_INTERVAL = ENV.fetch("POLL_INTERVAL", "0.05").to_f

boot_db = Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000)
SpinCast.install(boot_db)
boot_db.close

class RoomSocket
  def opened(socket)
    socket.subscribe("room")
    socket.send_text("worker:#{Process.pid}")
  end

  def received(_socket, _data) = nil
  def closed(_socket) = nil
  def tick(_socket) = nil
end

class MultiApp < Road
  get "/up" do
    { ok: true, pid: Process.pid }
  end

  get "/ws" do
    websocket(RoomSocket.new)
  end

  get "/events" do
    events(keep_alive: 0) do |socket|
      socket.send_event("worker:#{Process.pid}", event: "ready", id: "0")
      socket.subscribe("sse")
    end
  end
end

server = Road::Server.from_env(MultiApp.handler)
SpinCast.listen(server, interval: POLL_INTERVAL) { Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000) }
server.run
