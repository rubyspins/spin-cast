# frozen_string_literal: true

require "road"
require "road/websocket"
require "spinoff"
require "spinoff/connections"
require "spin_cast"

DB_PATH = ENV.fetch("DB_PATH")
STORE = Spinoff::Connections.new(DB_PATH) do |path, write_lock|
  Spinoff.sqlite(path, journal_mode: "wal", busy_timeout: 5000, write_lock: write_lock)
end

class PumaSocket
  def opened(socket)
    socket.subscribe("room")
    socket.send_text("worker:#{Process.pid}")
  end

  def received(_socket, _data) = nil
  def closed(_socket) = nil
  def tick(_socket) = nil
end

class PumaApp < Road
  get "/up" do
    { ok: true, pid: Process.pid }
  end

  get "/ws" do
    websocket(PumaSocket.new)
  end

  post "/broadcast" do
    STORE.write { SpinCast.broadcast(STORE.db, "room", query["msg"].to_s) }
    { pid: Process.pid }
  end
end

run PumaApp
