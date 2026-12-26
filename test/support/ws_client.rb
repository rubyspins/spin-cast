# frozen_string_literal: true

require "socket"
require "timeout"

module WsTestClient
  module_function

  def free_port
    TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
  end

  def connect(port, timeout: 10)
    Timeout.timeout(timeout) do
      loop do
        break TCPSocket.new("127.0.0.1", port)
      rescue Errno::ECONNREFUSED
        sleep 0.02
      end
    end
  end

  def upgrade_ws(sock, path)
    sock.write("GET #{path} HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n" \
               "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n" \
               "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
    status = sock.gets
    nil while (line = sock.gets) && line != "\r\n"
    raise "no upgrade: #{status.inspect}" unless status&.start_with?("HTTP/1.1 101")
  end

  def read_text(sock)
    head = sock.read(2)
    raise "unexpected EOF on websocket" unless head && head.bytesize == 2

    opcode, length = head.unpack("CC")
    length = sock.read(2).unpack1("n") if length == 126
    length = sock.read(8).unpack1("Q>") if length == 127
    payload = sock.read(length)
    opcode == 129 ? payload : read_text(sock)
  end
end
