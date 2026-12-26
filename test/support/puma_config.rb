# frozen_string_literal: true

require "spinoff"
require "spin_cast/puma"

workers 2
threads 1, 1
bind "tcp://127.0.0.1:#{ENV.fetch("PORT")}"
quiet

SpinCast::Puma.configure(self, interval: 0.05) do
  Spinoff.sqlite(ENV.fetch("DB_PATH"), journal_mode: "wal", busy_timeout: 5000)
end
