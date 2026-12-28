# frozen_string_literal: true

require_relative "lib/spin_cast/version"

Gem::Specification.new do |spec|
  spec.name = "spin-cast"
  spec.version = SpinCast::VERSION
  spec.authors = ["SpinCast contributors"]
  spec.summary = "Cross-process broadcasts over SQLite or PostgreSQL for Spin Road, on CRuby and Spinel"
  spec.description = "Broadcasts live updates from separate job workers, across Puma workers, and across " \
                     "servers sharing a PostgreSQL database using Spinoff and Road.broadcast. " \
                     "Runs on CRuby and compiles natively with Spinel."
  spec.license = "MIT"
  spec.homepage = "https://github.com/rubyspins/spin-cast"
  spec.metadata = {
    "changelog_uri" => "https://github.com/rubyspins/spin-cast/blob/main/CHANGELOG.md",
    "source_code_uri" => "https://github.com/rubyspins/spin-cast",
"rubygems_mfa_required" => "true"
  }
  spec.required_ruby_version = ">= 3.3"

  spec.files = [
    "CHANGELOG.md",
    "LICENSE",
    "README.md",
    "spin.toml",
    "spin-cast.rb",
    "spin_cast.rb",
    *Dir.glob("lib/**/*.rb", base: __dir__).sort,
    *Dir.glob("sig/**/*.rbs", base: __dir__).sort
  ].uniq
  spec.require_paths = ["lib"]
  spec.add_dependency "spin-off", ">= 0.14.0", "< 1"
  spec.add_dependency "spin-road", ">= 0.13.0", "< 1"
  # rbs -I sig validate checks the signatures in sig/ (bin/verify runs it).
  spec.add_development_dependency "rbs", ">= 3.4", "< 5"
end
