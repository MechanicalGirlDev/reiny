# Exercise the generated UniFFI API using Ruby's ffi gem.
require "reiny_ffi"

fixtures = File.expand_path("../fixtures", __dir__)
bus = ReinyFfi::LocalBus.new
sender = bus.connect("sender", "smoke", File.join(fixtures, "sender.json"))
receiver = bus.connect("receiver", "smoke", File.join(fixtures, "receiver.json"))
publisher = sender.publisher("out", "Binary", 42)
subscriber = receiver.subscriber("in", "Binary", 42)
sender.ready
receiver.ready
payload = [10, 4, 0, 1, 255, 0].pack("C*")

publisher.send(payload)
message = subscriber.receive(1000)
raise "Missing or changed payload" unless message && message.payload == payload
raise "Wrong source" unless message.source == "sender"
raise "Wrong source port" unless message.source_port == "out"
raise "Wrong schema" unless message.schema == 42
# A buffer nobody reads keeps the newest 256 samples and counts what it gave up.
before = subscriber.stats
raise "Dropped too early" unless before.dropped == 0
300.times { publisher.send(payload) }
deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5
while subscriber.stats.received < before.received + 300 || subscriber.stats.dropped < 44
  raise "Samples did not arrive" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
end
after = subscriber.stats
raise "Dropped samples" unless after.received == before.received + 300 && after.dropped == 44
receiver.shutdown
raise "Receive continued after shutdown" unless subscriber.receive(1000).nil?
puts "Ruby UniFFI smoke passed"
