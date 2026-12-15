require 'minitest/autorun'
require 'myxi'

# No RabbitMQ needed: the session and channels are stand-ins, and each scenario
# runs in a forked process so Myxi's process-wide state never leaks between tests.
class ForkSafetyTest < Minitest::Test
  FakeChannel = Struct.new(:name) do
    def open?
      true
    end

    def direct(name)
      [self.name, name]
    end
  end

  class FakeSession
    def create_channel
      FakeChannel.new(:own)
    end
  end

  # Run the block in a forked process and return what it wrote to the pipe.
  def in_fork
    reader, writer = IO.pipe
    pid = fork do
      reader.close
      writer.write(yield.to_s)
      writer.close
      exit!(0)
    end
    writer.close
    Process.wait(pid)
    assert $?.success?, 'forked process failed'
    reader.read
  end

  # A process that inherited the session, channel and exchanges of another one.
  # Myxi.bunny answers with a session of its own instead of connecting.
  def inherit_connection!
    Myxi.instance_variable_set(:@bunny, Object.new)
    Myxi.instance_variable_set(:@bunny_pid, Process.ppid)
    Myxi.instance_variable_set(:@channel, FakeChannel.new(:ancestor))
    Myxi.instance_variable_set(:@exchanges, {})
    own_session = FakeSession.new
    Myxi.singleton_class.send(:remove_method, :bunny)
    Myxi.define_singleton_method(:bunny) { own_session }
  end

  def test_a_forked_process_does_not_use_the_inherited_channel
    result = in_fork do
      inherit_connection!
      Myxi.channel.name
    end

    assert_equal 'own', result
  end

  # Another thread can fork in the middle of the reset, and the grandchild never
  # finishes it. Whatever is left must still be dropped there.
  def test_a_fork_during_the_reset_does_not_use_the_inherited_channel
    results = in_fork do
      inherit_connection!
      seen = []
      trace = TracePoint.new(:line) do |tp|
        next unless tp.method_id == :drop_inherited_connection!

        # A fork before each statement of the reset; the grandchild stops there.
        seen << in_fork { Myxi.channel.name }
      end
      trace.enable { Myxi.channel }
      seen.join(',')
    end

    statements = results.split(',')
    assert_operator statements.size, :>=, 4
    assert_equal ['own'], statements.uniq
  end
end
