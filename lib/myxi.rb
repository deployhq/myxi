require 'logger'
require 'monitor'
require 'myxi/exchange'
require 'myxi/railtie' if defined?(Rails)

module Myxi
  class << self

    class Error < StandardError; end

    # Guards the session, channel and exchanges, so a thread can never pick up
    # one of them while another is replacing it (after a fork, or when the
    # channel was closed). Reentrant: #exchanges calls #channel, which calls
    # #bunny, on the same thread.
    CONNECTION_LOCK = Monitor.new

    #
    # Return a logger
    #
    def logger
      @logger ||= Logger.new(STDOUT)
    end
    attr_writer :logger

    #
    # Return a bunny client instance which will be used by the web socket service.
    # This can be overriden if you already have a connection RabbitMQ available
    # if your application. By default, it will connect to localhost or use the
    # RABBITMQ_URL environment variable.
    #
    def bunny
      CONNECTION_LOCK.synchronize do
        drop_inherited_connection!
        @bunny ||= begin
          require 'bunny'
          bunny = Bunny.new(ENV['RABBITMQ_URL'])
          bunny.start
          @bunny_pid = Process.pid
          bunny
        end
      end
    end

    #
    # Use the given session from now on. The channel and exchanges belong to the
    # previous session, so they go too and are recreated on it on first use;
    # assigning the session this process already uses keeps them.
    # The owner is recorded before the session is stored: a fork from another
    # thread (which does not take the lock) can happen between the two, and a
    # child must never see the new session without an owner to compare against.
    #
    def bunny=(session)
      CONNECTION_LOCK.synchronize do
        next if session.equal?(@bunny) && @bunny_pid == Process.pid

        @bunny_pid = Process.pid
        @channel = nil
        @exchanges = nil
        @bunny = session
      end
    end

    #
    # Return a channel which this process can always use. A channel RabbitMQ has
    # closed (a channel error, or a queue that a connection recovery could not
    # restore) never reopens, so replace it rather than keep failing on it.
    #
    def channel
      CONNECTION_LOCK.synchronize do
        drop_inherited_connection!
        if @channel.nil? || !@channel.open?
          @exchanges = nil
          @channel = bunny.create_channel
        end
        @channel
      end
    end

    #
    # Store a bool of configured exchanges, bound to the current channel
    #
    def exchanges
      CONNECTION_LOCK.synchronize do
        current_channel = channel
        @exchanges ||= begin
          Myxi::Exchange::EXCHANGES.keys.inject({}) do |hash, name|
            hash[name.to_sym] = current_channel.direct(name.to_s)
            hash
          end
        end
      end
    end

    #
    # A forked process inherits its parent's session, channel and exchanges, all
    # of which write on the parent's socket. Over TLS the first such write
    # corrupts the parent's connection (the encryption state lives in each
    # process's memory), so a fork drops them -- without closing them, which
    # would write on that socket too -- and connects afresh on first use.
    #
    # The owner goes last: a fork from another thread (which does not take the
    # lock) can interrupt this, and a grandchild that still sees an owner that
    # is not itself drops whatever is left; one that saw no owner would keep
    # the inherited channel and exchanges.
    #
    # Call with CONNECTION_LOCK held.
    #
    def drop_inherited_connection!
      return unless @bunny_pid && @bunny_pid != Process.pid

      @bunny = nil
      @channel = nil
      @exchanges = nil
      @bunny_pid = nil
    end
    private :drop_inherited_connection!

    #
    # Push data to a given
    #
    def push(exchange, routing_key, &block)
      if exch = exchanges[exchange.to_sym]
        block.call(exch)
      else
        raise Error, "Couldn't send message to '#{exchange}' as it isn't configured"
      end
    end

    #
    # Send an event to the given exchange
    #
    def push_event(exchange, routing_key, event, payload = {})
      push(exchange, routing_key) do |exch|
        exch.publish({:event => event, :payload => payload}.to_json, :routing_key => routing_key.to_s)
      end
      true
    end

  end
end
