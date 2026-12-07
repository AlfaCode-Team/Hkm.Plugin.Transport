using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using AlfacodeTeam.ServicePlatform.Ports;
using Hkm.Plugin.Transport.Api.Contracts;

namespace Hkm.Plugin.Transport.Infrastructure;

/// <summary>
/// Binds listening sockets and runs one accept loop per endpoint.
/// </summary>
/// <remarks>
/// <para>
/// ONE ACCEPT LOOP PER ENDPOINT, AND NO THREAD PER CONNECTION. Accepting is a
/// single async loop; each accepted connection becomes two async loops with no
/// thread of their own, so ten thousand idle keep-alive connections cost ten
/// thousand pending socket reads and no stacks. The thread-per-connection design
/// this replaces costs about a megabyte of committed stack each, which is the
/// difference between a connection being cheap and being the limit.
/// </para>
/// <para>
/// THE PIPE OPTIONS ARE BUILT ONCE AND SHARED. <see cref="PipeOptions"/> is
/// immutable, and every connection wants the same thresholds, so constructing them
/// per connection would allocate two objects per client to say the same thing.
/// </para>
/// </remarks>
internal sealed class SocketTransportServer : ITransportServer
{
    private readonly TransportOptions _options;
    private readonly ILoggerPort? _logger;
    private readonly List<Socket> _listeners = new();
    private readonly List<EndPoint> _bound = new();
    private readonly ConcurrentDictionary<string, SocketConnection> _connections = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stopping = new();
    private readonly PipeOptions _receiveOptions;
    private readonly PipeOptions _sendOptions;

    private IConnectionHandler? _handler;
    private Task[] _acceptLoops = Array.Empty<Task>();
    private long _nextConnectionId;
    private int _disposed;

    public SocketTransportServer(TransportOptions options, ILoggerPort? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options;
        _logger = logger;

        // useSynchronizationContext: false everywhere. A desktop host builds the
        // kernel on the UI thread, so a captured context would marshal every socket
        // read back onto it — turning the server into a queue behind the window's
        // message loop, and deadlocking outright the first time a handler blocked.
        _receiveOptions = new PipeOptions(
            pauseWriterThreshold: options.InputBufferHighWater,
            resumeWriterThreshold: options.InputBufferHighWater / 2,
            minimumSegmentSize: options.ReadSegmentSize,
            useSynchronizationContext: false);

        _sendOptions = new PipeOptions(
            pauseWriterThreshold: options.OutputBufferHighWater,
            resumeWriterThreshold: options.OutputBufferHighWater / 2,
            minimumSegmentSize: options.ReadSegmentSize,
            useSynchronizationContext: false);
    }

    public bool IsRunning { get; private set; }

    public int ConnectionCount => _connections.Count;

    public IReadOnlyList<EndPoint> BoundEndPoints => _bound;

    /// <inheritdoc />
    public Task StartAsync(IConnectionHandler handler, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);

        if (IsRunning)
        {
            throw new InvalidOperationException("The transport is already running.");
        }

        if (_options.EndPoints.Count == 0)
        {
            throw new InvalidOperationException(
                "No endpoints to listen on. Call TransportOptions.ListenLocalhost(port), "
                + "ListenAnyIp(port) or Listen(endPoint) before starting the server.");
        }

        _handler = handler;

        // BIND EVERY ENDPOINT BEFORE ACCEPTING ON ANY, so a port already in use is one
        // clean failure at startup rather than a server that is half up. Anything
        // already bound is released on the way out.
        try
        {
            foreach (var endPoint in _options.EndPoints)
            {
                _listeners.Add(Bind(endPoint));
            }
        }
        catch
        {
            foreach (var listener in _listeners)
            {
                try
                {
                    listener.Dispose();
                }
                catch (Exception)
                {
                }
            }

            _listeners.Clear();
            _bound.Clear();
            throw;
        }

        _acceptLoops = new Task[_listeners.Count];
        for (var i = 0; i < _listeners.Count; i++)
        {
            _acceptLoops[i] = AcceptLoopAsync(_listeners[i]);
        }

        IsRunning = true;
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    private Socket Bind(EndPoint endPoint)
    {
        var listener = endPoint is IPEndPoint ip
            ? new Socket(ip.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            : new Socket(endPoint.AddressFamily, SocketType.Stream, ProtocolType.Tcp);

        if (endPoint is IPEndPoint { Address.AddressFamily: AddressFamily.InterNetworkV6 })
        {
            // DUAL MODE, so one socket on [::] serves IPv4 clients too. Without it a
            // server that looks bound to "everything" is unreachable from every IPv4
            // client, and the symptom is a connection refused from half the network
            // with a listener visibly up.
            try
            {
                listener.DualMode = true;
            }
            catch (Exception)
            {
                // Not supported on this platform. IPv6-only is still a working server.
            }
        }

        listener.Bind(endPoint);
        listener.Listen(_options.Backlog);
        _bound.Add(listener.LocalEndPoint ?? endPoint);
        return listener;
    }

    private async Task AcceptLoopAsync(Socket listener)
    {
        while (!_stopping.IsCancellationRequested)
        {
            Socket accepted;

            try
            {
                accepted = await listener.AcceptAsync(_stopping.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch (SocketException e)
            {
                // ONE BAD ACCEPT MUST NOT END THE LOOP. A client that connects and
                // immediately resets makes Accept fail; if that returned, the server
                // would stop listening — a one-packet denial of service. Keep going.
                _logger?.Log(LogLevel.Warning, "transport.accept_failed", new Dictionary<string, object?>(1)
                {
                    ["socket_error"] = e.SocketErrorCode.ToString(),
                });
                continue;
            }

            if (_options.MaxConnections > 0 && _connections.Count >= _options.MaxConnections)
            {
                // SHED THE LOAD RATHER THAN ACCEPT IT. Closing now costs microseconds
                // and no buffers; accepting past what the machine can serve costs the
                // per-connection budget for a connection that will time out anyway.
                _logger?.Log(LogLevel.Warning, "transport.connection_refused", new Dictionary<string, object?>(2)
                {
                    ["reason"] = "max_connections",
                    ["open"] = _connections.Count,
                });

                try
                {
                    accepted.Close(timeout: 0);
                }
                catch (Exception)
                {
                }

                continue;
            }

            // Fire and forget, ON PURPOSE and with the fault handled inside: awaiting
            // here would serve one connection at a time, which is the entire point of
            // an accept loop lost in one keyword.
            _ = ServeAsync(accepted);
        }
    }

    private async Task ServeAsync(Socket socket)
    {
        var id = Interlocked.Increment(ref _nextConnectionId).ToString("x8", System.Globalization.CultureInfo.InvariantCulture);
        SocketConnection? connection = null;

        try
        {
            socket.NoDelay = _options.NoDelay;
        }
        catch (Exception)
        {
            // Already closed by the peer between accept and here.
        }

        try
        {
            connection = new SocketConnection(socket, id, _receiveOptions, _sendOptions, _options.ReadSegmentSize);
            _connections[id] = connection;
            connection.Start();

            var handler = _handler!;

            if (_options.IdleTimeout > TimeSpan.Zero)
            {
                await WithIdleTimeout(handler, connection).ConfigureAwait(false);
            }
            else
            {
                await handler.HandleAsync(connection).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            // A handler fault is this connection's problem and no other's. Reported,
            // then the connection is closed — a protocol handler that threw partway
            // through a response has no way to leave the stream parseable.
            _logger?.Log(LogLevel.Error, "transport.connection_failed", new Dictionary<string, object?>(3)
            {
                ["connection_id"] = id,
                ["remote"] = connection?.RemoteEndPoint?.ToString(),
                ["exception"] = e.ToString(),
            });
        }
        finally
        {
            _connections.TryRemove(id, out _);

            if (connection is not null)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                try
                {
                    socket.Dispose();
                }
                catch (Exception)
                {
                }
            }
        }
    }

    /// <summary>
    /// Abort a connection that goes quiet for longer than the idle timeout.
    /// </summary>
    /// <remarks>
    /// THE CLOCK RESTARTS ON PROGRESS, not on connect, which is the difference
    /// between an idle timeout and a request timeout. A slow-loris client that
    /// dribbles one byte a minute does make progress, so this alone does not stop it
    /// — the header-size and header-timeout limits in the HTTP plugin are what do.
    /// This stops the cheaper attack: open a connection, send nothing, hold the
    /// buffers. Progress is observed through the pipe, so no extra bookkeeping rides
    /// on the read path.
    /// </remarks>
    private async Task WithIdleTimeout(IConnectionHandler handler, SocketConnection connection)
    {
        var work = handler.HandleAsync(connection);
        var idle = _options.IdleTimeout;

        while (true)
        {
            // THE TIMER IS CANCELLED WHEN THE WORK WINS. Task.WhenAny does not cancel
            // the loser, so a bare Task.Delay(120s) here left one armed timer per
            // connection for two minutes after that connection had finished — ten
            // thousand requests a second means over a million pending timers, all of
            // them waiting to fire for a connection that closed long ago. The linked
            // source makes the losing timer go away with the request that outran it.
            using var timer = CancellationTokenSource.CreateLinkedTokenSource(_stopping.Token);

            var delay = Task.Delay(idle, timer.Token);
            var completed = await Task.WhenAny(work, delay).ConfigureAwait(false);

            if (completed == work)
            {
                await timer.CancelAsync().ConfigureAwait(false);
                await work.ConfigureAwait(false);
                return;
            }

            if (_stopping.IsCancellationRequested)
            {
                return;
            }

            _logger?.Log(LogLevel.Info, "transport.idle_timeout", new Dictionary<string, object?>(2)
            {
                ["connection_id"] = connection.ConnectionId,
                ["idle_seconds"] = idle.TotalSeconds,
            });

            connection.Abort();

            try
            {
                await work.ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The abort is what ended it. That is the expected outcome here.
            }

            return;
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        if (!IsRunning)
        {
            return;
        }

        IsRunning = false;

        // PHASE ONE: stop accepting. The listeners close first, so nothing new
        // arrives while the drain below is waiting — otherwise a busy endpoint never
        // reaches zero and the shutdown always hits its timeout.
        await _stopping.CancelAsync().ConfigureAwait(false);

        foreach (var listener in _listeners)
        {
            try
            {
                listener.Dispose();
            }
            catch (Exception)
            {
            }
        }

        _listeners.Clear();

        try
        {
            await Task.WhenAll(_acceptLoops).ConfigureAwait(false);
        }
        catch (Exception)
        {
        }

        // PHASE TWO: let what is in flight finish. A client mid-response gets its
        // response; the alternative is a connection reset on a request it had every
        // reason to expect to complete.
        var deadline = Stopwatch.StartNew();

        while (!_connections.IsEmpty
            && deadline.Elapsed < _options.ShutdownTimeout
            && !cancellationToken.IsCancellationRequested)
        {
            await Task.Delay(25, CancellationToken.None).ConfigureAwait(false);
        }

        if (!_connections.IsEmpty)
        {
            // Out of patience. One client that stopped reading must not hold a
            // deployment open indefinitely.
            _logger?.Log(LogLevel.Warning, "transport.shutdown_aborting", new Dictionary<string, object?>(1)
            {
                ["still_open"] = _connections.Count,
            });

            foreach (var connection in _connections.Values)
            {
                connection.Abort();
            }
        }

        _bound.Clear();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        _stopping.Dispose();
    }
}
