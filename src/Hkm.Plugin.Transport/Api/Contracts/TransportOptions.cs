using System;
using System.Collections.Generic;
using System.Net;

namespace Hkm.Plugin.Transport.Api.Contracts;

/// <summary>
/// How the transport binds and how much it is allowed to buffer.
/// </summary>
/// <remarks>
/// Every default here is a memory decision, and each one is stated in bytes per
/// connection rather than left to a library's idea of generous. A server's resident
/// size is overwhelmingly (connections × per-connection buffers), so these numbers
/// ARE the memory budget.
/// </remarks>
public sealed class TransportOptions
{
    /// <summary>Where to listen. Defaults to loopback:8080 — never a wildcard by accident.</summary>
    /// <remarks>
    /// LOOPBACK, NOT <see cref="IPAddress.Any"/>, and that is a security default
    /// rather than a timid one. A server whose out-of-the-box bind is
    /// <c>0.0.0.0</c> is reachable from the network the moment someone runs it to
    /// try it out, on whatever machine they tried it on. Exposing it is one line and
    /// is then a decision somebody made on purpose.
    /// </remarks>
    public IList<EndPoint> EndPoints { get; } = new List<EndPoint> { new IPEndPoint(IPAddress.Loopback, 8080) };

    /// <summary>How many accepted-but-unhandled connections the OS may queue. Default 512.</summary>
    public int Backlog { get; set; } = 512;

    /// <summary>
    /// How many connections may be open at once. Default 0 — unlimited.
    /// </summary>
    /// <remarks>
    /// A LIMIT IS A LOAD-SHEDDING TOOL, not a safety net, and the difference decides
    /// what to set it to. Unlimited is correct for a desktop or an internal service,
    /// where the client count is bounded by something real. On a public endpoint,
    /// unlimited means a slow-loris client pool can hold open as many connections as
    /// it can afford, each costing the buffers below — and the symptom is memory
    /// exhaustion, not a refused connection. Set it to what the machine can actually
    /// serve: refusing the 10,001st connection in 50 µs is a better answer than
    /// serving all of them badly.
    /// </remarks>
    public int MaxConnections { get; set; }

    /// <summary>
    /// Bytes buffered from the peer before the socket read is paused. Default 64 KB.
    /// </summary>
    /// <remarks>
    /// This is the backpressure high-water mark, and the reason the server's memory
    /// does not track how fast clients can send. When this much is unread, the
    /// transport's <c>FlushAsync</c> stops completing, the socket read stops, the TCP
    /// window closes, and the CLIENT slows down. Raising it buys throughput on a fast
    /// link and costs this many bytes per connection in the worst case.
    /// </remarks>
    public int InputBufferHighWater { get; set; } = 64 * 1024;

    /// <summary>Bytes queued toward the peer before a write is paused. Default 64 KB.</summary>
    public int OutputBufferHighWater { get; set; } = 64 * 1024;

    /// <summary>Bytes requested from the pool per socket read. Default 4 KB.</summary>
    /// <remarks>
    /// 4 KB, deliberately not 64 KB. This is the size of ONE pooled segment, and a
    /// segment is held for as long as the reader has not consumed it — so a large
    /// value means an idle keep-alive connection sitting on a large buffer. Most HTTP
    /// requests are well under 4 KB of headers, so this reads a whole request in one
    /// call for the common case and chains segments for the rest, which is what
    /// <see cref="System.Buffers.ReadOnlySequence{T}"/> exists to make cheap.
    /// </remarks>
    public int ReadSegmentSize { get; set; } = 4 * 1024;

    /// <summary>Disable Nagle's algorithm. Default true.</summary>
    /// <remarks>
    /// ON for a request/response protocol. Nagle holds a small write back for up to
    /// ~40 ms hoping to coalesce it with the next one; combined with delayed ACK on
    /// the other side that is the classic 40 ms added to every small response, which
    /// on an interactive API is the entire latency budget.
    /// </remarks>
    public bool NoDelay { get; set; } = true;

    /// <summary>
    /// How long a connection may stay idle between messages. Default 2 minutes.
    /// </summary>
    /// <remarks>
    /// The anti-slow-loris setting. An attacker's cheapest move is to open
    /// connections and send nothing, or one byte a minute, holding the buffers above
    /// for free. <see cref="TimeSpan.Zero"/> disables it, which is only right where
    /// the clients are known.
    /// </remarks>
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>How long <see cref="ITransportServer.StopAsync"/> waits before aborting. Default 10s.</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Listen on <see cref="IPAddress.Any"/> and the IPv6 equivalent at one port.</summary>
    /// <remarks>
    /// An explicit call, so that opening the server to the network reads as a
    /// decision in the host's wiring rather than as a default nobody chose.
    /// </remarks>
    public TransportOptions ListenAnyIp(int port)
    {
        EndPoints.Clear();

        // IPv6Any with DualMode accepts IPv4 as well, so one socket serves both. A
        // second bind to IPv4Any would fail with "address already in use" on Linux,
        // where the dual-stack socket already owns the port.
        EndPoints.Add(new IPEndPoint(IPAddress.IPv6Any, port));
        return this;
    }

    /// <summary>Listen on loopback at one port.</summary>
    public TransportOptions ListenLocalhost(int port)
    {
        EndPoints.Clear();
        EndPoints.Add(new IPEndPoint(IPAddress.Loopback, port));
        return this;
    }

    /// <summary>Listen at one explicit endpoint, in addition to any already declared.</summary>
    public TransportOptions Listen(EndPoint endPoint)
    {
        ArgumentNullException.ThrowIfNull(endPoint);
        EndPoints.Add(endPoint);
        return this;
    }
}
