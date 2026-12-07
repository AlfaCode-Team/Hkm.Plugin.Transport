using System;
using System.Collections.Generic;
using System.IO.Pipelines;
using System.Net;
using System.Threading;

namespace Hkm.Plugin.Transport.Api.Contracts;

/// <summary>
/// One accepted connection, as a pair of pipes. The only thing a protocol needs
/// from the network.
/// </summary>
/// <remarks>
/// <para>
/// WHY PIPES AND NOT A STREAM. A <see cref="System.IO.Stream"/> forces a protocol
/// parser to own a buffer, decide how big it is, and copy into it — and then to
/// grow it when a header spans two reads, which is the case that produces either a
/// per-connection 8 KB buffer that is 99% idle or a parser that cannot handle a
/// split header. <see cref="PipeReader"/> hands the parser the bytes that have
/// arrived, lets it consume a prefix and EXAMINE the rest, and keeps the unconsumed
/// remainder for the next read without the parser copying anything. The buffers come
/// from a pool and are returned to it, so a connection's steady-state allocation is
/// zero.
/// </para>
/// <para>
/// BACKPRESSURE IS THE SAME MECHANISM. A pipe has a high-water mark: once the
/// unread side reaches it, the writer's <c>FlushAsync</c> stops completing, which
/// stops the socket read, which stops the kernel acknowledging a window. A client
/// that uploads faster than the application consumes therefore slows down instead of
/// filling this process's heap — the failure mode a hand-rolled buffer per
/// connection has no way to express.
/// </para>
/// <para>
/// NOTHING HERE IS HTTP. This contract is the seam that lets the HTTP plugin, the
/// WebSocket plugin and a TLS layer sit on the same transport, and lets a test drive
/// a protocol over an in-memory pair of pipes with no socket at all.
/// </para>
/// </remarks>
public interface IConnection : IAsyncDisposable
{
    /// <summary>A short id for this connection, for logs and correlation.</summary>
    string ConnectionId { get; }

    /// <summary>Bytes arriving from the peer.</summary>
    PipeReader Input { get; }

    /// <summary>Bytes to send to the peer.</summary>
    PipeWriter Output { get; }

    /// <summary>Who connected. <c>null</c> for an in-memory connection.</summary>
    EndPoint? RemoteEndPoint { get; }

    /// <summary>Which local endpoint accepted it. <c>null</c> for an in-memory connection.</summary>
    EndPoint? LocalEndPoint { get; }

    /// <summary>
    /// Per-connection state, for a layer that wraps the connection.
    /// </summary>
    /// <remarks>
    /// This is how the TLS layer publishes the negotiated protocol and the client
    /// certificate without every other layer's contract having to mention TLS. It is
    /// created lazily: a connection nobody annotates allocates no dictionary.
    /// </remarks>
    IDictionary<string, object?> Items { get; }

    /// <summary>Cancelled when the connection is closed, by either side.</summary>
    CancellationToken ConnectionClosed { get; }

    /// <summary>
    /// Drop the connection now, without a graceful close.
    /// </summary>
    /// <remarks>
    /// For a protocol error, a timeout, or a request that exceeded a limit. A
    /// graceful close is what completing <see cref="Output"/> does; this is the other
    /// one, and a server needs both — answering a malformed request politely means
    /// reading the rest of whatever it is sending.
    /// </remarks>
    void Abort();
}
