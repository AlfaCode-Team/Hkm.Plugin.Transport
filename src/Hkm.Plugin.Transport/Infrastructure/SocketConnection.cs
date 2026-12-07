using System;
using System.Collections.Generic;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Hkm.Plugin.Transport.Api.Contracts;

namespace Hkm.Plugin.Transport.Infrastructure;

/// <summary>
/// One TCP connection, exposed as a duplex pair of pipes.
/// </summary>
/// <remarks>
/// <para>
/// TWO LOOPS AND NO BUFFER OF ITS OWN. The receive loop asks the input pipe for
/// memory, reads the socket straight into it, and flushes; the send loop takes what
/// the protocol wrote and hands the segments to the socket. Every byte is touched
/// once, in a buffer that came from a pool and goes back to it, and this class holds
/// no array field at all — which is what makes the per-connection cost the pipe
/// segments actually in use rather than a fixed allocation per client.
/// </para>
/// <para>
/// THE SEND LOOP USES THE SEGMENT LIST, not a copy. A response assembled from
/// several writes arrives as a multi-segment <c>ReadOnlySequence</c>;
/// <see cref="Socket.SendAsync(IList{ArraySegment{byte}}, SocketFlags)"/> takes them
/// as a vector, so the whole response goes out in one syscall with no flattening
/// buffer. The single-segment case — the common one — skips the list entirely.
/// </para>
/// <para>
/// WHY BOTH LOOPS RUN EVEN WHEN THE PROTOCOL IS ONLY READING. A request/response
/// protocol spends most of its time waiting for a request, but TCP is duplex and the
/// peer may close, reset, or send a second pipelined request at any point. Pumping
/// both directions unconditionally means the close is noticed when it happens
/// rather than when the handler next happens to look.
/// </para>
/// </remarks>
internal sealed class SocketConnection : IConnection
{
    private readonly Socket _socket;
    private readonly Pipe _receive;
    private readonly Pipe _send;
    private readonly int _readSegmentSize;
    private readonly CancellationTokenSource _closed = new();

    private Dictionary<string, object?>? _items;

    // Reused across every write on this connection, so a connection streaming a
    // large body allocates the segment list once rather than per flush. A field
    // rather than a local because an async method cannot take it by ref, and only
    // the single send loop ever touches it.
    private List<ArraySegment<byte>>? _sendVector;
    private Task? _receiveLoop;
    private Task? _sendLoop;
    private int _disposed;
    private int _aborted;

    public SocketConnection(Socket socket, string connectionId, PipeOptions receiveOptions, PipeOptions sendOptions, int readSegmentSize)
    {
        ArgumentNullException.ThrowIfNull(socket);

        _socket = socket;
        ConnectionId = connectionId;
        _receive = new Pipe(receiveOptions);
        _send = new Pipe(sendOptions);
        _readSegmentSize = readSegmentSize;

        // Captured once. Socket.RemoteEndPoint throws ObjectDisposedException after
        // the socket closes, and a log line written during teardown — exactly when
        // knowing who it was matters most — is the call that would hit it.
        try
        {
            RemoteEndPoint = socket.RemoteEndPoint;
            LocalEndPoint = socket.LocalEndPoint;
        }
        catch (ObjectDisposedException)
        {
            // Closed between accept and here. Both stay null.
        }
        catch (SocketException)
        {
        }
    }

    public string ConnectionId { get; }

    public PipeReader Input => _receive.Reader;

    public PipeWriter Output => _send.Writer;

    public EndPoint? RemoteEndPoint { get; }

    public EndPoint? LocalEndPoint { get; }

    public CancellationToken ConnectionClosed => _closed.Token;

    /// <inheritdoc />
    public IDictionary<string, object?> Items =>
        // Lazy, and single-threaded by contract: one connection is served by one
        // handler. A connection nobody annotates — which is every connection on a
        // server with no TLS layer — allocates no dictionary.
        _items ??= new Dictionary<string, object?>(2, StringComparer.Ordinal);

    /// <summary>Start both pumps. Called by the transport immediately after accept.</summary>
    public void Start()
    {
        _receiveLoop = ReceiveLoopAsync();
        _sendLoop = SendLoopAsync();
    }

    /// <inheritdoc />
    public void Abort()
    {
        if (Interlocked.Exchange(ref _aborted, 1) != 0)
        {
            return;
        }

        // Cancel the pipes FIRST. A reader parked in ReadAsync and a writer parked on
        // a full pipe both have to be woken, or the loops below never observe the
        // close and the connection leaks until the process ends.
        _receive.Writer.CancelPendingFlush();
        _receive.Reader.CancelPendingRead();
        _send.Writer.CancelPendingFlush();
        _send.Reader.CancelPendingRead();

        try
        {
            // A hard close. Shutdown(Both) sends a FIN and waits politely; an abort is
            // for a protocol error or a limit breach, where continuing to converse with
            // the peer is the thing being refused.
            _socket.Close(timeout: 0);
        }
        catch (Exception)
        {
            // The socket may already be gone, which is the outcome being asked for.
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        // Complete the OUTPUT side first and let the send loop drain. This is the
        // graceful close: whatever the protocol last wrote — the final response, a
        // WebSocket close frame — reaches the wire before the socket goes away.
        try
        {
            await _send.Writer.CompleteAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
        }

        if (_sendLoop is not null)
        {
            try
            {
                await _sendLoop.ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        try
        {
            _socket.Shutdown(SocketShutdown.Both);
        }
        catch (Exception)
        {
            // Already closed, reset by the peer, or never connected.
        }

        _socket.Dispose();

        // Now the receive loop can finish: its socket is gone, so a pending read
        // completes with 0 or throws, and either ends the loop.
        if (_receiveLoop is not null)
        {
            try
            {
                await _receiveLoop.ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        try
        {
            await _closed.CancelAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
        }

        _closed.Dispose();
    }

    /// <summary>Socket to input pipe.</summary>
    private async Task ReceiveLoopAsync()
    {
        Exception? failure = null;

        try
        {
            while (true)
            {
                var buffer = _receive.Writer.GetMemory(_readSegmentSize);

                int read;
                try
                {
                    read = await _socket.ReceiveAsync(buffer, SocketFlags.None, _closed.Token).ConfigureAwait(false);
                }
                catch (SocketException e) when (IsConnectionReset(e))
                {
                    // The peer vanished. Normal on the public internet and not worth
                    // reporting as a fault — a browser tab closing mid-response does
                    // exactly this.
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                if (read == 0)
                {
                    // An orderly close from the peer: it has finished sending. The
                    // protocol may still have a response to write, which is why this
                    // completes the INPUT only and leaves the send loop running.
                    break;
                }

                _receive.Writer.Advance(read);

                var flush = await _receive.Writer.FlushAsync(_closed.Token).ConfigureAwait(false);

                if (flush.IsCompleted || flush.IsCanceled)
                {
                    // The protocol stopped reading. Keeping the socket drained past
                    // that point would buffer bytes nothing will ever consume.
                    break;
                }
            }
        }
        catch (Exception e)
        {
            failure = e;
        }
        finally
        {
            await _receive.Writer.CompleteAsync(failure).ConfigureAwait(false);
        }
    }

    /// <summary>Output pipe to socket.</summary>
    private async Task SendLoopAsync()
    {
        Exception? failure = null;

        try
        {
            while (true)
            {
                var result = await _send.Reader.ReadAsync(CancellationToken.None).ConfigureAwait(false);
                var buffer = result.Buffer;

                try
                {
                    if (result.IsCanceled)
                    {
                        break;
                    }

                    if (!buffer.IsEmpty)
                    {
                        await SendAsync(buffer).ConfigureAwait(false);
                    }

                    if (result.IsCompleted)
                    {
                        break;
                    }
                }
                finally
                {
                    // Always advance, even on the way out: the segments go back to the
                    // pool here, and a break that skipped it would keep them.
                    _send.Reader.AdvanceTo(buffer.End);
                }
            }
        }
        catch (SocketException e) when (IsConnectionReset(e))
        {
            // The peer stopped reading. Nothing to report: the response is lost
            // either way and the client is the one who left.
        }
        catch (ObjectDisposedException)
        {
        }
        catch (Exception e)
        {
            failure = e;
        }
        finally
        {
            await _send.Reader.CompleteAsync(failure).ConfigureAwait(false);
        }
    }

    private async ValueTask SendAsync(System.Buffers.ReadOnlySequence<byte> buffer)
    {
        // ONE SEGMENT IS THE COMMON CASE — a response that fit in one pooled block —
        // and it goes out without touching the list at all.
        if (buffer.IsSingleSegment)
        {
            await _socket.SendAsync(buffer.First, SocketFlags.None, CancellationToken.None).ConfigureAwait(false);
            return;
        }

        // SEVERAL SEGMENTS GO OUT AS A VECTOR, in one syscall, with no flattening
        // buffer. This is the path a response takes when its headers and body were
        // written separately, or when a large body spans pool blocks — so it is the
        // path that would otherwise allocate a copy of the whole response.
        //
        var vector = _sendVector ??= new List<ArraySegment<byte>>(8);
        vector.Clear();

        foreach (var segment in buffer)
        {
            if (segment.IsEmpty)
            {
                continue;
            }

            // Pipe segments are array-backed, so this does not copy. The fallback
            // exists because MemoryMarshal makes no promise for a custom pool, and
            // sending a wrong-but-plausible buffer is worse than one copy.
            if (System.Runtime.InteropServices.MemoryMarshal.TryGetArray(segment, out var array))
            {
                vector.Add(array);
            }
            else
            {
                vector.Add(new ArraySegment<byte>(segment.ToArray()));
            }
        }

        if (vector.Count == 1)
        {
            await _socket.SendAsync(vector[0], SocketFlags.None).ConfigureAwait(false);
            return;
        }

        await _socket.SendAsync(vector, SocketFlags.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Is this the peer going away rather than something wrong here?
    /// </summary>
    /// <remarks>
    /// The distinction is why a public server's logs are readable. A client that
    /// closes a tab, loses signal, or is killed produces one of these on every
    /// in-flight connection, and treating them as faults means the error pipeline
    /// reports normal internet weather as a server problem — which is how a real
    /// incident gets lost in the noise.
    /// </remarks>
    private static bool IsConnectionReset(SocketException e) =>
        e.SocketErrorCode
            is SocketError.ConnectionReset
            or SocketError.ConnectionAborted
            or SocketError.Shutdown
            or SocketError.OperationAborted
            or SocketError.NetworkReset
            or SocketError.Interrupted
            or SocketError.TimedOut;
}
