using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace Hkm.Plugin.Transport.Api.Contracts;

/// <summary>
/// Binds endpoints and accepts connections, handing each to an
/// <see cref="IConnectionHandler"/>.
/// </summary>
public interface ITransportServer : IAsyncDisposable
{
    /// <summary>Is the server accepting?</summary>
    bool IsRunning { get; }

    /// <summary>How many connections are open right now.</summary>
    int ConnectionCount { get; }

    /// <summary>
    /// The endpoints actually bound.
    /// </summary>
    /// <remarks>
    /// Read it AFTER <see cref="StartAsync"/>. Binding port 0 asks the operating
    /// system to pick, which is how a test runs two servers at once without agreeing
    /// on port numbers — and the chosen port is only knowable from the bound socket.
    /// </remarks>
    IReadOnlyList<EndPoint> BoundEndPoints { get; }

    /// <summary>Bind and begin accepting. Returns once the listeners are up.</summary>
    Task StartAsync(IConnectionHandler handler, CancellationToken cancellationToken = default);

    /// <summary>
    /// Stop accepting, then wait for connections in flight to finish.
    /// </summary>
    /// <remarks>
    /// TWO PHASES, and the order is the whole value of a graceful stop: the
    /// listeners close first so nothing new arrives, and only then does it wait. Stop
    /// both at once and a client gets a connection reset in the middle of a response
    /// it had every reason to expect. When <paramref name="cancellationToken"/> fires
    /// the remaining connections are aborted, so a deployment is not held open by one
    /// client that stopped reading.
    /// </remarks>
    Task StopAsync(CancellationToken cancellationToken = default);
}
