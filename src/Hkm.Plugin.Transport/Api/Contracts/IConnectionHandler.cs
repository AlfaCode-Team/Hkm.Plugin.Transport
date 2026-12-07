using System.Threading.Tasks;

namespace Hkm.Plugin.Transport.Api.Contracts;

/// <summary>
/// What runs for one accepted connection. Implemented by a protocol plugin.
/// </summary>
/// <remarks>
/// <para>
/// ONE CALL PER CONNECTION, NOT PER MESSAGE — which is what makes HTTP keep-alive
/// and a WebSocket upgrade expressible by the same contract. The HTTP handler loops
/// over requests inside its single call; the WebSocket handler takes the connection
/// over and never returns until the socket closes.
/// </para>
/// <para>
/// RETURNING CLOSES THE CONNECTION. The transport completes the pipes and releases
/// the socket when this task completes, so a handler does not have to remember to —
/// and an exception out of it is reported and then treated the same way, because a
/// handler that faulted halfway through writing a response has no way to leave the
/// connection in a state the peer can still parse.
/// </para>
/// </remarks>
public interface IConnectionHandler
{
    /// <summary>Serve one connection until it ends.</summary>
    Task HandleAsync(IConnection connection);
}
