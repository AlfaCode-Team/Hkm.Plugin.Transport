namespace Hkm.Plugin.Transport.Api.Contracts;

/// <summary>
/// A connection whose bytes have already been through an encryption layer.
/// </summary>
/// <remarks>
/// <para>
/// WHY THIS IS IN THE TRANSPORT PLUGIN AND MENTIONS NO TLS TYPE. A protocol needs
/// two facts from an encryption layer: whether the connection is encrypted at all
/// (HTTP has to answer <c>IsSecure</c>, set <c>Secure</c> on cookies, and decide
/// whether to redirect) and which application protocol was negotiated (ALPN picks
/// between HTTP/1.1 and HTTP/2 before a single request byte is read). Both are
/// facts ABOUT THE CONNECTION, so they belong to the connection contract.
/// </para>
/// <para>
/// Putting them here is what keeps <c>http.protocol</c> from requiring
/// <c>net.tls</c>: the HTTP plugin tests <c>connection is ISecureConnection</c>, a
/// type check against an interface it already references, and a deployment with no
/// TLS plugin loads no TLS code at all. The richer detail — cipher suite, the
/// client certificate, the negotiated version — lives on the TLS plugin's own
/// contract, because only something that already knows about TLS has any use for it.
/// </para>
/// <para>
/// A TYPE CHECK, NOT AN <see cref="IConnection.Items"/> ENTRY, and that is a memory
/// decision. <c>Items</c> is allocated lazily precisely so that a connection nobody
/// annotates costs no dictionary; having the HTTP plugin read a well-known item key
/// on every connection would allocate one per connection on a server with no TLS at
/// all, to discover that TLS is not in use.
/// </para>
/// </remarks>
public interface ISecureConnection : IConnection
{
    /// <summary>Has the encryption handshake completed on this connection?</summary>
    bool IsEncrypted { get; }

    /// <summary>
    /// The ALPN protocol the peer agreed to, or <c>null</c> when none was negotiated.
    /// </summary>
    /// <remarks>
    /// <c>"http/1.1"</c>, <c>"h2"</c>, or whatever the layer offered. A plain string
    /// rather than an enum, so adding a protocol is a change in the layer that
    /// negotiates it and not in this contract.
    /// </remarks>
    string? ApplicationProtocol { get; }
}
