using System;
using System.Collections.Generic;
using System.Net;
using AlfacodeTeam.ServicePlatform.Config;
using AlfacodeTeam.ServicePlatform.Container;
using AlfacodeTeam.ServicePlatform.Contracts;
using AlfacodeTeam.ServicePlatform.Ports;
using Hkm.Plugin.Transport.Api.Contracts;
using Hkm.Plugin.Transport.Infrastructure;

namespace Hkm.Plugin.Transport;

/// <summary>
/// <c>net.transport</c> — accepting TCP connections, and nothing else.
/// </summary>
/// <remarks>
/// <para>
/// ONE THING: bytes in and out of a socket. It does not know what HTTP is, cannot
/// parse a header, and has no opinion about TLS — which is what lets the HTTP
/// plugin, the WebSocket plugin and a TLS layer all sit on this one contract, and
/// lets a protocol test run over an in-memory pipe pair with no socket at all.
/// </para>
/// <para>
/// THE LISTENING SERVER IS APP-LIFETIME AND SO IS NOT BOUND HERE.
/// <see cref="IModule.Register"/> runs once per ACTION, so a server bound in it
/// would be a new listening socket per request. The running server is created by the
/// host through <see cref="TransportFactory"/> and bound as a PORT, which is this
/// kernel's app-lifetime registration — and which means the kernel's shutdown
/// disposes it, so the listeners close when the application closes.
/// </para>
/// <para>
/// What <c>Register</c> binds is the resolved <see cref="TransportOptions"/>, so an
/// action can report what the server is configured to do without reaching the server
/// itself.
/// </para>
/// </remarks>
public sealed class Module : ModuleBase
{
    /// <inheritdoc />
    public override string Solves => "net.transport";

    /// <inheritdoc />
    public override IReadOnlyList<Type> Exposes => [typeof(TransportOptions)];

    /// <inheritdoc />
    public override void Register(ModuleContainer container)
    {
        ArgumentNullException.ThrowIfNull(container);

        // Published, not internal: a diagnostics action in another module reports
        // which endpoints this process is serving, and that is a fact about the
        // configuration rather than a way into the transport.
        container.Bind(_ => TransportFactory.OptionsFrom(ConfigRepository.Empty), shared: true);
    }
}

/// <summary>
/// Builds a transport server and reads its options from configuration. The one
/// public way in.
/// </summary>
/// <remarks>
/// A factory rather than a public implementation type, so the socket server stays
/// unreferenceable from outside this plugin. Isolation by default: a host that could
/// name <c>SocketTransportServer</c> could construct one with options nothing
/// validated.
/// </remarks>
public static class TransportFactory
{
    /// <summary>Create a server. The caller owns its lifetime.</summary>
    /// <remarks>
    /// Bind the result as a port — <c>WithPorts(p =&gt; p.Bind&lt;ITransportServer&gt;(...))</c>
    /// — so the kernel's shutdown disposes it. Calling it anywhere that runs per
    /// action means a new listening socket per request, which fails on the second one
    /// with "address already in use".
    /// </remarks>
    public static ITransportServer Create(TransportOptions options, ILoggerPort? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new SocketTransportServer(options, logger);
    }

    /// <summary>Read <see cref="TransportOptions"/> from the compiled configuration.</summary>
    /// <remarks>
    /// Every key has a default in <c>module.json</c>, so a host that configures
    /// nothing still gets a working loopback server — and an operator can move the
    /// port without a rebuild. A host that would rather be explicit constructs
    /// <see cref="TransportOptions"/> directly and ignores this.
    /// </remarks>
    public static TransportOptions OptionsFrom(ConfigRepository config)
    {
        ArgumentNullException.ThrowIfNull(config);

        var options = new TransportOptions
        {
            Backlog = config.Int("TRANSPORT_BACKLOG", 512),
            MaxConnections = config.Int("TRANSPORT_MAX_CONNECTIONS", 0),
            InputBufferHighWater = config.Int("TRANSPORT_INPUT_HIGH_WATER", 64 * 1024),
            OutputBufferHighWater = config.Int("TRANSPORT_OUTPUT_HIGH_WATER", 64 * 1024),
            ReadSegmentSize = config.Int("TRANSPORT_READ_SEGMENT", 4096),
            NoDelay = config.Bool("TRANSPORT_NO_DELAY", true),
            IdleTimeout = TimeSpan.FromSeconds(config.Int("TRANSPORT_IDLE_TIMEOUT_SECONDS", 120)),
            ShutdownTimeout = TimeSpan.FromSeconds(config.Int("TRANSPORT_SHUTDOWN_TIMEOUT_SECONDS", 10)),
        };

        var host = config.Get("TRANSPORT_HOST", "127.0.0.1");
        var port = config.Int("TRANSPORT_PORT", 8080);

        options.EndPoints.Clear();

        // "*" and "::" are the two spellings an operator reaches for when they mean
        // "every interface". Accepting them explicitly is better than silently
        // failing IPAddress.Parse and falling back to loopback, which produces a
        // server that starts, logs nothing, and is unreachable.
        if (host is "*" or "0.0.0.0" or "::" or "[::]" or "any")
        {
            options.ListenAnyIp(port);
        }
        else if (IPAddress.TryParse(host, out var address))
        {
            options.EndPoints.Add(new IPEndPoint(address, port));
        }
        else
        {
            // A NAME, NOT AN ADDRESS, and it is not resolved here. Binding is a local
            // operation: a listener binds an interface this machine has, and a DNS
            // lookup would return whatever the name points at — frequently a load
            // balancer, which this process cannot bind. Refusing names makes the
            // mistake a startup failure naming the value instead of a server that
            // binds the wrong interface.
            throw new ArgumentException(
                $"TRANSPORT_HOST is \"{host}\", which is not an IP address. A listener binds a local "
                + "interface, so it must be an address this machine has — 127.0.0.1 for loopback, a "
                + "specific address, or \"*\" for every interface. A hostname cannot be bound.",
                nameof(config));
        }

        return options;
    }
}
