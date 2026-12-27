using Microsoft.Extensions.Hosting;
using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Obelisk.Plugins.Network;

public sealed class NetworkServer(NetworkOptions? options = null) : NetworkEndpoint(options), IAsyncDisposable
{
    private readonly ConcurrentDictionary<Guid, Peer> _clients = new();
    private readonly List<Action<WebApplication>> _routes = [];
    private readonly SemaphoreSlim _lifecycle = new(1);
    private WebApplication? _app;
    private bool _disposed;
    public IPAddress Address { get; init; } = IPAddress.Loopback;
    public bool AllowAnonymousLanTesting { get; init; }
    public IReadOnlyCollection<string> AllowedOrigins { get; init; } = Array.Empty<string>();
    public CancellationToken Stopping => _app?.Lifetime.ApplicationStopping ?? CancellationToken.None;
    public X509Certificate2? Certificate { get; init; }
    public Func<string?, bool>? Authenticate { get; init; }
    public IReadOnlyCollection<Guid> Clients => _clients.Keys.ToArray();
    public string? Url => _app?.Urls.Single();

    public void Get(string path, Delegate handler) => _routes.Add(app => app.MapGet(path, handler));
    public void Post(string path, Delegate handler) => _routes.Add(app => app.MapPost(path, handler));

    public async Task StartAsync(int port, CancellationToken token = default)
    {
        await _lifecycle.WaitAsync(token).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_app != null) throw new InvalidOperationException("Server already started.");
            if (!IPAddress.IsLoopback(Address))
            {
                if (Authenticate == null && !AllowAnonymousLanTesting)
                    throw new InvalidOperationException("Remote listeners require authentication.");
                if (Certificate == null && (Authenticate != null || !AllowAnonymousLanTesting))
                    throw new InvalidOperationException("Remote authenticated listeners require TLS.");
            }
            var origins = new HashSet<string>(AllowedOrigins, StringComparer.OrdinalIgnoreCase);
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(config =>
            {
                config.Configure(new Microsoft.Extensions.Configuration.ConfigurationBuilder().Build());
                config.Limits.MaxConcurrentConnections = (long)Options.MaxClients + 32;
                config.Limits.MaxConcurrentUpgradedConnections = Options.MaxClients;
                config.Limits.RequestHeadersTimeout = Options.Timeout;
                config.Limits.MaxRequestBodySize = Options.MaxBytes;
                config.Listen(Address, port, listen =>
                {
                    if (Certificate != null) listen.UseHttps(Certificate);
                });
            });
            builder.Services.AddRateLimiter(config =>
            {
                config.RejectionStatusCode = 429;
                config.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(context =>
                    RateLimitPartition.GetFixedWindowLimiter(context.Connection.RemoteIpAddress?.ToString() ?? "",
                        _ => new FixedWindowRateLimiterOptions
                        {
                            Window = TimeSpan.FromSeconds(1), PermitLimit = Options.MaxPerSecond
                        }));
            });
            var app = builder.Build();
            try
            {
                app.UseRateLimiter();
                app.Use(async (context, next) =>
                {
                    var headers = context.Request.Headers;
                    if (context.Request.Path.StartsWithSegments("/ws") && headers.ContainsKey("Origin") &&
                        (headers.Origin.Count != 1 || !origins.Contains(headers.Origin.ToString())))
                    {
                        context.Response.StatusCode = 403;
                        return;
                    }
                    var header = headers.Authorization.Count == 1 ? headers.Authorization.ToString() : "";
                    var bearer = header.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase) ? header[7..] : null;
                    if (Authenticate != null && (string.IsNullOrWhiteSpace(bearer) || !Authenticate(bearer)))
                    {
                        context.Response.StatusCode = 401;
                        return;
                    }
                    await next(context);
                });
                app.UseWebSockets();
                var slots = new SemaphoreSlim(Options.MaxClients);
                app.MapGet("/ws", (HttpContext context) => AcceptAsync(context, slots, app.Lifetime.ApplicationStopping));
                foreach (var map in _routes) map(app);
                await app.StartAsync(token).ConfigureAwait(false);
                _app = app;
            }
            catch
            {
                await app.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        finally { _lifecycle.Release(); }
    }

    private async Task AcceptAsync(HttpContext context, SemaphoreSlim slots, CancellationToken stop)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = 400;
            return;
        }
        if (!slots.Wait(0))
        {
            context.Response.StatusCode = 503;
            return;
        }
        try
        {
            using var socket = await context.WebSockets.AcceptWebSocketAsync();
            using var abort = CancellationTokenSource.CreateLinkedTokenSource(stop, context.RequestAborted);
            var peer = new Peer(socket, Options, this);
            _clients[peer.Id] = peer;
            try
            {
                await Connected(peer.Id, abort.Token);
                await peer.ReceiveAsync(abort.Token);
            }
            catch (Exception error) when (error is not OutOfMemoryException)
            {
                if (!abort.IsCancellationRequested) Report(error);
            }
            finally
            {
                _clients.TryRemove(peer.Id, out _);
                socket.Abort();
                await Disconnected(peer.Id, stop);
            }
        }
        finally { slots.Release(); }
    }

    public Task SendAsync(Guid id, string type, object? data, CancellationToken token = default) =>
        _clients[id].SendAsync(type, data, token);
    public Task BroadcastAsync(string type, object? data, CancellationToken token = default) =>
        Task.WhenAll(_clients.Values.Select(peer => peer.SendAsync(type, data, token)));
    public Task DisconnectAsync(Guid id)
    {
        if (_clients.TryGetValue(id, out var peer)) peer.Abort();
        return Task.CompletedTask;
    }

    public async Task StopAsync()
    {
        await _lifecycle.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_app == null) return;
            var app = _app;
            _app = null;
            try { await app.StopAsync(Options.Timeout).ConfigureAwait(false); }
            finally { await app.DisposeAsync().ConfigureAwait(false); }
        }
        finally { _lifecycle.Release(); }
    }

    public async ValueTask DisposeAsync()
    {
        _disposed = true;
        await StopAsync().ConfigureAwait(false);
    }
}
