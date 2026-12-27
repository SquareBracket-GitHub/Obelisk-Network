using System.Net.WebSockets;
using Obelisk.Abstractions;

namespace Obelisk.Plugins.Network;

public sealed class NetworkClient(NetworkOptions? options = null) : NetworkEndpoint(options), IObeliskModule, IAsyncDisposable
{
    private readonly object _gate = new();
    private CancellationTokenSource? _stop;
    private Task _run = Task.CompletedTask;
    private volatile Peer? _peer;
    private bool _disposed;
    public bool IsConnected => _peer?.Open == true;
    private Peer Active => _peer ?? throw new InvalidOperationException("Client is disconnected.");

    public Task ConnectAsync(string url, string? bearerToken = null, CancellationToken token = default)
    {
        var uri = new Uri(url, UriKind.Absolute);
        TransportPolicy.Check(uri, bearerToken);
        if (uri.Scheme is not ("ws" or "wss")) throw new ArgumentException("Expected ws or wss.", nameof(url));
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (!_run.IsCompleted) throw new InvalidOperationException("Already connecting or connected.");
            _stop?.Dispose();
            _stop = new();
            var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _run = RunAsync(uri, bearerToken, ready, token, _stop.Token);
            return ready.Task;
        }
    }

    private async Task RunAsync(Uri uri, string? bearer, TaskCompletionSource ready,
        CancellationToken initial, CancellationToken stop)
    {
        var failures = 0;
        try
        {
            while (!stop.IsCancellationRequested)
            {
                using var socket = new ClientWebSocket();
                try
                {
                    if (bearer != null) socket.Options.SetRequestHeader("Authorization", "Bearer " + bearer);
                    using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(stop,
                        ready.Task.IsCompleted ? CancellationToken.None : initial))
                    {
                        timeout.CancelAfter(Options.Timeout);
                        await socket.ConnectAsync(uri, timeout.Token).ConfigureAwait(false);
                    }
                    var peer = new Peer(socket, Options, this);
                    failures = 0;
                    _peer = peer;
                    ready.TrySetResult();
                    await Connected(peer.Id, stop).ConfigureAwait(false);
                    await peer.ReceiveAsync(stop).ConfigureAwait(false);
                }
                catch (Exception error) when (!stop.IsCancellationRequested)
                {
                    if (!ready.Task.IsCompleted)
                    {
                        if (error is OperationCanceledException) ready.TrySetCanceled();
                        else ready.TrySetException(error);
                        return;
                    }
                    Report(error);
                }
                finally
                {
                    var old = _peer;
                    _peer = null;
                    socket.Abort();
                    if (old != null) await Disconnected(old.Id, stop).ConfigureAwait(false);
                }
                if (!Options.AutoReconnect) return;
                var delay = Options.RetryDelay.TotalMilliseconds * (1 << Math.Min(failures, 5));
                var ceiling = Math.Max(30000, Options.RetryDelay.TotalMilliseconds);
                var jitter = 0.8 + Random.Shared.NextDouble() * 0.2;
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(delay, ceiling) * jitter), stop).ConfigureAwait(false);
                failures = Math.Min(failures + 1, 5);
            }
        }
        catch (Exception) when (stop.IsCancellationRequested) { }
        finally { ready.TrySetCanceled(); }
    }

    public Task SendAsync(string type, object? data, CancellationToken token = default) =>
        Active.SendAsync(type, data, token);
    public Task<TimeSpan> PingAsync(CancellationToken token = default) => Active.PingAsync(token);
    public Task DisconnectAsync()
    {
        lock (_gate)
        {
            _stop?.Cancel();
            return _run;
        }
    }

    public void Update(UpdateContext context) => PollEvents();
    public void Shutdown(ShutdownContext context) => DisposeAsync().AsTask().GetAwaiter().GetResult();
    public async ValueTask DisposeAsync()
    {
        lock (_gate) _disposed = true;
        await DisconnectAsync().ConfigureAwait(false);
        lock (_gate)
        {
            _stop?.Dispose();
            _stop = null;
        }
    }
}
