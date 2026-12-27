using System.Collections.Concurrent;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using System.Threading.Channels;
using Obelisk.Plugin;

namespace Obelisk.Plugins.Network;

public sealed class NetworkPlugin : IObeliskPlugin
{
    public NetworkClient Client { get; } = new();
    public void Register(PluginRegistrationContext context) => context.RegisterModule(Client);
    public void Dispose() => Client.DisposeAsync().AsTask().GetAwaiter().GetResult();
}

public sealed record NetworkOptions
{
    public int MaxBytes { get; init; } = 65536;
    public int MaxClients { get; init; } = 64;
    public int MaxPerSecond { get; init; } = 120;
    public int QueueCapacity { get; init; } = 256;
    public int EventsPerUpdate { get; init; } = 32;
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromMinutes(2);
    public bool AutoReconnect { get; init; }
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromSeconds(2);

    internal void Validate()
    {
        if (MaxBytes <= 0 || MaxClients <= 0 || MaxPerSecond <= 0 ||
            QueueCapacity <= 0 || EventsPerUpdate <= 0)
            throw new ArgumentOutOfRangeException(nameof(NetworkOptions));
        foreach (var value in new[] { Timeout, IdleTimeout, RetryDelay })
            if (value.TotalMilliseconds < 1 || value.TotalMilliseconds > int.MaxValue)
                throw new ArgumentOutOfRangeException(nameof(NetworkOptions));
    }
}

public sealed record NetworkMessage(string Type, JsonElement Data);

public abstract class NetworkEndpoint
{
    private readonly Channel<Action> _events;
    private readonly ConcurrentDictionary<string, Action<Guid, JsonElement>> _handlers = new();
    protected NetworkOptions Options { get; }
    public event Action<Guid>? OnConnected;
    public event Action<Guid>? OnDisconnected;
    public event Action<Guid, NetworkMessage>? OnMessage;
    public event Action<Exception>? OnError;

    protected NetworkEndpoint(NetworkOptions? options)
    {
        Options = options ?? new();
        Options.Validate();
        _events = Channel.CreateBounded<Action>(Options.QueueCapacity);
    }

    public void On<T>(string type, Action<Guid, T> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentException.ThrowIfNullOrWhiteSpace(type);
        _handlers[type] = (id, data) =>
        {
            T? value;
            try
            {
                value = data.Deserialize<T>(JsonSerializerOptions.Web);
                if (value is null) throw new JsonException("Null message payload.");
            }
            catch (JsonException error)
            {
                OnError?.Invoke(error);
                return;
            }
            handler(id, value);
        };
    }

    public int PollEvents()
    {
        var count = 0;
        while (count < Options.EventsPerUpdate && _events.Reader.TryRead(out var callback))
        {
            count++;
            callback();
        }
        return count;
    }

    internal ValueTask Connected(Guid id, CancellationToken token) =>
        _events.Writer.WriteAsync(() => OnConnected?.Invoke(id), token);

    internal ValueTask Disconnected(Guid id, CancellationToken token)
    {
        Action callback = () => OnDisconnected?.Invoke(id);
        if (_events.Writer.TryWrite(callback)) return ValueTask.CompletedTask;
        return _events.Writer.WriteAsync(callback, token);
    }

    internal void Report(Exception error) => _events.Writer.TryWrite(() => OnError?.Invoke(error));

    internal ValueTask Dispatch(Guid id, NetworkMessage message, CancellationToken token) =>
        _events.Writer.WriteAsync(() =>
        {
            OnMessage?.Invoke(id, message);
            if (_handlers.TryGetValue(message.Type, out var handler)) handler(id, message.Data);
        }, token);
}

internal static class TransportPolicy
{
    internal static void Check(Uri uri, string? bearer)
    {
        if (!uri.IsAbsoluteUri || uri.UserInfo.Length != 0)
            throw new ArgumentException("Use an absolute URI without embedded credentials.");
        if (bearer == null) return;
        if (string.IsNullOrWhiteSpace(bearer) || bearer.Any(c => c < 33 || c > 126))
            throw new ArgumentException("Invalid bearer token.");
        if (uri.Scheme is "http" or "ws" && !uri.IsLoopback)
            throw new InvalidOperationException("Remote bearer credentials require HTTPS or WSS.");
    }
}

public sealed class NetworkHttp : IDisposable
{
    private readonly HttpClient _http;
    public NetworkHttp(string? bearerToken = null, TimeSpan? timeout = null, int maxResponseBytes = 1048576)
    {
        _http = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false, UseCookies = false }) { Timeout = timeout ?? TimeSpan.FromSeconds(10), MaxResponseContentBufferSize = maxResponseBytes };
        if (bearerToken != null) _http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);
    }

    public Task<T> GetAsync<T>(string url, CancellationToken token = default) =>
        Request<T>(new HttpRequestMessage(HttpMethod.Get, url), token);

    public Task<T> PostAsync<T>(string url, object data, CancellationToken token = default) =>
        Request<T>(new HttpRequestMessage(HttpMethod.Post, url) { Content = JsonContent.Create(data) }, token);

    private async Task<T> Request<T>(HttpRequestMessage request, CancellationToken token)
    {
        using (request)
        {
            TransportPolicy.Check(request.RequestUri!, _http.DefaultRequestHeaders.Authorization?.Parameter);
            using var response = await _http.SendAsync(request, token).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            return await response.Content.ReadFromJsonAsync<T>(token).ConfigureAwait(false)
                ?? throw new JsonException("Expected a JSON response.");
        }
    }

    public void Dispose() => _http.Dispose();
}
