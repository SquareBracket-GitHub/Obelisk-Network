using System.Diagnostics;
using System.Net.WebSockets;
using System.Text.Json;

namespace Obelisk.Plugins.Network;

internal sealed class Peer(WebSocket socket, NetworkOptions options, NetworkEndpoint endpoint)
{
    private readonly SemaphoreSlim _send = new(1);
    private readonly SemaphoreSlim _ping = new(1);
    private volatile TaskCompletionSource<Guid>? _pong;
    public Guid Id { get; } = Guid.NewGuid();
    public bool Open => socket.State == WebSocketState.Open;
    public void Abort() => socket.Abort();

    public Task SendAsync(string type, object? data, CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(type);
        if (type.StartsWith('$')) throw new ArgumentException("Reserved message type.", nameof(type));
        return WriteAsync(type, data, token);
    }

    private async Task WriteAsync(string type, object? data, CancellationToken token)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(new { type, data }, JsonSerializerOptions.Web);
        if (bytes.Length > options.MaxBytes) throw new InvalidDataException("Message too large.");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(options.Timeout);
        await _send.WaitAsync(timeout.Token).ConfigureAwait(false);
        try { await socket.SendAsync(bytes.AsMemory(), WebSocketMessageType.Text, true, timeout.Token).ConfigureAwait(false); }
        finally { _send.Release(); }
    }

    private Guid _nonce;
    public async Task<TimeSpan> PingAsync(CancellationToken token)
    {
        await _ping.WaitAsync(token).ConfigureAwait(false);
        try
        {
            _nonce = Guid.NewGuid();
            var reply = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pong = reply;
            var start = Stopwatch.GetTimestamp();
            await WriteAsync("$ping", _nonce, token).ConfigureAwait(false);
            await reply.Task.WaitAsync(options.Timeout, token).ConfigureAwait(false);
            return Stopwatch.GetElapsedTime(start);
        }
        finally
        {
            _pong = null;
            _ping.Release();
        }
    }

    public async Task ReceiveAsync(CancellationToken token)
    {
        var buffer = new byte[options.MaxBytes];
        var window = Stopwatch.GetTimestamp();
        var count = 0;
        using var idle = CancellationTokenSource.CreateLinkedTokenSource(token);
        while (Open)
        {
            idle.CancelAfter(options.IdleTimeout);
            var length = 0;
            ValueWebSocketReceiveResult part;
            do
            {
                if (length == buffer.Length) throw new InvalidDataException("Message too large.");
                part = await socket.ReceiveAsync(buffer.AsMemory(length), idle.Token).ConfigureAwait(false);
                if (part.MessageType == WebSocketMessageType.Close) return;
                if (part.MessageType != WebSocketMessageType.Text) throw new InvalidDataException("Expected text.");
                length += part.Count;
            } while (!part.EndOfMessage);

            if (Stopwatch.GetElapsedTime(window) >= TimeSpan.FromSeconds(1))
            {
                count = 0;
                window = Stopwatch.GetTimestamp();
            }
            if (++count > options.MaxPerSecond) throw new InvalidDataException("Message rate exceeded.");
            var message = JsonSerializer.Deserialize<NetworkMessage>(buffer.AsSpan(0, length), JsonSerializerOptions.Web);
            if (message == null || string.IsNullOrWhiteSpace(message.Type) || message.Data.ValueKind == JsonValueKind.Undefined)
                throw new JsonException("Expected type and data.");
            if (message.Type == "$ping")
                await WriteAsync("$pong", message.Data.GetGuid(), idle.Token).ConfigureAwait(false);
            else if (message.Type == "$pong")
            {
                var pending = _pong;
                if (pending != null && message.Data.GetGuid() == _nonce) pending.TrySetResult(_nonce);
            }
            else if (!message.Type.StartsWith('$'))
                await endpoint.Dispatch(Id, message, idle.Token).ConfigureAwait(false);
        }
    }
}
