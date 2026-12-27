using System.Net;
using System.Net.WebSockets;
using System.Text;
using Obelisk.Plugin;
using Obelisk.Plugins.Network;
using Xunit;

public class NetworkTests
{
    private static string Ws(NetworkServer server) => server.Url!.Replace("http", "ws") + "/ws";
    private static async Task Until(Func<bool> done)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(6));
        while (!done()) await Task.Delay(10, timeout.Token);
    }

    [Fact]
    public void EngineLoadsManifest()
    {
        using var host = new PluginHost(AppContext.BaseDirectory);
        host.Load(AppContext.BaseDirectory);
        Assert.Equal("network", Assert.Single(host.Plugins).Name);
    }

    public record Score(int Points);

    [Fact]
    public async Task HttpAndWsAuthenticate()
    {
        await using var server = new NetworkServer { Authenticate = token => token == "test" };
        server.Get("/score", () => new Score(42));
        server.Post("/score", (Score score) => score);
        await server.StartAsync(0);
        using var http = new NetworkHttp("test");
        using var anonymous = new NetworkHttp();
        var url = server.Url + "/score";
        Assert.Equal(42, (await http.GetAsync<Score>(url)).Points);
        Assert.Equal(9, (await http.PostAsync<Score>(url, new Score(9))).Points);
        var error = await Assert.ThrowsAsync<HttpRequestException>(() => anonymous.GetAsync<Score>(url));
        Assert.Equal(HttpStatusCode.Unauthorized, error.StatusCode);
        await using var client = new NetworkClient();
        await Assert.ThrowsAsync<WebSocketException>(() => client.ConnectAsync(Ws(server)));
        await client.ConnectAsync(Ws(server), "test");
        Assert.True(await client.PingAsync() > TimeSpan.Zero);
    }

    [Fact]
    public async Task OrderedTypedMessagesBroadcastAndDisconnect()
    {
        await using var server = new NetworkServer(new() { EventsPerUpdate = 1, MaxClients = 2 });
        await server.StartAsync(0);
        await using var first = new NetworkClient();
        await using var second = new NetworkClient();
        await using var extra = new NetworkClient();
        var received = new List<int>();
        Guid sender = default;
        server.On<Score>("score", (id, score) => { sender = id; received.Add(score.Points); });
        await first.ConnectAsync(Ws(server));
        await second.ConnectAsync(Ws(server));
        await Assert.ThrowsAsync<WebSocketException>(() => extra.ConnectAsync(Ws(server)));
        await first.SendAsync("score", new Score(1));
        await first.SendAsync("score", new Score(2));
        await first.PingAsync();
        Assert.Empty(received);
        await Until(() => { Assert.InRange(server.PollEvents(), 0, 1); return received.Count == 2; });
        Assert.Equal(new[] { 1, 2 }, received);
        var a = new List<string>();
        var b = new List<string>();
        first.On<string>("chat", (_, text) => a.Add(text));
        second.On<string>("chat", (_, text) => b.Add(text));
        await server.SendAsync(sender, "chat", "개인");
        await server.BroadcastAsync("chat", "전체");
        await Until(() => { first.PollEvents(); second.PollEvents(); return a.Count == 2 && b.Count == 1; });
        Assert.Equal(new[] { "개인", "전체" }, a);
        Assert.Equal("전체", Assert.Single(b));
        await server.DisconnectAsync(sender);
        await Until(() => !first.IsConnected && server.Clients.Count == 1);
    }

    [Fact]
    public async Task AutoReconnectAndStop()
    {
        await using var server = new NetworkServer();
        await server.StartAsync(0);
        await using var client = new NetworkClient(new() { AutoReconnect = true, RetryDelay = TimeSpan.FromMilliseconds(50) });
        await client.ConnectAsync(Ws(server));
        await client.PingAsync();
        var old = server.Clients.Single();
        await server.DisconnectAsync(old);
        await Until(() => server.Clients.Any(id => id != old));
        await client.PingAsync();
        await client.DisconnectAsync();
        await Until(() => server.Clients.Count == 0);
        await server.StopAsync();
        await server.StartAsync(0);
        await client.ConnectAsync(Ws(server));
        await server.StopAsync();
        await Until(() => !client.IsConnected);
    }

    [Theory]
    [InlineData("invalid")]
    [InlineData("oversize")]
    [InlineData("idle")]
    [InlineData("rate")]
    public async Task LimitsCloseOnlyOffendingConnection(string mode)
    {
        await using var server = new NetworkServer(new()
        {
            IdleTimeout = mode == "idle" ? TimeSpan.FromMilliseconds(200) : TimeSpan.FromSeconds(20),
            MaxBytes = 128, MaxPerSecond = 2
        });
        await server.StartAsync(0);
        using var raw = new ClientWebSocket();
        await raw.ConnectAsync(new Uri(Ws(server)), default);
        await Until(() => server.Clients.Count == 1);
        var body = mode switch
        {
            "oversize" => new string('a', 200),
            "invalid" => "{",
            _ => """{"type":"event","data":1}"""
        };
        for (var i = 0; i < (mode == "rate" ? 3 : 1) && mode != "idle"; i++)
            await raw.SendAsync(Encoding.UTF8.GetBytes(body), WebSocketMessageType.Text, true, default);
        await Until(() => server.Clients.Count == 0);
        await using var client = new NetworkClient();
        await client.ConnectAsync(Ws(server));
        await client.PingAsync();
    }

    [Fact]
    public async Task ExplicitDisconnectAndFullQueueShutdown()
    {
        await using var server = new NetworkServer(new() { QueueCapacity = 1 });
        await server.StartAsync(0);
        await using var client = new NetworkClient();
        var disconnected = 0;
        client.OnDisconnected += _ => disconnected++;
        await client.ConnectAsync(Ws(server));
        await client.PingAsync();
        await client.SendAsync("blocked", 42);
        await client.DisconnectAsync().WaitAsync(TimeSpan.FromSeconds(3));
        client.PollEvents();
        Assert.Equal(1, disconnected);
        await server.StopAsync().WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task HttpRateLimit()
    {
        await using var server = new NetworkServer(new() { MaxPerSecond = 1 });
        server.Get("/test", () => new Score(1));
        await server.StartAsync(0);
        using var http = new NetworkHttp();
        await http.GetAsync<Score>(server.Url + "/test");
        var error = await Assert.ThrowsAsync<HttpRequestException>(() => http.GetAsync<Score>(server.Url + "/test"));
        Assert.Equal(HttpStatusCode.TooManyRequests, error.StatusCode);
    }
}
