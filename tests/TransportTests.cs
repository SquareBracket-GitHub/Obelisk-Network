using System.Net;
using System.Net.WebSockets;
using Obelisk.Plugins.Network;
using Xunit;

public class TransportTests
{
    [Fact]
    public async Task RemoteListenersRequireAuthenticationAndTls()
    {
        await using var anonymous = new NetworkServer { Address = IPAddress.Any };
        await Assert.ThrowsAsync<InvalidOperationException>(() => anonymous.StartAsync(0));
        await using var cleartext = new NetworkServer
        {
            Address = IPAddress.IPv6Any,
            Authenticate = token => token == "test",
            AllowAnonymousLanTesting = true
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() => cleartext.StartAsync(0));
    }

    [Fact]
    public async Task TokensRequireSecureRemoteTransport()
    {
        using var http = new NetworkHttp("test");
        await Assert.ThrowsAsync<InvalidOperationException>(() => http.GetAsync<int>("http://example.invalid/"));
        await using var client = new NetworkClient();
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.ConnectAsync("ws://example.invalid/ws", "test"));
    }

    [Fact]
    public async Task MissingCredentialsNeverReachValidator()
    {
        var calls = 0;
        await using var server = new NetworkServer { Authenticate = _ => { calls++; return true; } };
        server.Get("/ready", () => true);
        await server.StartAsync(0);
        using var http = new NetworkHttp();
        var error = await Assert.ThrowsAsync<HttpRequestException>(() => http.GetAsync<bool>(server.Url + "/ready"));
        Assert.Equal(HttpStatusCode.Unauthorized, error.StatusCode);
        Assert.Equal(0, calls);
    }

    [Fact]
    public async Task BrowserOriginMustMatchConfiguredOrigin()
    {
        await using var server = new NetworkServer { AllowedOrigins = ["https://game.example"] };
        await server.StartAsync(0);
        var endpoint = new Uri(server.Url!.Replace("http", "ws") + "/ws");
        using var denied = new ClientWebSocket();
        denied.Options.SetRequestHeader("Origin", "https://other.example");
        await Assert.ThrowsAsync<WebSocketException>(() => denied.ConnectAsync(endpoint, default));
        using var accepted = new ClientWebSocket();
        accepted.Options.SetRequestHeader("Origin", "https://game.example");
        await accepted.ConnectAsync(endpoint, default);
        Assert.Equal(WebSocketState.Open, accepted.State);
    }
}
