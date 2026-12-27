# Obelisk Network 1.0.0-alpha.1

Official opt-in plugin for the Obelisk 1.0 contract (>=1.0.0, <1.1.0). Tested with the engine 1.0.0-beta checkout. Use .NET 10 and keep Obelisk-Engine on feature/v1.0.0 beside Obelisk-Network, or set ObeliskSource to its absolute directory. The fallback package reference requires a feed containing the beta.

## Features

- NetworkHttp supports typed JSON GET and POST over HTTP and HTTPS with bearer tokens, timeouts, cancellation and bounded responses.
- NetworkClient supports WebSocket and WSS, typed handlers, connection events, application ping and optional reconnect after a successful connection. Each reconnect is a new session. The game must rejoin rooms or resynchronize state.
- NetworkServer is a separate Kestrel library for hosts with the ASP.NET Core 10 runtime. Register Get and Post routes before StartAsync. WebSockets use /ws. Clients lists connection IDs. SendAsync, BroadcastAsync and DisconnectAsync target active connections.
- NetworkOptions defaults to 64 clients, 64 KiB messages, 120 HTTP requests per IP or WebSocket messages per connection per second, 10-second connection and send timeouts and 2 minutes of incoming message inactivity. A connected game can periodically call PingAsync to keep idle sessions active.
- PollEvents delivers up to 32 callbacks per update from a bounded 256-event queue. WebSocket receivers wait for space. Error notifications are best effort. HTTP route delegates run on request threads. Queue game state changes onto the game thread.
- Set NetworkServer.Certificate for TLS and Authenticate to validate bearer credentials. Both are optional. The default listener is loopback. Validate gameplay permissions in the application.

## Use

Reference src/Obelisk.Plugins.Network.csproj from a game and server/Obelisk.Plugins.Network.Server.csproj from a host. The server also works without a graphics window. A manually created client needs PollEvents during Update and DisposeAsync at shutdown. NetworkPlugin.Client receives automatic polling when that plugin instance is registered through PluginHost.Add.

```csharp
await using var client = new NetworkClient(new() { AutoReconnect = true });
client.On<string>("chat", (_, text) => Console.WriteLine(text));
await client.ConnectAsync("ws://127.0.0.1:8080/ws");
await client.SendAsync("chat", "Hello");
```

Keep the client alive across updates. Each text message has the form `{"type":"chat","data":"Hello"}`. Names beginning with $ are reserved. Ping uses $ping and $pong with the same GUID in data.

## Verification

Run dotnet test from this directory. The tests use ephemeral loopback ports.

Run these commands in separate terminals for local chat.

```sh
dotnet run --project samples -- server
dotnet run --project samples -- ws://127.0.0.1:8080/ws
```

For trusted LAN testing only, use `dotnet run --project samples -- server 192.168.0.10 --anonymous-lan` with the actual interface address. Use that IP in the client URL. The chat demo uses anonymous plaintext connections. Send /ping to measure round-trip time. Stop with Ctrl+C.

## Security defaults in 1.0.0-alpha.1

Remote listeners require a certificate and a bearer validator. Only the explicit AllowAnonymousLanTesting setting permits an anonymous remote listener. Use it exclusively on a trusted test network. Configure HTTP and WebSocket clients with HTTPS and WSS for remote credentials. Use one NetworkHttp per trusted service, since its bearer token is sent to each requested destination. Automatic HTTP redirects and cookies are disabled.

When a WebSocket request carries an Origin header, the server requires an exact entry in AllowedOrigins (scheme, host and port). Native clients can omit Origin. Authentication checks the initial request. The application must enforce authorization, revoke active sessions when needed and validate message contents. Retry delays increase with consecutive connection failures and include jitter.

The sample observes NetworkServer.Stopping so the hosting process can shut down on SIGTERM.
