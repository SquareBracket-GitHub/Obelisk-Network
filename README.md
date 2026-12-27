# Obelisk Network

**1.0.0-alpha.1** · Official opt-in networking plugin for Obelisk Engine · .NET 10

Use HTTP for requests with a single response, such as fetching a leaderboard. Use WebSockets for ongoing exchanges, such as chat or lobby updates. The client library runs inside a game. A separate server library runs Kestrel without a game window or GPU.

The plugin manifest targets the engine contract `>=1.0.0, <1.1.0`. The tested engine checkout is `1.0.0-beta`.

## Run a local chat

Install the .NET 10 SDK. Place the [Obelisk Engine checkout](https://github.com/SquareBracket-GitHub/Obelisk-Engine/tree/feature/v1.0.0) beside this repository in a directory named `Obelisk-Engine`. Alternatively, set the `ObeliskSource` environment variable to its absolute path. Without a source checkout, restore requires a package feed containing `Obelisk.Plugin 1.0.0-beta`.

Run these commands from the repository root in the first terminal.

```sh
dotnet build
dotnet test --no-build
dotnet run --project samples -- server
```

Open two more terminals in the same directory and run the following in each.

```sh
dotnet run --project samples -- ws://127.0.0.1:8080/ws
```

Type a message in one terminal. Both clients should receive it with the sender's connection ID. Enter `/ping` to measure round-trip time. Stop and restart the server with Ctrl+C and the original server command to see the clients reconnect. The sample uses anonymous plaintext traffic on loopback. Use synthetic test data.

## How messages reach the game

```mermaid
sequenceDiagram
    participant Game
    participant Client as NetworkClient
    participant Server as NetworkServer
    participant Host as Server game loop
    Game->>Client: SendAsync("chat", text)
    Client->>Server: WebSocket JSON message
    Server->>Server: Check limits and queue event
    Host->>Server: PollEvents()
    Server-->>Host: Typed callback with connection ID
    Host->>Host: Validate action and permissions
    Host->>Server: BroadcastAsync("chat", approvedText)
    Server->>Client: WebSocket JSON message
    Game->>Client: PollEvents() during Update
    Client-->>Game: Typed callback
```

1. Register HTTP routes with `Get` and `Post` before calling `StartAsync`. A WebSocket client connects to `/ws`. Each accepted connection receives a new server-side ID.
2. A call to `SendAsync("chat", "Hello")` serializes the message as `{"type":"chat","data":"Hello"}`. Sends are serialized per connection. The receiver assembles text fragments, applies size and rate limits, parses JSON and queues a callback.
3. `PollEvents()` runs queued callbacks on its caller's thread. Register `On<T>` for typed payloads or use `OnMessage` for the raw JSON envelope. Both callbacks can run for the same message. Handle a given game action in one place.
4. The host chooses when to reply to a connection with `SendAsync`, notify all clients with `BroadcastAsync`, or close a session with `DisconnectAsync`. The sample explicitly broadcasts chat messages.
5. `PingAsync` measures application round-trip time using a matching request and reply. Message types starting with `$` are reserved. Optional reconnect starts after a successful connection drops. Retries use a growing delay with jitter. Restore session state and rejoin rooms after reconnecting.

HTTP uses a separate request path. `NetworkHttp.GetAsync<T>` and `PostAsync<T>` deserialize successful JSON responses. Kestrel route handlers run on request threads. Queue any game-state changes for the game thread.

## Integrate with Obelisk

Reference [the client project](src/Obelisk.Plugins.Network.csproj) from the game. Reference [the server project](server/Obelisk.Plugins.Network.Server.csproj) from a host with the ASP.NET Core 10 runtime.

```csharp
using Obelisk.Plugins.Network;

// Keep the client alive for the game session.
await using var client = new NetworkClient(new() { AutoReconnect = true });
client.On<string>("chat", (_, text) => Console.WriteLine(text));
await client.ConnectAsync("ws://127.0.0.1:8080/ws");
await client.SendAsync("chat", "Hello");

// Call this from each game update.
client.PollEvents();
```

For a manually created client, dispose it at shutdown. When registering a `NetworkPlugin` instance through `PluginHost.Add`, its `Client` module polls automatically before the game's update. A standalone server loop should poll its own queue and observe `NetworkServer.Stopping` for shutdown. See the [complete chat sample](samples/Program.cs).

## Limits and failure handling

| Default | Scope |
| --- | --- |
| 64 clients | Concurrent WebSocket sessions |
| 64 KiB | WebSocket message or HTTP request body |
| 120 per second | HTTP requests per remote IP, WebSocket messages per connection |
| 10 seconds | Connection and send timeout |
| 2 minutes | Inbound WebSocket inactivity |
| 256 callbacks | Event queue capacity per endpoint |
| 32 callbacks | Maximum dispatched per poll |

Configure these values through `NetworkOptions`. A full queue makes receivers wait. Error notifications are best effort. Keep callbacks short, monitor disconnects and avoid blocking the update thread on network I/O. A malformed envelope or an exceeded receive limit can end a connection. Payload conversion errors are reported through `OnError`.

## Deploying a remote service

- Remote listeners require a TLS certificate and a bearer validator by default. Set `NetworkServer.Certificate` and `Authenticate` before starting the host. Keep private keys and credential material in the deployment environment. The anonymous LAN test override is for isolated testing only.
- Use HTTPS and WSS for remote traffic. The client rejects remote bearer credentials over plaintext. Keep a separate `NetworkHttp` instance for each trusted service and build URLs from trusted configuration. Its token accompanies every request made through that instance. Automatic HTTP redirects and cookies are disabled.
- WebSocket requests carrying an Origin header must match an entry in `AllowedOrigins` including scheme, host and port. Native clients can omit Origin. Validate credentials independently.
- The bearer validator runs on each HTTP request and at the initial WebSocket handshake. The application owns identity mapping, session expiry, revocation and authorization for individual actions. Treat connection IDs as temporary routing identifiers. Validate payloads and permissions before changing game state.
- Keep credentials out of URLs, logs, examples and issue reports. Redact payloads before sharing diagnostics.

Integration tests use ephemeral loopback ports. See [network tests](tests/NetworkTests.cs) and [transport policy tests](tests/TransportTests.cs).
