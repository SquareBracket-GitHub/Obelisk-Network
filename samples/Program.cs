using Obelisk.Plugins.Network;

using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    stop.Cancel();
};
if (args is ["server"] or ["server", _, "--anonymous-lan"])
{
    await using var server = new NetworkServer
    {
        AllowAnonymousLanTesting = args.Length == 3,
        Address = args.Length == 3 ? System.Net.IPAddress.Parse(args[1]) : System.Net.IPAddress.Loopback
    };
    server.Get("/health", () => new { ready = true });
    var messages = new Queue<string>();
    server.On<string>("chat", (id, text) =>
    {
        if (text.Length <= 1024 && !text.Any(char.IsControl))
            messages.Enqueue($"{id:N} {text}");
    });
    await server.StartAsync(8080);
    Console.WriteLine(server.Url);
    while (!stop.IsCancellationRequested && !server.Stopping.IsCancellationRequested)
    {
        server.PollEvents();
        while (messages.TryDequeue(out var message))
            await server.BroadcastAsync("chat", message);
        await Task.Delay(16);
    }
}
else
{
    await using var client = new NetworkClient(new() { AutoReconnect = true });
    client.On<string>("chat", (_, text) => Console.WriteLine(text));
    client.OnConnected += _ => Console.WriteLine("Connected. Enter text or /ping.");
    client.OnDisconnected += _ => Console.WriteLine("Disconnected.");
    await client.ConnectAsync(args.FirstOrDefault() ?? "ws://localhost:8080/ws");
    var input = Task.Run(Console.ReadLine);
    while (!stop.IsCancellationRequested)
    {
        client.PollEvents();
        if (input.IsCompleted && client.IsConnected)
        {
            var line = await input;
            if (line == null) break;
            if (line == "/ping") Console.WriteLine(await client.PingAsync());
            else await client.SendAsync("chat", line);
            input = Task.Run(Console.ReadLine);
        }
        await Task.Delay(16);
    }
}
