using System.Text.Json;
using Azure.Messaging.EventHubs.Consumer;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();
builder.Services.AddHostedService<FabricConsumer>();
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .WithOrigins("http://localhost:5173")
    .AllowAnyHeader().AllowAnyMethod().AllowCredentials()));

var app = builder.Build();
app.UseCors();
app.MapHub<StockHub>("/hubs/stocks");
app.Run("http://localhost:5000");

public class StockHub : Hub { }

public class FabricConsumer(
    IConfiguration config,
    IHubContext<StockHub> hub,
    ILogger<FabricConsumer> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // The connection string already includes the event hub name (EntityPath)
        await using var consumer = new EventHubConsumerClient(
            config["Fabric:ConsumerGroup"]!,
            config["Fabric:ConnectionString"]!);

        await foreach (var e in consumer.ReadEventsAsync(
            startReadingAtEarliestEvent: false, cancellationToken: ct))
        {
            try
            {
                var data = JsonSerializer.Deserialize<JsonElement>(
                    e.Data.EventBody.ToString());
                await hub.Clients.All.SendAsync("stockUpdate", data, ct);
            }
            catch (JsonException ex)
            {
                log.LogWarning(ex, "Skipped a non-JSON event");
            }
        }
    }
}