using Azure.Messaging.EventHubs.Consumer;
using Microsoft.AspNetCore.SignalR;
using System.Text.Json;

namespace StockApi.BackgroundServieces
{
    public class FabricConsumer(
    IConfiguration config,
    IHubContext<StockHub> hub,
    StockEventCache cache,
    ILogger<FabricConsumer> log) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken ct)
        {
            var consumerGroup = config["Fabric:ConsumerGroup"];
            var connectionString = config["Fabric:ConnectionString"];
            var startFromEarliest = config.GetValue<bool>("Fabric:StartFromEarliest");

            if (string.IsNullOrWhiteSpace(consumerGroup) || string.IsNullOrWhiteSpace(connectionString))
            {
                cache.LastError = "Missing Fabric:ConsumerGroup or Fabric:ConnectionString configuration.";
                log.LogError("{Error}", cache.LastError);
                return;
            }

            while (!ct.IsCancellationRequested)
            {
                try
                {
                    log.LogInformation(
                        "Connecting to Fabric Event Hub (ConsumerGroup={ConsumerGroup}, StartFromEarliest={StartFromEarliest})...",
                        consumerGroup,
                        startFromEarliest);

                    // The connection string already includes the event hub name (EntityPath)
                    await using var consumer = new EventHubConsumerClient(consumerGroup, connectionString);

                    await foreach (var e in consumer.ReadEventsAsync(
                        startReadingAtEarliestEvent: startFromEarliest,
                        cancellationToken: ct))
                    {
                        try
                        {
                            var data = JsonSerializer.Deserialize<JsonElement>(e.Data.EventBody.ToString());
                            cache.Add(data);
                            await hub.Clients.All.SendAsync("stockUpdate", data, ct);
                            log.LogInformation("Broadcasted stockUpdate event (buffered={Count})", cache.Count);
                        }
                        catch (JsonException ex)
                        {
                            log.LogWarning(ex, "Skipped a non-JSON event");
                        }
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    cache.LastError = ex.Message;
                    log.LogError(ex, "FabricConsumer error; retrying in 5 seconds...");
                    try
                    {
                        await Task.Delay(TimeSpan.FromSeconds(5), ct);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }
        }
    }
}
