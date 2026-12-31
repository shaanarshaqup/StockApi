using Microsoft.AspNetCore.SignalR;

namespace StockApi
{
    public class StockHub(StockEventCache cache, ILogger<StockHub> log) : Hub
    {
        public override async Task OnConnectedAsync()
        {
            log.LogInformation(
                "SignalR client connected: {ConnectionId} (Origin: {Origin})",
                Context.ConnectionId,
                Context.GetHttpContext()?.Request.Headers.Origin.ToString());

            var recent = cache.GetAll();
            if (recent.Length > 0)
            {
                await Clients.Caller.SendAsync("stockUpdate", recent);
            }

            await base.OnConnectedAsync();
        }

        public override Task OnDisconnectedAsync(Exception? exception)
        {
            log.LogInformation(exception, "SignalR client disconnected: {ConnectionId}", Context.ConnectionId);
            return base.OnDisconnectedAsync(exception);
        }
    }
}
