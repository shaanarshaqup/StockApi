using StockApi;
using StockApi.BackgroundServieces;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();
builder.Services.AddSingleton<StockEventCache>();
builder.Services.AddHostedService<FabricConsumer>();
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .SetIsOriginAllowed(origin =>
        Uri.TryCreate(origin, UriKind.Absolute, out var uri) &&
        (uri.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
         uri.Host.Equals("127.0.0.1") ||
         uri.Host.EndsWith(".sharepoint.com", StringComparison.OrdinalIgnoreCase)))
    .AllowAnyHeader()
    .AllowAnyMethod()
    .AllowCredentials()));

var app = builder.Build();

// Required by Chromium Private Network Access when an HTTPS origin (e.g. SharePoint) calls http://localhost
app.Use(async (ctx, next) =>
{
    if (ctx.Request.Headers.ContainsKey("Access-Control-Request-Private-Network"))
    {
        ctx.Response.Headers["Access-Control-Allow-Private-Network"] = "true";
    }
    await next();
});

app.UseCors();
app.MapGet("/", (StockEventCache cache) => Results.Ok(new
{
    status = "running",
    bufferedEvents = cache.Count,
    lastEventAtUtc = cache.LastEventAtUtc,
    lastError = cache.LastError
}));
app.MapHub<StockHub>("/hubs/stocks");
app.Run("http://localhost:5000");