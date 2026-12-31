using System.Collections.Concurrent;
using System.Text.Json;

namespace StockApi
{
    public class StockEventCache
    {
        private readonly ConcurrentQueue<JsonElement> _events = new();
        private const int MaxEvents = 50;

        public int Count => _events.Count;
        public DateTimeOffset? LastEventAtUtc { get; private set; }
        public string? LastError { get; set; }

        public void Add(JsonElement item)
        {
            _events.Enqueue(item);
            while (_events.Count > MaxEvents && _events.TryDequeue(out _)) { }
            LastEventAtUtc = DateTimeOffset.UtcNow;
            LastError = null;
        }

        public JsonElement[] GetAll() => _events.Reverse().ToArray();
    }
}
