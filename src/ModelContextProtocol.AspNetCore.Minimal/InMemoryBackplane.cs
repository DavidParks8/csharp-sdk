using System.Collections.Concurrent;

namespace ModelContextProtocol.AspNetCore.Minimal;

internal sealed class InMemoryBackplane : IBackplane
{
    private sealed class SessionQueue
    {
        public ConcurrentQueue<byte[]> Queue { get; } = new();
        public SemaphoreSlim Signal { get; } = new(0);
        public int LockOwner; // 0 = none, otherwise thread-safe token
        public DateTimeOffset LockExpiry;
    }

    private readonly ConcurrentDictionary<string, SessionQueue> _sessions = new(StringComparer.Ordinal);

    private SessionQueue Get(string sid) => _sessions.GetOrAdd(sid, _ => new SessionQueue());

    public Task EnqueueInboundAsync(string sessionId, byte[] message, CancellationToken ct)
    {
        var q = Get(sessionId);
        q.Queue.Enqueue(message);
        q.Signal.Release();
        return Task.CompletedTask;
    }

    public async IAsyncEnumerable<ReadOnlyMemory<byte>> ReadInboundAsync(string sessionId, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        var q = Get(sessionId);
        while (!ct.IsCancellationRequested)
        {
            if (q.Queue.TryDequeue(out var item))
            {
                yield return item;
                continue;
            }
            await q.Signal.WaitAsync(TimeSpan.FromSeconds(5), ct);
        }
    }

    public Task<bool> TryAcquireLockAsync(string sessionId, TimeSpan ttl, CancellationToken ct)
    {
        var q = Get(sessionId);
        var now = DateTimeOffset.UtcNow;
        var token = Environment.CurrentManagedThreadId; // simple owner id
        if (q.LockOwner == 0 || q.LockExpiry <= now)
        {
            q.LockOwner = token;
            q.LockExpiry = now.Add(ttl);
            return Task.FromResult(true);
        }
        return Task.FromResult(false);
    }

    public Task<bool> RenewLockAsync(string sessionId, TimeSpan ttl, CancellationToken ct)
    {
        var q = Get(sessionId);
        if (q.LockOwner != 0)
        {
            q.LockExpiry = DateTimeOffset.UtcNow.Add(ttl);
            return Task.FromResult(true);
        }
        return Task.FromResult(false);
    }

    public Task ReleaseLockAsync(string sessionId, CancellationToken ct)
    {
        var q = Get(sessionId);
        q.LockOwner = 0;
        return Task.CompletedTask;
    }
}
