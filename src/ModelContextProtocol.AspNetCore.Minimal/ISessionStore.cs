using System.Text.Json;
using Microsoft.Extensions.Caching.Distributed;

namespace ModelContextProtocol.AspNetCore.Minimal;

internal interface ISessionStore
{
    Task<(bool Created, SessionMeta Meta)> GetOrCreateAsync(
        string sessionId,
        Func<SessionMeta> factory,
        CancellationToken ct
    );
    Task<SessionMeta?> TryGetAsync(string sessionId, CancellationToken ct);
    Task SetAsync(string sessionId, SessionMeta meta, CancellationToken ct);
    Task DeleteAsync(string sessionId, CancellationToken ct);
}

internal sealed class DistributedSessionStore(IDistributedCache cache) : ISessionStore
{
    private static readonly JsonSerializerOptions s_json = MinimalJsonContext.Default.Options;
    private static readonly DistributedCacheEntryOptions s_ttl = new()
    {
        SlidingExpiration = TimeSpan.FromHours(1),
    };

    private static string Key(string id) => $"mcp:minimal:meta:{id}";

    public async Task<(bool Created, SessionMeta Meta)> GetOrCreateAsync(
        string sessionId,
        Func<SessionMeta> factory,
        CancellationToken ct
    )
    {
        var existing = await TryGetAsync(sessionId, ct);
        if (existing is { } meta)
            return (false, meta);
        var created = factory();
        await SetAsync(sessionId, created, ct);
        return (true, created);
    }

    public async Task<SessionMeta?> TryGetAsync(string sessionId, CancellationToken ct)
    {
        var key = Key(sessionId);
        var bytes = await cache.GetAsync(key, ct);
        if (bytes is null)
            return null;
        // Refresh sliding TTL on activity
        try
        {
            await cache.RefreshAsync(key, ct);
        }
        catch { }
        return JsonSerializer.Deserialize(bytes, MinimalJsonContext.Default.SessionMeta);
    }

    public Task SetAsync(string sessionId, SessionMeta meta, CancellationToken ct)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(meta, MinimalJsonContext.Default.SessionMeta);
        return cache.SetAsync(Key(sessionId), bytes, s_ttl, ct);
    }

    public Task DeleteAsync(string sessionId, CancellationToken ct) =>
        cache.RemoveAsync(Key(sessionId), ct);
}

internal sealed record SessionMeta(string ProtocolVersion, string IdentityHash, bool Closed);
