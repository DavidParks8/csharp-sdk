using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Caching.Memory;

namespace ModelContextProtocol.AspNetCore.Minimal;

public sealed class InMemorySessionMessenger(IMemoryCache cache)
    : ISessionMessageReceiver,
        ISessionMessageReceiver
{
    private readonly IMemoryCache _cache = cache;
    private static readonly MemoryCacheEntryOptions s_cacheOptions = new()
    {
        SlidingExpiration = TimeSpan.FromMinutes(30),
        Size = 1,
    };

    public async Task ForwardAsync(ForwardedMessage message, CancellationToken ct = default)
    {
        var channel = _cache.GetOrCreate(
            message.SessionId,
            static _ =>
            {
                _.SetOptions(s_cacheOptions);
                return Channel.CreateUnbounded<ForwardedMessage>();
            }
        );

        await channel.Writer.WriteAsync(message, ct);
    }

    public async Task<ForwardedMessage> WaitForMessage(
        string sessionId,
        CancellationToken ct = default
    )
    {
        var channel = _cache.GetOrCreate(
            sessionId,
            static _ =>
            {
                _.SetOptions(s_cacheOptions);
                return Channel.CreateUnbounded<ForwardedMessage>();
            }
        );

        return await channel.Reader.ReadAsync(ct);
    }
}
