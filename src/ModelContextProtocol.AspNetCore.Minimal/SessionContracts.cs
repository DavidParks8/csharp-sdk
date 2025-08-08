namespace ModelContextProtocol.AspNetCore.Minimal;

internal readonly record struct InitializeArgs(
    string? ProtocolVersion,
    string IdentityHash,
    bool IsAuthenticated
);

internal readonly record struct PostArgs(
    string ProtocolVersion,
    string IdentityHash,
    byte[] MessageUtf8,
    bool WantsSse
);

internal readonly record struct DeleteArgs(string ProtocolVersion, string IdentityHash);

internal interface IBackplane
{
    Task EnqueueInboundAsync(string sessionId, byte[] message, CancellationToken ct);
    Task<bool> TryAcquireLockAsync(string sessionId, TimeSpan ttl, CancellationToken ct);
    Task<bool> RenewLockAsync(string sessionId, TimeSpan ttl, CancellationToken ct);
    Task ReleaseLockAsync(string sessionId, CancellationToken ct);
    IAsyncEnumerable<ReadOnlyMemory<byte>> ReadInboundAsync(string sessionId, CancellationToken ct);
}
