using System;
using System.Threading;
using System.Threading.Tasks;

namespace ModelContextProtocol.AspNetCore.Minimal;

// Message as received anywhere (unsequenced, opaque payload).
public readonly record struct ForwardedMessage(string SessionId, ReadOnlyMemory<byte> Payload);

// Entry point called by any replica that receives a session-scoped message.
// Fixed semantics: best-effort; if no listener or listener is busy on the owner, drop silently.
public interface ISessionMessageForwarder
{
    Task ForwardAsync(ForwardedMessage message, CancellationToken ct = default);
}

// Used in session owner replica
public interface ISessionMessageReceiver
{
    Task<ForwardedMessage> WaitForMessage(string sessionId, CancellationToken ct = default);
}

// Used in all replicas
public interface ISessionStore
{
    Task<SessionMetadata> GetOrCreate(
        string sessionId,
        Func<SessionMetadata> factory,
        CancellationToken ct
    );

    Task<SessionMetadata?> TryGetAsync(string sessionId, CancellationToken ct);
}

public record SessionMetadata(
    string Id /*, ... add other metadata fields as needed */
);
