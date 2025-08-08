using System.Threading.Channels;
using Microsoft.AspNetCore.Http;
using Orleans;

namespace ModelContextProtocol.AspNetCore.Orleans;

public interface ISessionGrain : IGrainWithStringKey
{
    Task<InitializeResultDto> Initialize(InitializeArgs args);
    Task<PostDispatchResultDto> HandlePost(PostArgs args);
    Task<OpenGetStreamResultDto> OpenGetStream(OpenGetArgs args);
    Task SubscribeGet(IGetObserver observer);
    Task UnsubscribeGet(IGetObserver observer);

    // Subscribe/unsubscribe a per-request POST observer to receive the response for a specific JSON-RPC id
    Task SubscribePost(string requestId, IPostObserver observer);
    Task UnsubscribePost(string requestId);
    Task Delete(DeleteArgs args);
}

public interface IGetObserver : IGrainObserver
{
    void OnData(byte[] data);
}

public interface IPostObserver : IGrainObserver
{
    void OnData(byte[] data);
    void OnCompleted();
}

public readonly record struct InitializeArgs(
    string? ProtocolVersion,
    string IdentityHash,
    bool IsAuthenticated
);

public readonly record struct InitializeResultDto(
    string NegotiatedProtocolVersion,
    string SessionId
);

public enum PostDispatchKind
{
    Accepted,
    ImmediateJson,
    Stream,
}

public readonly record struct PostArgs(
    string ProtocolVersion,
    string IdentityHash,
    byte[] MessageUtf8,
    bool WantsSse
);

public readonly record struct PostDispatchResultDto(
    PostDispatchKind Kind,
    byte[]? Payload,
    Guid? StreamId
)
{
    public static PostDispatchResultDto Accepted() => new(PostDispatchKind.Accepted, null, null);

    public static PostDispatchResultDto ImmediateJson(byte[] payload) =>
        new(PostDispatchKind.ImmediateJson, payload, null);

    public static PostDispatchResultDto Stream(Guid streamId) =>
        new(PostDispatchKind.Stream, null, streamId);
}

public readonly record struct OpenGetArgs(
    string ProtocolVersion,
    string IdentityHash,
    long? LastEventId
);

public readonly record struct OpenGetStreamResultDto(bool Truncated, IReadOnlyList<byte[]> Replay);

public readonly record struct DeleteArgs(string ProtocolVersion, string IdentityHash);
