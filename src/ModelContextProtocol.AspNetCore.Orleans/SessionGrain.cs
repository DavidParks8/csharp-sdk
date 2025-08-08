using System.Buffers;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Orleans;
using Orleans.Runtime;

namespace ModelContextProtocol.AspNetCore.Orleans;

public class SessionGrain(
    ILogger<SessionGrain> logger,
    TimeProvider timeProvider,
    IServiceProvider services
) : Grain, ISessionGrain
{
    private readonly ILogger _logger = logger;
    private readonly TimeProvider _time = timeProvider;

    private const int ReplayCapacity = 2048;

    private bool _initialized;
    private bool _closed;
    private string _identityHash = string.Empty;
    private string _protocolVersion = string.Empty;

    private long _nextEventId = 1;
    private readonly List<(long Id, byte[] Buf)> _replay = new(ReplayCapacity);

    private IMcpServer? _server;
    private OrleansServerTransport? _transport;

    private readonly HashSet<IGetObserver> _getObservers = [];
    private int _getObserverIndex; // round-robin for unsolicited messages

    // Outbound POST-per-request observers by request id
    private readonly Dictionary<string, IPostObserver> _postObservers = new(StringComparer.Ordinal);

    // Inbound channel to server
    private readonly Channel<JsonRpcMessage> _inbound = Channel.CreateUnbounded<JsonRpcMessage>(
        new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = true,
        }
    );

    public override Task OnActivateAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public Task<InitializeResultDto> Initialize(InitializeArgs args)
    {
        if (!args.IsAuthenticated)
        {
            throw new InvalidOperationException("Authentication required");
        }
        if (_initialized)
        {
            // idempotent
            return Task.FromResult(
                new InitializeResultDto(_protocolVersion, this.GetPrimaryKeyString())
            );
        }

        _identityHash = args.IdentityHash;
        _protocolVersion = string.IsNullOrEmpty(args.ProtocolVersion)
            ? "2025-03-26"
            : args.ProtocolVersion!;
        _initialized = true;
        return Task.FromResult(
            new InitializeResultDto(_protocolVersion, this.GetPrimaryKeyString())
        );
    }

    public async Task<PostDispatchResultDto> HandlePost(PostArgs args)
    {
        EnsureNotClosed();
        EnsureInitialized();
        Validate(args.ProtocolVersion, args.IdentityHash);
        await EnsureServerAsync(default);

        // Parse and enqueue to server
        var message = JsonSerializer.Deserialize<JsonRpcMessage>(
            args.MessageUtf8,
            (System.Text.Json.Serialization.Metadata.JsonTypeInfo<JsonRpcMessage>)
                McpJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonRpcMessage))
        );
        if (message is null)
        {
            throw new InvalidOperationException("Invalid JSON-RPC message");
        }
        message.RelatedTransport = _transport; // ensure responses correlate to this transport

        // Enqueue to server processing loop
        if (!_inbound.Writer.TryWrite(message))
        {
            await _inbound.Writer.WriteAsync(message);
        }

        // HTTP behavior for POST is chosen in the handler; return Accepted to avoid premature body
        return PostDispatchResultDto.Accepted();
    }

    public async Task<OpenGetStreamResultDto> OpenGetStream(OpenGetArgs args)
    {
        EnsureNotClosed();
        EnsureInitialized();
        Validate(args.ProtocolVersion, args.IdentityHash);
        await EnsureServerAsync(default);

        var truncated = false;
        var replay = new List<byte[]>();
        if (args.LastEventId.HasValue && _replay.Count > 0)
        {
            var minId = _nextEventId - _replay.Count;
            var start = Math.Max(args.LastEventId.Value + 1, minId);
            if (start <= _nextEventId - 1)
            {
                if (args.LastEventId.Value < minId - 1)
                    truncated = true;
                for (long i = start; i < _nextEventId; i++)
                {
                    var buf = _replay[(int)((i - 1) % _replay.Count)].Buf;
                    replay.Add(buf);
                }
            }
        }

        return new OpenGetStreamResultDto(truncated, replay);
    }

    public Task SubscribeGet(IGetObserver observer)
    {
        EnsureNotClosed();
        _getObservers.Add(observer);
        return Task.CompletedTask;
    }

    public Task UnsubscribeGet(IGetObserver observer)
    {
        EnsureNotClosed();
        _getObservers.Remove(observer);
        return Task.CompletedTask;
    }

    public Task SubscribePost(string requestId, IPostObserver observer)
    {
        EnsureNotClosed();
        _postObservers[requestId] = observer;
        return Task.CompletedTask;
    }

    public Task UnsubscribePost(string requestId)
    {
        EnsureNotClosed();
        _postObservers.Remove(requestId);
        return Task.CompletedTask;
    }

    public Task Delete(DeleteArgs args)
    {
        // Require initialized and matching identity & protocol
        if (!_initialized)
            throw new KeyNotFoundException("Session not initialized");
        EnsureNotClosed();
        Validate(args.ProtocolVersion, args.IdentityHash);

        _closed = true;
        _getObservers.Clear();
        _postObservers.Clear();
        this.DelayDeactivation(TimeSpan.FromMinutes(30));
        return Task.CompletedTask;
    }

    private void EnsureNotClosed()
    {
        if (_closed)
            throw new KeyNotFoundException("Session closed");
    }

    private void EnsureInitialized()
    {
        if (!_initialized)
            throw new InvalidOperationException("Session not initialized");
    }

    private void Validate(string protocolVersion, string identityHash)
    {
        if (
            string.IsNullOrEmpty(protocolVersion)
            || !string.Equals(protocolVersion, _protocolVersion, StringComparison.Ordinal)
        )
        {
            throw new InvalidOperationException("Invalid protocol version");
        }
        if (!string.Equals(identityHash, _identityHash, StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException("Forbidden");
        }
    }

    private async Task EnsureServerAsync(CancellationToken ct)
    {
        if (_server is not null)
            return;
        _transport = new OrleansServerTransport(this);
        var options = services.GetRequiredService<McpServerOptions>();
        _server = McpServerFactory.Create(
            _transport,
            options,
            services.GetRequiredService<ILoggerFactory>(),
            services
        );
        _ = _server.RunAsync(ct); // fire and forget
    }

    // Emit to unsolicited GET streams and keep replay
    internal void EmitToGet(ReadOnlySpan<byte> jsonUtf8)
    {
        var id = _nextEventId++;
        var prefix = $"id:{id}\ndata:".Replace("\\n", "\n");
        var needed = prefix.Length + jsonUtf8.Length + 2;
        var buffer = ArrayPool<byte>.Shared.Rent(needed);
        var written = Encoding.ASCII.GetBytes(prefix, buffer);
        jsonUtf8.CopyTo(buffer.AsSpan(written));
        written += jsonUtf8.Length;
        buffer[written++] = (byte)'\n';
        buffer[written++] = (byte)'\n';

        var slice = buffer.AsMemory(0, written);

        // Notify GET observers (choose exactly one stream; here round-robin one stream if any, otherwise drop)
        if (_getObservers.Count > 0)
        {
            // Copy once for send & replay
            var sendCopy = slice.ToArray();
            // Choose one observer
            var index = Math.Abs(_getObserverIndex++);
            var target = _getObservers.ElementAt(index % _getObservers.Count);
            try
            {
                target.OnData(sendCopy);
            }
            catch
            {
                /* ignore */
            }

            // Keep in replay buffer (store the same array)
            if (_replay.Count < ReplayCapacity)
            {
                _replay.Add((id, sendCopy));
            }
            else
            {
                var idx = (int)((id - 1) % ReplayCapacity);
                _replay[idx] = (id, sendCopy);
            }
        }
        else
        {
            // Keep in replay regardless to support future resumption
            var storeCopy = slice.ToArray();
            if (_replay.Count < ReplayCapacity)
            {
                _replay.Add((id, storeCopy));
            }
            else
            {
                var idx = (int)((id - 1) % ReplayCapacity);
                _replay[idx] = (id, storeCopy);
            }
        }

        ArrayPool<byte>.Shared.Return(buffer);
    }

    // Emit to a specific POST request stream and complete it on response
    internal bool TryEmitToPost(string requestId, ReadOnlySpan<byte> jsonUtf8, bool complete)
    {
        if (_postObservers.TryGetValue(requestId, out var observer))
        {
            // Frame with SSE (no event id needed here, but include for consistency)
            var prefix = "data:";
            var needed = prefix.Length + jsonUtf8.Length + 2;
            var buffer = ArrayPool<byte>.Shared.Rent(needed);
            var written = Encoding.ASCII.GetBytes(prefix, buffer);
            jsonUtf8.CopyTo(buffer.AsSpan(written));
            written += jsonUtf8.Length;
            buffer[written++] = (byte)'\n';
            buffer[written++] = (byte)'\n';
            var slice = buffer.AsMemory(0, written);
            try
            {
                observer.OnData(slice.ToArray());
            }
            catch
            {
                /* ignore */
            }
            ArrayPool<byte>.Shared.Return(buffer);

            if (complete)
            {
                try
                {
                    observer.OnCompleted();
                }
                catch
                {
                    /* ignore */
                }
                _postObservers.Remove(requestId);
            }
            return true;
        }
        return false;
    }

    private sealed class OrleansServerTransport(SessionGrain owner) : ITransport
    {
        public string? SessionId => owner.GetPrimaryKeyString();
        public ChannelReader<JsonRpcMessage> MessageReader => owner._inbound.Reader;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public Task SendMessageAsync(
            JsonRpcMessage message,
            CancellationToken cancellationToken = default
        )
        {
            var payload = JsonSerializer.SerializeToUtf8Bytes(
                message,
                (System.Text.Json.Serialization.Metadata.JsonTypeInfo<JsonRpcMessage>)
                    McpJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonRpcMessage))
            );

            // Route: request responses (success or error) -> POST observer; other messages -> unsolicited GET stream
            if (message is JsonRpcResponse resp)
            {
                var key = resp.Id.ToString();
                _ = owner.TryEmitToPost(key, payload, complete: true);
            }
            else if (message is JsonRpcError err)
            {
                var key = err.Id.ToString();
                _ = owner.TryEmitToPost(key, payload, complete: true);
            }
            else
            {
                owner.EmitToGet(payload);
            }

            return Task.CompletedTask;
        }
    }
}
