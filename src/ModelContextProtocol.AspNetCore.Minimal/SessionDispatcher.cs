using System.Collections.Concurrent;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace ModelContextProtocol.AspNetCore.Minimal;

internal sealed class SessionDispatcherManager(
    IServiceProvider services,
    ILoggerFactory loggerFactory,
    TimeProvider timeProvider,
    IBackplane backplane
)
{
    private readonly ConcurrentDictionary<string, SessionDispatcher> _sessions =
        new ConcurrentDictionary<string, SessionDispatcher>(StringComparer.Ordinal);

    public SessionDispatcher GetOrCreate(string sessionId)
    {
        return _sessions.GetOrAdd(
            sessionId,
            id => new SessionDispatcher(id, services, loggerFactory, timeProvider, backplane)
        );
    }

    public IEnumerable<SessionDispatcher> All => _sessions.Values;

    public bool TryRemove(string sessionId, out SessionDispatcher? dispatcher)
    {
        return _sessions.TryRemove(sessionId, out dispatcher);
    }
}

internal sealed class SessionDispatcher
{
    private static readonly JsonSerializerOptions s_json = McpJsonUtilities.DefaultOptions;

    private readonly object _gate = new object();
    private readonly IServiceProvider _services;
    private readonly ILoggerFactory _loggerFactory;
    private readonly TimeProvider _time;
    private readonly IBackplane _backplane;

    private InProcessServerTransport? _transport;
    private IMcpServer? _server;
    private Task? _runTask;
    private CancellationTokenSource? _cts;

    private DateTimeOffset _lastActivity;

    // Map of requestId -> per-request sink (SSE)
    private readonly ConcurrentDictionary<string, IRequestSink> _requestSinks =
        new ConcurrentDictionary<string, IRequestSink>(StringComparer.Ordinal);

    // Map of active request streams: requestId -> stream state (buffer, sink, event ids)
    private readonly ConcurrentDictionary<string, RequestStream> _streams =
        new ConcurrentDictionary<string, RequestStream>(StringComparer.Ordinal);

    public string SessionId { get; }

    public SessionDispatcher(
        string sessionId,
        IServiceProvider services,
        ILoggerFactory loggerFactory,
        TimeProvider timeProvider,
        IBackplane backplane
    )
    {
        SessionId = sessionId;
        _services = services;
        _loggerFactory = loggerFactory;
        _time = timeProvider;
        _backplane = backplane;
        _lastActivity = _time.GetUtcNow();
    }

    public DateTimeOffset LastActivity => _lastActivity;

    public async Task EnsureStartedAsync()
    {
        if (_server is not null)
        {
            return;
        }

        lock (_gate)
        {
            if (_server is not null)
            {
                return;
            }

            _cts = new CancellationTokenSource();
            _transport = new InProcessServerTransport(SessionId, OnOutboundAsync);
            var options = _services.GetRequiredService<McpServerOptions>();
            _server = McpServerFactory.Create(_transport, options, _loggerFactory, _services);
            _runTask = Task.WhenAll(_server.RunAsync(_cts.Token), WorkerLoopAsync(_cts.Token));
        }

        await Task.Yield();
    }

    public async Task EnqueueInboundAsync(byte[] jsonUtf8, CancellationToken ct)
    {
        _lastActivity = _time.GetUtcNow();
        await _backplane.EnqueueInboundAsync(SessionId, jsonUtf8, ct);
    }

    public IDisposable RegisterRequestSink(string requestId, IRequestSink sink, long? lastEventId)
    {
        // Use existing stream if present (resume), else create new stream entry
        var stream = _streams.GetOrAdd(requestId, id => new RequestStream(id));
        stream.AttachSink(sink);
        // Replay buffered events if requested
        if (lastEventId is long last)
        {
            foreach (var (eid, data) in stream.GetBufferedAfter(last))
            {
                // best-effort replay; ignore cancellation to avoid partial gaps
                _ = sink.SendAsync(eid, data, complete: false, CancellationToken.None);
            }
        }
        return new RegistrationDetach(stream);
    }

    private async Task WorkerLoopAsync(CancellationToken ct)
    {
        // Acquire per-session lock to ensure single consumer
        var lockTtl = TimeSpan.FromSeconds(30);
        while (!ct.IsCancellationRequested)
        {
            var acquired = await _backplane.TryAcquireLockAsync(SessionId, lockTtl, ct);
            if (!acquired)
            {
                await Task.Delay(TimeSpan.FromSeconds(2), ct);
                continue;
            }

            try
            {
                await foreach (var payload in _backplane.ReadInboundAsync(SessionId, ct))
                {
                    _lastActivity = _time.GetUtcNow();
                    if (_transport is null)
                    {
                        continue;
                    }

                    var msg = (JsonRpcMessage?)
                        JsonSerializer.Deserialize(
                            payload.Span,
                            McpJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonRpcMessage))
                        );
                    if (msg is null)
                    {
                        continue;
                    }

                    await _transport.Writer.WriteAsync(msg, ct);
                    // renew lock periodically
                    _ = _backplane.RenewLockAsync(SessionId, lockTtl, ct);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            finally
            {
                await _backplane.ReleaseLockAsync(SessionId, ct);
            }
        }
    }

    private async Task OnOutboundAsync(ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        // Route outbound messages only to the associated request stream.
        // If this payload is a response (has id and result/error), deliver exclusively to that stream.
        // Do not broadcast unrelated messages to all request streams.
        TryGetResponseId(payload.Span, out var responseIdStr);

        if (responseIdStr is null)
        {
            // Not a response (e.g., unsolicited server notification/request). Since unsolicited GET/SSE is 405,
            // do not emit this on any per-request stream to avoid cross-stream leakage.
            return;
        }

        if (_streams.TryGetValue(responseIdStr, out var stream))
        {
            var eid = stream.Append(payload.Span);
            if (stream.TryGetSink(out var sink))
            {
                await sink.SendAsync(eid, payload, complete: true, ct);
            }
            // Mark complete and remove the stream once the response has been delivered
            stream.MarkCompleted();
            _streams.TryRemove(stream.RequestId, out _);
        }
        // If there is no matching stream, drop the message (no active SSE for that request id)
    }

    public void Stop()
    {
        lock (_gate)
        {
            _cts?.Cancel();
            _cts?.Dispose();
            _cts = null;
            _server = null;
            _transport = null;
            _runTask = null;
        }
    }

    private static bool TryGetResponseId(ReadOnlySpan<byte> json, out string? idStr)
    {
        idStr = null;
        var reader = new Utf8JsonReader(json, isFinalBlock: true, state: default);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        bool hasJsonRpc = false,
            hasId = false,
            hasResult = false,
            hasError = false;
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                break;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            var propName = reader.GetString();
            if (!reader.Read())
            {
                return false;
            }

            switch (propName)
            {
                case "jsonrpc":
                    if (reader.TokenType == JsonTokenType.String)
                    {
                        hasJsonRpc = string.Equals(
                            reader.GetString(),
                            "2.0",
                            StringComparison.Ordinal
                        );
                    }

                    break;
                case "id":
                    if (reader.TokenType == JsonTokenType.String)
                    {
                        hasId = true;
                        idStr = reader.GetString();
                    }
                    else if (reader.TokenType == JsonTokenType.Number)
                    {
                        hasId = true;
                        if (reader.TryGetInt64(out var l))
                        {
                            idStr = l.ToString(System.Globalization.CultureInfo.InvariantCulture);
                        }
                        else if (reader.TryGetDecimal(out var dec))
                        {
                            idStr = dec.ToString(System.Globalization.CultureInfo.InvariantCulture);
                        }
                    }

                    break;
                case "result":
                    hasResult = true;
                    SkipValue(ref reader);
                    continue;
                case "error":
                    hasError = true;
                    SkipValue(ref reader);
                    continue;
                default:
                    SkipValue(ref reader);
                    continue;
            }
        }

        return hasJsonRpc && hasId && (hasResult || hasError);
    }

    private static void SkipValue(ref Utf8JsonReader reader)
    {
        if (reader.TokenType == JsonTokenType.StartObject)
        {
            int depth = 1;
            while (depth > 0 && reader.Read())
            {
                if (reader.TokenType == JsonTokenType.StartObject)
                {
                    depth++;
                }
                else if (reader.TokenType == JsonTokenType.EndObject)
                {
                    depth--;
                }
                else if (reader.TokenType == JsonTokenType.StartArray)
                {
                    depth++;
                }
                else if (reader.TokenType == JsonTokenType.EndArray)
                {
                    depth--;
                }
            }
        }
        else if (reader.TokenType == JsonTokenType.StartArray)
        {
            int depth = 1;
            while (depth > 0 && reader.Read())
            {
                if (reader.TokenType == JsonTokenType.StartArray)
                {
                    depth++;
                }
                else if (reader.TokenType == JsonTokenType.EndArray)
                {
                    depth--;
                }
                else if (reader.TokenType == JsonTokenType.StartObject)
                {
                    depth++;
                }
                else if (reader.TokenType == JsonTokenType.EndObject)
                {
                    depth--;
                }
            }
        }
    }

    private sealed class Registration(ConcurrentDictionary<string, IRequestSink> dict, string id)
        : IDisposable
    {
        public void Dispose()
        {
            dict.TryRemove(id, out _);
        }
    }

    private sealed class RegistrationDetach(RequestStream stream) : IDisposable
    {
        public void Dispose() => stream.DetachSink();
    }

    private sealed class RequestStream
    {
        private readonly object _lock = new();
        private readonly List<(long Id, byte[] Data)> _buffer = new();
        private const int MaxBufferItems = 1024; // cap to avoid unbounded memory growth
        private long _nextEventId = 1;
        private IRequestSink? _sink;
        public string RequestId { get; }

        public RequestStream(string requestId)
        {
            RequestId = requestId;
        }

        public void AttachSink(IRequestSink sink)
        {
            lock (_lock)
            {
                _sink = sink;
            }
        }

        public void DetachSink()
        {
            lock (_lock)
            {
                _sink = null;
            }
        }

        public bool TryGetSink(out IRequestSink sink)
        {
            lock (_lock)
            {
                sink = _sink!;
                return _sink is not null;
            }
        }

        public IEnumerable<(long Id, ReadOnlyMemory<byte> Data)> GetBufferedAfter(long lastEventId)
        {
            lock (_lock)
            {
                foreach (var (id, data) in _buffer)
                {
                    if (id > lastEventId)
                        yield return (id, data);
                }
            }
        }

        public long Append(ReadOnlySpan<byte> data)
        {
            lock (_lock)
            {
                var id = _nextEventId++;
                // copy data into buffer-owned array
                var arr = new byte[data.Length];
                data.CopyTo(arr);
                _buffer.Add((id, arr));
                if (_buffer.Count > MaxBufferItems)
                {
                    _buffer.RemoveAt(0);
                }
                return id;
            }
        }

        public void MarkCompleted()
        {
            // optional: drop buffer to free memory
            lock (_lock)
            {
                _buffer.Clear();
            }
        }
    }
}

internal interface IRequestSink
{
    Task SendAsync(long eventId, ReadOnlyMemory<byte> payload, bool complete, CancellationToken ct);
}

internal sealed class InProcessServerTransport(
    string sessionId,
    Func<ReadOnlyMemory<byte>, CancellationToken, Task> onOutbound
) : ITransport
{
    private readonly Channel<JsonRpcMessage> _channel = Channel.CreateUnbounded<JsonRpcMessage>(
        new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = true,
        }
    );

    public string? SessionId { get; } = sessionId;

    public ChannelReader<JsonRpcMessage> MessageReader => _channel.Reader;
    public ChannelWriter<JsonRpcMessage> Writer => _channel.Writer;

    public async Task SendMessageAsync(
        JsonRpcMessage message,
        CancellationToken cancellationToken = default
    )
    {
        var payload = JsonSerializer.SerializeToUtf8Bytes(
            message,
            McpJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonRpcMessage))
        );
        await onOutbound(payload, cancellationToken);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
