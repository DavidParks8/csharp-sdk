using System.Diagnostics;
using System.Globalization;
using System.IO.Pipelines;
using System.Text.Json;
using System.Threading;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Net.Http.Headers;
using ModelContextProtocol.Protocol;
using Orleans;

namespace ModelContextProtocol.AspNetCore.Orleans;

internal sealed class OrleansStreamableHttpHandler(
    IGrainFactory grains,
    TimeProvider timeProvider,
    ILogger<OrleansStreamableHttpHandler> logger
)
{
    private static readonly JsonSerializerOptions s_json = McpJsonUtilities.DefaultOptions;
    private const string LatestSupportedProtocol = "2025-06-18";

    // Common media types as StringSegment to avoid string allocations/comparisons
    private static readonly StringSegment MediaTypeApplicationJson = new("application/json");
    private static readonly StringSegment MediaTypeTextEventStream = new("text/event-stream");

    public async Task HandlePostRequestAsync(HttpContext context)
    {
        logger.HandlePost(timeProvider.GetUtcNow());
        var headers = context.Request.GetTypedHeaders();
        var accept = headers.Accept;
        bool hasJson = false,
            hasSse = false;
        if (accept is not null)
        {
            foreach (var a in accept)
            {
                if (!hasJson && IsJson(a))
                    hasJson = true;
                if (!hasSse && IsSse(a))
                    hasSse = true;
                if (hasJson && hasSse)
                    break;
            }
        }
        if (!hasJson || !hasSse)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status406NotAcceptable,
                "Client must accept both application/json and text/event-stream"
            );
            return;
        }

        var negotiatedVersion = GetNegotiatedVersionHeader(context);
        if (negotiatedVersion is null)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid MCP-Protocol-Version"
            );
            return;
        }

        // Read the request body once into a byte[] and classify JSON-RPC minimally.
        byte[] msgBytes;
        try
        {
            // Pre-size buffer if Content-Length is known to reduce reallocations
            var length = context.Request.ContentLength;
            using var ms = length is > 0 and <= int.MaxValue
                ? new MemoryStream((int)length!.Value)
                : new MemoryStream();
            await context.Request.Body.CopyToAsync(ms, context.RequestAborted);
            msgBytes = ms.ToArray();
        }
        catch
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, "Invalid JSON-RPC");
            return;
        }

        if (
            !TryClassifyJsonRpc(
                msgBytes,
                out var isRequest,
                out var isNotificationOrResponse,
                out var requestIdString
            )
        )
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, "Invalid JSON-RPC");
            return;
        }

        // Obtain (or create) session id
        string? sessionId = null;
        if (
            context.Request.Headers.TryGetValue("Mcp-Session-Id", out var sesVals)
            && sesVals.Count > 0
        )
        {
            sessionId = sesVals[0];
        }

        // Compute identity once and reuse
        var identity = IdentityHasher.Compute(context.User);
        if (identity is null)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status401Unauthorized,
                "Authentication required"
            );
            return;
        }

        if (string.IsNullOrEmpty(sessionId))
        {
            // create a new session on first initialize
            sessionId = Guid.NewGuid().ToString("N");
            var grain = grains.GetGrain<ISessionGrain>(sessionId);
            try
            {
                var init = await grain.Initialize(
                    new InitializeArgs(
                        negotiatedVersion,
                        identity.Hash,
                        context.User.Identity?.IsAuthenticated ?? false
                    )
                );
            }
            catch (UnauthorizedAccessException)
            {
                await WriteHttpErrorAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
                return;
            }
            catch (InvalidOperationException ex)
            {
                await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, ex.Message);
                return;
            }
            catch (KeyNotFoundException)
            {
                await WriteHttpErrorAsync(
                    context,
                    StatusCodes.Status404NotFound,
                    "Session not found"
                );
                return;
            }

            context.Response.Headers["Mcp-Session-Id"] = sessionId;
        }

        var session = grains.GetGrain<ISessionGrain>(sessionId);

        // If notification or response, enqueue and return 202
        if (isNotificationOrResponse)
        {
            try
            {
                await session.HandlePost(
                    new PostArgs(negotiatedVersion, identity.Hash, msgBytes, false)
                );
            }
            catch (UnauthorizedAccessException)
            {
                await WriteHttpErrorAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
                return;
            }
            catch (InvalidOperationException ex)
            {
                await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, ex.Message);
                return;
            }
            catch (KeyNotFoundException)
            {
                await WriteHttpErrorAsync(
                    context,
                    StatusCodes.Status404NotFound,
                    "Session not found"
                );
                return;
            }

            context.Response.StatusCode = StatusCodes.Status202Accepted;
            return;
        }

        // It's a request. We will open an SSE stream for the response and close after the response is sent.
        if (isRequest)
        {
            var writer = context.Response.BodyWriter;
            var postObserver = new BufferedPostObserver(writer);
            var postRef = grains.CreateObjectReference<IPostObserver>(postObserver);
            var requestKey = requestIdString!;
            var subscribed = false;
            try
            {
                await session.SubscribePost(requestKey, postRef);
                subscribed = true;

                // Enqueue the request to the grain/server first so validation errors can be returned as HTTP codes.
                await session.HandlePost(
                    new PostArgs(negotiatedVersion, identity.Hash, msgBytes, true)
                );

                // Initialize response for SSE only after successful enqueue
                InitializeSse(context.Response);
                await context.Response.StartAsync();
                postObserver.Start();

                // Wait until completed notification
                await postObserver.Completed.Task.ConfigureAwait(false);
            }
            catch (UnauthorizedAccessException)
            {
                await WriteHttpErrorAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
                return;
            }
            catch (InvalidOperationException ex)
            {
                await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, ex.Message);
                return;
            }
            catch (KeyNotFoundException)
            {
                await WriteHttpErrorAsync(
                    context,
                    StatusCodes.Status404NotFound,
                    "Session not found"
                );
                return;
            }
            finally
            {
                if (subscribed)
                {
                    try
                    {
                        await session.UnsubscribePost(requestKey);
                    }
                    catch { }
                }
                try
                {
                    grains.DeleteObjectReference<IPostObserver>(postRef);
                }
                catch { }
            }

            return;
        }

        await WriteHttpErrorAsync(
            context,
            StatusCodes.Status400BadRequest,
            "Unknown JSON-RPC message"
        );
    }

    public async Task HandleGetRequestAsync(HttpContext context)
    {
        logger.HandleGet(timeProvider.GetUtcNow());
        var headers = context.Request.GetTypedHeaders();
        bool hasSse = false;
        var accept = headers.Accept;
        if (accept is not null)
        {
            foreach (var a in accept)
            {
                if (IsSse(a))
                {
                    hasSse = true;
                    break;
                }
            }
        }
        if (!hasSse)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status406NotAcceptable,
                "Client must accept text/event-stream"
            );
            return;
        }

        string? sessionId = null;
        if (
            context.Request.Headers.TryGetValue("Mcp-Session-Id", out var sidVals)
            && sidVals.Count > 0
        )
        {
            sessionId = sidVals[0];
        }
        if (string.IsNullOrEmpty(sessionId))
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Missing Mcp-Session-Id"
            );
            return;
        }

        var negotiatedVersion = GetNegotiatedVersionHeader(context);
        if (negotiatedVersion is null)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid MCP-Protocol-Version"
            );
            return;
        }

        long? lastEventId = null;
        if (
            context.Request.Headers.TryGetValue("Last-Event-ID", out var lastIdVals)
            && lastIdVals.Count > 0
        )
        {
            if (long.TryParse(lastIdVals[0], out var parsed))
            {
                lastEventId = parsed;
            }
        }

        var idh = IdentityHasher.Compute(context.User);
        if (idh is null)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status401Unauthorized,
                "Authentication required"
            );
            return;
        }

        var session = grains.GetGrain<ISessionGrain>(sessionId);
        OpenGetStreamResultDto open;
        try
        {
            open = await session.OpenGetStream(
                new OpenGetArgs(negotiatedVersion, idh.Hash, lastEventId)
            );
        }
        catch (UnauthorizedAccessException)
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
            return;
        }
        catch (InvalidOperationException ex)
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, ex.Message);
            return;
        }
        catch (KeyNotFoundException)
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status404NotFound, "Session not found");
            return;
        }

        // Only start SSE after validation/open succeeds
        InitializeSse(context.Response);
        await context.Response.StartAsync();

        if (open.Truncated)
        {
            context.Response.Headers["X-MCP-Replay-Truncated"] = "true";
        }

        foreach (var segment in open.Replay)
        {
            await context.Response.BodyWriter.WriteAsync(segment, context.RequestAborted);
        }
        await context.Response.BodyWriter.FlushAsync(context.RequestAborted);

        // If subscription fails due to a race with deletion, we just end the response.
        try
        {
            await StreamFromOrleansAsync(context, session, context.RequestAborted);
        }
        catch
        {
            // Swallow and end stream.
        }
    }

    public async Task HandleDeleteRequestAsync(HttpContext context)
    {
        logger.HandleDelete(timeProvider.GetUtcNow());
        string? sessionId = null;
        if (
            context.Request.Headers.TryGetValue("Mcp-Session-Id", out var sidVals)
            && sidVals.Count > 0
        )
        {
            sessionId = sidVals[0];
        }
        if (string.IsNullOrEmpty(sessionId))
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Missing Mcp-Session-Id"
            );
            return;
        }

        var negotiatedVersion = GetNegotiatedVersionHeader(context);
        if (negotiatedVersion is null)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid MCP-Protocol-Version"
            );
            return;
        }

        var idh = IdentityHasher.Compute(context.User);
        if (idh is null)
        {
            await WriteHttpErrorAsync(
                context,
                StatusCodes.Status401Unauthorized,
                "Authentication required"
            );
            return;
        }

        var session = grains.GetGrain<ISessionGrain>(sessionId);
        try
        {
            await session.Delete(new DeleteArgs(negotiatedVersion, idh.Hash));
        }
        catch (UnauthorizedAccessException)
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
            return;
        }
        catch (InvalidOperationException ex)
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status400BadRequest, ex.Message);
            return;
        }
        catch (KeyNotFoundException)
        {
            await WriteHttpErrorAsync(context, StatusCodes.Status404NotFound, "Session not found");
            return;
        }

        context.Response.StatusCode = StatusCodes.Status200OK;
    }

    private async Task StreamFromOrleansAsync(
        HttpContext context,
        ISessionGrain session,
        CancellationToken ct
    )
    {
        var local = new GetObserver(context.Response.BodyWriter);
        var observerRef = grains.CreateObjectReference<IGetObserver>(local);
        await session.SubscribeGet(observerRef);
        try
        {
            var tcs = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var reg = context.RequestAborted.Register(
                static s => ((TaskCompletionSource<bool>)s!).TrySetResult(true),
                tcs
            );
            await tcs.Task.ConfigureAwait(false);
        }
        finally
        {
            await session.UnsubscribeGet(observerRef);
            grains.DeleteObjectReference<IGetObserver>(observerRef);
        }
    }

    private sealed class GetObserver(PipeWriter writer) : IGetObserver
    {
        private int _pendingSegments;
        private const int FlushBatchSize = 8;

        public void OnData(byte[] data)
        {
            // Write without awaiting to reduce blocking; flush batched to limit syscalls
            WriteNoFlush(writer, data);
            var count = Interlocked.Increment(ref _pendingSegments);
            if (count % FlushBatchSize == 0)
            {
                writer.FlushAsync().AsTask().GetAwaiter().GetResult();
            }
        }
    }

    private sealed class BufferedPostObserver(PipeWriter writer) : IPostObserver
    {
        private readonly List<byte[]> _buffer = new();
        private bool _started;
        private int _pendingSegments;
        private const int FlushBatchSize = 4;
        public TaskCompletionSource<bool> Completed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Start()
        {
            if (_started)
                return;
            _started = true;
            foreach (var segment in _buffer)
            {
                WriteNoFlush(writer, segment);
            }
            _buffer.Clear();
            writer.FlushAsync().AsTask().GetAwaiter().GetResult();
        }

        public void OnData(byte[] data)
        {
            if (_started)
            {
                WriteNoFlush(writer, data);
                var count = Interlocked.Increment(ref _pendingSegments);
                if (count % FlushBatchSize == 0)
                {
                    writer.FlushAsync().AsTask().GetAwaiter().GetResult();
                }
            }
            else
            {
                _buffer.Add(data);
            }
        }

        public void OnCompleted()
        {
            // Ensure any buffered data is flushed
            writer.FlushAsync().AsTask().GetAwaiter().GetResult();
            Completed.TrySetResult(true);
        }
    }

    private static bool IsJson(MediaTypeHeaderValue v)
    {
        return IsMediaType(v, "application/json");
    }

    private static bool IsSse(MediaTypeHeaderValue v)
    {
        return IsMediaType(v, "text/event-stream");
    }

    private static bool IsMediaType(MediaTypeHeaderValue v, string expected)
    {
        if (v.MediaType.HasValue)
        {
            return string.Equals(v.MediaType.Value, expected, StringComparison.OrdinalIgnoreCase);
        }
        return false;
    }

    private static void InitializeSse(HttpResponse response)
    {
        response.StatusCode = StatusCodes.Status200OK;
        response.Headers.CacheControl = "no-cache";
        response.Headers.Connection = "keep-alive";
        response.Headers["X-Accel-Buffering"] = "no";
        response.ContentType = "text/event-stream";
    }

    private static string? GetNegotiatedVersionHeader(HttpContext context)
    {
        if (
            !context.Request.Headers.TryGetValue("MCP-Protocol-Version", out var versionVals)
            || versionVals.Count == 0
        )
        {
            // default per spec
            return "2025-03-26";
        }
        var version = versionVals[0];
        return string.Equals(version, LatestSupportedProtocol, StringComparison.Ordinal)
            ? version
            : null;
    }

    private static async Task WriteHttpErrorAsync(
        HttpContext context,
        int statusCode,
        string message
    )
    {
        if (!context.Response.HasStarted)
        {
            context.Response.StatusCode = statusCode;
            context.Response.ContentType = "application/json";
        }
        var error = new JsonRpcError
        {
            Error = new JsonRpcErrorDetail { Code = -32600, Message = message },
        };
        await JsonSerializer.SerializeAsync(
            context.Response.Body,
            error,
            McpJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonRpcError))
        );
    }

    // Minimal JSON-RPC classifier to avoid full object deserialization and extra re-serialization.
    private static bool TryClassifyJsonRpc(
        ReadOnlySpan<byte> json,
        out bool isRequest,
        out bool isNotificationOrResponse,
        out string? requestIdString
    )
    {
        isRequest = false;
        isNotificationOrResponse = false;
        requestIdString = null;
        var reader = new Utf8JsonReader(json, isFinalBlock: true, state: default);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        bool hasJsonRpc = false;
        bool hasMethod = false;
        bool hasId = false;
        bool hasResult = false;
        bool hasError = false;
        string? idStr = null;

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
                return false; // move to value

            switch (propName)
            {
                case "jsonrpc":
                    if (reader.TokenType == JsonTokenType.String)
                    {
                        var v = reader.GetString();
                        hasJsonRpc = string.Equals(v, "2.0", StringComparison.Ordinal);
                    }
                    break;
                case "method":
                    if (reader.TokenType == JsonTokenType.String)
                    {
                        hasMethod = true;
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
                            idStr = l.ToString(CultureInfo.InvariantCulture);
                        }
                        else if (reader.TryGetDecimal(out var dec))
                        {
                            idStr = dec.ToString(CultureInfo.InvariantCulture);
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
                    // skip values we don't care about (including nested)
                    SkipValue(ref reader);
                    continue;
            }

            // For non-nested scalars we already consumed value; loop continues
        }

        if (!hasJsonRpc)
        {
            return false;
        }

        if (hasMethod)
        {
            if (hasId)
            {
                isRequest = true;
                requestIdString = idStr ?? string.Empty;
                return true;
            }
            else
            {
                isNotificationOrResponse = true; // notification
                return true;
            }
        }

        if (hasId && (hasResult || hasError))
        {
            isNotificationOrResponse = true; // response or error
            return true;
        }

        return false;
    }

    private static void SkipValue(ref Utf8JsonReader reader)
    {
        if (reader.TokenType == JsonTokenType.StartObject)
        {
            int depth = 1;
            while (depth > 0 && reader.Read())
            {
                if (reader.TokenType == JsonTokenType.StartObject)
                    depth++;
                else if (reader.TokenType == JsonTokenType.EndObject)
                    depth--;
                else if (reader.TokenType == JsonTokenType.StartArray)
                    depth++;
                else if (reader.TokenType == JsonTokenType.EndArray)
                    depth--;
            }
        }
        else if (reader.TokenType == JsonTokenType.StartArray)
        {
            int depth = 1;
            while (depth > 0 && reader.Read())
            {
                if (reader.TokenType == JsonTokenType.StartArray)
                    depth++;
                else if (reader.TokenType == JsonTokenType.EndArray)
                    depth--;
                else if (reader.TokenType == JsonTokenType.StartObject)
                    depth++;
                else if (reader.TokenType == JsonTokenType.EndObject)
                    depth--;
            }
        }
        else
        {
            // scalar already consumed
        }
    }

    private static void WriteNoFlush(PipeWriter writer, ReadOnlySpan<byte> data)
    {
        var memory = writer.GetMemory(data.Length);
        data.CopyTo(memory.Span);
        writer.Advance(data.Length);
    }

    private static void WriteNoFlush(PipeWriter writer, byte[] data)
    {
        WriteNoFlush(writer, (ReadOnlySpan<byte>)data);
    }
}

internal static partial class OrleansStreamableHttpHandlerLog
{
    [LoggerMessage(EventId = 1000, Level = LogLevel.Debug, Message = "Handle POST at {Time}")]
    public static partial void HandlePost(this ILogger logger, DateTimeOffset time);

    [LoggerMessage(EventId = 1001, Level = LogLevel.Debug, Message = "Handle GET at {Time}")]
    public static partial void HandleGet(this ILogger logger, DateTimeOffset time);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Debug, Message = "Handle DELETE at {Time}")]
    public static partial void HandleDelete(this ILogger logger, DateTimeOffset time);
}
