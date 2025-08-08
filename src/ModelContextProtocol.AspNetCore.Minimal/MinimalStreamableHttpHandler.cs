using System.Buffers;
using System.Collections.Generic;
using System.Globalization;
using System.IO.Pipelines;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Microsoft.Net.Http.Headers;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace ModelContextProtocol.AspNetCore.Minimal;

// Error envelope types used for HTTP-level errors in Minimal transport
internal sealed class HttpErrorEnvelope
{
    public required HttpErrorDetail Error { get; init; }
}

internal sealed class HttpErrorDetail
{
    public required string Message { get; init; }
    public required int Code { get; init; }
    public object? Data { get; init; }
}

internal sealed class MinimalStreamableHttpHandler(
    ISessionStore sessions,
    SessionDispatcherManager dispatcherManager,
    TimeProvider timeProvider,
    ILogger<MinimalStreamableHttpHandler> logger
)
{
    private static readonly JsonSerializerOptions s_json = McpJsonUtilities.DefaultOptions;
    private const string LatestSupportedProtocol = "2025-06-18";

    public async Task HandlePostRequestAsync(HttpContext context)
    {
        // Enforce Content-Type: application/json for POST bodies
        var ctHeader = context.Request.ContentType;
        if (
            string.IsNullOrEmpty(ctHeader)
            || !ctHeader.Contains("application/json", StringComparison.OrdinalIgnoreCase)
        )
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status415UnsupportedMediaType,
                "Content-Type must be application/json"
            );
            return;
        }

        logger.MinimalHandlePost(timeProvider.GetUtcNow());

        var negotiatedVersion = GetNegotiatedVersionHeader(context);
        if (negotiatedVersion is null)
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid MCP-Protocol-Version"
            );
            return;
        }

        byte[] msgBytes;
        try
        {
            var length = context.Request.ContentLength;
            using var ms = length is > 0 and <= int.MaxValue
                ? new MemoryStream((int)length!.Value)
                : new MemoryStream();
            await context.Request.Body.CopyToAsync(ms, context.RequestAborted);
            msgBytes = ms.ToArray();
        }
        catch
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid JSON-RPC"
            );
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
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid JSON-RPC"
            );
            return;
        }

        // For request streaming, require Accept: text/event-stream. For other messages, do not enforce.
        if (isRequest)
        {
            var headers = context.Request.GetTypedHeaders();
            var accept = headers.Accept;
            bool hasSse = false;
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
                await WriteHttpProblemAsync(
                    context,
                    StatusCodes.Status406NotAcceptable,
                    "Client must accept text/event-stream for request streaming"
                );
                return;
            }
        }

        // identity
        var identity = Minimal.IdentityHasher.Compute(context.User);
        if (identity is null)
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status401Unauthorized,
                "Authentication required"
            );
            return;
        }

        // session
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
            sessionId = Guid.NewGuid().ToString("N");
            var (created, meta) = await sessions.GetOrCreateAsync(
                sessionId,
                () => new SessionMeta(negotiatedVersion, identity.Hash, Closed: false),
                context.RequestAborted
            );
            if (created)
            {
                context.Response.Headers["Mcp-Session-Id"] = sessionId;
            }
        }
        else
        {
            var meta = await sessions.TryGetAsync(sessionId, context.RequestAborted);
            if (meta is null || meta.Closed)
            {
                await WriteHttpProblemAsync(
                    context,
                    StatusCodes.Status404NotFound,
                    "Session not found"
                );
                return;
            }
            if (!string.Equals(meta.ProtocolVersion, negotiatedVersion, StringComparison.Ordinal))
            {
                await WriteHttpProblemAsync(
                    context,
                    StatusCodes.Status400BadRequest,
                    "Invalid protocol version"
                );
                return;
            }
            if (!string.Equals(meta.IdentityHash, identity.Hash, StringComparison.Ordinal))
            {
                await WriteHttpProblemAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
                return;
            }
        }

        var dispatcher = dispatcherManager.GetOrCreate(sessionId!);
        await dispatcher.EnsureStartedAsync();

        if (isNotificationOrResponse)
        {
            try
            {
                await dispatcher.EnqueueInboundAsync(msgBytes, context.RequestAborted);
            }
            catch (InvalidOperationException ex)
            {
                await WriteHttpProblemAsync(context, StatusCodes.Status400BadRequest, ex.Message);
                return;
            }
            context.Response.StatusCode = StatusCodes.Status202Accepted;
            return;
        }

        if (isRequest)
        {
            // Parse Last-Event-ID for SSE resume
            long? lastEventId = null;
            if (
                context.Request.Headers.TryGetValue("Last-Event-ID", out var lastVals)
                && lastVals.Count > 0
                && long.TryParse(lastVals[0], out var parsed)
            )
            {
                lastEventId = parsed;
            }

            var writer = context.Response.BodyWriter;
            var postSink = new SseRequestSink(writer);
            IDisposable? reg = null;
            try
            {
                reg = dispatcher.RegisterRequestSink(requestIdString!, postSink, lastEventId);
                await dispatcher.EnqueueInboundAsync(msgBytes, context.RequestAborted);

                InitializeSse(context.Response);
                await context.Response.StartAsync();
                await postSink.StartAsync(context.RequestAborted);

                await postSink.Completed.Task.ConfigureAwait(false);
                if (!context.RequestAborted.IsCancellationRequested)
                {
                    await context.Response.CompleteAsync();
                }
            }
            catch (InvalidOperationException ex)
            {
                if (!context.Response.HasStarted)
                {
                    await WriteHttpProblemAsync(
                        context,
                        StatusCodes.Status400BadRequest,
                        ex.Message
                    );
                }
                else
                {
                    var error = new JsonRpcError
                    {
                        Id = new RequestId(requestIdString!),
                        Error = new JsonRpcErrorDetail { Code = -32600, Message = ex.Message },
                    };
                    var payload = JsonSerializer.SerializeToUtf8Bytes(
                        error,
                        McpJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonRpcError))
                    );
                    await postSink.SendAsync(0, payload, complete: false, context.RequestAborted);
                }
            }
            finally
            {
                reg?.Dispose();
                postSink.Complete();
            }

            return;
        }

        await WriteHttpProblemAsync(
            context,
            StatusCodes.Status400BadRequest,
            "Unknown JSON-RPC message"
        );
    }

    public async Task HandleGetRequestAsync(HttpContext context)
    {
        context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
        await context.Response.CompleteAsync();
    }

    public async Task HandleDeleteRequestAsync(HttpContext context)
    {
        logger.MinimalHandleDelete(timeProvider.GetUtcNow());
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
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Missing Mcp-Session-Id"
            );
            return;
        }

        var negotiatedVersion = GetNegotiatedVersionHeader(context);
        if (negotiatedVersion is null)
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid MCP-Protocol-Version"
            );
            return;
        }

        var identity = Minimal.IdentityHasher.Compute(context.User);
        if (identity is null)
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status401Unauthorized,
                "Authentication required"
            );
            return;
        }

        var meta = await sessions.TryGetAsync(sessionId, context.RequestAborted);
        if (meta is null || meta.Closed)
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status404NotFound,
                "Session not found"
            );
            return;
        }
        if (!string.Equals(meta.ProtocolVersion, negotiatedVersion, StringComparison.Ordinal))
        {
            await WriteHttpProblemAsync(
                context,
                StatusCodes.Status400BadRequest,
                "Invalid protocol version"
            );
            return;
        }
        if (!string.Equals(meta.IdentityHash, identity.Hash, StringComparison.Ordinal))
        {
            await WriteHttpProblemAsync(context, StatusCodes.Status403Forbidden, "Forbidden");
            return;
        }

        await sessions.SetAsync(sessionId, meta with { Closed = true }, context.RequestAborted);
        context.Response.StatusCode = StatusCodes.Status200OK;
    }

    private static bool IsJson(MediaTypeHeaderValue v)
    {
        if (v.MediaType.HasValue)
        {
            return string.Equals(
                v.MediaType.Value,
                "application/json",
                StringComparison.OrdinalIgnoreCase
            );
        }
        return false;
    }

    private static bool IsSse(MediaTypeHeaderValue v)
    {
        if (v.MediaType.HasValue)
        {
            return string.Equals(
                v.MediaType.Value,
                "text/event-stream",
                StringComparison.OrdinalIgnoreCase
            );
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
            return "2025-03-26";
        }
        var version = versionVals[0];
        if (string.Equals(version, LatestSupportedProtocol, StringComparison.Ordinal))
            return version;
        if (string.Equals(version, "2025-03-26", StringComparison.Ordinal))
            return version;
        return null;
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
        await JsonSerializer.SerializeAsync(context.Response.Body, error, s_json);
    }

    private static async Task WriteHttpProblemAsync(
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
        var error = new HttpErrorEnvelope
        {
            Error = new HttpErrorDetail { Message = message, Code = statusCode },
        };
        await JsonSerializer.SerializeAsync(
            context.Response.Body,
            error,
            MinimalJsonContext.Default.HttpErrorEnvelope
        );
    }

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
            return false;
        bool hasJsonRpc = false,
            hasMethod = false,
            hasIdProp = false,
            hasResult = false,
            hasError = false;
        string? idStr = null;
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
                break;
            if (reader.TokenType != JsonTokenType.PropertyName)
                return false;
            var propName = reader.GetString();
            if (!reader.Read())
                return false;
            switch (propName)
            {
                case "jsonrpc":
                    hasJsonRpc = reader.TokenType == JsonTokenType.String
                        && string.Equals(reader.GetString(), "2.0", StringComparison.Ordinal);
                    if (!hasJsonRpc)
                    {
                        return false;
                    }
                    break;
                case "method":
                    if (reader.TokenType != JsonTokenType.String)
                        return false;
                    hasMethod = true;
                    break;
                case "id":
                    hasIdProp = true;
                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        idStr = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        idStr = reader.GetString();
                    }
                    else if (reader.TokenType == JsonTokenType.Number)
                    {
                        if (reader.TryGetInt64(out var l))
                        {
                            idStr = l.ToString(CultureInfo.InvariantCulture);
                        }
                        else if (reader.TryGetDecimal(out var dec))
                        {
                            idStr = dec.ToString(CultureInfo.InvariantCulture);
                        }
                        else if (reader.TryGetDouble(out var dbl))
                        {
                            idStr = dbl.ToString(CultureInfo.InvariantCulture);
                        }
                    }
                    else
                    {
                        // invalid id type
                        return false;
                    }
                    break;
                case "result":
                    hasResult = true;
                    SkipJsonValue(ref reader);
                    break;
                case "error":
                    hasError = true;
                    SkipJsonValue(ref reader);
                    break;
                default:
                    // Ignore unknown properties per robustness principle
                    SkipJsonValue(ref reader);
                    break;
            }
        }

        if (!hasJsonRpc || (!hasMethod && !hasResult && !hasError))
            return false;

        // Classify
        // Request: method present, id present and non-null, no result/error
        if (hasMethod && hasIdProp && idStr is not null && !hasResult && !hasError)
        {
            isRequest = true;
            requestIdString = idStr;
            return true;
        }
        // Notification: method present, no id (property absent), and no result/error
        if (hasMethod && !hasIdProp && !hasResult && !hasError)
        {
            isNotificationOrResponse = true;
            requestIdString = null;
            return true;
        }
        // Response (success or error): id present (can be null in some error conditions), result or error present, and no method
        if (!hasMethod && hasIdProp && (hasResult || hasError))
        {
            isNotificationOrResponse = true;
            requestIdString = idStr; // may be null
            return true;
        }

        return false;
    }

    private static void SkipJsonValue(ref Utf8JsonReader reader)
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
            // primitive value is already consumed
        }
    }
}

internal sealed class SseRequestSink : IRequestSink
{
    private readonly PipeWriter _writer;
    public TaskCompletionSource Completed { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public SseRequestSink(PipeWriter writer)
    {
        _writer = writer;
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public void Complete()
    {
        Completed.TrySetResult();
    }

    public async Task SendAsync(
        long eventId,
        ReadOnlyMemory<byte> payload,
        bool complete,
        CancellationToken cancellationToken
    )
    {
        // Compose header in one write: "id: <eventId>\ndata: "
        var idStr = eventId.ToString(CultureInfo.InvariantCulture);
        var header = Encoding.UTF8.GetBytes("id: " + idStr + "\ndata: ");
        await _writer.WriteAsync(header, cancellationToken).ConfigureAwait(false);

        // Write payload and trailer
        await _writer.WriteAsync(payload, cancellationToken).ConfigureAwait(false);
        await _writer.WriteAsync("\n\n"u8.ToArray(), cancellationToken).ConfigureAwait(false);

        await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);

        if (complete)
        {
            Complete();
        }
    }
}
