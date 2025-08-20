using System;
using Microsoft.Extensions.Logging;

namespace ModelContextProtocol.AspNetCore.Minimal;

internal static partial class MinimalTransportLog
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Debug, Message = "Minimal Handle POST at {time}")]
    public static partial void MinimalHandlePost(this ILogger logger, DateTimeOffset time);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Debug,
        Message = "Minimal Handle DELETE at {time}"
    )]
    public static partial void MinimalHandleDelete(this ILogger logger, DateTimeOffset time);

    [LoggerMessage(
        EventId = 3,
        Level = LogLevel.Debug,
        Message = "SessionIdleReaper started at {time}"
    )]
    public static partial void SessionIdleReaperStarted(this ILogger logger, DateTimeOffset time);

    [LoggerMessage(
        EventId = 4,
        Level = LogLevel.Information,
        Message = "Reaping idle session {sid}"
    )]
    public static partial void ReapingIdleSession(this ILogger logger, string sid);

    [LoggerMessage(EventId = 5, Level = LogLevel.Error, Message = "SessionIdleReaper loop error")]
    public static partial void SessionIdleReaperLoopError(this ILogger logger, Exception exception);
}
