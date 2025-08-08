using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace ModelContextProtocol.AspNetCore.Minimal;

internal sealed class SessionIdleReaper(
    SessionDispatcherManager manager,
    TimeProvider timeProvider,
    ILogger<SessionIdleReaper> logger
) : BackgroundService
{
    private static readonly TimeSpan CheckInterval = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan IdleThreshold = TimeSpan.FromMinutes(30);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.SessionIdleReaperStarted(timeProvider.GetUtcNow());
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(CheckInterval, stoppingToken);
                var now = timeProvider.GetUtcNow();
                foreach (var d in manager.All)
                {
                    if (now - d.LastActivity > IdleThreshold)
                    {
                        if (manager.TryRemove(d.SessionId, out var disp) && disp is not null)
                        {
                            logger.ReapingIdleSession(d.SessionId);
                            disp.Stop();
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.SessionIdleReaperLoopError(ex);
            }
        }
    }
}
