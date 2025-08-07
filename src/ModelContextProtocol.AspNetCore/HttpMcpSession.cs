using Microsoft.Extensions.ObjectPool;
using ModelContextProtocol.AspNetCore.Stateless;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using System.Security.Claims;

namespace ModelContextProtocol.AspNetCore;

internal sealed class HttpMcpSession<TTransport> : IResettable, IAsyncDisposable
    where TTransport : ITransport
{
    private int _referenceCount;
    private int _getRequestStarted;
    private CancellationTokenSource _disposeCts = new();
    private long _lastActivityTicks;

    // Fields that get set during initialization
    private string _sessionId = string.Empty;
    private TTransport _transport = default!;
    private UserIdClaim? _userIdClaim;
    private TimeProvider _timeProvider = TimeProvider.System;

    public string Id => _sessionId;
    public TTransport Transport => _transport;
    public UserIdClaim? UserIdClaim => _userIdClaim;

    public CancellationToken SessionClosed => _disposeCts.Token;

    public bool IsActive => !SessionClosed.IsCancellationRequested && _referenceCount > 0;
    public long LastActivityTicks => _lastActivityTicks;

    private TimeProvider TimeProvider => _timeProvider;

    public IMcpServer? Server { get; set; }
    public Task? ServerRunTask { get; set; }

    public void Initialize(
        string sessionId,
        TTransport transport,
        UserIdClaim? userId,
        TimeProvider timeProvider
    )
    {
        _sessionId = sessionId;
        _transport = transport;
        _userIdClaim = userId;
        _timeProvider = timeProvider;
        _lastActivityTicks = timeProvider.GetTimestamp();
    }

    public bool TryReset()
    {
        try
        {
            // Reset atomic counters
            Interlocked.Exchange(ref _referenceCount, 0);
            Interlocked.Exchange(ref _getRequestStarted, 0);

            // Replace CancellationTokenSource
            var oldCts = Interlocked.Exchange(ref _disposeCts, new CancellationTokenSource());
            oldCts?.Dispose();

            // Clear references to allow GC
            Server = null;
            ServerRunTask = null;

            // Clear initialization fields
            _sessionId = string.Empty;
            _transport = default!;
            _userIdClaim = null;
            _timeProvider = TimeProvider.System;
            _lastActivityTicks = 0;

            return true;
        }
        catch
        {
            return false;
        }
    }

    public IDisposable AcquireReference()
    {
        Interlocked.Increment(ref _referenceCount);
        return new UnreferenceDisposable(this);
    }

    public bool TryStartGetRequest() => Interlocked.Exchange(ref _getRequestStarted, 1) == 0;

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _disposeCts.CancelAsync();

            if (ServerRunTask is not null)
            {
                await ServerRunTask;
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            try
            {
                if (Server is not null)
                {
                    await Server.DisposeAsync();
                }
            }
            finally
            {
                await Transport.DisposeAsync();
                _disposeCts.Dispose();
            }
        }
    }

    public bool HasSameUserId(ClaimsPrincipal user)
        => UserIdClaim == StreamableHttpHandler.GetUserIdClaim(user);

    private sealed class UnreferenceDisposable(HttpMcpSession<TTransport> session) : IDisposable
    {
        public void Dispose()
        {
            if (Interlocked.Decrement(ref session._referenceCount) == 0)
            {
                Interlocked.Exchange(
                    ref session._lastActivityTicks,
                    session.TimeProvider.GetTimestamp()
                );
            }
        }
    }
}
