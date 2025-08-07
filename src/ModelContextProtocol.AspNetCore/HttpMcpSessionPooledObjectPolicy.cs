using Microsoft.Extensions.ObjectPool;
using ModelContextProtocol.Server;

namespace ModelContextProtocol.AspNetCore;

internal sealed class HttpMcpSessionPooledObjectPolicy : IPooledObjectPolicy<HttpMcpSession<StreamableHttpServerTransport>>
{
    public HttpMcpSession<StreamableHttpServerTransport> Create()
    {
        // Create session with default constructor - will be initialized when retrieved from pool
        return new HttpMcpSession<StreamableHttpServerTransport>();
    }

    public bool Return(HttpMcpSession<StreamableHttpServerTransport> obj)
    {
        // Try to reset the session for reuse
        return obj.TryReset();
    }
}
