using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace ModelContextProtocol.AspNetCore.Minimal;

public static class MinimalMcpServerBuilderExtensions
{
    public static IMcpServerBuilder WithMinimalHttpTransport(this IMcpServerBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddSingleton<MinimalStreamableHttpHandler>();
        builder.Services.TryAddSingleton<SessionDispatcherManager>();
        builder.Services.AddHostedService<SessionIdleReaper>();
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<ISessionStore, DistributedSessionStore>();
        builder.Services.AddDistributedMemoryCache();
        // Default to in-memory backplane; users can replace IBackplane via DI for distributed scenarios
        builder.Services.TryAddSingleton<IBackplane, InMemoryBackplane>();
        return builder;
    }
}
