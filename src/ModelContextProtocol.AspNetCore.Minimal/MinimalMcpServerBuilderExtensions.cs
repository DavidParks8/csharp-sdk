using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace ModelContextProtocol.AspNetCore.Minimal;

public static class MinimalMcpServerBuilderExtensions
{
    public static IMcpServerBuilder WithMinimalHttpTransport(this IMcpServerBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddSingleton<MinimalStreamableHttpHandler>();
        builder.Services.AddMemoryCache();
        builder.Services.TryAddSingleton<InMemorySessionMessenger>();
        builder.Services.TryAddSingleton<ISessionMessageForwarder>(sp =>
            sp.GetRequiredService<InMemorySessionMessenger>()
        );
        builder.Services.TryAddSingleton<ISessionMessageReceiver>(sp =>
            sp.GetRequiredService<InMemorySessionMessenger>()
        );
        builder.Services.TryAddSingleton<ISessionStore, DefaultSessionStore>();
        return builder;
    }
}
