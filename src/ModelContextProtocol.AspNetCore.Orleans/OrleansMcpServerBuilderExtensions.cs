using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace ModelContextProtocol.AspNetCore.Orleans;

public static class OrleansMcpServerBuilderExtensions
{
    public static IMcpServerBuilder WithOrleansHttpTransport(this IMcpServerBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.TryAddSingleton<OrleansStreamableHttpHandler>();
        builder.Services.TryAddSingleton(TimeProvider.System);

        return builder;
    }
}
