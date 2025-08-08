using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Metadata;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Protocol;

namespace Microsoft.AspNetCore.Builder;

public static class McpOrleansEndpointRouteBuilderExtensions
{
    public static IEndpointConventionBuilder MapMcpOrleans(
        this IEndpointRouteBuilder endpoints,
        string pattern = ""
    )
    {
        var handler =
            endpoints.ServiceProvider.GetService<ModelContextProtocol.AspNetCore.Orleans.OrleansStreamableHttpHandler>()
            ?? throw new InvalidOperationException(
                "You must call WithOrleansHttpTransport(). Unable to find required services. Call builder.Services.AddMcpServer().WithOrleansHttpTransport() in application startup code."
            );

        var mcpGroup = endpoints.MapGroup(pattern);
        var httpGroup = mcpGroup
            .MapGroup("")
            .WithDisplayName(b => $"MCP Streamable HTTP (Orleans) | {b.DisplayName}")
            .WithMetadata(
                new ProducesResponseTypeMetadata(
                    StatusCodes.Status404NotFound,
                    typeof(JsonRpcError),
                    contentTypes: ["application/json"]
                )
            );

        httpGroup
            .MapPost("", handler.HandlePostRequestAsync)
            .WithMetadata(new AcceptsMetadata(["application/json"]))
            .WithMetadata(
                new ProducesResponseTypeMetadata(
                    StatusCodes.Status200OK,
                    contentTypes: ["text/event-stream"]
                )
            )
            .WithMetadata(new ProducesResponseTypeMetadata(StatusCodes.Status202Accepted));

        httpGroup
            .MapGet("", handler.HandleGetRequestAsync)
            .WithMetadata(
                new ProducesResponseTypeMetadata(
                    StatusCodes.Status200OK,
                    contentTypes: ["text/event-stream"]
                )
            );
        httpGroup.MapDelete("", handler.HandleDeleteRequestAsync);

        return mcpGroup;
    }
}
