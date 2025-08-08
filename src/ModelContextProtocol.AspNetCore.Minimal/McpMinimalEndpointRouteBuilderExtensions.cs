using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Metadata;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Protocol;

namespace Microsoft.AspNetCore.Builder;

public static class McpMinimalEndpointRouteBuilderExtensions
{
    public static IEndpointConventionBuilder MapMcpMinimal(
        this IEndpointRouteBuilder endpoints,
        string pattern = ""
    )
    {
        var handler =
            endpoints.ServiceProvider.GetService<ModelContextProtocol.AspNetCore.Minimal.MinimalStreamableHttpHandler>()
            ?? throw new InvalidOperationException(
                "You must call WithMinimalHttpTransport(). Call builder.Services.AddMcpServer().WithMinimalHttpTransport() in startup."
            );

        var mcpGroup = endpoints.MapGroup(pattern);
        var httpGroup = mcpGroup
            .MapGroup("")
            .WithDisplayName(b => $"MCP Streamable HTTP (Minimal) | {b.DisplayName}")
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
            // Requests can stream SSE (200) or return 202 for notifications/responses
            .WithMetadata(
                new ProducesResponseTypeMetadata(
                    StatusCodes.Status200OK,
                    contentTypes: ["text/event-stream"]
                )
            )
            .WithMetadata(new ProducesResponseTypeMetadata(StatusCodes.Status202Accepted));

        // Disable unsolicited GET/SSE per requirement (405)
        httpGroup
            .MapGet("", handler.HandleGetRequestAsync)
            .WithMetadata(new ProducesResponseTypeMetadata(StatusCodes.Status405MethodNotAllowed));

        httpGroup
            .MapDelete("", handler.HandleDeleteRequestAsync)
            .WithMetadata(new ProducesResponseTypeMetadata(StatusCodes.Status200OK));

        return mcpGroup;
    }
}
