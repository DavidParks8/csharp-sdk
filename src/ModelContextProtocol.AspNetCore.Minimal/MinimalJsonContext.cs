using System.Text.Json;
using System.Text.Json.Serialization;

namespace ModelContextProtocol.AspNetCore.Minimal;

// Keep consistent with JsonSerializerDefaults.Web used across the SDK
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(SessionMeta))]
[JsonSerializable(typeof(HttpErrorEnvelope))]
[JsonSerializable(typeof(HttpErrorDetail))]
internal sealed partial class MinimalJsonContext : JsonSerializerContext
{
}
