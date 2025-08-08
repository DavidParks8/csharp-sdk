using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;

namespace ModelContextProtocol.AspNetCore.Minimal;

internal static class IdentityHasher
{
    internal sealed record Identity(string Canonical, string Hash);

    public static Identity? Compute(ClaimsPrincipal user)
    {
        if (user?.Identity?.IsAuthenticated != true)
            return null;
        var claim =
            user.FindFirst(ClaimTypes.NameIdentifier)
            ?? user.FindFirst("sub")
            ?? user.FindFirst(ClaimTypes.Upn);
        if (claim is null)
            return null;
        var canonical = $"{claim.Type}|{claim.Issuer}|{claim.Value}";
        var bytes = Encoding.UTF8.GetBytes(canonical);
        var hashBytes = SHA256.HashData(bytes);
        var b64url = Convert
            .ToBase64String(hashBytes)
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');
        return new Identity(canonical, b64url);
    }
}
