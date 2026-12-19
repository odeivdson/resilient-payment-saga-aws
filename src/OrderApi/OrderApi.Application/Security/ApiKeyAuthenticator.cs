using System.Security.Cryptography;
using System.Text;

namespace OrderApi.Application.Security;

/// <summary>
/// Constant-time API key authenticator used to resolve caller identity for tenant isolation.
/// </summary>
public static class ApiKeyAuthenticator
{
    public static Dictionary<string, byte[]> ParseApiKeys(string? raw)
    {
        var map = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        if (string.IsNullOrWhiteSpace(raw))
        {
            return map;
        }

        foreach (var entry in raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var sep = entry.IndexOf(':');
            if (sep <= 0 || sep >= entry.Length - 1)
            {
                continue;
            }
            var caller = entry[..sep].Trim();
            var secret = entry[(sep + 1)..].Trim();
            if (caller.Length > 0 && secret.Length > 0)
            {
                map[caller] = Encoding.UTF8.GetBytes(secret);
            }
        }

        return map;
    }

    public static (bool IsAuthorized, string CallerId) Authenticate(
        bool authRequired,
        string? providedApiKey,
        IReadOnlyDictionary<string, byte[]> configuredKeys)
    {
        if (!authRequired && string.IsNullOrWhiteSpace(providedApiKey))
        {
            return (true, "anonymous");
        }

        if (string.IsNullOrWhiteSpace(providedApiKey))
        {
            return (false, string.Empty);
        }

        var providedBytes = Encoding.UTF8.GetBytes(providedApiKey.Trim());
        foreach (var (caller, expectedBytes) in configuredKeys)
        {
            if (CryptographicOperations.FixedTimeEquals(providedBytes, expectedBytes))
            {
                return (true, caller);
            }
        }

        return (false, string.Empty);
    }
}
