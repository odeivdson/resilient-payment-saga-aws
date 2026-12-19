namespace OrderApi.Domain.Entities;

/// <summary>
/// Stores API idempotency keys and cached responses to prevent duplicate order creation.
/// </summary>
public sealed class IdempotencyRecord
{
    public string CallerId { get; }
    public string Key { get; }
    public string RequestHash { get; }
    public int ResponseStatus { get; }
    public string ResponseBody { get; }
    public DateTimeOffset CreatedAt { get; }
    public DateTimeOffset ExpiresAt { get; }

    public IdempotencyRecord(
        string key,
        string requestHash,
        int responseStatus,
        string responseBody,
        DateTimeOffset createdAt,
        DateTimeOffset expiresAt,
        string callerId = "anonymous")
    {
        CallerId = string.IsNullOrWhiteSpace(callerId) ? "anonymous" : callerId.Trim();
        Key = key;
        RequestHash = requestHash;
        ResponseStatus = responseStatus;
        ResponseBody = responseBody;
        CreatedAt = createdAt;
        ExpiresAt = expiresAt;
    }
}
