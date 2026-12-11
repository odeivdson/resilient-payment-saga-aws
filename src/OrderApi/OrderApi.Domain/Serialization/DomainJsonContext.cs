using System.Text.Json.Serialization;

namespace OrderApi.Domain.Serialization;

public sealed record OrderCreatedEventPayload(
    Guid EventId,
    string EventType,
    Guid CorrelationId,
    Guid OrderId,
    Guid CustomerId,
    decimal Amount,
    string Currency,
    DateTimeOffset OccurredAt);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(OrderCreatedEventPayload))]
public partial class DomainJsonContext : JsonSerializerContext
{
}
