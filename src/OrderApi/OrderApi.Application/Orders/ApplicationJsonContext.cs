using System.Text.Json.Serialization;

namespace OrderApi.Application.Orders;

public sealed record OrderAcceptedResponse(
    Guid OrderId,
    Guid CustomerId,
    decimal Amount,
    string Currency,
    string Status,
    DateTimeOffset CreatedAt);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(OrderAcceptedResponse))]
public partial class ApplicationJsonContext : JsonSerializerContext
{
}
