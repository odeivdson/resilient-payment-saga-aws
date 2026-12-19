namespace OrderApi.Application.Orders;

public sealed record CreateOrderCommand(
    string IdempotencyKey,
    Guid CustomerId,
    decimal Amount,
    string Currency,
    Guid? CorrelationId = null,
    string CallerId = "anonymous");
