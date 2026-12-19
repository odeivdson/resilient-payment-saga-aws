using OrderApi.Domain.Entities;

namespace OrderApi.Application.Abstractions;

public enum StoreCreateOutcome
{
    Created = 0,
    Replayed = 1,
    Conflict = 2
}

public sealed record StoreCreateResult(
    StoreCreateOutcome Outcome,
    int StatusCode,
    string ResponseBody);

/// <summary>
/// Persistence boundary for atomic Order + Outbox + Idempotency operations.
/// </summary>
public interface IOrderStore
{
    Task<StoreCreateResult> CreateOrderWithOutboxAsync(
        Order order,
        OutboxMessage outboxMessage,
        IdempotencyRecord idempotencyRecord,
        CancellationToken cancellationToken = default);

    Task<Orders.OrderDto?> GetOrderByIdAsync(
        Guid orderId,
        string callerId = "anonymous",
        CancellationToken cancellationToken = default);
}
