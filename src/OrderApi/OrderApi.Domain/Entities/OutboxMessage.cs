using System.Text.Json;
using OrderApi.Domain.Serialization;

namespace OrderApi.Domain.Entities;

/// <summary>
/// Transactional outbox record written in the same DB transaction as the Order aggregate.
/// </summary>
public sealed class OutboxMessage
{
    public Guid Id { get; }
    public string AggregateType { get; }
    public Guid AggregateId { get; }
    public string EventType { get; }
    public string Payload { get; }
    public DateTimeOffset CreatedAt { get; }
    public DateTimeOffset? PublishedAt { get; }

    public OutboxMessage(
        Guid id,
        string aggregateType,
        Guid aggregateId,
        string eventType,
        string payload,
        DateTimeOffset createdAt,
        DateTimeOffset? publishedAt = null)
    {
        Id = id;
        AggregateType = aggregateType;
        AggregateId = aggregateId;
        EventType = eventType;
        Payload = payload;
        CreatedAt = createdAt;
        PublishedAt = publishedAt;
    }

    public static OutboxMessage CreateOrderCreated(Order order, Guid correlationId, DateTimeOffset utcNow)
    {
        var eventId = Guid.NewGuid();
        var payload = JsonSerializer.Serialize(
            new OrderCreatedEventPayload(
                EventId: eventId,
                EventType: "OrderCreated",
                CorrelationId: correlationId,
                OrderId: order.Id,
                CustomerId: order.CustomerId,
                Amount: order.Amount,
                Currency: order.Currency,
                OccurredAt: utcNow),
            DomainJsonContext.Default.OrderCreatedEventPayload);

        return new OutboxMessage(
            id: eventId,
            aggregateType: "Order",
            aggregateId: order.Id,
            eventType: "OrderCreated",
            payload: payload,
            createdAt: utcNow);
    }
}
