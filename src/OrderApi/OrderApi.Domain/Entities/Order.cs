using OrderApi.Domain.Enums;
using OrderApi.Domain.Exceptions;

namespace OrderApi.Domain.Entities;

/// <summary>
/// Order aggregate root persisted atomically alongside its outbox event.
/// </summary>
public sealed class Order
{
    public Guid Id { get; }
    public Guid CustomerId { get; }
    public decimal Amount { get; }
    public string Currency { get; }
    public OrderStatus Status { get; }
    public DateTimeOffset CreatedAt { get; }
    public DateTimeOffset UpdatedAt { get; }

    public Order(
        Guid id,
        Guid customerId,
        decimal amount,
        string currency,
        OrderStatus status,
        DateTimeOffset createdAt,
        DateTimeOffset updatedAt)
    {
        Id = id;
        CustomerId = customerId;
        Amount = amount;
        Currency = currency;
        Status = status;
        CreatedAt = createdAt;
        UpdatedAt = updatedAt;
    }

    public static Order Create(Guid customerId, decimal amount, string currency, DateTimeOffset utcNow)
    {
        if (customerId == Guid.Empty)
        {
            throw new DomainException("CustomerId must be a non-empty GUID.");
        }

        if (amount <= 0)
        {
            throw new DomainException("Order amount must be greater than zero.");
        }

        if (string.IsNullOrWhiteSpace(currency) || currency.Trim().Length != 3)
        {
            throw new DomainException("Currency must be a valid 3-letter ISO code (e.g., USD, CAD).");
        }

        var normalizedCurrency = currency.Trim().ToUpperInvariant();

        return new Order(
            id: Guid.NewGuid(),
            customerId: customerId,
            amount: decimal.Round(amount, 2, MidpointRounding.ToEven),
            currency: normalizedCurrency,
            status: OrderStatus.Pending,
            createdAt: utcNow,
            updatedAt: utcNow);
    }
}
