using System.Globalization;
using OrderApi.Domain.Enums;
using OrderApi.Domain.Exceptions;

namespace OrderApi.Domain.Entities;

/// <summary>
/// Order aggregate root persisted atomically alongside its outbox event.
/// </summary>
public sealed class Order
{
    public const decimal MaxOrderAmount = 1_000_000.00m;

    public Guid Id { get; }
    public Guid CustomerId { get; }
    public string CallerId { get; }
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
        DateTimeOffset updatedAt,
        string callerId = "anonymous")
    {
        Id = id;
        CustomerId = customerId;
        CallerId = string.IsNullOrWhiteSpace(callerId) ? "anonymous" : callerId.Trim();
        Amount = amount;
        Currency = currency;
        Status = status;
        CreatedAt = createdAt;
        UpdatedAt = updatedAt;
    }

    public static Order Create(Guid customerId, decimal amount, string currency, DateTimeOffset utcNow, string callerId = "anonymous")
    {
        if (customerId == Guid.Empty)
        {
            throw new InvalidCustomerException();
        }

        if (amount <= 0)
        {
            throw new InvalidOrderAmountException("Order amount must be at least 0.01.");
        }

        if (decimal.Round(amount, 2, MidpointRounding.ToEven) != amount)
        {
            throw new InvalidOrderAmountException("Order amount must have at most 2 decimal places.");
        }

        var roundedAmount = amount;
        if (roundedAmount > MaxOrderAmount)
        {
            throw new InvalidOrderAmountException(
                string.Create(CultureInfo.InvariantCulture, $"Order amount must not exceed {MaxOrderAmount:F2}."));
        }

        if (string.IsNullOrWhiteSpace(currency))
        {
            throw new InvalidCurrencyException();
        }

        var normalizedCurrency = currency.Trim().ToUpperInvariant();
        if (normalizedCurrency.Length != 3 ||
            !char.IsAsciiLetterUpper(normalizedCurrency[0]) ||
            !char.IsAsciiLetterUpper(normalizedCurrency[1]) ||
            !char.IsAsciiLetterUpper(normalizedCurrency[2]))
        {
            throw new InvalidCurrencyException();
        }

        return new Order(
            id: Guid.NewGuid(),
            customerId: customerId,
            amount: roundedAmount,
            currency: normalizedCurrency,
            status: OrderStatus.Pending,
            createdAt: utcNow,
            updatedAt: utcNow,
            callerId: callerId);
    }
}
