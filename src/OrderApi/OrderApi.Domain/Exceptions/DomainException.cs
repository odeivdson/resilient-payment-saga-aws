namespace OrderApi.Domain.Exceptions;

/// <summary>
/// Base exception for domain invariant and business-rule violations.
/// </summary>
public abstract class DomainException : Exception
{
    public string ErrorCode { get; }

    protected DomainException(string errorCode, string message) : base(message)
    {
        ErrorCode = errorCode;
    }
}

public sealed class InvalidCustomerException : DomainException
{
    public InvalidCustomerException()
        : base("invalid_customer", "CustomerId must be a non-empty GUID.")
    {
    }
}

public sealed class InvalidOrderAmountException : DomainException
{
    public InvalidOrderAmountException(string message)
        : base("invalid_order_amount", message)
    {
    }
}

public sealed class InvalidCurrencyException : DomainException
{
    public InvalidCurrencyException()
        : base("invalid_currency", "Currency must be a valid 3-letter ISO-4217 alphabetic code (e.g., USD, CAD).")
    {
    }
}

public sealed class InvalidIdempotencyKeyException : DomainException
{
    public InvalidIdempotencyKeyException(string message)
        : base("invalid_idempotency_key", message)
    {
    }
}
