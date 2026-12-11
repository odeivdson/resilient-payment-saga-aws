namespace OrderApi.Domain.Exceptions;

/// <summary>
/// Represents a business rule or invariant violation in the domain layer.
/// </summary>
public sealed class DomainException : Exception
{
    public DomainException(string message) : base(message)
    {
    }
}
