namespace OrderApi.Domain.Enums;

/// <summary>
/// Lifecycle states for a payment-backed order in the saga.
/// </summary>
public enum OrderStatus
{
    Pending = 0,
    Paid = 1,
    Failed = 2
}
