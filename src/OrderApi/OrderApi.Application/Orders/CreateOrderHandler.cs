using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using OrderApi.Application.Abstractions;
using OrderApi.Domain.Entities;
using OrderApi.Domain.Exceptions;

namespace OrderApi.Application.Orders;

/// <summary>
/// Handles order creation with deterministic request hashing, idempotency enforcement,
/// and transactional outbox message creation.
/// </summary>
public sealed class CreateOrderHandler
{
    private static readonly TimeSpan IdempotencyTtl = TimeSpan.FromHours(24);
    private readonly IOrderStore _store;
    private readonly TimeProvider _timeProvider;

    public CreateOrderHandler(IOrderStore store, TimeProvider? timeProvider = null)
    {
        _store = store;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task<CreateOrderResult> HandleAsync(
        CreateOrderCommand command,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(command.IdempotencyKey))
        {
            throw new DomainException("Idempotency-Key header is required.");
        }

        var trimmedKey = command.IdempotencyKey.Trim();
        if (trimmedKey.Length > 128)
        {
            throw new DomainException("Idempotency-Key must not exceed 128 characters.");
        }

        var now = _timeProvider.GetUtcNow();
        var correlationId = command.CorrelationId is { } cid && cid != Guid.Empty ? cid : Guid.NewGuid();
        var order = Order.Create(command.CustomerId, command.Amount, command.Currency, now);
        var outboxMessage = OutboxMessage.CreateOrderCreated(order, correlationId, now);

        var requestHash = ComputeRequestHash(command.CustomerId, order.Amount, order.Currency);
        var responseBody = JsonSerializer.Serialize(new
        {
            orderId = order.Id,
            customerId = order.CustomerId,
            amount = order.Amount,
            currency = order.Currency,
            status = order.Status.ToString().ToUpperInvariant(),
            createdAt = order.CreatedAt
        });

        var idempotencyRecord = new IdempotencyRecord(
            key: trimmedKey,
            requestHash: requestHash,
            responseStatus: 202,
            responseBody: responseBody,
            createdAt: now,
            expiresAt: now.Add(IdempotencyTtl));

        var storeResult = await _store.CreateOrderWithOutboxAsync(
            order,
            outboxMessage,
            idempotencyRecord,
            cancellationToken);

        return storeResult.Outcome switch
        {
            StoreCreateOutcome.Created => new CreateOrderResult(storeResult.StatusCode, storeResult.ResponseBody, IsReplay: false, IsConflict: false),
            StoreCreateOutcome.Replayed => new CreateOrderResult(storeResult.StatusCode, storeResult.ResponseBody, IsReplay: true, IsConflict: false),
            StoreCreateOutcome.Conflict => new CreateOrderResult(422, storeResult.ResponseBody, IsReplay: false, IsConflict: true),
            _ => throw new InvalidOperationException($"Unsupported store outcome: {storeResult.Outcome}")
        };
    }

    public static string ComputeRequestHash(Guid customerId, decimal amount, string currency)
    {
        var canonical = $"{customerId:D}|{amount:F2}|{currency.Trim().ToUpperInvariant()}";
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return Convert.ToHexStringLower(bytes);
    }
}
