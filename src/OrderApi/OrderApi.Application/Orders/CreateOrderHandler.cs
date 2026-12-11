using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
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
    private readonly ILogger<CreateOrderHandler> _logger;

    public CreateOrderHandler(
        IOrderStore store,
        TimeProvider? timeProvider = null,
        ILogger<CreateOrderHandler>? logger = null)
    {
        _store = store;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<CreateOrderHandler>.Instance;
    }

    public async Task<CreateOrderResult> HandleAsync(
        CreateOrderCommand command,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(command.IdempotencyKey))
        {
            throw new InvalidIdempotencyKeyException("Idempotency-Key header is required.");
        }

        var trimmedKey = command.IdempotencyKey.Trim();
        if (trimmedKey.Length > 128 || trimmedKey.Any(char.IsControl))
        {
            throw new InvalidIdempotencyKeyException("Idempotency-Key must be 1-128 printable characters.");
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

        switch (storeResult.Outcome)
        {
            case StoreCreateOutcome.Created:
                _logger.LogInformation(
                    "Order created with outbox event. OrderId={OrderId} CorrelationId={CorrelationId} Amount={Amount} Currency={Currency}",
                    order.Id, correlationId, order.Amount, order.Currency);
                return new CreateOrderResult(storeResult.StatusCode, storeResult.ResponseBody, IsReplay: false, IsConflict: false, correlationId);

            case StoreCreateOutcome.Replayed:
                _logger.LogInformation(
                    "Idempotent replay served. IdempotencyKey={IdempotencyKey} CorrelationId={CorrelationId}",
                    trimmedKey, correlationId);
                return new CreateOrderResult(storeResult.StatusCode, storeResult.ResponseBody, IsReplay: true, IsConflict: false, correlationId);

            case StoreCreateOutcome.Conflict:
                _logger.LogWarning(
                    "Idempotency key conflict detected. IdempotencyKey={IdempotencyKey} CorrelationId={CorrelationId}",
                    trimmedKey, correlationId);
                return new CreateOrderResult(422, storeResult.ResponseBody, IsReplay: false, IsConflict: true, correlationId);

            default:
                throw new InvalidOperationException($"Unsupported store outcome: {storeResult.Outcome}");
        }
    }

    public static string ComputeRequestHash(Guid customerId, decimal amount, string currency)
    {
        var canonical = $"{customerId:D}|{amount:F2}|{currency.Trim().ToUpperInvariant()}";
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return Convert.ToHexStringLower(bytes);
    }
}
