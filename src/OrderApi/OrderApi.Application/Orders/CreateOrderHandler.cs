using System.Globalization;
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
public sealed partial class CreateOrderHandler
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
        var callerId = string.IsNullOrWhiteSpace(command.CallerId) ? "anonymous" : command.CallerId.Trim();
        var correlationId = command.CorrelationId is { } cid && cid != Guid.Empty ? cid : Guid.NewGuid();
        var order = Order.Create(command.CustomerId, command.Amount, command.Currency, now, callerId);
        var outboxMessage = OutboxMessage.CreateOrderCreated(order, correlationId, now);

        var requestHash = ComputeRequestHash(command.CustomerId, order.Amount, order.Currency);
        var responseBody = JsonSerializer.Serialize(
            new OrderAcceptedResponse(
                OrderId: order.Id,
                CustomerId: order.CustomerId,
                Amount: order.Amount,
                Currency: order.Currency,
                Status: order.Status.ToString().ToUpperInvariant(),
                CreatedAt: order.CreatedAt),
            ApplicationJsonContext.Default.OrderAcceptedResponse);

        var keyFingerprint = ComputeKeyFingerprint(trimmedKey);
        var idempotencyRecord = new IdempotencyRecord(
            key: trimmedKey,
            requestHash: requestHash,
            responseStatus: 202,
            responseBody: responseBody,
            createdAt: now,
            expiresAt: now.Add(IdempotencyTtl),
            callerId: callerId);

        var storeResult = await _store.CreateOrderWithOutboxAsync(
            order,
            outboxMessage,
            idempotencyRecord,
            cancellationToken);

        switch (storeResult.Outcome)
        {
            case StoreCreateOutcome.Created:
                LogOrderCreated(_logger, order.Id, correlationId, order.Amount, order.Currency);
                return new CreateOrderResult(storeResult.StatusCode, storeResult.ResponseBody, IsReplay: false, IsConflict: false, correlationId);

            case StoreCreateOutcome.Replayed:
                LogIdempotentReplay(_logger, keyFingerprint, correlationId);
                return new CreateOrderResult(storeResult.StatusCode, storeResult.ResponseBody, IsReplay: true, IsConflict: false, correlationId);

            case StoreCreateOutcome.Conflict:
                LogIdempotencyConflict(_logger, keyFingerprint, correlationId);
                return new CreateOrderResult(422, storeResult.ResponseBody, IsReplay: false, IsConflict: true, correlationId);

            default:
                throw new InvalidOperationException($"Unsupported store outcome: {storeResult.Outcome}");
        }
    }

    public static string ComputeRequestHash(Guid customerId, decimal amount, string currency)
    {
        var canonical = string.Create(
            CultureInfo.InvariantCulture,
            $"{customerId:D}|{amount:F2}|{currency.Trim().ToUpperInvariant()}");
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return Convert.ToHexStringLower(bytes);
    }

    public static string ComputeKeyFingerprint(string idempotencyKey)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(idempotencyKey));
        return Convert.ToHexStringLower(bytes)[..12];
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Order created with outbox event. OrderId={OrderId} CorrelationId={CorrelationId} Amount={Amount} Currency={Currency}")]
    private static partial void LogOrderCreated(ILogger logger, Guid orderId, Guid correlationId, decimal amount, string currency);

    [LoggerMessage(Level = LogLevel.Information, Message = "Idempotent replay served. IdempotencyKeyHash={IdempotencyKeyHash} CorrelationId={CorrelationId}")]
    private static partial void LogIdempotentReplay(ILogger logger, string idempotencyKeyHash, Guid correlationId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Idempotency key conflict detected. IdempotencyKeyHash={IdempotencyKeyHash} CorrelationId={CorrelationId}")]
    private static partial void LogIdempotencyConflict(ILogger logger, string idempotencyKeyHash, Guid correlationId);
}
