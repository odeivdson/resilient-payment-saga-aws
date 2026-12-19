using System.Globalization;
using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
using OrderApi.Application.Security;
using OrderApi.Domain.Entities;
using OrderApi.Domain.Exceptions;

namespace OrderApi.UnitTests;

public sealed class CreateOrderHandlerTests
{
    [Fact]
    public async Task HandleAsync_CreatesOrderAndOutboxMessage_WhenIdempotencyKeyIsNew()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var correlationId = Guid.NewGuid();
        var command = new CreateOrderCommand(
            IdempotencyKey: "req-001",
            CustomerId: Guid.NewGuid(),
            Amount: 149.90m,
            Currency: "cad",
            CorrelationId: correlationId);

        var result = await handler.HandleAsync(command);

        Assert.Equal(202, result.StatusCode);
        Assert.False(result.IsReplay);
        Assert.False(result.IsConflict);
        Assert.Single(store.Orders);
        Assert.Single(store.OutboxMessages);
        Assert.Equal("OrderCreated", store.OutboxMessages[0].EventType);
        Assert.Contains(correlationId.ToString(), store.OutboxMessages[0].Payload);
        Assert.Equal("CAD", store.Orders[0].Currency);
    }

    [Fact]
    public async Task HandleAsync_ReplaysStoredResponse_WhenSameKeyAndPayload()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var customerId = Guid.NewGuid();
        var command = new CreateOrderCommand("req-002", customerId, 99.50m, "USD");

        var first = await handler.HandleAsync(command);
        var second = await handler.HandleAsync(command);

        Assert.Equal(202, first.StatusCode);
        Assert.False(first.IsReplay);
        Assert.Equal(202, second.StatusCode);
        Assert.True(second.IsReplay);
        Assert.Equal(first.ResponseBody, second.ResponseBody);
        Assert.Single(store.Orders);
        Assert.Single(store.OutboxMessages);
    }

    [Fact]
    public async Task HandleAsync_ReturnsConflict_WhenSameKeyWithDifferentPayload()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var customerId = Guid.NewGuid();

        await handler.HandleAsync(new CreateOrderCommand("req-003", customerId, 50.00m, "USD"));
        var second = await handler.HandleAsync(new CreateOrderCommand("req-003", customerId, 75.00m, "USD"));

        Assert.Equal(422, second.StatusCode);
        Assert.True(second.IsConflict);
        Assert.False(second.IsReplay);
        Assert.Single(store.Orders);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(0.001)]
    [InlineData(10.005)]
    [InlineData(10.123)]
    [InlineData(-10.5)]
    [InlineData(1000000.01)]
    public async Task HandleAsync_ThrowsInvalidOrderAmountException_WhenAmountIsOutOfRange(decimal invalidAmount)
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var command = new CreateOrderCommand("req-004", Guid.NewGuid(), invalidAmount, "USD");

        var ex = await Assert.ThrowsAsync<InvalidOrderAmountException>(() => handler.HandleAsync(command));
        Assert.Equal("invalid_order_amount", ex.ErrorCode);
        Assert.Empty(store.Orders);
    }

    [Theory]
    [InlineData("")]
    [InlineData("US")]
    [InlineData("USDD")]
    [InlineData("123")]
    [InlineData("US$")]
    public async Task HandleAsync_ThrowsInvalidCurrencyException_WhenCurrencyIsInvalid(string invalidCurrency)
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var command = new CreateOrderCommand("req-005", Guid.NewGuid(), 10m, invalidCurrency);

        var ex = await Assert.ThrowsAsync<InvalidCurrencyException>(() => handler.HandleAsync(command));
        Assert.Equal("invalid_currency", ex.ErrorCode);
        Assert.Empty(store.Orders);
    }

    [Fact]
    public async Task HandleAsync_ThrowsInvalidCustomerException_WhenCustomerIdIsEmpty()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var command = new CreateOrderCommand("req-006", Guid.Empty, 10m, "USD");

        var ex = await Assert.ThrowsAsync<InvalidCustomerException>(() => handler.HandleAsync(command));
        Assert.Equal("invalid_customer", ex.ErrorCode);
        Assert.Empty(store.Orders);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("bad\nkey")]
    public async Task HandleAsync_ThrowsInvalidIdempotencyKeyException_WhenKeyIsInvalid(string invalidKey)
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var command = new CreateOrderCommand(invalidKey, Guid.NewGuid(), 10m, "USD");

        var ex = await Assert.ThrowsAsync<InvalidIdempotencyKeyException>(() => handler.HandleAsync(command));
        Assert.Equal("invalid_idempotency_key", ex.ErrorCode);
        Assert.Empty(store.Orders);
    }

    [Fact]
    public async Task HandleAsync_ThrowsInvalidIdempotencyKeyException_WhenKeyExceeds128Chars()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var command = new CreateOrderCommand(new string('a', 129), Guid.NewGuid(), 10m, "USD");

        await Assert.ThrowsAsync<InvalidIdempotencyKeyException>(() => handler.HandleAsync(command));
        Assert.Empty(store.Orders);
    }

    [Fact]
    public void ComputeRequestHash_IsCultureInvariant()
    {
        var customerId = Guid.Parse("11111111-1111-1111-1111-111111111111");
        var previous = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("en-US");
            var usHash = CreateOrderHandler.ComputeRequestHash(customerId, 125.50m, "cad");

            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("pt-BR");
            var brHash = CreateOrderHandler.ComputeRequestHash(customerId, 125.50m, "CAD");

            Assert.Equal(usHash, brHash);
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    [Fact]
    public async Task HandleAsync_ScopesIdempotencyByCallerId()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);
        var customerId = Guid.NewGuid();

        var first = await handler.HandleAsync(new CreateOrderCommand("shared-key", customerId, 20m, "USD", CallerId: "tenant-a"));
        var second = await handler.HandleAsync(new CreateOrderCommand("shared-key", customerId, 99m, "USD", CallerId: "tenant-b"));

        Assert.Equal(202, first.StatusCode);
        Assert.False(first.IsReplay);
        Assert.Equal(202, second.StatusCode);
        Assert.False(second.IsReplay);
        Assert.Equal(2, store.Orders.Count);
    }

    [Fact]
    public async Task HandleAsync_ReplacesExpiredIdempotencyRecord()
    {
        var store = new InMemoryOrderStore();
        var clock = new FixedTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var handler = new CreateOrderHandler(store, clock);
        var customerId = Guid.NewGuid();

        var first = await handler.HandleAsync(new CreateOrderCommand("exp-key", customerId, 10m, "USD"));
        clock.Advance(TimeSpan.FromHours(25));
        var second = await handler.HandleAsync(new CreateOrderCommand("exp-key", customerId, 20m, "USD"));

        Assert.Equal(202, first.StatusCode);
        Assert.Equal(202, second.StatusCode);
        Assert.False(second.IsReplay);
        Assert.False(second.IsConflict);
        Assert.Equal(2, store.Orders.Count);
    }

    [Fact]
    public void ComputeKeyFingerprint_DoesNotExposeRawKeyAndIsDeterministic()
    {
        const string rawKey = "super-sensitive-client-key-123";
        var fp1 = CreateOrderHandler.ComputeKeyFingerprint(rawKey);
        var fp2 = CreateOrderHandler.ComputeKeyFingerprint(rawKey);

        Assert.Equal(fp1, fp2);
        Assert.Equal(12, fp1.Length);
        Assert.DoesNotContain(rawKey, fp1);
    }

    [Fact]
    public async Task GetOrderByIdAsync_EnforcesCallerIdTenantIsolation()
    {
        var store = new InMemoryOrderStore();
        var handler = new CreateOrderHandler(store);

        await handler.HandleAsync(new CreateOrderCommand("iso-1", Guid.NewGuid(), 42m, "USD", CallerId: "tenant-a"));
        var orderId = store.Orders[0].Id;

        var ownerView = await store.GetOrderByIdAsync(orderId, "tenant-a");
        var otherTenantView = await store.GetOrderByIdAsync(orderId, "tenant-b");

        Assert.NotNull(ownerView);
        Assert.Null(otherTenantView);
    }

    [Fact]
    public void ApiKeyAuthenticator_ValidatesKeysWithCallerResolution()
    {
        var keys = ApiKeyAuthenticator.ParseApiKeys("tenant-a:secret-a,tenant-b:secret-b");

        var (okMissing, _) = ApiKeyAuthenticator.Authenticate(authRequired: true, null, keys);
        var (okWrong, _) = ApiKeyAuthenticator.Authenticate(authRequired: true, "wrong", keys);
        var (okValid, caller) = ApiKeyAuthenticator.Authenticate(authRequired: true, "secret-b", keys);
        var (okAnon, anonCaller) = ApiKeyAuthenticator.Authenticate(authRequired: false, null, keys);

        Assert.False(okMissing);
        Assert.False(okWrong);
        Assert.True(okValid);
        Assert.Equal("tenant-b", caller);
        Assert.True(okAnon);
        Assert.Equal("anonymous", anonCaller);
    }

    private sealed class FixedTimeProvider(DateTimeOffset initial) : TimeProvider
    {
        private DateTimeOffset _now = initial;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
    }

    private sealed class InMemoryOrderStore : IOrderStore
    {
        private readonly Dictionary<(string CallerId, string Key), IdempotencyRecord> _idempotency = new();
        public List<Order> Orders { get; } = [];
        public List<OutboxMessage> OutboxMessages { get; } = [];

        public Task<StoreCreateResult> CreateOrderWithOutboxAsync(
            Order order,
            OutboxMessage outboxMessage,
            IdempotencyRecord idempotencyRecord,
            CancellationToken cancellationToken = default)
        {
            var compositeKey = (idempotencyRecord.CallerId, idempotencyRecord.Key);
            if (_idempotency.TryGetValue(compositeKey, out var existing) &&
                existing.ExpiresAt > idempotencyRecord.CreatedAt)
            {
                if (!string.Equals(existing.RequestHash, idempotencyRecord.RequestHash, StringComparison.Ordinal))
                {
                    return Task.FromResult(new StoreCreateResult(
                        StoreCreateOutcome.Conflict,
                        422,
                        "Idempotency-Key was already used with a different request payload."));
                }

                return Task.FromResult(new StoreCreateResult(
                    StoreCreateOutcome.Replayed,
                    existing.ResponseStatus,
                    existing.ResponseBody));
            }

            _idempotency[compositeKey] = idempotencyRecord;
            Orders.Add(order);
            OutboxMessages.Add(outboxMessage);

            return Task.FromResult(new StoreCreateResult(
                StoreCreateOutcome.Created,
                idempotencyRecord.ResponseStatus,
                idempotencyRecord.ResponseBody));
        }

        public Task<OrderDto?> GetOrderByIdAsync(
            Guid orderId,
            string callerId = "anonymous",
            CancellationToken cancellationToken = default)
        {
            var normalizedCaller = string.IsNullOrWhiteSpace(callerId) ? "anonymous" : callerId.Trim();
            var order = Orders.FirstOrDefault(o =>
                o.Id == orderId &&
                string.Equals(o.CallerId, normalizedCaller, StringComparison.Ordinal));
            if (order is null)
            {
                return Task.FromResult<OrderDto?>(null);
            }

            return Task.FromResult<OrderDto?>(new OrderDto(
                order.Id,
                order.CustomerId,
                order.Amount,
                order.Currency,
                order.Status.ToString().ToUpperInvariant(),
                order.CreatedAt,
                order.UpdatedAt));
        }
    }
}
