using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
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

    private sealed class InMemoryOrderStore : IOrderStore
    {
        private readonly Dictionary<string, IdempotencyRecord> _idempotency = new();
        public List<Order> Orders { get; } = [];
        public List<OutboxMessage> OutboxMessages { get; } = [];

        public Task<StoreCreateResult> CreateOrderWithOutboxAsync(
            Order order,
            OutboxMessage outboxMessage,
            IdempotencyRecord idempotencyRecord,
            CancellationToken cancellationToken = default)
        {
            if (_idempotency.TryGetValue(idempotencyRecord.Key, out var existing))
            {
                if (!string.Equals(existing.RequestHash, idempotencyRecord.RequestHash, StringComparison.Ordinal))
                {
                    return Task.FromResult(new StoreCreateResult(
                        StoreCreateOutcome.Conflict,
                        422,
                        "{\"error\":\"idempotency_conflict\"}"));
                }

                return Task.FromResult(new StoreCreateResult(
                    StoreCreateOutcome.Replayed,
                    existing.ResponseStatus,
                    existing.ResponseBody));
            }

            _idempotency[idempotencyRecord.Key] = idempotencyRecord;
            Orders.Add(order);
            OutboxMessages.Add(outboxMessage);

            return Task.FromResult(new StoreCreateResult(
                StoreCreateOutcome.Created,
                idempotencyRecord.ResponseStatus,
                idempotencyRecord.ResponseBody));
        }

        public Task<OrderDto?> GetOrderByIdAsync(Guid orderId, CancellationToken cancellationToken = default)
        {
            var order = Orders.FirstOrDefault(o => o.Id == orderId);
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
