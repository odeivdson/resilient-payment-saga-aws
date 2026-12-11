using Microsoft.AspNetCore.Mvc;
using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
using OrderApi.Domain.Exceptions;
using OrderApi.Infrastructure;
using OrderApi.Infrastructure.Persistence;

var builder = WebApplication.CreateBuilder(args);

var connectionString =
    Environment.GetEnvironmentVariable("POSTGRES_CONNECTION_STRING")
    ?? builder.Configuration.GetConnectionString("Postgres")
    ?? "Host=localhost;Port=5432;Database=payment_saga;Username=postgres;Password=postgres";

builder.Services.AddOrderInfrastructure(connectionString);

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var initializer = scope.ServiceProvider.GetRequiredService<DatabaseInitializer>();
    await initializer.InitializeAsync();
}

app.MapGet("/health", () => Results.Ok(new { status = "healthy", service = "order-api" }));

app.MapPost("/api/v1/orders", async (
    HttpContext httpContext,
    [FromBody] CreateOrderRequest request,
    CreateOrderHandler handler,
    CancellationToken cancellationToken) =>
{
    if (!httpContext.Request.Headers.TryGetValue("Idempotency-Key", out var idempotencyKeyValues) ||
        string.IsNullOrWhiteSpace(idempotencyKeyValues.ToString()))
    {
        return Results.BadRequest(new
        {
            error = "missing_idempotency_key",
            message = "The Idempotency-Key header is required."
        });
    }

    try
    {
        Guid? correlationId = null;
        if (httpContext.Request.Headers.TryGetValue("X-Correlation-Id", out var correlationHeader) &&
            Guid.TryParse(correlationHeader.ToString(), out var parsedCorrelationId))
        {
            correlationId = parsedCorrelationId;
        }

        var command = new CreateOrderCommand(
            IdempotencyKey: idempotencyKeyValues.ToString(),
            CustomerId: request.CustomerId,
            Amount: request.Amount,
            Currency: request.Currency,
            CorrelationId: correlationId);

        var result = await handler.HandleAsync(command, cancellationToken);
        httpContext.Response.Headers["X-Idempotency-Replayed"] = result.IsReplay ? "true" : "false";
        if (correlationId is not null)
        {
            httpContext.Response.Headers["X-Correlation-Id"] = correlationId.Value.ToString();
        }

        return Results.Content(result.ResponseBody, "application/json", statusCode: result.StatusCode);
    }
    catch (DomainException ex)
    {
        return Results.BadRequest(new
        {
            error = "domain_validation_error",
            message = ex.Message
        });
    }
});

app.MapGet("/api/v1/orders/{id:guid}", async (
    Guid id,
    IOrderStore orderStore,
    CancellationToken cancellationToken) =>
{
    var order = await orderStore.GetOrderByIdAsync(id, cancellationToken);
    return order is null ? Results.NotFound() : Results.Ok(order);
});

app.Run();

public sealed record CreateOrderRequest(Guid CustomerId, decimal Amount, string Currency);
