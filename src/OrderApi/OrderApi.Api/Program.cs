using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;
using Microsoft.OpenApi.Models;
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

builder.Services.AddProblemDetails();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "Resilient Payment Saga - Order API",
        Version = "v1",
        Description = "Order initiation API implementing the Transactional Outbox Pattern and strict Idempotency-Key enforcement."
    });
});
builder.Services.AddOrderInfrastructure(connectionString);

var app = builder.Build();

var enableSwagger = app.Environment.IsDevelopment() ||
    string.Equals(Environment.GetEnvironmentVariable("ENABLE_SWAGGER"), "true", StringComparison.OrdinalIgnoreCase);

if (enableSwagger)
{
    app.UseSwagger();
    app.UseSwaggerUI(options =>
    {
        options.SwaggerEndpoint("/swagger/v1/swagger.json", "Order API v1");
        options.RoutePrefix = "swagger";
    });
}

app.UseExceptionHandler(exceptionApp =>
{
    exceptionApp.Run(async context =>
    {
        var exceptionFeature = context.Features.Get<IExceptionHandlerFeature>();
        var logger = context.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger("GlobalExceptionHandler");
        var traceId = context.TraceIdentifier;

        if (exceptionFeature?.Error is BadHttpRequestException badRequestEx)
        {
            logger.LogWarning(badRequestEx, "Malformed HTTP request. TraceId={TraceId}", traceId);
            await Results.Problem(
                title: "Malformed request payload",
                detail: "The request body could not be parsed as valid JSON.",
                statusCode: StatusCodes.Status400BadRequest,
                extensions: new Dictionary<string, object?>
                {
                    ["errorCode"] = "malformed_request",
                    ["traceId"] = traceId
                }).ExecuteAsync(context);
            return;
        }

        logger.LogError(exceptionFeature?.Error, "Unhandled exception while processing request. TraceId={TraceId}", traceId);
        await Results.Problem(
            title: "Internal server error",
            detail: "An unexpected error occurred. Use traceId when investigating logs.",
            statusCode: StatusCodes.Status500InternalServerError,
            extensions: new Dictionary<string, object?>
            {
                ["errorCode"] = "internal_error",
                ["traceId"] = traceId
            }).ExecuteAsync(context);
    });
});

using (var scope = app.Services.CreateScope())
{
    var initializer = scope.ServiceProvider.GetRequiredService<DatabaseInitializer>();
    await initializer.InitializeAsync();
}

app.MapGet("/health", () => Results.Ok(new HealthResponse("healthy", "order-api")))
    .WithName("GetHealth")
    .WithTags("Health")
    .WithSummary("Liveness probe")
    .WithDescription("Returns the health status of the Order API.")
    .Produces<HealthResponse>(StatusCodes.Status200OK);

app.MapPost("/api/v1/orders", async (
    HttpContext httpContext,
    [FromHeader(Name = "Idempotency-Key")] string? idempotencyKey,
    [FromHeader(Name = "X-Correlation-Id")] string? correlationIdHeader,
    [FromBody] CreateOrderRequest request,
    CreateOrderHandler handler,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    if (string.IsNullOrWhiteSpace(idempotencyKey))
    {
        return Results.Problem(
            title: "Missing Idempotency-Key",
            detail: "The Idempotency-Key header is required.",
            statusCode: StatusCodes.Status400BadRequest,
            extensions: new Dictionary<string, object?>
            {
                ["errorCode"] = "missing_idempotency_key",
                ["traceId"] = httpContext.TraceIdentifier
            });
    }

    Guid? correlationId = null;
    if (!string.IsNullOrWhiteSpace(correlationIdHeader) &&
        Guid.TryParse(correlationIdHeader, out var parsedCorrelationId))
    {
        correlationId = parsedCorrelationId;
    }

    try
    {
        var command = new CreateOrderCommand(
            IdempotencyKey: idempotencyKey,
            CustomerId: request.CustomerId,
            Amount: request.Amount,
            Currency: request.Currency,
            CorrelationId: correlationId);

        var result = await handler.HandleAsync(command, cancellationToken);
        httpContext.Response.Headers["X-Idempotency-Replayed"] = result.IsReplay ? "true" : "false";
        httpContext.Response.Headers["X-Correlation-Id"] = result.CorrelationId.ToString();

        return Results.Content(result.ResponseBody, "application/json", statusCode: result.StatusCode);
    }
    catch (DomainException ex)
    {
        logger.LogWarning(
            "Domain validation failed. ErrorCode={ErrorCode} Message={Message} TraceId={TraceId}",
            ex.ErrorCode, ex.Message, httpContext.TraceIdentifier);

        return Results.Problem(
            title: "Domain validation error",
            detail: ex.Message,
            statusCode: StatusCodes.Status400BadRequest,
            extensions: new Dictionary<string, object?>
            {
                ["errorCode"] = ex.ErrorCode,
                ["traceId"] = httpContext.TraceIdentifier
            });
    }
})
.WithName("CreateOrder")
.WithTags("Orders")
.WithSummary("Create an order with idempotency and transactional outbox")
.WithDescription("Atomically persists the order, idempotency key, and OrderCreated outbox event. Replays cached 202 responses on duplicate keys with matching payload, or returns 422 on payload mismatch.")
.Produces<OrderAcceptedResponse>(StatusCodes.Status202Accepted)
.ProducesProblem(StatusCodes.Status400BadRequest)
.ProducesProblem(StatusCodes.Status422UnprocessableEntity);

app.MapGet("/api/v1/orders/{id:guid}", async (
    Guid id,
    IOrderStore orderStore,
    CancellationToken cancellationToken) =>
{
    var order = await orderStore.GetOrderByIdAsync(id, cancellationToken);
    return order is null ? Results.NotFound() : Results.Ok(order);
})
.WithName("GetOrderById")
.WithTags("Orders")
.WithSummary("Get order by ID")
.WithDescription("Retrieves the current state of an order (PENDING, PAID, or FAILED).")
.Produces<OrderDto>(StatusCodes.Status200OK)
.Produces(StatusCodes.Status404NotFound);

app.Run();

public sealed record CreateOrderRequest(Guid CustomerId, decimal Amount, string Currency);
public sealed record HealthResponse(string Status, string Service);
