using Microsoft.AspNetCore.Diagnostics;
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

builder.Services.AddProblemDetails();
builder.Services.AddOrderInfrastructure(connectionString);

var app = builder.Build();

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

app.MapGet("/health", () => Results.Ok(new { status = "healthy", service = "order-api" }));

app.MapPost("/api/v1/orders", async (
    HttpContext httpContext,
    [FromBody] CreateOrderRequest request,
    CreateOrderHandler handler,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    if (!httpContext.Request.Headers.TryGetValue("Idempotency-Key", out var idempotencyKeyValues) ||
        string.IsNullOrWhiteSpace(idempotencyKeyValues.ToString()))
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
    if (httpContext.Request.Headers.TryGetValue("X-Correlation-Id", out var correlationHeader) &&
        Guid.TryParse(correlationHeader.ToString(), out var parsedCorrelationId))
    {
        correlationId = parsedCorrelationId;
    }

    try
    {
        var command = new CreateOrderCommand(
            IdempotencyKey: idempotencyKeyValues.ToString(),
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
