using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;
using Microsoft.OpenApi.Models;
using Npgsql;
using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
using OrderApi.Domain.Exceptions;
using OrderApi.Infrastructure;
using OrderApi.Infrastructure.Persistence;

var builder = WebApplication.CreateBuilder(args);

var configuredConnectionString =
    Environment.GetEnvironmentVariable("POSTGRES_CONNECTION_STRING")
    ?? builder.Configuration.GetConnectionString("Postgres");

if (string.IsNullOrWhiteSpace(configuredConnectionString))
{
    if (!builder.Environment.IsDevelopment())
    {
        throw new InvalidOperationException(
            "POSTGRES_CONNECTION_STRING (or ConnectionStrings:Postgres) is required outside Development.");
    }

    configuredConnectionString = "Host=localhost;Port=5432;Database=payment_saga;Username=postgres;Password=postgres";
}

var authRequiredEnv = Environment.GetEnvironmentVariable("AUTH_REQUIRED");
var authRequired = string.IsNullOrWhiteSpace(authRequiredEnv)
    ? !builder.Environment.IsDevelopment()
    : string.Equals(authRequiredEnv, "true", StringComparison.OrdinalIgnoreCase);

var configuredApiKeys = ParseApiKeys(Environment.GetEnvironmentVariable("API_KEYS"));
if (authRequired && configuredApiKeys.Count == 0)
{
    throw new InvalidOperationException(
        "API_KEYS (format: 'callerId:secret,caller2:secret2') is required when AUTH_REQUIRED=true.");
}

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
builder.Services.AddOrderInfrastructure(configuredConnectionString);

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

app.MapGet("/health/live", () => Results.Ok(new HealthResponse("healthy", "order-api")))
    .WithName("GetHealthLive")
    .WithTags("Health")
    .WithSummary("Liveness probe")
    .Produces<HealthResponse>(StatusCodes.Status200OK);

app.MapGet("/health/ready", async (NpgsqlDataSource dataSource, CancellationToken cancellationToken) =>
{
    try
    {
        await using var cmd = dataSource.CreateCommand("SELECT 1;");
        await cmd.ExecuteScalarAsync(cancellationToken);
        return Results.Ok(new HealthResponse("ready", "order-api"));
    }
    catch (Exception)
    {
        return Results.Problem(
            title: "Service unavailable",
            detail: "PostgreSQL readiness check failed.",
            statusCode: StatusCodes.Status503ServiceUnavailable,
            extensions: new Dictionary<string, object?> { ["errorCode"] = "db_unavailable" });
    }
})
.WithName("GetHealthReady")
.WithTags("Health")
.WithSummary("Readiness probe checking PostgreSQL connectivity")
.Produces<HealthResponse>(StatusCodes.Status200OK)
.ProducesProblem(StatusCodes.Status503ServiceUnavailable);

app.MapPost("/api/v1/orders", async (
    HttpContext httpContext,
    [FromHeader(Name = "Idempotency-Key")] string? idempotencyKey,
    [FromHeader(Name = "X-Correlation-Id")] string? correlationIdHeader,
    [FromHeader(Name = "X-Api-Key")] string? apiKeyHeader,
    [FromBody] CreateOrderRequest request,
    CreateOrderHandler handler,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    var (isAuthorized, callerId) = AuthenticateCaller(authRequired, apiKeyHeader, configuredApiKeys);
    if (!isAuthorized)
    {
        return Results.Problem(
            title: "Unauthorized",
            detail: "A valid X-Api-Key header is required.",
            statusCode: StatusCodes.Status401Unauthorized,
            extensions: new Dictionary<string, object?>
            {
                ["errorCode"] = "unauthorized",
                ["traceId"] = httpContext.TraceIdentifier
            });
    }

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
    if (!string.IsNullOrWhiteSpace(correlationIdHeader))
    {
        if (Guid.TryParse(correlationIdHeader, out var parsedCorrelationId))
        {
            correlationId = parsedCorrelationId;
        }
        else
        {
            logger.LogWarning(
                "Malformed X-Correlation-Id header ignored; generating a new correlation ID. TraceId={TraceId}",
                httpContext.TraceIdentifier);
        }
    }

    try
    {
        var command = new CreateOrderCommand(
            IdempotencyKey: idempotencyKey,
            CustomerId: request.CustomerId,
            Amount: request.Amount,
            Currency: request.Currency,
            CorrelationId: correlationId,
            CallerId: callerId);

        var result = await handler.HandleAsync(command, cancellationToken);
        httpContext.Response.Headers["X-Idempotency-Replayed"] = result.IsReplay ? "true" : "false";
        httpContext.Response.Headers["X-Correlation-Id"] = result.CorrelationId.ToString();

        if (result.IsConflict)
        {
            return Results.Problem(
                title: "Idempotency conflict",
                detail: result.ResponseBody,
                statusCode: StatusCodes.Status422UnprocessableEntity,
                extensions: new Dictionary<string, object?>
                {
                    ["errorCode"] = "idempotency_conflict",
                    ["traceId"] = httpContext.TraceIdentifier
                });
        }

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
.WithDescription("Atomically persists the order, idempotency key, and OrderCreated outbox event. Replays cached 202 responses on duplicate keys with matching payload, or returns 422 ProblemDetails on payload mismatch.")
.Produces<OrderAcceptedResponse>(StatusCodes.Status202Accepted)
.ProducesProblem(StatusCodes.Status400BadRequest)
.ProducesProblem(StatusCodes.Status401Unauthorized)
.ProducesProblem(StatusCodes.Status422UnprocessableEntity);

app.MapGet("/api/v1/orders/{id:guid}", async (
    Guid id,
    HttpContext httpContext,
    [FromHeader(Name = "X-Api-Key")] string? apiKeyHeader,
    IOrderStore orderStore,
    CancellationToken cancellationToken) =>
{
    var (isAuthorized, _) = AuthenticateCaller(authRequired, apiKeyHeader, configuredApiKeys);
    if (!isAuthorized)
    {
        return Results.Problem(
            title: "Unauthorized",
            detail: "A valid X-Api-Key header is required.",
            statusCode: StatusCodes.Status401Unauthorized,
            extensions: new Dictionary<string, object?>
            {
                ["errorCode"] = "unauthorized",
                ["traceId"] = httpContext.TraceIdentifier
            });
    }

    var order = await orderStore.GetOrderByIdAsync(id, cancellationToken);
    return order is null ? Results.NotFound() : Results.Ok(order);
})
.WithName("GetOrderById")
.WithTags("Orders")
.WithSummary("Get order by ID")
.WithDescription("Retrieves the current state of an order (PENDING, PAID, or FAILED).")
.Produces<OrderDto>(StatusCodes.Status200OK)
.ProducesProblem(StatusCodes.Status401Unauthorized)
.Produces(StatusCodes.Status404NotFound);

app.Run();

static Dictionary<string, byte[]> ParseApiKeys(string? raw)
{
    var map = new Dictionary<string, byte[]>(StringComparer.Ordinal);
    if (string.IsNullOrWhiteSpace(raw))
    {
        return map;
    }

    foreach (var entry in raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
    {
        var sep = entry.IndexOf(':');
        if (sep <= 0 || sep >= entry.Length - 1)
        {
            continue;
        }
        var caller = entry[..sep].Trim();
        var secret = entry[(sep + 1)..].Trim();
        if (caller.Length > 0 && secret.Length > 0)
        {
            map[caller] = Encoding.UTF8.GetBytes(secret);
        }
    }

    return map;
}

static (bool IsAuthorized, string CallerId) AuthenticateCaller(
    bool authRequired,
    string? providedApiKey,
    Dictionary<string, byte[]> configuredKeys)
{
    if (!authRequired && string.IsNullOrWhiteSpace(providedApiKey))
    {
        return (true, "anonymous");
    }

    if (string.IsNullOrWhiteSpace(providedApiKey))
    {
        return (false, string.Empty);
    }

    var providedBytes = Encoding.UTF8.GetBytes(providedApiKey.Trim());
    foreach (var (caller, expectedBytes) in configuredKeys)
    {
        if (CryptographicOperations.FixedTimeEquals(providedBytes, expectedBytes))
        {
            return (true, caller);
        }
    }

    return (false, string.Empty);
}

public sealed record CreateOrderRequest(Guid CustomerId, decimal Amount, string Currency);
public sealed record HealthResponse(string Status, string Service);
