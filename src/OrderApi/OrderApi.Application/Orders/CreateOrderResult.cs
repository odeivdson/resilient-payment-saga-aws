namespace OrderApi.Application.Orders;

public sealed record CreateOrderResult(
    int StatusCode,
    string ResponseBody,
    bool IsReplay,
    bool IsConflict,
    Guid CorrelationId);
