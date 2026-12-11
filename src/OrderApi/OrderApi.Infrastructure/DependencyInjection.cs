using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
using OrderApi.Infrastructure.Persistence;

namespace OrderApi.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddOrderInfrastructure(this IServiceCollection services, string connectionString)
    {
        services.AddSingleton(_ => new NpgsqlDataSourceBuilder(connectionString).Build());
        services.AddSingleton<DatabaseInitializer>();
        services.AddScoped<IOrderStore, PostgresOrderStore>();
        services.AddScoped<CreateOrderHandler>();

        return services;
    }
}
