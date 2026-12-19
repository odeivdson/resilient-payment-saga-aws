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
        services.AddSingleton(_ =>
        {
            var dataSourceBuilder = new NpgsqlDataSourceBuilder(connectionString);
            dataSourceBuilder.ConnectionStringBuilder.MaxPoolSize = 20;
            dataSourceBuilder.ConnectionStringBuilder.Timeout = 5;
            dataSourceBuilder.ConnectionStringBuilder.CommandTimeout = 10;
            return dataSourceBuilder.Build();
        });
        services.AddSingleton<DatabaseInitializer>();
        services.AddScoped<IOrderStore, PostgresOrderStore>();
        services.AddScoped<CreateOrderHandler>();

        return services;
    }
}
