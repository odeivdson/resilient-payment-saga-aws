FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/OrderApi/OrderApi.Domain/OrderApi.Domain.csproj src/OrderApi/OrderApi.Domain/
COPY src/OrderApi/OrderApi.Application/OrderApi.Application.csproj src/OrderApi/OrderApi.Application/
COPY src/OrderApi/OrderApi.Infrastructure/OrderApi.Infrastructure.csproj src/OrderApi/OrderApi.Infrastructure/
COPY src/OrderApi/OrderApi.Api/OrderApi.Api.csproj src/OrderApi/OrderApi.Api/
RUN dotnet restore src/OrderApi/OrderApi.Api/OrderApi.Api.csproj

COPY src/OrderApi/ src/OrderApi/
RUN dotnet publish src/OrderApi/OrderApi.Api/OrderApi.Api.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
EXPOSE 8080
ENV ASPNETCORE_URLS=http://+:8080
COPY --from=build /app/publish .
USER $APP_UID
ENTRYPOINT ["dotnet", "OrderApi.Api.dll"]
