FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY Directory.Build.props global.json ./
COPY src/Contracts src/Contracts
COPY src/Messaging src/Messaging
COPY src/Inventory.Service src/Inventory.Service
RUN dotnet publish src/Inventory.Service -c Release -o /app

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "Inventory.Service.dll"]
