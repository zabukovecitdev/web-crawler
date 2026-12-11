FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS base
USER $APP_UID
WORKDIR /app
EXPOSE 8080

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG BUILD_CONFIGURATION=Release
WORKDIR /src
COPY ["Directory.Build.props", "Directory.Packages.props", "./"]
COPY ["src/SamoBot.Analyzers/SamoBot.Analyzers.csproj", "src/SamoBot.Analyzers/"]
COPY ["src/SamoBot.Core.Worker/SamoBot.Core.Worker.csproj", "src/SamoBot.Core.Worker/"]
COPY ["src/SamoBot.Core.Adapters/SamoBot.Core.Adapters.csproj", "src/SamoBot.Core.Adapters/"]
COPY ["src/SamoBot.Core/SamoBot.Core.csproj", "src/SamoBot.Core/"]
COPY ["src/SamoBot.Hosting/SamoBot.Hosting.csproj", "src/SamoBot.Hosting/"]
RUN dotnet restore "src/SamoBot.Core.Worker/SamoBot.Core.Worker.csproj"
COPY . .
WORKDIR "/src/src/SamoBot.Core.Worker"
RUN dotnet build "./SamoBot.Core.Worker.csproj" -c $BUILD_CONFIGURATION -o /app/build

FROM build AS publish
ARG BUILD_CONFIGURATION=Release
RUN dotnet publish "./SamoBot.Core.Worker.csproj" -c $BUILD_CONFIGURATION -o /app/publish /p:UseAppHost=false

FROM base AS final
WORKDIR /app
COPY --from=publish /app/publish .
ENTRYPOINT ["dotnet", "SamoBot.Core.Worker.dll"]
