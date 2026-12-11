FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS base
USER $APP_UID
WORKDIR /app

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG BUILD_CONFIGURATION=Release
WORKDIR /src
COPY ["Directory.Build.props", "Directory.Packages.props", "./"]
COPY ["src/SamoBot.Analyzers/SamoBot.Analyzers.csproj", "src/SamoBot.Analyzers/"]
COPY ["src/SamoBot.Core.Migrations/SamoBot.Core.Migrations.csproj", "src/SamoBot.Core.Migrations/"]
RUN dotnet restore "src/SamoBot.Core.Migrations/SamoBot.Core.Migrations.csproj"
COPY . .
WORKDIR "/src/src/SamoBot.Core.Migrations"
RUN dotnet build "./SamoBot.Core.Migrations.csproj" -c $BUILD_CONFIGURATION -o /app/build

FROM build AS publish
ARG BUILD_CONFIGURATION=Release
WORKDIR "/src/src/SamoBot.Core.Migrations"
RUN dotnet publish "./SamoBot.Core.Migrations.csproj" -c $BUILD_CONFIGURATION -o /app/publish /p:UseAppHost=false

FROM base AS final
WORKDIR /app
COPY --from=publish /app/publish .
ENTRYPOINT ["dotnet", "SamoBot.Core.Migrations.dll"]
