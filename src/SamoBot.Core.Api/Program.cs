using Microsoft.OpenApi.Models;
using SamoBot.Core.Adapters;
using SamoBot.Core.Adapters.Http;
using SamoBot.Core.Api.Authentication;
using SamoBot.Core.Api.Hosting;
using SamoBot.Core.Api.Mcp;
using SamoBot.Core;
using SamoBot.Hosting;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSamoBotCore();
builder.Services.AddSamoBotAdapters(builder.Configuration);
builder.Services.AddSamoBotHealth();

builder.Services.AddSamoBotAuth(builder.Configuration);

builder.Services.AddSamoBotForwardedHeaders(builder.Configuration);
builder.Services.AddSamoBotRateLimiting(builder.Configuration);

builder.Services.AddControllers();
builder.Services.AddHttpContextAccessor();
builder.Services.AddMcpServer()
    .WithHttpTransport(options => options.Stateless = true)
    .WithTools<CrawlTools>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo { Title = "SamoBot API", Version = "v1" });
    options.AddSecurityDefinition("ApiKey", new OpenApiSecurityScheme
    {
        Description = "Send header `X-Api-Key` (or `Authorization: Bearer`) with the configured API key.",
        Name = ApiKeyAuthenticationHandler.HeaderName,
        In = ParameterLocation.Header,
        Type = SecuritySchemeType.ApiKey
    });
    options.AddSecurityRequirement(new OpenApiSecurityRequirement
    {
        {
            new OpenApiSecurityScheme
            {
                Reference = new OpenApiReference { Type = ReferenceType.SecurityScheme, Id = "ApiKey" }
            },
            Array.Empty<string>()
        }
    });
});

var app = builder.Build();
app.Services.LogIfPrivateAddressesAllowed();
app.Services.LogIfLegacyRateLimitKey();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI(options => options.SwaggerEndpoint("/swagger/v1/swagger.json", "SamoBot v1"));
}

app.UseSamoBotForwardedHeaders(app.Configuration);
app.UseSamoBotAuthentication();
app.UseSamoBotRateLimiting();
app.UseSamoBotAuthorization();

app.MapControllers();
app.MapMcp("/mcp").RequireAuthorization();
app.MapSamoBotHealth();

await app.RunAsync();
