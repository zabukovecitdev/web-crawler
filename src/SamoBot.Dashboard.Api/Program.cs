using SamoBot.Dashboard.Api.Authentication;
using SamoBot.Dashboard.Api.Hosting;
using SamoBot.Hosting;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSamoBotHostHealth();
builder.Services.AddDashboardAuth(builder.Configuration, builder.Environment);
builder.Services.AddSamoBotForwardedHeaders(builder.Configuration);
builder.Services.AddDashboardRateLimiting(builder.Configuration);
builder.Services.AddCoreApiClient(builder.Configuration);
builder.Services.AddControllers();

var corsOptions = new DashboardCorsOptions();
builder.Configuration.GetSection(DashboardCorsOptions.SectionName).Bind(corsOptions);
builder.Services.AddCors(options =>
    options.AddDefaultPolicy(policy =>
        policy.WithOrigins(corsOptions.Origins).AllowAnyHeader().AllowAnyMethod().AllowCredentials()));

var app = builder.Build();

app.UseSamoBotForwardedHeaders(app.Configuration);
app.UseCors();
app.UseAuthentication();
app.UseRateLimiter();
app.UseDashboardAuthorization();

app.MapControllers();
app.MapSamoBotHealth();

await app.RunAsync();
