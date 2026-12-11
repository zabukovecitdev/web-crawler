using System.Data;
using System.Text.Json;
using Dapper;
using SamoBot.Core.Common;
using SamoBot.Core.Domain;

namespace SamoBot.Core.Adapters.Postgres;

internal static class DapperTypeHandlers
{
    private static readonly Lock Gate = new();
    private static bool _registered;

    public static void Register()
    {
        lock (Gate)
        {
            if (_registered)
            {
                return;
            }

            SqlMapper.AddTypeHandler(new JsonStringListHandler());
            SqlMapper.AddTypeHandler(new CrawlSettingsHandler());
            _registered = true;
        }
    }

    private sealed class JsonStringListHandler : SqlMapper.TypeHandler<IReadOnlyList<string>>
    {
        public override void SetValue(IDbDataParameter parameter, IReadOnlyList<string>? value) =>
            parameter.Value = JsonSerializer.Serialize(value ?? [], JsonDefaults.Options);

        public override IReadOnlyList<string> Parse(object value) =>
            JsonSerializer.Deserialize<List<string>>(value.ToString() ?? "[]", JsonDefaults.Options) ?? [];
    }

    private sealed class CrawlSettingsHandler : SqlMapper.TypeHandler<CrawlSettings>
    {
        public override void SetValue(IDbDataParameter parameter, CrawlSettings? value) =>
            parameter.Value = JsonSerializer.Serialize(value ?? new CrawlSettings(), JsonDefaults.Options);

        public override CrawlSettings Parse(object value) =>
            JsonSerializer.Deserialize<CrawlSettings>(value.ToString() ?? "{}", JsonDefaults.Options) ?? new CrawlSettings();
    }
}
