using System.Buffers.Text;
using System.Globalization;
using System.Text;

namespace SamoBot.Core.Jobs;

public static class ContentCursor
{
    public static string Encode(long lastId) => Base64Url.EncodeToString(Encoding.UTF8.GetBytes(lastId.ToString(CultureInfo.InvariantCulture)));

    public static bool TryDecode(string? cursor, out long lastId)
    {
        lastId = 0;
        if (string.IsNullOrEmpty(cursor))
        {
            return true;
        }

        try
        {
            var text = Encoding.UTF8.GetString(Base64Url.DecodeFromChars(cursor));
            return long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out lastId);
        }
        catch (FormatException)
        {
            return false;
        }
    }
}
