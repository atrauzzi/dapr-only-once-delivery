using System.Text.Json;

namespace Contracts;

public static class JsonOptions
{
    public static JsonSerializerOptions DefaultJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };
}
