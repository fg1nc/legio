// Run with the .NET 10+ SDK. No packages required.
using System.Net;
using System.Net.Http.Headers;
using System.Text;

var origin = Environment.GetEnvironmentVariable("LEGIO_URL") ?? "http://127.0.0.1:8080";
using var client = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false })
{
    BaseAddress = new Uri(origin),
    Timeout = TimeSpan.FromSeconds(15)
};
var token = Environment.GetEnvironmentVariable("LEGIO_HTTP_TOKEN");
if (!string.IsNullOrEmpty(token))
    client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);

async Task<string> Entry(HttpMethod method, string name, string key, string? value = null)
{
    var path = $"/v1/maps/{Uri.EscapeDataString(name)}/entries/{Uri.EscapeDataString(key)}";
    using var request = new HttpRequestMessage(method, path);
    if (value is not null)
        request.Content = new StringContent(value, Encoding.UTF8, "text/plain");

    using var response = await client.SendAsync(request);
    if (response.StatusCode != HttpStatusCode.OK &&
        !(method == HttpMethod.Put && response.StatusCode == HttpStatusCode.Created))
        throw new HttpRequestException($"{method} returned HTTP {(int)response.StatusCode}");

    // Decode the bytes directly to preserve a leading U+FEFF.
    return Encoding.UTF8.GetString(await response.Content.ReadAsByteArrayAsync());
}

var key = $"été + /?{Guid.NewGuid()}";
const string value = "Paris\n";
await Entry(HttpMethod.Put, "cities", key, value);
try
{
    if (await Entry(HttpMethod.Get, "cities", key) != value)
        throw new InvalidDataException("Incorrect value");
}
finally
{
    await Entry(HttpMethod.Delete, "cities", key);
}
Console.WriteLine("Legio v1 OK");
