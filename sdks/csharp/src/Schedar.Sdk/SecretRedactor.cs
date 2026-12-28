using System.Text;

namespace Schedar.Sdk;

/// <summary>Replaces plaintext and Base64 encodings of secrets with ***REDACTED***.</summary>
public sealed class SecretRedactor
{
    public const string Placeholder = "***REDACTED***";
    private readonly string[] _patterns;

    public SecretRedactor(IEnumerable<KeyValuePair<string, string>>? secrets)
    {
        if (secrets is null)
        {
            _patterns = [];
            return;
        }

        var unique = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, value) in secrets)
        {
            if (string.IsNullOrEmpty(value))
            {
                continue;
            }
            var raw = Encoding.UTF8.GetBytes(value);
            var std = Convert.ToBase64String(raw);
            var url = std.Replace('+', '-').Replace('/', '_');
            unique.Add(value);
            unique.Add(std);
            unique.Add(std.TrimEnd('='));
            unique.Add(url);
            unique.Add(url.TrimEnd('='));
        }
        _patterns = unique.OrderByDescending(p => p.Length).ToArray();
    }

    public string Redact(string input)
    {
        if (string.IsNullOrEmpty(input) || _patterns.Length == 0)
        {
            return input;
        }
        var output = input;
        foreach (var pattern in _patterns)
        {
            if (output.Contains(pattern, StringComparison.Ordinal))
            {
                output = output.Replace(pattern, Placeholder, StringComparison.Ordinal);
            }
        }
        return output;
    }
}
