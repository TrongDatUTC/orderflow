namespace OrderFlow.Dlq;

/// <summary>Minimal parser: <c>command positional... --option value --flag</c>.</summary>
public sealed class CliArgs
{
    private static readonly HashSet<string> Flags = new(StringComparer.OrdinalIgnoreCase) { "all", "execute", "help" };
    private readonly Dictionary<string, string> _options = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<string> _positional = new();

    public string Command { get; private set; } = "";
    public IReadOnlyList<string> Positional => _positional;

    public bool Has(string name) => _options.ContainsKey(name);
    public string? Get(string name) => _options.GetValueOrDefault(name);
    public int? GetInt(string name) => int.TryParse(Get(name), out var n) ? n : null;
    public long? GetLong(string name) => long.TryParse(Get(name), out var n) ? n : null;

    public static CliArgs Parse(string[] args)
    {
        var parsed = new CliArgs();
        for (var i = 0; i < args.Length; i++)
        {
            var arg = args[i];
            if (arg.StartsWith("--", StringComparison.Ordinal))
            {
                var name = arg[2..];
                var takesValue = !Flags.Contains(name) && i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal);
                parsed._options[name] = takesValue ? args[++i] : "true";
            }
            else if (parsed.Command == "") parsed.Command = arg;
            else parsed._positional.Add(arg);
        }
        return parsed;
    }
}
