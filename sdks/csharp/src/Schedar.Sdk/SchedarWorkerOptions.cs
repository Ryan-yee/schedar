namespace Schedar.Sdk;

/// <summary>Optional TLS / mTLS configuration for the scheduler gRPC endpoint.</summary>
public sealed class SchedarTlsOptions
{
    public string? CaCertPath { get; set; }
    public string? ClientCertPath { get; set; }
    public string? ClientKeyPath { get; set; }
    public string? ServerName { get; set; }

    public void Validate()
    {
        var hasCert = !string.IsNullOrWhiteSpace(ClientCertPath);
        var hasKey = !string.IsNullOrWhiteSpace(ClientKeyPath);
        if (hasCert != hasKey)
        {
            throw new ArgumentException(
                "Both ClientCertPath and ClientKeyPath must be set for mTLS.");
        }
    }
}

/// <summary>Configuration options for a <see cref="SchedarWorker"/>.</summary>
public sealed class SchedarWorkerOptions
{
    public const string ProtocolVersion = "1.0";
    public const string SdkVersion = "0.4.0";
    public const string DefaultWorkerGroup = "default";
    public const int DefaultMaxSlots = 8;
    public const int DefaultMaxLogBytesPerAttempt = 10 * 1024 * 1024;

    public string ServerAddr { get; set; } = "http://127.0.0.1:50051";
    public string WorkerKey { get; set; } = $"worker-{Environment.MachineName}";
    public string WorkerGroup { get; set; } = DefaultWorkerGroup;
    public List<string> Tags { get; set; } = [];
    public int MaxSlots { get; set; } = DefaultMaxSlots;
    public string? AuthToken { get; set; }
    public SchedarTlsOptions? Tls { get; set; }
    public TimeSpan ShutdownGracePeriod { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan CancelGracePeriod { get; set; } = TimeSpan.FromSeconds(10);
    public int MaxLogBytesPerAttempt { get; set; } = DefaultMaxLogBytesPerAttempt;

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(ServerAddr))
        {
            throw new ArgumentException("ServerAddr must not be empty.");
        }
        if (string.IsNullOrWhiteSpace(WorkerKey))
        {
            throw new ArgumentException("WorkerKey must not be empty.");
        }
        if (string.IsNullOrWhiteSpace(WorkerGroup))
        {
            WorkerGroup = DefaultWorkerGroup;
        }
        if (MaxSlots <= 0)
        {
            MaxSlots = DefaultMaxSlots;
        }
        if (ShutdownGracePeriod <= TimeSpan.Zero)
        {
            ShutdownGracePeriod = TimeSpan.FromSeconds(30);
        }
        if (CancelGracePeriod <= TimeSpan.Zero)
        {
            CancelGracePeriod = TimeSpan.FromSeconds(10);
        }
        if (MaxLogBytesPerAttempt <= 0)
        {
            MaxLogBytesPerAttempt = DefaultMaxLogBytesPerAttempt;
        }
        Tls?.Validate();
    }
}
