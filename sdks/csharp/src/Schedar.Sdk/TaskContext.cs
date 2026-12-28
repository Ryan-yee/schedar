using System.Text.Json;
using Schedar.Worker.V1;

namespace Schedar.Sdk;

/// <summary>Execution context injected into every C# SDK handler invocation.</summary>
public sealed class TaskContext
{
    private readonly DispatchTask _task;
    private readonly LogBuffer _logs;
    private readonly Func<uint, string, Task> _reportProgress;
    private readonly Func<string, IReadOnlyList<SubtaskSpec>, Task<IReadOnlyList<string>>> _spawnSubtasks;

    public CancellationToken CancellationToken { get; }

    public string TaskInstanceId => _task.TaskInstanceId;
    public string ExecutionId => _task.ExecutionId;
    public string AttemptId => _task.AttemptId;
    public uint AttemptNo => _task.AttemptNo;
    public string Namespace => _task.Namespace;
    public string NodeKey => _task.NodeKey;
    public TaskRole TaskRole => _task.TaskRole;
    public uint ShardIndex => _task.ShardIndex;
    public uint ShardTotal => _task.ShardTotal;
    public string IdempotencyKey => _task.IdempotencyKey;
    public string Traceparent => _task.Traceparent;
    public long TimeoutMs => _task.TimeoutMs;
    public string ParamsRaw => _task.ParamsJson;

    internal TaskContext(
        DispatchTask task,
        LogBuffer logs,
        CancellationToken cancellationToken,
        Func<uint, string, Task> reportProgress,
        Func<string, IReadOnlyList<SubtaskSpec>, Task<IReadOnlyList<string>>> spawnSubtasks)
    {
        _task = task;
        _logs = logs;
        CancellationToken = cancellationToken;
        _reportProgress = reportProgress;
        _spawnSubtasks = spawnSubtasks;
    }

    public JsonElement ParamsElement
    {
        get
        {
            var raw = string.IsNullOrWhiteSpace(_task.ParamsJson) ? "{}" : _task.ParamsJson;
            using var doc = JsonDocument.Parse(raw);
            return doc.RootElement.Clone();
        }
    }

    public T? GetParams<T>()
    {
        var raw = string.IsNullOrWhiteSpace(_task.ParamsJson) ? "{}" : _task.ParamsJson;
        return JsonSerializer.Deserialize<T>(raw);
    }

    public T? GetConfig<T>()
    {
        var raw = string.IsNullOrWhiteSpace(_task.ExecutorConfigJson) ? "{}" : _task.ExecutorConfigJson;
        using var doc = JsonDocument.Parse(raw);
        if (doc.RootElement.ValueKind == JsonValueKind.Object &&
            doc.RootElement.TryGetProperty("config", out var cfg))
        {
            return cfg.Deserialize<T>();
        }
        return JsonSerializer.Deserialize<T>("{}");
    }

    public string? GetSecret(string name) =>
        _task.ResolvedSecrets.TryGetValue(name, out var val) ? val : null;

    public IReadOnlyDictionary<string, string> Secrets =>
        new Dictionary<string, string>(_task.ResolvedSecrets);

    public void LogStdout(string line) => _logs.Write(LogStream.Stdout, line);
    public void LogStderr(string line) => _logs.Write(LogStream.Stderr, line);
    public void LogSystem(string line) => _logs.Write(LogStream.System, line);

    public Task ReportProgressAsync(uint percent, string message = "") =>
        _reportProgress(Math.Min(100u, percent), message);

    public Task<IReadOnlyList<string>> SpawnSubtasksAsync(
        string batchId,
        IReadOnlyList<SubtaskSpec> subtasks) =>
        _spawnSubtasks(batchId, subtasks);
}
