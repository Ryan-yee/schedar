namespace Schedar.Sdk;

/// <summary>Structured error returned from an SDK task handler.</summary>
public sealed class HandlerException : Exception
{
    public string Code { get; }
    public string Detail { get; }
    public int? ExitCode { get; }

    public HandlerException(string code, string message, int? exitCode = null)
        : base($"[{code}] {message}")
    {
        Code = string.IsNullOrWhiteSpace(code) ? "HANDLER_ERROR" : code;
        Detail = message;
        ExitCode = exitCode;
    }

    public static HandlerException Canceled(string message) => new("CANCELED", message);
    public static HandlerException InvalidInput(string message) => new("INVALID_INPUT", message);
}

/// <summary>Specification for a dynamically spawned MapReduce subtask.</summary>
public sealed record SubtaskSpec(
    string NodeKey,
    object? Params = null,
    object? ExecutorConfig = null,
    int Priority = 0);
