using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Schedar.Sdk;

static string ArgOrEnv(string[] args, string flag, string env, string fallback)
{
    for (var i = 0; i < args.Length - 1; i++)
    {
        if (args[i] == flag) return args[i + 1];
    }
    var val = Environment.GetEnvironmentVariable(env);
    return string.IsNullOrWhiteSpace(val) ? fallback : val;
}

var opts = new SchedarWorkerOptions
{
    ServerAddr = ArgOrEnv(args, "--server", "SCHEDAR_SERVER", "http://127.0.0.1:50051"),
    WorkerKey = ArgOrEnv(args, "--worker-key", "SCHEDAR_WORKER_KEY", "conformance-csharp"),
    WorkerGroup = ArgOrEnv(args, "--group", "SCHEDAR_GROUP", "default"),
    AuthToken = ArgOrEnv(args, "--token", "SCHEDAR_TOKEN", ""),
    MaxSlots = 4,
};

await using var worker = new SchedarWorker(opts);

worker.RegisterHandler("echo", ctx =>
{
    var p = ctx.ParamsElement;
    var secret = ctx.GetSecret("API_SECRET") ?? string.Empty;
    ctx.LogStdout($"params={ctx.ParamsRaw} trace={ctx.Traceparent}");
    if (!string.IsNullOrEmpty(secret))
    {
        var b64 = Convert.ToBase64String(Encoding.UTF8.GetBytes(secret));
        ctx.LogStdout($"raw_secret={secret} b64_secret={b64}");
    }
    ctx.LogStdout("echo_trailing_line");
    return Task.FromResult<object?>(new
    {
        echo = p,
        traceparent = ctx.Traceparent,
        secret_len = secret.Length,
        handler = "echo",
    });
});

worker.RegisterHandler("progress_cancel", async ctx =>
{
    await ctx.ReportProgressAsync(42, "halfway");
    ctx.LogStdout("waiting for cancel");
    await Task.Delay(Timeout.Infinite, ctx.CancellationToken);
    throw HandlerException.Canceled("canceled by test");
});

worker.RegisterHandler("mr_split", async ctx =>
{
    var specs = Enumerable.Range(0, 3)
        .Select(i => new SubtaskSpec(
            $"map_{i}",
            new { v = i + 1 },
            new { handler = "mr_map" }))
        .ToList();
    // Duplicate batch_id verifies idempotency.
    await ctx.SpawnSubtasksAsync("batch-idempotent", specs);
    await ctx.SpawnSubtasksAsync("batch-idempotent", specs);
    return new { spawned = 3 };
});

worker.RegisterHandler("mr_map", ctx =>
{
    var p = ctx.ParamsElement;
    var v = p.TryGetProperty("v", out var vp) ? vp.GetInt64() : 0;
    return Task.FromResult<object?>(new { doubled = v * 2 });
});

worker.RegisterHandler("mr_reduce", ctx =>
{
    var p = ctx.ParamsElement;
    long total = 0;
    var count = 0;
    if (p.TryGetProperty("subtask_results", out var results) && results.ValueKind == JsonValueKind.Array)
    {
        foreach (var item in results.EnumerateArray())
        {
            count++;
            if (item.TryGetProperty("output", out var outObj) &&
                outObj.ValueKind == JsonValueKind.Object &&
                outObj.TryGetProperty("doubled", out var d))
            {
                total += d.GetInt64();
            }
            else if (item.TryGetProperty("doubled", out var d2))
            {
                total += d2.GetInt64();
            }
        }
    }
    return Task.FromResult<object?>(new { total, count });
});

worker.RegisterHandler("slow_drain", async ctx =>
{
    ctx.LogStdout("slow_drain_started");
    await ctx.ReportProgressAsync(10, "working");
    await Task.Delay(1200);
    ctx.LogStdout("slow_drain_finished");
    return new { drained_ok = true };
});

using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
{
    context.Cancel = true;
    worker.Drain();
});
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    worker.Drain();
};

await worker.RunAsync(CancellationToken.None);
