# Schedar C# / .NET SDK

Lightweight .NET 8+ worker SDK for registering and executing Schedar `sdk` handlers over persistent bidirectional gRPC, with first-class `IHostedService` dependency injection support.

## Build & Test

```bash
dotnet test sdks/csharp/tests/Schedar.Sdk.Tests
```

## Quickstart

```csharp
using Microsoft.Extensions.Hosting;
using Schedar.Sdk;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSchedarWorker(
    options =>
    {
        options.ServerAddr = "http://127.0.0.1:50051";
        options.WorkerKey = "billing-worker-1";
        options.MaxSlots = 8;
    },
    worker =>
    {
        worker.RegisterHandler("billing.reconcile", async ctx =>
        {
            await ctx.ReportProgressAsync(50, "reconciling");
            ctx.LogStdout("reconciliation completed");
            return new { ok = true, input = ctx.ParamsElement };
        });
    });

await builder.Build().RunAsync();
```
