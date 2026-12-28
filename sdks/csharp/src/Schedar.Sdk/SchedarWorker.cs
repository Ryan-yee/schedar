using System.Collections.Concurrent;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Hosting;
using Schedar.Worker.V1;

namespace Schedar.Sdk;

/// <summary>Bidirectional gRPC worker executing registered .NET SDK handlers.</summary>
public sealed class SchedarWorker : IHostedService, IAsyncDisposable
{
    private readonly SchedarWorkerOptions _options;
    private readonly ConcurrentDictionary<string, Func<TaskContext, Task<object?>>> _handlers = new();
    private readonly ConcurrentDictionary<string, CancellationTokenSource> _active = new();
    private readonly ConcurrentDictionary<string, TaskCompletionSource<SpawnSubtasksAck>> _pendingSpawns = new();
    private readonly CancellationTokenSource _drainCts = new();

    private Task? _runTask;
    private volatile bool _draining;

    public SchedarWorker(SchedarWorkerOptions options)
    {
        options.Validate();
        _options = options;
    }

    public SchedarWorker RegisterHandler(string name, Func<TaskContext, Task<object?>> handler)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException("Handler name must not be empty.", nameof(name));
        }
        _handlers[name.Trim()] = handler;
        return this;
    }

    public SchedarWorker RegisterHandler<TParams, TResult>(
        string name,
        Func<TaskContext, TParams?, Task<TResult>> handler)
    {
        return RegisterHandler(name, async ctx =>
        {
            var p = ctx.GetParams<TParams>();
            return await handler(ctx, p).ConfigureAwait(false);
        });
    }

    public void Drain()
    {
        _draining = true;
        try { _drainCts.Cancel(); } catch (ObjectDisposedException) { }
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _runTask = Task.Run(() => RunAsync(_drainCts.Token), CancellationToken.None);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        Drain();
        if (_runTask is not null)
        {
            await _runTask.ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        Drain();
        if (_runTask is not null)
        {
            try { await _runTask.ConfigureAwait(false); } catch { }
        }
        _drainCts.Dispose();
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        if (_handlers.IsEmpty)
        {
            throw new InvalidOperationException("At least one handler must be registered.");
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _drainCts.Token);
        var backoffMs = 200;
        const int backoffMaxMs = 10_000;

        while (true)
        {
            if (linked.IsCancellationRequested)
            {
                Drain();
            }
            if (_draining && _active.IsEmpty)
            {
                return;
            }

            var (registered, goAwayDelayMs) = await RunSessionAsync(linked.Token).ConfigureAwait(false);
            if (_draining && _active.IsEmpty)
            {
                return;
            }
            if (goAwayDelayMs > 0)
            {
                backoffMs = 200;
                await Task.Delay(Jitter(goAwayDelayMs)).ConfigureAwait(false);
                continue;
            }
            if (registered)
            {
                backoffMs = 200;
            }
            await Task.Delay(Jitter(backoffMs)).ConfigureAwait(false);
            if (!registered)
            {
                backoffMs = Math.Min(backoffMs * 2, backoffMaxMs);
            }
        }
    }

    private GrpcChannel CreateChannel()
    {
        var handler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
        if (_options.Tls is not null)
        {
            var ssl = new SslClientAuthenticationOptions();
            if (!string.IsNullOrWhiteSpace(_options.Tls.ServerName))
            {
                ssl.TargetHost = _options.Tls.ServerName;
            }
            if (!string.IsNullOrWhiteSpace(_options.Tls.ClientCertPath) &&
                !string.IsNullOrWhiteSpace(_options.Tls.ClientKeyPath))
            {
                var cert = X509Certificate2.CreateFromPemFile(
                    _options.Tls.ClientCertPath,
                    _options.Tls.ClientKeyPath);
                ssl.ClientCertificates = new X509CertificateCollection { cert };
            }
            if (!string.IsNullOrWhiteSpace(_options.Tls.CaCertPath))
            {
                var ca = new X509Certificate2(_options.Tls.CaCertPath);
                ssl.RemoteCertificateValidationCallback = (_, certificate, _, _) =>
                {
                    if (certificate is null) return false;
                    using var chain = new X509Chain();
                    chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                    chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                    chain.ChainPolicy.CustomTrustStore.Add(ca);
                    return chain.Build(new X509Certificate2(certificate));
                };
            }
            handler.SslOptions = ssl;
        }
        return GrpcChannel.ForAddress(_options.ServerAddr, new GrpcChannelOptions { HttpHandler = handler });
    }

    private async Task<(bool Registered, int GoAwayDelayMs)> RunSessionAsync(CancellationToken stopToken)
    {
        using var channel = CreateChannel();
        var client = new WorkerService.WorkerServiceClient(channel);
        var headers = new Metadata();
        if (!string.IsNullOrWhiteSpace(_options.AuthToken))
        {
            headers.Add("authorization", $"Bearer {_options.AuthToken.Trim()}");
        }

        using var call = client.Connect(headers);
        var writeLock = new SemaphoreSlim(1, 1);
        var streamClosed = false;

        async Task SendAsync(WorkerMessage msg)
        {
            msg.MessageId = Guid.NewGuid().ToString();
            msg.TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            await writeLock.WaitAsync().ConfigureAwait(false);
            try
            {
                if (!streamClosed)
                {
                    await call.RequestStream.WriteAsync(msg).ConfigureAwait(false);
                }
            }
            catch
            {
                streamClosed = true;
            }
            finally
            {
                writeLock.Release();
            }
        }

        var reg = new RegisterRequest
        {
            ProtocolVersion = SchedarWorkerOptions.ProtocolVersion,
            WorkerKey = _options.WorkerKey,
            WorkerGroup = _options.WorkerGroup,
            Hostname = Environment.MachineName,
            Version = SchedarWorkerOptions.SdkVersion,
            MaxSlots = (uint)_options.MaxSlots,
            UsedSlots = (uint)_active.Count,
        };
        reg.Tags.AddRange(_options.Tags);
        reg.Executors.Add(ExecutorType.Sdk);
        reg.Capabilities.Add("exec:sdk");
        foreach (var name in _handlers.Keys.OrderBy(k => k, StringComparer.Ordinal))
        {
            reg.Capabilities.Add($"handler:{name}");
        }
        reg.ActiveAttemptIds.AddRange(_active.Keys);
        await SendAsync(new WorkerMessage { Register = reg }).ConfigureAwait(false);

        if (!await call.ResponseStream.MoveNext(CancellationToken.None).ConfigureAwait(false))
        {
            return (false, 0);
        }
        var first = call.ResponseStream.Current;
        if (first.PayloadCase != SchedulerMessage.PayloadOneofCase.RegisterAck)
        {
            return (false, 0);
        }
        if (!first.RegisterAck.Accepted)
        {
            throw new InvalidOperationException($"Registration rejected: {first.RegisterAck.RejectReason}");
        }

        RevokeAttempts(first.RegisterAck.RevokeAttemptIds);
        var hbInterval = TimeSpan.FromMilliseconds(
            first.RegisterAck.HeartbeatIntervalMs > 0 ? first.RegisterAck.HeartbeatIntervalMs : 10_000);
        var drainSent = false;
        var goAwayDelayMs = 0;
        using var hbCts = new CancellationTokenSource();

        var hbTask = Task.Run(async () =>
        {
            DateTimeOffset? drainDeadline = null;
            var nextHb = DateTimeOffset.UtcNow + hbInterval;
            while (!hbCts.IsCancellationRequested)
            {
                if (_draining || stopToken.IsCancellationRequested)
                {
                    Drain();
                    if (!drainSent)
                    {
                        drainSent = true;
                        await SendAsync(new WorkerMessage { Drain = new DrainRequest { Reason = "worker shutting down" } })
                            .ConfigureAwait(false);
                        drainDeadline = DateTimeOffset.UtcNow + _options.ShutdownGracePeriod;
                    }
                    if (_active.IsEmpty)
                    {
                        break;
                    }
                    if (drainDeadline.HasValue && DateTimeOffset.UtcNow >= drainDeadline.Value)
                    {
                        foreach (var cts in _active.Values)
                        {
                            cts.Cancel();
                        }
                        break;
                    }
                }
                if (DateTimeOffset.UtcNow >= nextHb)
                {
                    nextHb = DateTimeOffset.UtcNow + hbInterval;
                    var hb = new Heartbeat
                    {
                        UsedSlots = (uint)_active.Count,
                        MaxSlots = (uint)_options.MaxSlots,
                    };
                    hb.ActiveAttemptIds.AddRange(_active.Keys);
                    await SendAsync(new WorkerMessage { Heartbeat = hb }).ConfigureAwait(false);
                }
                try { await Task.Delay(TimeSpan.FromMilliseconds(100), hbCts.Token).ConfigureAwait(false); }
                catch (OperationCanceledException) { break; }
            }
            await writeLock.WaitAsync().ConfigureAwait(false);
            try
            {
                if (!streamClosed)
                {
                    streamClosed = true;
                    await call.RequestStream.CompleteAsync().ConfigureAwait(false);
                }
            }
            catch { }
            finally
            {
                writeLock.Release();
            }
        });

        try
        {
            while (await call.ResponseStream.MoveNext(CancellationToken.None).ConfigureAwait(false))
            {
                var msg = call.ResponseStream.Current;
                switch (msg.PayloadCase)
                {
                    case SchedulerMessage.PayloadOneofCase.HeartbeatAck:
                        RevokeAttempts(msg.HeartbeatAck.RevokeAttemptIds);
                        break;
                    case SchedulerMessage.PayloadOneofCase.DispatchTask:
                        await HandleDispatchAsync(msg.DispatchTask, SendAsync).ConfigureAwait(false);
                        break;
                    case SchedulerMessage.PayloadOneofCase.CancelTask:
                        CancelAttempt(msg.CancelTask.AttemptId);
                        break;
                    case SchedulerMessage.PayloadOneofCase.SpawnSubtasksAck:
                        if (_pendingSpawns.TryRemove(msg.SpawnSubtasksAck.BatchId, out var tcs))
                        {
                            tcs.TrySetResult(msg.SpawnSubtasksAck);
                        }
                        break;
                    case SchedulerMessage.PayloadOneofCase.GoAway:
                        goAwayDelayMs = Math.Max(100, (int)msg.GoAway.ReconnectDelayMs);
                        return (true, goAwayDelayMs);
                }
            }
        }
        finally
        {
            hbCts.Cancel();
            try { await hbTask.ConfigureAwait(false); } catch { }
        }

        return (true, goAwayDelayMs);
    }

    private async Task HandleDispatchAsync(DispatchTask task, Func<WorkerMessage, Task> sendAsync)
    {
        if (_draining)
        {
            await sendAsync(Reject(task, DispatchRejectReason.Draining, "worker is draining")).ConfigureAwait(false);
            return;
        }
        if (task.ExecutorType != ExecutorType.Sdk)
        {
            await sendAsync(Reject(task, DispatchRejectReason.UnsupportedExecutor, "only sdk executor is supported"))
                .ConfigureAwait(false);
            return;
        }
        if (_active.Count >= _options.MaxSlots)
        {
            await sendAsync(Reject(task, DispatchRejectReason.NoAvailableSlots, "no available slots"))
                .ConfigureAwait(false);
            return;
        }
        var cts = new CancellationTokenSource();
        if (!_active.TryAdd(task.AttemptId, cts))
        {
            cts.Dispose();
            await sendAsync(Reject(task, DispatchRejectReason.DuplicateAttempt, "duplicate attempt"))
                .ConfigureAwait(false);
            return;
        }

        await sendAsync(new WorkerMessage
        {
            DispatchAck = new DispatchAck
            {
                AttemptId = task.AttemptId,
                TaskInstanceId = task.TaskInstanceId,
                Accepted = true,
            },
        }).ConfigureAwait(false);

        _ = Task.Run(() => ExecuteAttemptAsync(task, cts, sendAsync));
    }

    private async Task ExecuteAttemptAsync(
        DispatchTask task,
        CancellationTokenSource cts,
        Func<WorkerMessage, Task> sendAsync)
    {
        var startedAt = DateTimeOffset.UtcNow;
        await sendAsync(new WorkerMessage
        {
            TaskStarted = new TaskStarted
            {
                AttemptId = task.AttemptId,
                TaskInstanceId = task.TaskInstanceId,
                StartedAtMs = startedAt.ToUnixTimeMilliseconds(),
            },
        }).ConfigureAwait(false);

        var redactor = new SecretRedactor(task.ResolvedSecrets);
        var logs = new LogBuffer(
            task.AttemptId,
            redactor,
            _options.MaxLogBytesPerAttempt,
            batch => sendAsync(new WorkerMessage { LogBatch = batch }));

        var status = TaskTerminalStatus.Failed;
        int? exitCode = null;
        var errCode = string.Empty;
        var errMsg = string.Empty;
        var outputJson = string.Empty;

        try
        {
            using var cfgDoc = JsonDocument.Parse(
                string.IsNullOrWhiteSpace(task.ExecutorConfigJson) ? "{}" : task.ExecutorConfigJson);
            var handlerName = cfgDoc.RootElement.TryGetProperty("handler", out var hp) &&
                              hp.ValueKind == JsonValueKind.String
                ? hp.GetString()?.Trim()
                : null;

            if (string.IsNullOrEmpty(handlerName))
            {
                errCode = "INVALID_CONFIG";
                errMsg = "sdk executor_config requires non-empty handler";
            }
            else if (!_handlers.TryGetValue(handlerName, out var handler))
            {
                errCode = "UNKNOWN_HANDLER";
                errMsg = $"handler '{handlerName}' is not registered";
            }
            else
            {
                var ctx = new TaskContext(
                    task,
                    logs,
                    cts.Token,
                    (pct, message) => sendAsync(new WorkerMessage
                    {
                        TaskProgress = new TaskProgress
                        {
                            AttemptId = task.AttemptId,
                            TaskInstanceId = task.TaskInstanceId,
                            Percent = pct,
                            Message = redactor.Redact(message),
                        },
                    }),
                    (batchId, specs) => SpawnSubtasksAsync(task, batchId, specs, sendAsync));

                var result = await handler(ctx).ConfigureAwait(false);
                outputJson = JsonSerializer.Serialize(result ?? new { });
                status = TaskTerminalStatus.Succeeded;
                exitCode = 0;
            }
        }
        catch (HandlerException ex)
        {
            errCode = ex.Code;
            errMsg = ex.Detail;
            exitCode = ex.ExitCode;
            status = ex.Code == "CANCELED" && cts.IsCancellationRequested
                ? TaskTerminalStatus.Canceled
                : TaskTerminalStatus.Failed;
        }
        catch (OperationCanceledException)
        {
            status = TaskTerminalStatus.Canceled;
            errCode = "CANCELED";
            errMsg = "handler canceled";
        }
        catch (Exception ex)
        {
            errCode = cts.IsCancellationRequested ? "CANCELED" : "HANDLER_ERROR";
            errMsg = ex.Message;
            status = cts.IsCancellationRequested ? TaskTerminalStatus.Canceled : TaskTerminalStatus.Failed;
        }
        finally
        {
            await logs.FlushAsync().ConfigureAwait(false);
            var completed = new TaskCompleted
            {
                AttemptId = task.AttemptId,
                TaskInstanceId = task.TaskInstanceId,
                Status = status,
                ErrorCode = errCode,
                ErrorMessage = redactor.Redact(errMsg),
                OutputJson = outputJson,
                FinishedAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                Metrics = new TaskExecutionMetrics
                {
                    DurationMs = (long)(DateTimeOffset.UtcNow - startedAt).TotalMilliseconds,
                    StdoutBytes = logs.StdoutBytes,
                    StderrBytes = logs.StderrBytes,
                    DroppedLogChunks = logs.DroppedChunks,
                },
            };
            if (exitCode.HasValue)
            {
                completed.ExitCode = exitCode.Value;
            }
            await sendAsync(new WorkerMessage { TaskCompleted = completed }).ConfigureAwait(false);
            _active.TryRemove(task.AttemptId, out _);
            cts.Dispose();
        }
    }

    private async Task<IReadOnlyList<string>> SpawnSubtasksAsync(
        DispatchTask task,
        string batchId,
        IReadOnlyList<SubtaskSpec> specs,
        Func<WorkerMessage, Task> sendAsync)
    {
        var tcs = new TaskCompletionSource<SpawnSubtasksAck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingSpawns[batchId] = tcs;
        try
        {
            var req = new SpawnSubtasks
            {
                ParentTaskInstanceId = task.TaskInstanceId,
                ParentAttemptId = task.AttemptId,
                BatchId = batchId,
            };
            foreach (var s in specs)
            {
                req.Subtasks.Add(new Worker.V1.SubtaskSpec
                {
                    NodeKey = s.NodeKey,
                    ParamsJson = JsonSerializer.Serialize(s.Params ?? new { }),
                    ExecutorConfigJson = s.ExecutorConfig is null ? string.Empty : JsonSerializer.Serialize(s.ExecutorConfig),
                    Priority = s.Priority,
                });
            }
            await sendAsync(new WorkerMessage { SpawnSubtasks = req }).ConfigureAwait(false);
            var ack = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(15)).ConfigureAwait(false);
            if (!ack.Accepted)
            {
                throw new HandlerException("SPAWN_REJECTED", ack.ErrorMessage);
            }
            return ack.CreatedTaskInstanceIds.ToList();
        }
        finally
        {
            _pendingSpawns.TryRemove(batchId, out _);
        }
    }

    private static WorkerMessage Reject(DispatchTask task, DispatchRejectReason reason, string detail) =>
        new()
        {
            DispatchAck = new DispatchAck
            {
                AttemptId = task.AttemptId,
                TaskInstanceId = task.TaskInstanceId,
                Accepted = false,
                Reason = reason,
                Detail = detail,
            },
        };

    private void RevokeAttempts(IEnumerable<string> ids)
    {
        foreach (var id in ids)
        {
            CancelAttempt(id);
        }
    }

    private void CancelAttempt(string attemptId)
    {
        if (_active.TryGetValue(attemptId, out var cts))
        {
            try { cts.Cancel(); } catch (ObjectDisposedException) { }
        }
    }

    private static int Jitter(int baseMs)
    {
        var factor = 0.75 + Random.Shared.NextDouble() * 0.5;
        return Math.Max(50, (int)(baseMs * factor));
    }
}
