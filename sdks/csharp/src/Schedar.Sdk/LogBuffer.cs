using System.Text;
using Google.Protobuf;
using Schedar.Worker.V1;

namespace Schedar.Sdk;

/// <summary>Thread-safe secret-redacting log buffer with bounded per-attempt byte caps.</summary>
public sealed class LogBuffer
{
    private const int ChunkMaxBytes = 32 * 1024;
    private const int BatchMaxItems = 16;

    private readonly string _attemptId;
    private readonly SecretRedactor _redactor;
    private readonly int _maxBytes;
    private readonly Func<LogBatch, Task> _sendBatch;
    private readonly object _lock = new();

    private long _seq;
    private int _totalBytes;
    private bool _truncated;
    private List<LogChunk> _pending = [];
    private ulong _stdoutBytes;
    private ulong _stderrBytes;
    private ulong _droppedChunks;

    public LogBuffer(
        string attemptId,
        SecretRedactor redactor,
        int maxBytes,
        Func<LogBatch, Task> sendBatch)
    {
        _attemptId = attemptId;
        _redactor = redactor;
        _maxBytes = maxBytes;
        _sendBatch = sendBatch;
    }

    public ulong StdoutBytes { get { lock (_lock) return _stdoutBytes; } }
    public ulong StderrBytes { get { lock (_lock) return _stderrBytes; } }
    public ulong DroppedChunks { get { lock (_lock) return _droppedChunks; } }

    public void Write(LogStream stream, string line)
    {
        var normalized = line.EndsWith('\n') ? line : $"{line}\n";
        var bytes = Encoding.UTF8.GetBytes(_redactor.Redact(normalized));
        LogBatch? batch = null;

        lock (_lock)
        {
            if (stream == LogStream.Stdout) _stdoutBytes += (ulong)bytes.Length;
            else if (stream == LogStream.Stderr) _stderrBytes += (ulong)bytes.Length;

            if (_totalBytes + bytes.Length > _maxBytes)
            {
                if (!_truncated)
                {
                    _truncated = true;
                    _seq++;
                    _pending.Add(new LogChunk
                    {
                        Seq = _seq,
                        Stream = LogStream.System,
                        TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                        Data = ByteString.CopyFromUtf8("[schedar] log truncated at per-attempt byte limit\n"),
                    });
                }
                _droppedChunks++;
            }
            else
            {
                _totalBytes += bytes.Length;
                var offset = 0;
                while (offset < bytes.Length)
                {
                    var len = Math.Min(ChunkMaxBytes, bytes.Length - offset);
                    _seq++;
                    _pending.Add(new LogChunk
                    {
                        Seq = _seq,
                        Stream = stream,
                        TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                        Data = ByteString.CopyFrom(bytes, offset, len),
                    });
                    offset += len;
                }
            }

            if (_pending.Count >= BatchMaxItems)
            {
                batch = DrainLocked();
            }
        }

        if (batch is not null)
        {
            _ = _sendBatch(batch);
        }
    }

    public async Task FlushAsync()
    {
        LogBatch? batch;
        lock (_lock)
        {
            if (_pending.Count == 0) return;
            batch = DrainLocked();
        }
        await _sendBatch(batch).ConfigureAwait(false);
    }

    private LogBatch DrainLocked()
    {
        var batch = new LogBatch
        {
            AttemptId = _attemptId,
            SeqStart = _pending[0].Seq,
        };
        batch.Chunks.AddRange(_pending);
        _pending = [];
        return batch;
    }
}
