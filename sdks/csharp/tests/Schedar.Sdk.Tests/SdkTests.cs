using System.Text;
using Schedar.Sdk;
using Schedar.Worker.V1;
using Xunit;

namespace Schedar.Sdk.Tests;

public class SdkTests
{
    [Fact]
    public void SecretRedactor_MasksRawAndBase64()
    {
        const string secret = "super-secret-value-42";
        var b64 = Convert.ToBase64String(Encoding.UTF8.GetBytes(secret));
        var redactor = new SecretRedactor([new("API_SECRET", secret)]);
        var output = redactor.Redact($"raw={secret} b64={b64}");

        Assert.DoesNotContain(secret, output);
        Assert.DoesNotContain(b64, output);
        Assert.Contains(SecretRedactor.Placeholder, output);
    }

    [Fact]
    public void Options_ValidateMtlsPair()
    {
        var opts = new SchedarWorkerOptions
        {
            ServerAddr = "http://127.0.0.1:50051",
            WorkerKey = "cs-w1",
            Tls = new SchedarTlsOptions { ClientCertPath = "/tmp/cert.pem" },
        };
        Assert.Throws<ArgumentException>(opts.Validate);
    }

    [Fact]
    public async Task LogBuffer_RedactsAndFlushes()
    {
        var batches = new List<LogBatch>();
        var redactor = new SecretRedactor([new("K", "tok-123")]);
        var buf = new LogBuffer("att-1", redactor, 4096, b =>
        {
            batches.Add(b);
            return Task.CompletedTask;
        });

        buf.Write(LogStream.Stdout, "hello tok-123");
        await buf.FlushAsync();

        Assert.Single(batches);
        var text = batches[0].Chunks[0].Data.ToStringUtf8();
        Assert.DoesNotContain("tok-123", text);
        Assert.Contains(SecretRedactor.Placeholder, text);
    }
}
