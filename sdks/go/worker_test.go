package schedar

import (
	"encoding/base64"
	"strings"
	"testing"

	workerv1 "github.com/schedar-io/schedar/sdks/go/proto/workerv1"
)

func TestSecretRedactorPlainAndBase64(t *testing.T) {
	secret := "super-secret-value-42"
	b64 := base64.StdEncoding.EncodeToString([]byte(secret))
	redactor := NewSecretRedactor(map[string]string{"API_SECRET": secret})

	out := redactor.Redact("raw=" + secret + " b64=" + b64)
	if strings.Contains(out, secret) || strings.Contains(out, b64) {
		t.Fatalf("secret leaked in output: %q", out)
	}
	if strings.Count(out, redactedPlaceholder) != 2 {
		t.Fatalf("expected 2 redacted placeholders, got: %q", out)
	}
}

func TestConfigValidateDefaultsAndMTLS(t *testing.T) {
	cfg := DefaultConfig("http://127.0.0.1:50051", "go-w1")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	cfg.TLS = &TLSConfig{ClientCertPath: "/tmp/cert.pem"}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected mTLS validation error when ClientKeyPath is missing")
	}
}

func TestLogBufferRedactsAndFlushes(t *testing.T) {
	var batches []*workerv1.LogBatch
	redactor := NewSecretRedactor(map[string]string{"K": "tok-123"})
	buf := newLogBuffer("att-1", redactor, 4096, func(b *workerv1.LogBatch) error {
		batches = append(batches, b)
		return nil
	})
	buf.write(workerv1.LogStream_LOG_STREAM_STDOUT, "hello tok-123")
	buf.flush()
	if len(batches) != 1 || len(batches[0].Chunks) != 1 {
		t.Fatalf("expected 1 batch with 1 chunk, got %d", len(batches))
	}
	got := string(batches[0].Chunks[0].Data)
	if strings.Contains(got, "tok-123") || !strings.Contains(got, redactedPlaceholder) {
		t.Fatalf("unexpected redacted log line: %q", got)
	}
}
