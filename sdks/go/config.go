package schedar

import (
	"errors"
	"strings"
	"time"
)

const (
	// ProtocolVersion identifies the worker gRPC stream protocol version.
	ProtocolVersion = "1.0"
	// SDKVersion identifies this Go SDK release.
	SDKVersion = "0.3.1"
	// DefaultWorkerGroup is used when Config.WorkerGroup is empty.
	DefaultWorkerGroup = "default"
	// DefaultMaxSlots is the default per-worker task concurrency.
	DefaultMaxSlots = 8
	// DefaultMaxLogBytesPerAttempt caps log bytes per attempt before truncation.
	DefaultMaxLogBytesPerAttempt = 10 * 1024 * 1024
	// DefaultShutdownGracePeriod waits for in-flight tasks before force cancellation.
	DefaultShutdownGracePeriod = 30 * time.Second
	// DefaultCancelGracePeriod is the default cancellation grace window.
	DefaultCancelGracePeriod = 10 * time.Second
)

// TLSConfig configures optional TLS or mTLS for the gRPC connection to the scheduler.
type TLSConfig struct {
	CACertPath     string
	ClientCertPath string
	ClientKeyPath  string
	ServerName     string
}

// Config holds configuration for a Schedar Go SDK worker.
type Config struct {
	ServerAddr            string
	WorkerKey             string
	WorkerGroup           string
	Tags                  []string
	MaxSlots              int
	AuthToken             string
	TLS                   *TLSConfig
	ShutdownGracePeriod   time.Duration
	CancelGracePeriod     time.Duration
	MaxLogBytesPerAttempt int
}

// DefaultConfig returns a Config initialized with sensible defaults.
func DefaultConfig(serverAddr, workerKey string) Config {
	return Config{
		ServerAddr:            serverAddr,
		WorkerKey:             workerKey,
		WorkerGroup:           DefaultWorkerGroup,
		MaxSlots:              DefaultMaxSlots,
		ShutdownGracePeriod:   DefaultShutdownGracePeriod,
		CancelGracePeriod:     DefaultCancelGracePeriod,
		MaxLogBytesPerAttempt: DefaultMaxLogBytesPerAttempt,
	}
}

// Validate normalizes defaults and checks required worker invariants.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.ServerAddr) == "" {
		return errors.New("server address must not be empty")
	}
	if strings.TrimSpace(c.WorkerKey) == "" {
		return errors.New("worker key must not be empty")
	}
	if strings.TrimSpace(c.WorkerGroup) == "" {
		c.WorkerGroup = DefaultWorkerGroup
	}
	if c.MaxSlots <= 0 {
		c.MaxSlots = DefaultMaxSlots
	}
	if c.ShutdownGracePeriod <= 0 {
		c.ShutdownGracePeriod = DefaultShutdownGracePeriod
	}
	if c.CancelGracePeriod <= 0 {
		c.CancelGracePeriod = DefaultCancelGracePeriod
	}
	if c.MaxLogBytesPerAttempt <= 0 {
		c.MaxLogBytesPerAttempt = DefaultMaxLogBytesPerAttempt
	}
	if c.TLS != nil {
		hasCert := strings.TrimSpace(c.TLS.ClientCertPath) != ""
		hasKey := strings.TrimSpace(c.TLS.ClientKeyPath) != ""
		if hasCert != hasKey {
			return errors.New("both ClientCertPath and ClientKeyPath must be set for mTLS")
		}
	}
	return nil
}
