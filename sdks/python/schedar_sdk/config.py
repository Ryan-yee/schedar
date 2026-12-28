"""Configuration types for the Schedar Python SDK worker."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

PROTOCOL_VERSION = "1.0"
SDK_VERSION = "0.3.0"
DEFAULT_WORKER_GROUP = "default"
DEFAULT_MAX_SLOTS = 8
DEFAULT_MAX_LOG_BYTES_PER_ATTEMPT = 10 * 1024 * 1024
DEFAULT_SHUTDOWN_GRACE_PERIOD_S = 30.0
DEFAULT_CANCEL_GRACE_PERIOD_S = 10.0


@dataclass
class TLSConfig:
    ca_cert_path: Optional[str] = None
    client_cert_path: Optional[str] = None
    client_key_path: Optional[str] = None


@dataclass
class WorkerConfig:
    server_addr: str
    worker_key: str
    worker_group: str = DEFAULT_WORKER_GROUP
    tags: List[str] = field(default_factory=list)
    max_slots: int = DEFAULT_MAX_SLOTS
    auth_token: Optional[str] = None
    tls: Optional[TLSConfig] = None
    shutdown_grace_period_s: float = DEFAULT_SHUTDOWN_GRACE_PERIOD_S
    cancel_grace_period_s: float = DEFAULT_CANCEL_GRACE_PERIOD_S
    max_log_bytes_per_attempt: int = DEFAULT_MAX_LOG_BYTES_PER_ATTEMPT

    def validate(self) -> None:
        if not self.server_addr or not self.server_addr.strip():
            raise ValueError("server_addr must not be empty")
        if not self.worker_key or not self.worker_key.strip():
            raise ValueError("worker_key must not be empty")
        if not self.worker_group or not self.worker_group.strip():
            self.worker_group = DEFAULT_WORKER_GROUP
        if self.max_slots < 1:
            raise ValueError("max_slots must be at least 1")
        if self.shutdown_grace_period_s <= 0:
            raise ValueError("shutdown_grace_period_s must be > 0")
        if self.cancel_grace_period_s <= 0:
            raise ValueError("cancel_grace_period_s must be > 0")
        if self.max_log_bytes_per_attempt < 1:
            raise ValueError("max_log_bytes_per_attempt must be >= 1")
        if self.tls is not None:
            has_cert = bool(self.tls.client_cert_path and self.tls.client_cert_path.strip())
            has_key = bool(self.tls.client_key_path and self.tls.client_key_path.strip())
            if has_cert != has_key:
                raise ValueError("both client_cert_path and client_key_path must be set for mTLS")
