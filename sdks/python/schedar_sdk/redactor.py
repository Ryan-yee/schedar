"""Secret redactor matching raw and base64-encoded secret values."""

from __future__ import annotations

import base64
from typing import Dict, List

REDACTED_PLACEHOLDER = "***REDACTED***"


class SecretRedactor:
    """Replaces plaintext and base64 encodings of tracked secrets with ***REDACTED***."""

    def __init__(self, secrets: Dict[str, str]) -> None:
        seen = set()
        patterns: List[str] = []

        def _add(val: str) -> None:
            if val and val not in seen:
                seen.add(val)
                patterns.append(val)

        for value in (secrets or {}).values():
            if not value:
                continue
            raw = value.encode("utf-8")
            std_b64 = base64.b64encode(raw).decode("ascii")
            url_b64 = base64.urlsafe_b64encode(raw).decode("ascii")
            _add(value)
            _add(std_b64)
            _add(std_b64.rstrip("="))
            _add(url_b64)
            _add(url_b64.rstrip("="))

        patterns.sort(key=len, reverse=True)
        self._patterns = patterns

    def redact(self, text: str) -> str:
        if not text or not self._patterns:
            return text
        out = text
        for pattern in self._patterns:
            if pattern in out:
                out = out.replace(pattern, REDACTED_PLACEHOLDER)
        return out
