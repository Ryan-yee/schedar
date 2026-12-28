package schedar

import (
	"encoding/base64"
	"sort"
	"strings"
)

const redactedPlaceholder = "***REDACTED***"

// SecretRedactor replaces plaintext and base64 encodings of secret values in logs and errors.
type SecretRedactor struct {
	replacer *strings.Replacer
}

// NewSecretRedactor constructs a redactor covering raw and base64-encoded variants of each secret.
func NewSecretRedactor(secrets map[string]string) *SecretRedactor {
	if len(secrets) == 0 {
		return &SecretRedactor{}
	}
	seen := make(map[string]struct{}, len(secrets)*5)
	patterns := make([]string, 0, len(secrets)*5)
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		patterns = append(patterns, v)
	}

	for _, val := range secrets {
		if val == "" {
			continue
		}
		raw := []byte(val)
		add(val)
		add(base64.StdEncoding.EncodeToString(raw))
		add(base64.RawStdEncoding.EncodeToString(raw))
		add(base64.URLEncoding.EncodeToString(raw))
		add(base64.RawURLEncoding.EncodeToString(raw))
	}
	if len(patterns) == 0 {
		return &SecretRedactor{}
	}
	// Replace longer patterns first so base64 variants or overlapping secrets redact cleanly.
	sort.Slice(patterns, func(i, j int) bool {
		return len(patterns[i]) > len(patterns[j])
	})
	pairs := make([]string, 0, len(patterns)*2)
	for _, p := range patterns {
		pairs = append(pairs, p, redactedPlaceholder)
	}
	return &SecretRedactor{replacer: strings.NewReplacer(pairs...)}
}

// Redact returns input with all tracked secret occurrences replaced by ***REDACTED***.
func (r *SecretRedactor) Redact(input string) string {
	if r == nil || r.replacer == nil || input == "" {
		return input
	}
	return r.replacer.Replace(input)
}
