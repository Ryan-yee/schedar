package dev.schedar.sdk;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Replaces raw and Base64 encodings of secret values with {@code ***REDACTED***}. */
public final class SecretRedactor {
    public static final String PLACEHOLDER = "***REDACTED***";

    private final List<String> patterns;

    public SecretRedactor(Map<String, String> secrets) {
        if (secrets == null || secrets.isEmpty()) {
            this.patterns = List.of();
            return;
        }
        Set<String> unique = new LinkedHashSet<>();
        for (String value : secrets.values()) {
            if (value == null || value.isEmpty()) {
                continue;
            }
            byte[] raw = value.getBytes(StandardCharsets.UTF_8);
            unique.add(value);
            unique.add(Base64.getEncoder().encodeToString(raw));
            unique.add(Base64.getEncoder().withoutPadding().encodeToString(raw));
            unique.add(Base64.getUrlEncoder().encodeToString(raw));
            unique.add(Base64.getUrlEncoder().withoutPadding().encodeToString(raw));
        }
        List<String> sorted = new ArrayList<>(unique);
        sorted.sort((a, b) -> Integer.compare(b.length(), a.length()));
        this.patterns = List.copyOf(sorted);
    }

    public String redact(String input) {
        if (input == null || input.isEmpty() || patterns.isEmpty()) {
            return input;
        }
        String out = input;
        for (String pattern : patterns) {
            if (out.contains(pattern)) {
                out = out.replace(pattern, PLACEHOLDER);
            }
        }
        return out;
    }
}
