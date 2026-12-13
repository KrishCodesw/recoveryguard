package com.recoveryguard.security;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Central redaction policy for Kafka configuration values and diagnostic text. */
public final class SensitiveValueRedactor {
    private static final Pattern SENSITIVE_ASSIGNMENT = Pattern.compile(
            "(?i)(sasl\\.jaas\\.config|(?:sasl|ssl)\\.[a-z0-9._-]*(?:password|passwd|secret|credential|token|jaas|keystore|truststore|private[._-]?key)[a-z0-9._-]*|[a-z0-9._-]*(?:password|passwd|secret|credential|token)[a-z0-9._-]*)\\s*([=:])\\s*(\"[^\"]*\"|'[^']*'|[^;\\r\\n,]+)");

    private SensitiveValueRedactor() { }

    public static boolean isSensitiveKey(String key) {
        if (key == null) return false;
        String normalized = key.trim().toLowerCase(Locale.ROOT);
        return normalized.startsWith("sasl.") || normalized.startsWith("ssl.keystore.")
                || normalized.startsWith("ssl.truststore.") || normalized.startsWith("ssl.key.")
                || normalized.contains("password") || normalized.contains("passwd")
                || normalized.contains("secret") || normalized.contains("credential")
                || normalized.contains("token") || normalized.contains("private.key");
    }

    public static String redactConfigValue(String key, String value) {
        if (value == null) return "<null>";
        return isSensitiveKey(key) ? "<redacted>" : value;
    }

    public static String redactText(String text) {
        if (text == null || text.isBlank()) return text;
        Matcher matcher = SENSITIVE_ASSIGNMENT.matcher(text);
        return matcher.replaceAll("$1$2<redacted>");
    }
}
