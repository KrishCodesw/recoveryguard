package com.recoveryguard.observer;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

class ObserverAdminReadOnlyBoundaryTest {
    private static final Set<String> DOCUMENTED_ALLOWLIST = Set.of(
            "describeCluster", "listTopics", "describeTopics", "describeFeatures",
            "describeMetadataQuorum", "describeConfigs", "close",
            "listPartitionReassignments", "describeLogDirs");
    private static final Pattern ADMIN_VARIABLE = Pattern.compile("\\bAdmin\\s+(\\w+)");

    @Test
    void everyAdminApiMethodUsedByObserverIsDocumentedAndReadOnly() throws IOException {
        Path root = Path.of("src/main/java/com/recoveryguard/observer");
        Set<String> observed = new LinkedHashSet<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(path -> path.toString().endsWith(".java")).toList()) {
                observed.addAll(findAdminCalls(Files.readString(file)));
            }
        }
        assertFalse(observed.isEmpty(), "The test must discover Admin API calls in Observer sources");
        assertCallsAllowed(observed);
    }

    @Test
    void guardRejectsMutatingAdminCallWhenOneIsIntroduced() {
        String regression = "import org.apache.kafka.clients.admin.Admin; class Bad { "
                + "void mutate(Admin admin) { admin.deleteTopics(List.of(\"unsafe\")); } }";
        assertThrows(AssertionError.class, () -> assertCallsAllowed(findAdminCalls(regression)));
    }

    private static void assertCallsAllowed(Set<String> calls) {
        Set<String> unexpected = new LinkedHashSet<>(calls);
        unexpected.removeAll(DOCUMENTED_ALLOWLIST);
        assertTrue(unexpected.isEmpty(), "Undocumented or mutating Kafka Admin API calls: " + unexpected);
    }

    private static String stripCommentsAndStrings(String source) {
        return source.replaceAll("(?s)/\\*.*?\\*/", " ")
                .replaceAll("//[^\\r\\n]*", " ")
                .replaceAll("\\\"(?:\\\\\\\\.|[^\\\"\\\\\\\\])*+\\\"", "\\\"\\\"");
    }

    private static Set<String> findAdminCalls(String source) {
        String code = stripCommentsAndStrings(source);
        Matcher declarations = ADMIN_VARIABLE.matcher(code);
        Set<String> variables = new LinkedHashSet<>();
        while (declarations.find()) variables.add(declarations.group(1));
        Set<String> calls = new LinkedHashSet<>();
        for (String variable : variables) {
            Matcher invocation = Pattern.compile("\\b" + Pattern.quote(variable)
                    + "\\s*\\.\\s*(\\w+)\\s*\\(").matcher(code);
            while (invocation.find()) calls.add(invocation.group(1));
        }
        return calls;
    }
}
