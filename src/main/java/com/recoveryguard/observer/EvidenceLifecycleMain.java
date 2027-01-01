package com.recoveryguard.observer;

import com.recoveryguard.engine.ExitCodes;
import com.recoveryguard.persistence.AuditEvent;
import com.recoveryguard.persistence.EvidenceLifecycleService;
import com.recoveryguard.persistence.InvestigationMetadata;
import com.recoveryguard.persistence.PersistenceException;
import com.recoveryguard.persistence.SQLiteEvidenceStore;
import com.recoveryguard.security.EvidenceAccessControl;
import com.recoveryguard.security.EvidenceEncryption;
import com.recoveryguard.security.SensitiveValueRedactor;

import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Evidence lifecycle command line: verified export/import, deletion, retention
 * cleanup, backup/restore, and audit listing. Access checks use an explicit
 * role policy and rely on the local operating-system account as the identity
 * boundary; every outcome is written to the append-only audit log.
 */
public final class EvidenceLifecycleMain {
    private static final String PRODUCT_VERSION = "0.1.0-SNAPSHOT";

    private EvidenceLifecycleMain() { }

    public static void main(String[] args) {
        int exitCode = run(args, System.out, System.err);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    static int run(String[] args, PrintStream output, PrintStream error) {
        Map<String, List<String>> options = new LinkedHashMap<>();
        String command = null;
        try {
            if (args.length == 0) {
                usage(error);
                return ExitCodes.INVALID_INPUT;
            }
            command = args[0];
            if (command.equals("--help") || command.equals("help")) {
                usage(output);
                return 0;
            }
            for (int index = 1; index < args.length; index++) {
                String argument = args[index];
                if (!argument.startsWith("--")) {
                    throw new IllegalArgumentException("unexpected argument: " + argument);
                }
                String key = argument.substring(2);
                String value;
                if (index + 1 < args.length && !args[index + 1].startsWith("--")) {
                    value = args[++index];
                } else {
                    value = "true";
                }
                options.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
            }
            String roleText = single(options, "role");
            EvidenceAccessControl.Role role = roleText == null
                    ? EvidenceAccessControl.roleFromEnvironment()
                    : parseRole(roleText);
            String actor = single(options, "actor") == null
                    ? EvidenceAccessControl.actorFromEnvironment()
                    : single(options, "actor");
            return switch (command) {
                case "export" -> export(options, role, actor, output, error);
                case "verify-export" -> verifyExport(options, role, output, error);
                case "import-export" -> importExport(options, role, actor, output, error);
                case "delete" -> delete(options, role, actor, output, error);
                case "cleanup" -> cleanup(options, role, actor, output, error);
                case "backup" -> backup(options, role, actor, output, error);
                case "restore" -> restore(options, role, actor, output, error);
                case "audit" -> audit(options, role, output, error);
                default -> throw new IllegalArgumentException("unknown command: " + command);
            };
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            error.println("Access denied: " + exception.getMessage());
            return ExitCodes.INVALID_INPUT;
        } catch (IllegalArgumentException | PersistenceException exception) {
            error.println("Invalid request or evidence: "
                    + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.INVALID_INPUT;
        } catch (RuntimeException exception) {
            error.println("Evidence lifecycle operation failed: "
                    + exception.getClass().getSimpleName() + ": "
                    + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.EXECUTION_ERROR;
        }
    }

    private static int export(Map<String, List<String>> options,
                              EvidenceAccessControl.Role role, String actor,
                              PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        UUID investigation = requiredUuid(options, "investigation");
        Path target = Path.of(required(options, "output"));
        try {
            EvidenceAccessControl.require(role, EvidenceAccessControl.Action.EXPORT_EVIDENCE);
            SQLiteEvidenceStore store = openStore(database);
            EvidenceLifecycleService service = new EvidenceLifecycleService(store);
            char[] passphrase = passphrase(options);
            EvidenceLifecycleService.ExportVerification verification;
            if (passphrase == null) {
                verification = service.exportInvestigation(investigation, target);
            } else {
                verification = service.exportInvestigationEncrypted(
                        investigation, target, passphrase);
            }
            store.appendAuditEvent(actor, AuditEvent.AuditAction.EXPORT, "investigation",
                    investigation.toString(), AuditEvent.AuditOutcome.SUCCESS,
                    "Exported investigation; observations=" + verification.observationCount()
                            + ", timelineEntries=" + verification.timelineEntryCount()
                            + ", pollAttempts=" + verification.pollAttemptCount()
                            + ", encrypted=" + verification.encrypted());
            output.println("Verified export written: " + target);
            output.println("investigation.id=" + verification.investigationId());
            output.println("encrypted=" + verification.encrypted());
            output.println("manifest.sha256=" + verification.manifestSha256());
            return 0;
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            auditDenied(database, actor, EvidenceAccessControl.Action.EXPORT_EVIDENCE,
                    "investigation", investigation.toString());
            throw exception;
        }
    }

    private static int verifyExport(Map<String, List<String>> options,
                                    EvidenceAccessControl.Role role,
                                    PrintStream output, PrintStream error) {
        EvidenceAccessControl.require(role, EvidenceAccessControl.Action.VIEW_INVESTIGATION);
        Path input = Path.of(required(options, "input"));
        EvidenceLifecycleService service = new EvidenceLifecycleService(
                new SQLiteEvidenceStore(Path.of("recoveryguard-evidence.db"), PRODUCT_VERSION));
        EvidenceLifecycleService.ExportVerification verification =
                service.verifyExport(input, passphrase(options));
        output.println("Export verified: " + verification.path());
        output.println("investigation.id=" + verification.investigationId());
        output.println("encrypted=" + verification.encrypted());
        output.println("observations=" + verification.observationCount());
        output.println("timeline.entries=" + verification.timelineEntryCount());
        output.println("poll.attempts=" + verification.pollAttemptCount());
        output.println("manifest.sha256=" + verification.manifestSha256());
        return 0;
    }

    private static int importExport(Map<String, List<String>> options,
                                    EvidenceAccessControl.Role role, String actor,
                                    PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        Path input = Path.of(required(options, "input"));
        try {
            EvidenceAccessControl.require(role, EvidenceAccessControl.Action.IMPORT_EVIDENCE);
            try (CaptureLock ignored = CaptureLock.acquire(database)) {
                EvidenceLifecycleService service = new EvidenceLifecycleService(
                        new SQLiteEvidenceStore(database, PRODUCT_VERSION));
                UUID investigationId = service.importExport(input, database, PRODUCT_VERSION,
                        passphrase(options));
                output.println("Imported and verified investigation: " + investigationId);
                return 0;
            }
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            auditDenied(database, actor, EvidenceAccessControl.Action.IMPORT_EVIDENCE,
                    "export", input.getFileName().toString());
            throw exception;
        }
    }

    private static int delete(Map<String, List<String>> options,
                              EvidenceAccessControl.Role role, String actor,
                              PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        UUID investigationId = UUID.fromString(required(options, "investigation"));
        try {
            EvidenceAccessControl.require(role, EvidenceAccessControl.Action.DELETE_EVIDENCE);
            try (CaptureLock ignored = CaptureLock.acquire(database)) {
                SQLiteEvidenceStore store = openStore(database);
                EvidenceLifecycleService.DeletionResult result =
                        new EvidenceLifecycleService(store).deleteInvestigation(
                                investigationId, actor);
                output.println("Deleted investigation: " + result.investigationId());
                output.println("observations=" + result.observationCount());
                output.println("timeline.entries=" + result.timelineEntryCount());
                output.println("poll.attempts=" + result.pollAttemptCount());
                return 0;
            }
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            auditDenied(database, actor, EvidenceAccessControl.Action.DELETE_EVIDENCE,
                    "investigation", investigationId.toString());
            throw exception;
        }
    }

    private static int cleanup(Map<String, List<String>> options,
                               EvidenceAccessControl.Role role, String actor,
                               PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        int maxAgeDays = Integer.parseInt(required(options, "max-age-days"));
        int maxInvestigations = Integer.parseInt(
                options.getOrDefault("max-investigations", List.of("1000")).get(0));
        Set<UUID> holds = new java.util.LinkedHashSet<>();
        for (String hold : options.getOrDefault("hold", List.of())) {
            holds.add(UUID.fromString(hold));
        }
        try {
            EvidenceAccessControl.require(role, EvidenceAccessControl.Action.DELETE_EVIDENCE);
            try (CaptureLock ignored = CaptureLock.acquire(database)) {
                SQLiteEvidenceStore store = openStore(database);
                EvidenceLifecycleService.CleanupResult result =
                        new EvidenceLifecycleService(store).cleanup(Instant.now(),
                                Duration.ofDays(maxAgeDays), maxInvestigations, holds, actor);
                output.println("Retention cleanup completed; deleted="
                        + result.deletedInvestigationIds().size());
                for (UUID deleted : result.deletedInvestigationIds()) {
                    output.println("deleted.investigation=" + deleted);
                }
                return 0;
            }
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            auditDenied(database, actor, EvidenceAccessControl.Action.DELETE_EVIDENCE,
                    "retention", database.getFileName().toString());
            throw exception;
        }
    }

    private static int backup(Map<String, List<String>> options,
                              EvidenceAccessControl.Role role, String actor,
                              PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        Path target = Path.of(required(options, "output"));
        try {
            EvidenceAccessControl.require(role,
                    EvidenceAccessControl.Action.BACKUP_RESTORE);
            SQLiteEvidenceStore store = openStore(database);
            new EvidenceLifecycleService(store).backup(target, actor);
            output.println("Online backup written: " + target);
            return 0;
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            auditDenied(database, actor, EvidenceAccessControl.Action.BACKUP_RESTORE,
                    "database", database.getFileName().toString());
            throw exception;
        }
    }

    private static int restore(Map<String, List<String>> options,
                               EvidenceAccessControl.Role role, String actor,
                               PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        Path input = Path.of(required(options, "input"));
        try {
            EvidenceAccessControl.require(role,
                    EvidenceAccessControl.Action.BACKUP_RESTORE);
            try (CaptureLock ignored = CaptureLock.acquire(database)) {
                new EvidenceLifecycleService(new SQLiteEvidenceStore(database, PRODUCT_VERSION))
                        .restore(input, database, actor, PRODUCT_VERSION);
                output.println("Restored and verified database: " + database);
                return 0;
            }
        } catch (EvidenceAccessControl.AccessDeniedException exception) {
            auditDenied(database, actor, EvidenceAccessControl.Action.BACKUP_RESTORE,
                    "database", database.getFileName().toString());
            throw exception;
        }
    }

    private static int audit(Map<String, List<String>> options,
                             EvidenceAccessControl.Role role,
                             PrintStream output, PrintStream error) {
        Path database = Path.of(required(options, "database"));
        EvidenceAccessControl.require(role, EvidenceAccessControl.Action.VIEW_AUDIT);
        SQLiteEvidenceStore store = openStore(database);
        List<AuditEvent> events = store.listAuditEvents();
        for (AuditEvent event : events) {
            output.println(event.eventId() + " " + event.occurredAt() + " "
                    + event.actor() + " " + event.action() + " "
                    + event.resourceType() + " " + event.resourceId() + " "
                    + event.outcome() + " " + event.detail());
        }
        output.println("audit.events=" + events.size());
        return 0;
    }

    private static void auditDenied(Path database, String actor,
                                    EvidenceAccessControl.Action action,
                                    String resourceType, String resourceId) {
        try {
            if (!java.nio.file.Files.isRegularFile(database)) return;
            SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, PRODUCT_VERSION);
            store.initialize();
            store.appendAuditEvent(actor, AuditEvent.AuditAction.AUTHORIZATION_DENIED,
                    resourceType, resourceId, AuditEvent.AuditOutcome.DENIED,
                    "Denied action: " + action);
        } catch (RuntimeException ignored) {
            // Denial is still returned even if the local audit append fails.
        }
    }

    private static SQLiteEvidenceStore openStore(Path database) {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, PRODUCT_VERSION);
        store.initialize();
        return store;
    }

    private static char[] passphrase(Map<String, List<String>> options) {
        String keyFile = single(options, "key-file");
        String keyEnv = single(options, "key-env");
        if (keyFile != null && keyEnv != null) {
            throw new IllegalArgumentException("--key-file and --key-env are mutually exclusive");
        }
        if (keyFile != null) {
            return EvidenceEncryption.readPassphrase(Path.of(keyFile));
        }
        if (keyEnv != null) {
            return EvidenceEncryption.passphraseFromEnvironment(keyEnv);
        }
        return null;
    }

    private static EvidenceAccessControl.Role parseRole(String raw) {
        try {
            return EvidenceAccessControl.Role.valueOf(raw.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("unsupported role: " + raw);
        }
    }

    private static String required(Map<String, List<String>> options, String name) {
        String value = single(options, name);
        if (value == null || value.isBlank() || value.equals("true")) {
            throw new IllegalArgumentException("--" + name + " is required");
        }
        return value;
    }

    private static UUID requiredUuid(Map<String, List<String>> options, String name) {
        String value = required(options, name);
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("--" + name + " must be a UUID");
        }
    }

    private static String single(Map<String, List<String>> options, String name) {
        List<String> values = options.get(name);
        if (values == null) return null;
        if (values.size() > 1) {
            throw new IllegalArgumentException("--" + name + " may only be specified once");
        }
        return values.get(0);
    }

    private static void usage(PrintStream output) {
        output.println("Usage: EvidenceLifecycleMain <command> [options]");
        output.println("Commands:");
        output.println("  export --database <db> --investigation <uuid> --output <file> [--key-file <f>|--key-env <VAR>] [--role <role>] [--actor <name>]");
        output.println("  verify-export --input <file> [--key-file <f>|--key-env <VAR>] [--role <role>]");
        output.println("  import-export --input <file> --database <db> [--key-file <f>|--key-env <VAR>] [--role <role>] [--actor <name>]");
        output.println("  delete --database <db> --investigation <uuid> [--role <role>] [--actor <name>]");
        output.println("  cleanup --database <db> --max-age-days <n> [--max-investigations <n>] [--hold <uuid>]... [--role <role>] [--actor <name>]");
        output.println("  backup --database <db> --output <file> [--role <role>] [--actor <name>]");
        output.println("  restore --database <db> --input <file> [--role <role>] [--actor <name>]");
        output.println("  audit --database <db> [--role <role>]");
        output.println("Roles: VIEWER, OPERATOR, ADMIN. Default role: RECOVERYGUARD_ROLE or VIEWER.");
        output.println("Key material is read only from --key-file or the named environment variable; never pass key values on the command line.");
    }
}
