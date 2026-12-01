package com.recoveryguard.engine;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/** Reads a versioned JSON evidence bundle from an external evidence source. */
public final class JsonRecordIntegrityEvidenceSource implements RecordIntegrityEvidenceSource {

    private static final long MAX_BUNDLE_BYTES = 64L * 1024 * 1024;

    private final ObjectMapper mapper;

    public JsonRecordIntegrityEvidenceSource() {
        this(new ObjectMapper().findAndRegisterModules());
    }

    JsonRecordIntegrityEvidenceSource(ObjectMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
    }

    @Override
    public LoadedRecordIntegrityEvidence load(Path source) throws IOException {
        Objects.requireNonNull(source, "source must not be null");
        Path normalized = source.toAbsolutePath().normalize();
        if (!Files.isRegularFile(normalized)) {
            throw new IOException("Record-integrity evidence file does not exist: " + normalized);
        }

        long fileSize = Files.size(normalized);
        if (fileSize == 0) {
            throw new IOException("Record-integrity evidence file is empty");
        }
        if (fileSize > MAX_BUNDLE_BYTES) {
            throw new IOException("Record-integrity evidence file exceeds 64 MiB");
        }

        byte[] bytes = Files.readAllBytes(normalized);
        if (bytes.length == 0) {
            throw new IOException("Record-integrity evidence file is empty");
        }

        RecordIntegrityEvidence evidence;
        try {
            evidence = mapper.readValue(bytes, RecordIntegrityEvidence.class);
        } catch (IOException exception) {
            throw new IOException("Record-integrity evidence file is invalid", exception);
        }

        return new LoadedRecordIntegrityEvidence(evidence, sha256(bytes));
    }

    private static String sha256(byte[] bytes) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }
}
