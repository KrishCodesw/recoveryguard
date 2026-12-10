package com.recoveryguard.observer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.InputFormat;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;

import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import java.util.TreeSet;

/** Validates final reports against the published versioned JSON Schema. */
public final class ReportSchemaValidator {
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    private ReportSchemaValidator() {}

    public static void validate(String json) throws IOException {
        JsonNode report = MAPPER.readTree(json);
        try (InputStream schemaStream = ReportSchemaValidator.class
                .getResourceAsStream("/report-v5.schema.json")) {
            if (schemaStream == null) {
                throw new IOException("Report schema resource is missing");
            }
            JsonSchema schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
                    .getSchema(schemaStream, InputFormat.JSON);
            Set<ValidationMessage> errors = schema.validate(report);
            if (!errors.isEmpty()) {
                TreeSet<String> messages = new TreeSet<>();
                errors.forEach(error -> messages.add(error.getMessage()));
                throw new IOException("Report does not match schema v5: " + String.join("; ", messages));
            }
        }
    }
}
