/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.
 */
package org.example.nifi.processors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.SupportsBatching;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.ValidationContext;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

@SupportsBatching
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@Tags({"json", "schema", "validation", "jsonschema"})
@CapabilityDescription(
    "Validates JSON content of a FlowFile against a JSON Schema. The schema can be provided " +
    "inline as a processor property or fetched from a Distributed Map Cache service by name. " +
    "Supports JSON Schema Draft-07, Draft-2019-09 and Draft-2020-12. " +
    "Valid documents are routed to 'valid', invalid to 'invalid', and errors to 'failure'."
)
@WritesAttributes({
    @WritesAttribute(attribute = "validation.result",
        description = "The validation result: 'valid' or 'invalid'"),
    @WritesAttribute(attribute = "validation.error",
        description = "JSON array of validation error messages, or error description on failure"),
    @WritesAttribute(attribute = "validation.error.count",
        description = "Number of validation errors found"),
    @WritesAttribute(attribute = "validation.schema.source",
        description = "Source of the schema: 'inline' or 'cache:<schema_name>'")
})
public class ValidateJsonSchema extends AbstractProcessor {

    // ──────────────────────────── Allowable values ────────────────────────────

    static final AllowableValue SCHEMA_VERSION_AUTO = new AllowableValue(
            "AUTO", "Auto-detect", "Detect schema version from the $schema field");
    static final AllowableValue SCHEMA_VERSION_DRAFT_07 = new AllowableValue(
            "DRAFT_07", "Draft-07", "JSON Schema Draft-07");
    static final AllowableValue SCHEMA_VERSION_DRAFT_2019_09 = new AllowableValue(
            "DRAFT_2019_09", "Draft 2019-09", "JSON Schema Draft 2019-09");
    static final AllowableValue SCHEMA_VERSION_DRAFT_2020_12 = new AllowableValue(
            "DRAFT_2020_12", "Draft 2020-12", "JSON Schema Draft 2020-12");

    static final AllowableValue ERROR_STRATEGY_ATTRIBUTE = new AllowableValue(
            "ATTRIBUTE", "Write to Attributes",
            "Write validation errors to FlowFile attributes");
    static final AllowableValue ERROR_STRATEGY_CONTENT = new AllowableValue(
            "CONTENT", "Replace Content",
            "Replace FlowFile content with a JSON validation error report");

    // ──────────────────────────── Properties ────────────────────────────

    static final PropertyDescriptor SCHEMA_TEXT = new PropertyDescriptor.Builder()
            .name("schema-text")
            .displayName("Schema Text")
            .description("Full text of the JSON Schema. Mutually exclusive with Schema Name / Schema Cache Service.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor SCHEMA_NAME = new PropertyDescriptor.Builder()
            .name("schema-name")
            .displayName("Schema Name")
            .description("Key to look up the JSON Schema in the Distributed Map Cache. " +
                         "Mutually exclusive with Schema Text.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor SCHEMA_CACHE_SERVICE = new PropertyDescriptor.Builder()
            .name("schema-cache-service")
            .displayName("Schema Cache Service")
            .description("The Distributed Map Cache client service used to look up schemas by name.")
            .required(false)
            .identifiesControllerService(DistributedMapCacheClient.class)
            .build();

    static final PropertyDescriptor SCHEMA_VERSION = new PropertyDescriptor.Builder()
            .name("schema-version")
            .displayName("Schema Version")
            .description("JSON Schema specification version. AUTO detects from the $schema field.")
            .required(false)
            .defaultValue(SCHEMA_VERSION_AUTO.getValue())
            .allowableValues(SCHEMA_VERSION_AUTO, SCHEMA_VERSION_DRAFT_07,
                             SCHEMA_VERSION_DRAFT_2019_09, SCHEMA_VERSION_DRAFT_2020_12)
            .build();

    static final PropertyDescriptor ERROR_CONTENT_STRATEGY = new PropertyDescriptor.Builder()
            .name("error-content-strategy")
            .displayName("Error Content Strategy")
            .description("Where to write validation error details: attributes or content replacement.")
            .required(false)
            .defaultValue(ERROR_STRATEGY_ATTRIBUTE.getValue())
            .allowableValues(ERROR_STRATEGY_ATTRIBUTE, ERROR_STRATEGY_CONTENT)
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            SCHEMA_TEXT, SCHEMA_NAME, SCHEMA_CACHE_SERVICE, SCHEMA_VERSION, ERROR_CONTENT_STRATEGY);

    // ──────────────────────────── Relationships ────────────────────────────

    public static final Relationship REL_VALID = new Relationship.Builder()
            .name("valid")
            .description("FlowFiles whose JSON content is valid according to the schema")
            .build();

    public static final Relationship REL_INVALID = new Relationship.Builder()
            .name("invalid")
            .description("FlowFiles whose JSON content does not conform to the schema")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("FlowFiles that could not be processed (invalid JSON, missing schema, etc.)")
            .build();

    private static final Set<Relationship> RELATIONSHIPS = Set.of(REL_VALID, REL_INVALID, REL_FAILURE);

    // ──────────────────────────── Internal state ────────────────────────────

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Cached compiled schema for inline mode (no EL). Cleared on reschedule.
     */
    private volatile JsonSchema cachedInlineSchema;

    /**
     * LRU cache of compiled schemas fetched from the distributed cache.
     * Key = schema name, Value = compiled JsonSchema.
     */
    private final ConcurrentMap<String, JsonSchema> schemaCache = new ConcurrentHashMap<>();

    private volatile String configuredSchemaVersion;

    // ──────────────────────── Serializers for DistributedMapCacheClient ────

    private static final Serializer<String> STRING_SERIALIZER =
            (value, output) -> output.write(value.getBytes(StandardCharsets.UTF_8));

    private static final Deserializer<String> STRING_DESERIALIZER =
            input -> new String(input, StandardCharsets.UTF_8);

    // ──────────────────────────── Lifecycle ────────────────────────────

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    protected Collection<ValidationResult> customValidate(final ValidationContext context) {
        final List<ValidationResult> results = new ArrayList<>();

        final boolean hasSchemaText = context.getProperty(SCHEMA_TEXT).isSet();
        final boolean hasSchemaName = context.getProperty(SCHEMA_NAME).isSet();
        final boolean hasCacheService = context.getProperty(SCHEMA_CACHE_SERVICE).isSet();

        if (hasSchemaText && (hasSchemaName || hasCacheService)) {
            results.add(new ValidationResult.Builder()
                    .subject("Schema Source")
                    .valid(false)
                    .explanation("'Schema Text' and 'Schema Name'/'Schema Cache Service' are mutually exclusive. "
                                + "Configure only one source of schema.")
                    .build());
        }

        if (!hasSchemaText && !hasSchemaName && !hasCacheService) {
            results.add(new ValidationResult.Builder()
                    .subject("Schema Source")
                    .valid(false)
                    .explanation("Either 'Schema Text' or both 'Schema Name' and 'Schema Cache Service' must be set.")
                    .build());
        }

        if (hasSchemaName && !hasCacheService) {
            results.add(new ValidationResult.Builder()
                    .subject("Schema Cache Service")
                    .valid(false)
                    .explanation("'Schema Cache Service' must be set when 'Schema Name' is configured.")
                    .build());
        }

        if (!hasSchemaName && hasCacheService) {
            results.add(new ValidationResult.Builder()
                    .subject("Schema Name")
                    .valid(false)
                    .explanation("'Schema Name' must be set when 'Schema Cache Service' is configured.")
                    .build());
        }

        // Pre-validate inline schema text (only if no EL present)
        if (hasSchemaText) {
            if (!context.getProperty(SCHEMA_TEXT).isExpressionLanguagePresent()) {
                final String schemaText = context.getProperty(SCHEMA_TEXT).getValue();
                try {
                    OBJECT_MAPPER.readTree(schemaText);
                } catch (Exception e) {
                    results.add(new ValidationResult.Builder()
                            .subject("Schema Text")
                            .valid(false)
                            .explanation("Schema Text is not valid JSON: " + e.getMessage())
                            .build());
                }
            }
        }

        return results;
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) {
        cachedInlineSchema = null;
        schemaCache.clear();
        configuredSchemaVersion = context.getProperty(SCHEMA_VERSION).getValue();

        // Inline schema will be compiled lazily on first onTrigger call
    }

    // ──────────────────────────── onTrigger ────────────────────────────

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final ComponentLog logger = getLogger();

        // 1. Read FlowFile content
        final String content;
        try {
            final ByteArrayOutputStream baos = new ByteArrayOutputStream();
            session.exportTo(flowFile, baos);
            content = baos.toString(StandardCharsets.UTF_8);
        } catch (Exception e) {
            logger.error("Failed to read FlowFile content: {}", e.getMessage(), e);
            flowFile = session.putAttribute(flowFile, "validation.error",
                    "Failed to read FlowFile: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        // 2. Parse JSON
        if (content.isBlank()) {
            logger.warn("FlowFile content is empty");
            flowFile = session.putAttribute(flowFile, "validation.error", "FlowFile content is empty");
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        final JsonNode jsonNode;
        try {
            jsonNode = OBJECT_MAPPER.readTree(content);
        } catch (Exception e) {
            logger.warn("FlowFile does not contain valid JSON: {}", e.getMessage());
            flowFile = session.putAttribute(flowFile, "validation.error", "Invalid JSON: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        // 3. Obtain schema
        final JsonSchema schema;
        final String schemaSource;
        try {
            if (context.getProperty(SCHEMA_TEXT).isSet()) {
                schema = resolveInlineSchema(context, flowFile);
                schemaSource = "inline";
            } else {
                final String schemaName = context.getProperty(SCHEMA_NAME)
                        .evaluateAttributeExpressions(flowFile)
                        .getValue();
                schema = resolveCacheSchema(context, schemaName);
                schemaSource = "cache:" + schemaName;
            }
        } catch (SchemaNotFoundException e) {
            logger.warn(e.getMessage());
            flowFile = session.putAttribute(flowFile, "validation.error", e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        } catch (Exception e) {
            logger.error("Failed to obtain JSON Schema: {}", e.getMessage(), e);
            flowFile = session.putAttribute(flowFile, "validation.error",
                    "Schema resolution error: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        // 4. Validate
        final Set<ValidationMessage> errors = schema.validate(jsonNode);
        final Map<String, String> attributes = new HashMap<>();
        attributes.put("validation.schema.source", schemaSource);

        if (errors.isEmpty()) {
            attributes.put("validation.result", "valid");
            flowFile = session.putAllAttributes(flowFile, attributes);
            logger.info("FlowFile validated successfully against schema [{}]", schemaSource);
            session.transfer(flowFile, REL_VALID);
        } else {
            attributes.put("validation.result", "invalid");
            attributes.put("validation.error.count", String.valueOf(errors.size()));

            final String errorJson;
            try {
                errorJson = OBJECT_MAPPER.writeValueAsString(
                        errors.stream()
                                .map(ValidationMessage::getMessage)
                                .collect(Collectors.toList()));
            } catch (Exception e) {
                throw new ProcessException("Failed to serialize validation errors", e);
            }

            final String strategy = context.getProperty(ERROR_CONTENT_STRATEGY).getValue();
            if (ERROR_STRATEGY_CONTENT.getValue().equals(strategy)) {
                // Replace FlowFile content with error report
                final String report = buildErrorReport(schemaSource, errors);
                flowFile = session.write(flowFile, (OutputStream out) ->
                        out.write(report.getBytes(StandardCharsets.UTF_8)));
            }

            attributes.put("validation.error", errorJson);
            flowFile = session.putAllAttributes(flowFile, attributes);
            logger.info("FlowFile is invalid against schema [{}]: {} error(s)",
                    schemaSource, errors.size());
            logger.debug("Validation errors: {}", errorJson);
            session.transfer(flowFile, REL_INVALID);
        }
    }

    // ──────────────────────────── Schema resolution ────────────────────────────

    private JsonSchema resolveInlineSchema(final ProcessContext context, final FlowFile flowFile) {
        // If cached (no EL), return immediately
        if (cachedInlineSchema != null) {
            return cachedInlineSchema;
        }

        // Evaluate with FlowFile attributes
        final String schemaText = context.getProperty(SCHEMA_TEXT)
                .evaluateAttributeExpressions(flowFile)
                .getValue();

        if (schemaText == null || schemaText.isBlank()) {
            throw new SchemaNotFoundException("Schema Text evaluated to empty value");
        }

        final JsonSchema compiled = compileSchema(schemaText);

        // Cache if no EL is present (same schema for all FlowFiles)
        if (!context.getProperty(SCHEMA_TEXT).isExpressionLanguagePresent()) {
            cachedInlineSchema = compiled;
        }

        return compiled;
    }

    private JsonSchema resolveCacheSchema(final ProcessContext context, final String schemaName)
            throws IOException {
        if (schemaName == null || schemaName.isBlank()) {
            throw new SchemaNotFoundException("Schema Name evaluated to empty value");
        }

        // Check local cache first
        final JsonSchema cached = schemaCache.get(schemaName);
        if (cached != null) {
            return cached;
        }

        // Fetch from distributed cache
        final DistributedMapCacheClient cacheClient =
                context.getProperty(SCHEMA_CACHE_SERVICE)
                       .asControllerService(DistributedMapCacheClient.class);

        final String schemaText = cacheClient.get(schemaName, STRING_SERIALIZER, STRING_DESERIALIZER);

        if (schemaText == null || schemaText.isBlank()) {
            throw new SchemaNotFoundException("Schema '" + schemaName + "' not found in cache");
        }

        final JsonSchema compiled = compileSchema(schemaText);
        schemaCache.put(schemaName, compiled);
        getLogger().debug("Compiled and cached schema '{}'", schemaName);
        return compiled;
    }

    // ──────────────────────────── Schema compilation ────────────────────────────

    private JsonSchema compileSchema(final String schemaText) {
        try {
            final JsonNode schemaNode = OBJECT_MAPPER.readTree(schemaText);
            final SpecVersion.VersionFlag version = resolveSpecVersion(schemaNode);
            final JsonSchemaFactory factory = JsonSchemaFactory.getInstance(version);

            final SchemaValidatorsConfig config = SchemaValidatorsConfig.builder()
                    .build();

            return factory.getSchema(schemaNode, config);
        } catch (Exception e) {
            throw new ProcessException("Failed to compile JSON Schema: " + e.getMessage(), e);
        }
    }

    private SpecVersion.VersionFlag resolveSpecVersion(final JsonNode schemaNode) {
        if (configuredSchemaVersion != null
                && !SCHEMA_VERSION_AUTO.getValue().equals(configuredSchemaVersion)) {
            return switch (configuredSchemaVersion) {
                case "DRAFT_07" -> SpecVersion.VersionFlag.V7;
                case "DRAFT_2019_09" -> SpecVersion.VersionFlag.V201909;
                case "DRAFT_2020_12" -> SpecVersion.VersionFlag.V202012;
                default -> SpecVersion.VersionFlag.V7;
            };
        }

        // Auto-detect from $schema field
        if (schemaNode.has("$schema")) {
            final String schemaUri = schemaNode.get("$schema").asText();
            if (schemaUri.contains("draft-07") || schemaUri.contains("draft/07")) {
                return SpecVersion.VersionFlag.V7;
            } else if (schemaUri.contains("2019-09") || schemaUri.contains("draft/2019-09")) {
                return SpecVersion.VersionFlag.V201909;
            } else if (schemaUri.contains("2020-12") || schemaUri.contains("draft/2020-12")) {
                return SpecVersion.VersionFlag.V202012;
            }
        }

        // Default to Draft-07
        return SpecVersion.VersionFlag.V7;
    }

    // ──────────────────────────── Error report ────────────────────────────

    private String buildErrorReport(final String schemaSource,
                                    final Set<ValidationMessage> errors) {
        try {
            final Map<String, Object> report = new HashMap<>();
            report.put("valid", false);
            report.put("schemaSource", schemaSource);
            report.put("errorCount", errors.size());
            report.put("errors", errors.stream()
                    .map(e -> {
                        final Map<String, String> entry = new HashMap<>();
                        entry.put("path", e.getInstanceLocation() != null
                                ? e.getInstanceLocation().toString() : "");
                        entry.put("message", e.getMessage());
                        return entry;
                    })
                    .collect(Collectors.toList()));
            return OBJECT_MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(report);
        } catch (Exception e) {
            return "{\"error\":\"Failed to build error report: " + e.getMessage() + "\"}";
        }
    }

    // ──────────────────────────── Custom exception ────────────────────────────

    private static class SchemaNotFoundException extends RuntimeException {
        public SchemaNotFoundException(final String message) {
            super(message);
        }
    }
}
