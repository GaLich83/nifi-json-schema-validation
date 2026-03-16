/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.
 */
package org.example.nifi.processors;

import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

class ValidateJsonSchemaTest {

    private TestRunner runner;

    private static final String SIMPLE_SCHEMA = """
            {
              "type": "object",
              "required": ["id", "name"],
              "properties": {
                "id": { "type": "integer" },
                "name": { "type": "string" }
              },
              "additionalProperties": false
            }
            """;

    private static final String DRAFT_2020_12_SCHEMA = """
            {
              "$schema": "https://json-schema.org/draft/2020-12/schema",
              "type": "object",
              "required": ["email"],
              "properties": {
                "email": { "type": "string", "format": "email" }
              }
            }
            """;

    @BeforeEach
    void setUp() {
        runner = TestRunners.newTestRunner(ValidateJsonSchema.class);
    }

    // ─────────────────────── Configuration validation ───────────────────────

    @Test
    void testInvalidConfiguration_noSchemaSource() {
        runner.assertNotValid();
    }

    @Test
    void testInvalidConfiguration_bothSourcesSet() throws InitializationException {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "my-schema");

        final MockCacheClient cacheClient = new MockCacheClient();
        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");

        runner.assertNotValid();
    }

    @Test
    void testInvalidConfiguration_schemaNameWithoutCacheService() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "my-schema");
        runner.assertNotValid();
    }

    @Test
    void testInvalidConfiguration_cacheServiceWithoutSchemaName() throws InitializationException {
        final MockCacheClient cacheClient = new MockCacheClient();
        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");
        runner.assertNotValid();
    }

    @Test
    void testValidConfiguration_inlineSchema() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);
        runner.assertValid();
    }

    @Test
    void testValidConfiguration_cacheSchema() throws InitializationException {
        final MockCacheClient cacheClient = new MockCacheClient();
        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "my-schema");
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");
        runner.assertValid();
    }

    @Test
    void testInvalidSchemaText_notJson() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, "NOT VALID JSON {{}}");
        runner.assertNotValid();
    }

    // ─────────────────────── Inline schema: valid JSON ───────────────────────

    @Test
    void testValidJson_inlineSchema() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("{\"id\": 1, \"name\": \"Alice\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_VALID, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_VALID).get(0);
        ff.assertAttributeEquals("validation.result", "valid");
        ff.assertAttributeEquals("validation.schema.source", "inline");
    }

    // ─────────────────────── Inline schema: invalid JSON document ───────────────

    @Test
    void testInvalidJson_inlineSchema() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("{\"id\": \"not_a_number\", \"name\": 123}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_INVALID, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_INVALID).get(0);
        ff.assertAttributeEquals("validation.result", "invalid");
        assertNotNull(ff.getAttribute("validation.error"));
        assertNotNull(ff.getAttribute("validation.error.count"));

        final int errorCount = Integer.parseInt(ff.getAttribute("validation.error.count"));
        assertTrue(errorCount > 0, "Expected at least one validation error");
    }

    @Test
    void testMissingRequiredField_inlineSchema() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("{\"id\": 1}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_INVALID, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_INVALID).get(0);
        ff.assertAttributeEquals("validation.result", "invalid");
        assertTrue(ff.getAttribute("validation.error").contains("name"),
                "Error should mention missing 'name' field");
    }

    // ─────────────────────── Failure: invalid JSON syntax ───────────────────────

    @Test
    void testMalformedJson_failure() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("{ this is not json }");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_FAILURE, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_FAILURE).get(0);
        assertNotNull(ff.getAttribute("validation.error"));
    }

    @Test
    void testEmptyFlowFile_failure() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_FAILURE, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_FAILURE).get(0);
        ff.assertAttributeEquals("validation.error", "FlowFile content is empty");
    }

    // ─────────────────────── Cache service: valid lookup ───────────────────────

    @Test
    void testValidJson_cacheSchema() throws InitializationException {
        final MockCacheClient cacheClient = new MockCacheClient();
        cacheClient.put("user-schema", SIMPLE_SCHEMA);

        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "user-schema");
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");

        runner.enqueue("{\"id\": 42, \"name\": \"Bob\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_VALID, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_VALID).get(0);
        ff.assertAttributeEquals("validation.result", "valid");
        ff.assertAttributeEquals("validation.schema.source", "cache:user-schema");
    }

    @Test
    void testInvalidJson_cacheSchema() throws InitializationException {
        final MockCacheClient cacheClient = new MockCacheClient();
        cacheClient.put("user-schema", SIMPLE_SCHEMA);

        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "user-schema");
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");

        runner.enqueue("{\"id\": \"wrong\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_INVALID, 1);
    }

    // ─────────────────────── Cache service: schema not found ───────────────────

    @Test
    void testSchemaNotFoundInCache_failure() throws InitializationException {
        final MockCacheClient cacheClient = new MockCacheClient();
        // cache is empty — no schema

        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "nonexistent-schema");
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");

        runner.enqueue("{\"id\": 1}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_FAILURE, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_FAILURE).get(0);
        assertTrue(ff.getAttribute("validation.error").contains("not found in cache"));
    }

    // ─────────────────────── Expression Language ───────────────────────

    @Test
    void testExpressionLanguage_schemaName() throws InitializationException {
        final MockCacheClient cacheClient = new MockCacheClient();
        cacheClient.put("dynamic-schema", SIMPLE_SCHEMA);

        runner.addControllerService("cache-service", cacheClient);
        runner.enableControllerService(cacheClient);
        runner.setProperty(ValidateJsonSchema.SCHEMA_NAME, "${schema.key}");
        runner.setProperty(ValidateJsonSchema.SCHEMA_CACHE_SERVICE, "cache-service");

        final Map<String, String> attrs = new HashMap<>();
        attrs.put("schema.key", "dynamic-schema");

        runner.enqueue("{\"id\": 1, \"name\": \"EL Test\"}", attrs);
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_VALID, 1);
        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_VALID).get(0);
        ff.assertAttributeEquals("validation.schema.source", "cache:dynamic-schema");
    }

    @Test
    void testExpressionLanguage_schemaText() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, "${schema.body}");

        final Map<String, String> attrs = new HashMap<>();
        attrs.put("schema.body", SIMPLE_SCHEMA);

        runner.enqueue("{\"id\": 99, \"name\": \"EL Inline\"}", attrs);
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_VALID, 1);
    }

    // ─────────────────────── Schema version: Draft 2020-12 ───────────────────

    @Test
    void testDraft202012_autoDetect() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, DRAFT_2020_12_SCHEMA);
        runner.setProperty(ValidateJsonSchema.SCHEMA_VERSION, "AUTO");

        runner.enqueue("{\"email\": \"user@example.com\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_VALID, 1);
    }

    @Test
    void testDraft202012_explicit() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, DRAFT_2020_12_SCHEMA);
        runner.setProperty(ValidateJsonSchema.SCHEMA_VERSION, "DRAFT_2020_12");

        runner.enqueue("{\"email\": \"user@example.com\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_VALID, 1);
    }

    // ─────────────────────── Error content strategy ───────────────────────

    @Test
    void testErrorContentStrategy_replaceContent() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);
        runner.setProperty(ValidateJsonSchema.ERROR_CONTENT_STRATEGY, "CONTENT");

        runner.enqueue("{\"id\": \"wrong\", \"name\": 123}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_INVALID, 1);

        final MockFlowFile ff = runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_INVALID).get(0);
        final String content = ff.getContent();
        assertTrue(content.contains("\"valid\""), "Content should contain error report");
        assertTrue(content.contains("\"errors\""), "Content should contain errors array");
    }

    // ─────────────────────── Batch / multiple FlowFiles ───────────────────────

    @Test
    void testMultipleFlowFiles() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("{\"id\": 1, \"name\": \"Valid\"}");
        runner.enqueue("{\"id\": \"bad\"}");
        runner.enqueue("NOT JSON");

        runner.run(3);

        assertEquals(1, runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_VALID).size());
        assertEquals(1, runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_INVALID).size());
        assertEquals(1, runner.getFlowFilesForRelationship(ValidateJsonSchema.REL_FAILURE).size());
    }

    // ─────────────────────── Additional properties not allowed ───────────────

    @Test
    void testAdditionalProperties_rejected() {
        runner.setProperty(ValidateJsonSchema.SCHEMA_TEXT, SIMPLE_SCHEMA);

        runner.enqueue("{\"id\": 1, \"name\": \"Test\", \"extra\": true}");
        runner.run();

        runner.assertAllFlowFilesTransferred(ValidateJsonSchema.REL_INVALID, 1);
    }

    // ═══════════════════════════════════════════════════════════════════
    //  Mock DistributedMapCacheClient
    // ═══════════════════════════════════════════════════════════════════

    /**
     * Simple in-memory mock of DistributedMapCacheClient for testing.
     */
    public static class MockCacheClient extends org.apache.nifi.controller.AbstractControllerService
            implements DistributedMapCacheClient {

        private final ConcurrentHashMap<String, String> store = new ConcurrentHashMap<>();

        public void put(final String key, final String value) {
            store.put(key, value);
        }

        @Override
        public <K, V> boolean putIfAbsent(K key, V value, Serializer<K> keySerializer,
                                          Serializer<V> valueSerializer) throws IOException {
            final String k = serializeToString(key, keySerializer);
            return store.putIfAbsent(k, serializeToString(value, valueSerializer)) == null;
        }

        @Override
        public <K, V> V getAndPutIfAbsent(K key, V value, Serializer<K> keySerializer,
                                           Serializer<V> valueSerializer,
                                           Deserializer<V> valueDeserializer) throws IOException {
            final String k = serializeToString(key, keySerializer);
            final String existing = store.putIfAbsent(k, serializeToString(value, valueSerializer));
            if (existing != null) {
                return valueDeserializer.deserialize(existing.getBytes(StandardCharsets.UTF_8));
            }
            return null;
        }

        @Override
        public <K> boolean containsKey(K key, Serializer<K> keySerializer) throws IOException {
            return store.containsKey(serializeToString(key, keySerializer));
        }

        @Override
        public <K, V> void put(K key, V value, Serializer<K> keySerializer,
                               Serializer<V> valueSerializer) throws IOException {
            store.put(serializeToString(key, keySerializer), serializeToString(value, valueSerializer));
        }

        @Override
        public <K, V> V get(K key, Serializer<K> keySerializer,
                            Deserializer<V> valueDeserializer) throws IOException {
            final String k = serializeToString(key, keySerializer);
            final String v = store.get(k);
            if (v == null) {
                return null;
            }
            return valueDeserializer.deserialize(v.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void close() throws IOException {
            store.clear();
        }

        @Override
        public <K> boolean remove(K key, Serializer<K> keySerializer) throws IOException {
            return store.remove(serializeToString(key, keySerializer)) != null;
        }

        private <T> String serializeToString(T value, Serializer<T> serializer) throws IOException {
            try (java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream()) {
                serializer.serialize(value, baos);
                return baos.toString(StandardCharsets.UTF_8);
            }
        }
    }
}
