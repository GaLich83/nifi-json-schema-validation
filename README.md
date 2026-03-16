# NiFi JSON Schema Validation Processor

Apache NiFi 2.7.2+ processor that validates JSON documents against JSON Schema.

## Features

- Validates FlowFile JSON content against JSON Schema (Draft-07, Draft-2019-09, Draft-2020-12)
- Two schema sources: **inline text** or **Distributed Map Cache** lookup by name
- Three output relationships: `valid`, `invalid`, `failure`
- Expression Language support in Schema Text and Schema Name
- Thread-safe with schema caching for performance
- Configurable error output: attributes or content replacement

## Build

```bash
cd nifi-json-schema-validation-bundle
mvn clean package
```

The NAR file will be at:
```
nifi-json-schema-validation-nar/target/nifi-json-schema-validation-nar-2.7.2.nar
```

## Deploy

Copy the `.nar` file to the NiFi `lib/` directory and restart NiFi:

```bash
cp nifi-json-schema-validation-nar/target/*.nar $NIFI_HOME/lib/
$NIFI_HOME/bin/nifi.sh restart
```

## Processor Properties

| Property | Description |
|----------|-------------|
| **Schema Text** | Inline JSON Schema text (supports EL) |
| **Schema Name** | Cache key to look up schema (supports EL) |
| **Schema Cache Service** | DistributedMapCacheClient controller service |
| **Schema Version** | `AUTO`, `DRAFT_07`, `DRAFT_2019_09`, `DRAFT_2020_12` |
| **Error Content Strategy** | `ATTRIBUTE` (default) or `CONTENT` |

> **Schema Text** and **Schema Name + Cache Service** are mutually exclusive.

## Output Attributes

| Attribute | Description |
|-----------|-------------|
| `validation.result` | `valid` or `invalid` |
| `validation.error` | Error messages (JSON array or text) |
| `validation.error.count` | Number of validation errors |
| `validation.schema.source` | `inline` or `cache:<schema_name>` |

## Requirements

- Java 21+
- Apache NiFi 2.7.2+
- Maven 3.9+
