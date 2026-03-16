# Техническое задание: NiFi-процессор валидации JSON по JSON Schema

## 1. Общие сведения

| Параметр | Значение |
|---|---|
| **Название компонента** | `ValidateJsonSchema` |
| **Тип** | Apache NiFi Processor |
| **Минимальная версия NiFi** | 2.7.2+ |
| **Язык реализации** | Java 21+ |
| **Система сборки** | Apache Maven |

## 2. Назначение

Процессор принимает на вход FlowFile, содержащий валидный JSON-документ, выполняет его валидацию в соответствии с предоставленной JSON Schema (draft-07 / draft-2020-12) и маршрутизирует результат на один из выходных Relationship в зависимости от результата проверки.

## 3. Функциональные требования

### 3.1. Входные данные

- Содержимое FlowFile — JSON-документ в кодировке UTF-8.
- Если содержимое FlowFile не является валидным JSON (невозможно распарсить), FlowFile направляется в Relationship `failure` с записью причины ошибки в атрибут `validation.error`.

### 3.2. Источники JSON Schema

Процессор должен поддерживать два взаимоисключающих способа получения JSON Schema:

#### 3.2.1. Текстовое свойство процессора (inline-схема)

- Свойство: **Schema Text** (тип `String`, поддержка Expression Language — `FLOWFILE_ATTRIBUTES`).
- Значение — полный текст JSON Schema в формате JSON.
- Схема валидируется при старте процессора и при каждом изменении конфигурации (`@OnScheduled`).
- Если текст схемы не является валидной JSON Schema — процессор не должен перейти в состояние `Running`; должно быть выброшено исключение с понятным сообщением.

#### 3.2.2. Получение схемы из внешнего кэш-сервиса

- Свойство: **Schema Name** (тип `String`, поддержка Expression Language — `FLOWFILE_ATTRIBUTES`).
- Свойство: **Schema Cache Service** (тип `PropertyDescriptor` с `identifiesControllerService`, ссылается на `DistributedMapCacheClient`).
- По значению Schema Name процессор обращается к указанному `DistributedMapCacheClient`, вызывая метод `get(schemaName)`, и получает текст JSON Schema.
- Если по имени схема не найдена в кэше — FlowFile направляется в Relationship `failure`, атрибут `validation.error` = `"Schema '<name>' not found in cache"`.

#### 3.2.3. Приоритет и валидация конфигурации

- Должно быть заполнено ровно одно из свойств: **Schema Text** или пара **Schema Name** + **Schema Cache Service**.
- Если заполнены оба (или ни одно) — процессор должен возвращать ошибку валидации конфигурации в методе `customValidate()`.

### 3.3. Валидация JSON-документа

- Для валидации JSON относительно JSON Schema используется библиотека [networknt/json-schema-validator](https://github.com/networknt/json-schema-validator) (версия ≥ 1.5.x) или эквивалентная, поддерживающая draft-07 и draft-2020-12.
- Поддерживаемые версии схем: **JSON Schema Draft-07**, **Draft-2019-09**, **Draft-2020-12**.
- Если документ проходит валидацию — FlowFile направляется в Relationship `valid`.
- Если документ не проходит валидацию — FlowFile направляется в Relationship `invalid`, а в атрибуты записываются подробности ошибок.

### 3.4. Выходные Relationship

| Relationship | Описание |
|---|---|
| `valid` | JSON-документ соответствует указанной JSON Schema |
| `invalid` | JSON-документ НЕ соответствует JSON Schema (документ синтаксически корректен, но не проходит валидацию по схеме) |
| `failure` | Ошибка обработки: невалидный JSON на входе, схема не найдена, ошибка обращения к кэшу, ошибка парсинга схемы и т.п. |

### 3.5. Выходные атрибуты FlowFile

| Атрибут | Relationship | Описание |
|---|---|---|
| `validation.result` | `valid`, `invalid` | Значение: `"valid"` или `"invalid"` |
| `validation.error` | `invalid`, `failure` | Текстовое описание ошибки или список ошибок валидации (JSON-массив строк) |
| `validation.error.count` | `invalid` | Количество ошибок валидации (целое число) |
| `validation.schema.source` | `valid`, `invalid` | Источник схемы: `"inline"` или `"cache:<имя_схемы>"` |

## 4. Свойства процессора (Properties)

| Имя свойства | Тип | Required | Поддержка EL | Значение по умолчанию | Описание |
|---|---|---|---|---|---|
| **Schema Text** | `String` | Нет* | `FLOWFILE_ATTRIBUTES` | — | Полный текст JSON Schema. Заполняется, если схема задаётся inline |
| **Schema Name** | `String` | Нет* | `FLOWFILE_ATTRIBUTES` | — | Ключ (имя) для поиска схемы в кэш-сервисе |
| **Schema Cache Service** | `ControllerService` (`DistributedMapCacheClient`) | Нет* | Нет | — | Ссылка на сервис распределённого кэша |
| **Schema Version** | `AllowableValue` | Нет | Нет | `AUTO` | Версия JSON Schema: `AUTO`, `DRAFT_07`, `DRAFT_2019_09`, `DRAFT_2020_12`. `AUTO` — определяется по полю `$schema` в документе схемы |
| **Error Content Strategy** | `AllowableValue` | Нет | Нет | `ATTRIBUTE` | Куда записывать детали ошибок: `ATTRIBUTE` — в атрибуты FlowFile, `CONTENT` — заменить содержимое FlowFile JSON-отчётом об ошибках |

> *Обязательно одно из: **Schema Text** или (**Schema Name** + **Schema Cache Service**). Взаимоисключающие группы.

## 5. Нефункциональные требования

### 5.1. Производительность

- Процессор должен корректно работать в многопоточном режиме (аннотация `@SupportsBatching`).
- При использовании inline-схемы: распарсенный объект `JsonSchema` должен кэшироваться и переиспользоваться между вызовами `onTrigger()`. Перепарсинг — только при изменении конфигурации.
- При использовании кэш-сервиса: рекомендуется реализовать локальный LRU-кэш распарсенных схем с настраиваемым TTL, чтобы избежать повторных обращений к внешнему кэшу на каждый FlowFile.

### 5.2. Обработка ошибок

- Все исключения при обращении к кэш-сервису, парсинге JSON или схемы должны перехватываться и приводить к маршрутизации FlowFile в `failure` с информативным сообщением в `validation.error`.
- Процессор не должен генерировать необработанные исключения, приводящие к остановке.

### 5.3. Логирование

- `INFO` — количество обработанных FlowFiles, результат валидации.
- `WARN` — схема не найдена в кэше, невалидный входной JSON.
- `ERROR` — исключения при работе с кэш-сервисом, критические ошибки парсинга.
- `DEBUG` — полный текст ошибок валидации, текст используемой схемы.

### 5.4. Совместимость

- Java 21+.
- Apache NiFi 2.7.2+.
- Использование NiFi Processor API v2 (пакет `org.apache.nifi.processor`).
- NAR-архив должен корректно разворачиваться в NiFi без конфликтов зависимостей (использовать `nifi-nar-maven-plugin`).

### 5.5. Тестирование

- Unit-тесты с использованием `org.apache.nifi.util.TestRunner`.
- Покрытие сценариев:
  - Валидный JSON, валидный по схеме → `valid`.
  - Валидный JSON, невалидный по схеме → `invalid` (проверить атрибуты ошибок).
  - Невалидный JSON (не парсится) → `failure`.
  - Схема не найдена в кэше → `failure`.
  - Пустой FlowFile → `failure`.
  - Expression Language в Schema Text и Schema Name.
  - Некорректная конфигурация (оба источника или ни одного) → ошибка валидации конфигурации.
  - Многопоточная обработка (проверка потокобезопасности).

## 6. Структура проекта

```
nifi-json-schema-validation-bundle/
├── pom.xml                              # родительский POM
├── nifi-json-schema-validation-processors/
│   ├── pom.xml
│   └── src/
│       ├── main/java/
│       │   └── org/example/nifi/processors/
│       │       └── ValidateJsonSchema.java
│       ├── main/resources/
│       │   └── META-INF/services/
│       │       └── org.apache.nifi.processor.Processor
│       └── test/java/
│           └── org/example/nifi/processors/
│               └── ValidateJsonSchemaTest.java
└── nifi-json-schema-validation-nar/
    └── pom.xml                          # NAR-упаковка
```

## 7. Ключевые зависимости

| Артефакт | Версия | Назначение |
|---|---|---|
| `org.apache.nifi:nifi-api` | 2.7.2+ | NiFi Processor API |
| `org.apache.nifi:nifi-utils` | 2.7.2+ | Утилиты NiFi |
| `org.apache.nifi:nifi-distributed-cache-client-service-api` | 2.7.2+ | Интерфейс `DistributedMapCacheClient` |
| `com.networknt:json-schema-validator` | ≥ 1.5.0 | Валидация JSON Schema |
| `com.fasterxml.jackson.core:jackson-databind` | ≥ 2.17 | Парсинг JSON |
| `org.apache.nifi:nifi-mock` | 2.7.2+ | `TestRunner` для тестов (test scope) |

## 8. Пример использования

### Сценарий 1: Inline-схема

Конфигурация процессора:
- **Schema Text**: `{"type":"object","required":["id","name"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}}`

Входной FlowFile:
```json
{"id": 42, "name": "Test"}
```

Результат: FlowFile → Relationship `valid`, атрибут `validation.result` = `"valid"`.

### Сценарий 2: Схема из кэша

Конфигурация процессора:
- **Schema Name**: `${schema.name}` (Expression Language из атрибута FlowFile)
- **Schema Cache Service**: → `DistributedMapCacheClientService`

FlowFile содержит атрибут `schema.name` = `"user-schema-v2"`. Процессор обращается к кэшу за ключом `user-schema-v2`, получает текст схемы, выполняет валидацию.

### Сценарий 3: Невалидный документ

Входной FlowFile:
```json
{"id": "not_a_number", "name": 123}
```

Результат: FlowFile → Relationship `invalid`, атрибуты:
- `validation.result` = `"invalid"`
- `validation.error.count` = `"2"`
- `validation.error` = `["$.id: string found, integer expected", "$.name: integer found, string expected"]`

## 9. Критерии приёмки

1. Процессор корректно собирается в NAR-архив и деплоится в Apache NiFi 2.7.2+.
2. Валидация JSON по inline-схеме работает корректно для всех поддерживаемых draft-версий.
3. Валидация JSON по схеме из `DistributedMapCacheClient` работает корректно.
4. FlowFile маршрутизируется в правильный Relationship в зависимости от результата.
5. Выходные атрибуты заполняются в соответствии со спецификацией.
6. Конфигурация процессора валидируется: невозможно одновременно задать оба источника схемы.
7. Expression Language корректно обрабатывается в свойствах Schema Text и Schema Name.
8. Все unit-тесты проходят успешно.
9. Процессор потокобезопасен и работает корректно при `Concurrent Tasks > 1`.
