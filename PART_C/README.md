# Part C – Schema Registry and Evolution

## Objective

Demonstrate backward-compatible schema evolution using Confluent Schema Registry.

---

## 1. Schema Compatibility

Subject:

```text
session_start-value
```

Compatibility mode:

```text
BACKWARD
```

### Requirements

- Configure the subject with `BACKWARD` compatibility.
- State what BACKWARD compatibility allows.
- State whether consumers or producers upgrade first.

---

## 2. Schema V2

Evolve the `session_start` schema by adding the following field:

```json
{
  "name": "payment_method",
  "type": "string",
  "default": "UNKNOWN"
}
```

Valid values:

```text
APP_WALLET
CREDIT_CARD
RFID_CARD
```

---

## 3. V1 Consumer

- Keep the existing V1 consumer running.
- Produce V2 `session_start` events.
- Verify that the V1 consumer continues to process the events.

---

## 4. V2 Consumer

Create/use a V2-aware consumer.

Verify:

- V2 consumer reads `payment_method`.
- New records contain the actual payment method.
- Older records use the default value:

```text
UNKNOWN
```

---

## 5. Schema Evolution Demonstration

### Before Evolution

```text
V1 Producer
     |
     v
session_start
     |
     v
V1 Consumer
```

### After Evolution

```text
V2 Producer
     |
     v
session_start
     |
     +-----------> V1 Consumer
     |
     +-----------> V2 Consumer
```

---

## 6. Evidence

Capture:

- Schema Registry compatibility mode.
- Registered V1 schema.
- Registered V2 schema.
- V1 consumer output before evolution.
- V1 consumer output after evolution.
- V2 consumer output.
- `payment_method` value in V2 records.
- `UNKNOWN` value for older records.
