# Kafka EV Charging Assignment

## 1. Setup Steps

### Prerequisites
- Python 3.x
- Confluent Cloud Kafka cluster
- Schema Registry
- ksqlDB cluster
- Kafka API key and secret
- Schema Registry API key and secret

Install dependencies:

```bash
pip install -r requirements.txt
```

Create/configure the Kafka and Schema Registry client properties using placeholders.

---

## 2. Part A — Topic Design Decisions

| Topic | Key | Partitions | Cleanup Policy |
|---|---|---:|---|
| `charging_stations` | `station_id` | 3 | `compact` |
| `session_start` | `session_id` | 3 | `delete` |
| `session_stop` | `session_id` | 3 | `delete` |

### Partitions
Three partitions provide parallelism. `session_start` and `session_stop` use the same partition count to support co-partitioning for the session join.

### Keys
- `charging_stations` → `station_id`
- `session_start` → `session_id`
- `session_stop` → `session_id`

`completed_sessions` is repartitioned by `station_id` before the station enrichment join so it is co-partitioned with `stations_table`.

### Cleanup Policy
- `charging_stations` uses `compact` because it represents the latest station state.
- Session topics use `delete` because they contain event records.

### RF / min.insync.replicas
For self-managed Kafka, a typical configuration is:

```text
Replication Factor = 3
min.insync.replicas = 2
```

Confluent Cloud manages replication internally.

---

## 3. Part B — Producers

### Station Producer

Run:

```bash
python PART_B/producer/stations_producer.py
```

Generates 12–20 stations across 4–5 cities and produces them to:

```text
charging_stations
```

Key:

```text
station_id
```

### Session Producer

Run:

```bash
python PART_B/producer/session_producer.py
```

Produces:

```text
session_start
session_stop
```

using:

```text
session_id
```

as the key. Some unmatched session-start events are intentionally generated.

---

## 4. Part C — Schema Evolution

### Versions

`session_start` has:

- V1 — original session fields
- V2 — adds `payment_method`

### Compatibility

Schema Registry compatibility mode:

```text
BACKWARD
```

The new V2 field has a default value so older consumers can continue reading compatible records.

### Before Evolution

Run:

```bash
python PART_C/consumer/session_v1_consumer.py
```

Capture the V1 consumer reading V1 records.

### After Evolution

Run:

```bash
python PART_C/consumer/session_v2_consumer.py
```

Capture the V2 consumer reading the new `payment_method` field.

Capture:
- V1 schema
- V2 schema
- Compatibility mode
- V1 consumer before evolution
- V1 consumer after evolution
- V2 consumer output

---

## 5. Part D — Consumer-Group Evidence

Consumer group:

```text
billing-consumer-group
```

Run multiple instances:

```powershell
$env:CONSUMER_INSTANCE_ID="consumer-1"
python -m PART_D.consumer.billing_consumer
```

```powershell
$env:CONSUMER_INSTANCE_ID="consumer-2"
python -m PART_D.consumer.billing_consumer
```

```powershell
$env:CONSUMER_INSTANCE_ID="consumer-3"
python -m PART_D.consumer.billing_consumer
```

### Partition Assignment

1. Start Consumer 1.
2. Start Consumer 2.
3. Start Consumer 3.
   
![Initial Consumer Group State](PART_D/screenshot/initial-state.png)

```text
consumer-1 -> partition 0
consumer-2 -> partition 1
consumer-3 -> partition 2
```

### Rebalance

### CASE-1. [Consumer 2] Closed

![Consumer 2 Closed](PART_D/screenshot/c2-closed.png)

```text
consumer-1 -> partition [0, 1]
consumer-3 -> partition 2
```

### CASE-2. [Consumer 2] and [Consumer 3] Closed

![Consumer 2 and Consumer 3 Closed](PART_D/screenshot/C2-%20C3-closed.png)

```text
consumer-1 -> partition [0, 1, 2]

```

### CASE-3. Consumer 2 Started

![Consumer 2 Started](PART_D/screenshot/c2-start.png)

```text
consumer-1 -> partition [0, 1]
consumer-2 -> partition 2
```
---

## 6. Part E — ksqlDB Objects

Execute:

```text
PART_E/ksqldb/part_e.sql
```

in the order provided in the file.

### Source Objects

Create:

```text
session_start_stream
session_stop_stream
stations_table
```

`stations_table` is keyed by:

```text
station_id
```

### Windowed Join

Join:

```text
session_start_stream
```

and:

```text
session_stop_stream
```

using:

```text
session_id
```

within a:

```text
3 HOUR
```

window.

Output:

```text
completed_sessions
```

Duration is calculated as:

```sql
(stop.stop_time - start.start_time) / 60000.0
```

### Station Enrichment Join

Repartition:

```sql
PARTITION BY station_id
```

Then join with:

```text
stations_table
```

using:

```text
station_id
```

This provides co-partitioning for the stream-table enrichment join.

Output:

```text
enriched_sessions
```

The enriched stream contains station information such as:

```text
city
operator
tariff_per_kwh
```

and calculates:

```text
session_cost
```

### Windowed Aggregations

#### City Aggregation

Use a:

```text
1-hour tumbling window
```

to calculate:

```text
completed_sessions
total_energy_kwh
total_session_cost
```

by city.

#### Station Aggregation

Use a:

```text
30-minute hopping window
5-minute advance
```

to calculate station-level:

```text
completed_sessions
total_energy_kwh
```

---

## 7. How to Run Each Script and Order

1. Configure Credentials

```text
config/kafka_config.properties
config/schema_registry.properties
```
2. Create the Kafka topics.
   
```text
charging_stations
session_start
session_stop
```

3. Run the station producer.
   
```bash
python PART_B/producer/stations_producer.py
```
4. Run the session producer.
   
```bash
python PART_B/producer/session_v1_producer.py
```
5. Run the Part C schema-evolution flow.
6. Start multiple Part D billing consumers.
7. Verify partition assignment.
8. Verify a consumer rebalance.
9. Execute the Part E ksqlDB statements in order.
10. Verify `completed_sessions`.
11. Verify `enriched_sessions`.
12. Verify city and station aggregation results.
13. Verify the required output screenshots/records.

---

## 8. Sample Outputs

### Enriched Stream

![Enriched Session Stream](PART_E/screenshot/enriched-stream.png)

### City Aggregation

![City Aggregation](PART_E/screenshot/city-aggregation.png)

### Station Hopping Aggregation

![Station Hopping Aggregation](PART_E/screenshot/station-hopping.png)

---

## 9. Consumer Configuration

### session.timeout.ms

Maximum time the broker waits without receiving heartbeats before considering a consumer unavailable.

### heartbeat.interval.ms

Controls how frequently the consumer sends heartbeats to the group coordinator.

### max.poll.interval.ms

Maximum allowed time between `poll()` calls before the consumer is considered unresponsive.

### CooperativeSticky Assignor

`CooperativeStickyAssignor` uses cooperative rebalancing. Existing partition assignments are retained where possible and only required partitions are moved, reducing disruption during a rebalance.

---

## 10. Assumptions, Limitations and Shortcuts

- Three partitions are used for the assignment topics.
- Session topics use `session_id` as the key.
- Station topic uses `station_id` as the key.
- Station enrichment requires co-partitioning by `station_id`.
- The session start/stop join uses a 3-hour window.
- Some session starts are intentionally unmatched.
- City aggregation uses a 1-hour tumbling window.
- Station aggregation uses a 30-minute hopping window with a 5-minute advance.
- Billing consumers use the same consumer group.
- Manual offset commits are used after processing.
- Confluent Cloud manages Kafka replication.
- API keys and secrets are supplied through configuration/environment variables and are not committed.
- The implementation is for the assignment and is not intended as a production billing system.

---

