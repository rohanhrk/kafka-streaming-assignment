# Part A – Topic Design

## Topics

| Topic | Key | Partitions | Cleanup Policy |
|---|---|---:|---|
| charging_stations | station_id | 3 | compact |
| session_start | session_id | 3 | delete |
| session_stop | session_id | 3 | delete |

## Design Decisions

### Partitions
- 3 partitions for event topics.
- `session_start` and `session_stop` use the same partition count for co-partitioning.

### Keys
- `charging_stations` → `station_id`
- `session_start` → `session_id`
- `session_stop` → `session_id`

Keys provide ordering for the same entity and enable joins using the same key.

### Cleanup Policy
- `charging_stations` → `compact`
- `session_start` → `delete`
- `session_stop` → `delete`

`charging_stations` is reference data, so compaction retains the latest value for each station.

### Durability
For a self-managed Kafka cluster:

- Replication Factor: 3
- `min.insync.replicas`: 2

This provides fault tolerance while maintaining data durability.

Confluent Cloud manages replication internally.