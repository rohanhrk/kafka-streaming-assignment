# Part B – Producers and Mock Data

## Stations Producer

- Produce 12–20 station records.
- Topic: `charging_stations`
- Key: `station_id`
- Use Avro serialization with Schema Registry.
- Re-running the producer should perform upserts because the topic is compacted.

## Session Producer

- Continuously generate charging sessions.
- Topic: `session_start`
  - Key: `session_id`
- Topic: `session_stop`
  - Key: `session_id`

For each session:

1. Generate `session_start`.
2. Reference a real `station_id`.
3. Simulate charging duration.
4. Generate matching `session_stop`.
5. Use the same `session_id`.
6. Use the same `station_id`.
7. Generate higher `end_soc_pct`.
8. Generate realistic `energy_kwh`.

## Unmatched Sessions

- Generate at least a few hundred sessions.
- Leave approximately 5–10% of starts without a matching stop.

## Verification

Verify in Confluent Cloud:

- Schema subjects are registered.
- Messages are Avro-encoded.