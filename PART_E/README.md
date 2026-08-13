# PART E — ksqlDB Stream Processing

## E.1 Streams and Reference Table

Creates:

- `session_start_stream` over `session_start`
- `session_stop_stream` over `session_stop`
- `stations_table` over `charging_stations`

Keys:

- `session_start` → `session_id`
- `session_stop` → `session_id`
- `charging_stations` → `station_id`

## E.2 Windowed Stream-Stream Join

`session_start_stream` and `session_stop_stream` are joined on `session_id` within a 3-hour window.

`completed_sessions` contains:

- `session_id`
- `station_id`
- `start_time`
- `stop_time`
- `duration_minutes`
- `energy_kwh`
- `start_soc_pct`
- `end_soc_pct`
- `stop_reason`

A window is required because both inputs are streams and the matching events must occur within a bounded time period.

A start with no matching stop within the window does not produce a completed-session record.

## E.3 Stream-Table Enrichment

`completed_sessions` is re-keyed by `station_id` and joined with `stations_table`.

The enriched stream contains:

- `city`
- `operator`
- `tariff_per_kwh`
- `session_cost`

```text
session_cost = energy_kwh * tariff_per_kwh
```

The stream and table must be co-partitioned for the key-based stream-table join.

`completed_sessions_by_station` is explicitly configured with 3 partitions to match the Part A partitioning used for the station topic.

## E.4 Windowed Aggregations

### Tumbling Window

`city_hourly_metrics` calculates per-city:

- Total `energy_kwh`
- Number of completed sessions
- Total `session_cost`

Window:

```text
1 hour
```

Tumbling windows are fixed and non-overlapping.

### Hopping Window

`station_hopping_metrics` calculates per-station:

- Completed sessions
- Total `energy_kwh`
- Total `session_cost`

Window:

```text
Size: 1 hour
Advance: 15 minutes
```

Hopping windows overlap because a new window starts before the previous window ends.

The supplied session schemas do not contain a session-status field, so an active-session count cannot be derived from the enriched stream alone. The hopping aggregation therefore reports completed sessions.

## Execution Order

Run `ksqldb/part_e.sql` in this order:

1. Create the streams and reference table.
2. Create `completed_sessions`.
3. Create `completed_sessions_by_station`.
4. Create `enriched_sessions`.
5. Create `city_hourly_metrics`.
6. Create `station_hopping_metrics`.

## Evidence

Save screenshots or captured records under:

```text
screenshots/
├── completed_sessions.png
├── enriched_sessions.png
├── city_hourly_metrics.png
└── station_hopping_metrics.png
```
