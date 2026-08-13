-- PART E - ksqlDB Stream Processing
-- Execute in this order.

-- ============================================================
-- E.1 STREAMS AND REFERENCE TABLE
-- ============================================================

CREATE STREAM session_start_stream (
  session_id VARCHAR,
  station_id VARCHAR,
  connector_id INTEGER,
  vehicle_id VARCHAR,
  user_id VARCHAR,
  start_time BIGINT,
  start_soc_pct INTEGER,
  payment_method VARCHAR
) WITH (
 KAFKA_TOPIC = 'session_start',
  KEY_FORMAT = 'KAFKA',
  VALUE_FORMAT = 'AVRO',
  TIMESTAMP = 'start_time'
);

CREATE STREAM session_stop_stream (
  session_id VARCHAR,
  station_id VARCHAR,
  stop_time BIGINT,
  end_soc_pct INTEGER,
  energy_kwh DOUBLE,
  stop_reason STRING
) WITH (
  KAFKA_TOPIC = 'session_stop',
  KEY_FORMAT = 'KAFKA',
  VALUE_FORMAT = 'AVRO',
  TIMESTAMP = 'stop_time'
);

CREATE TABLE stations_table (
  station_id VARCHAR PRIMARY KEY,
  station_name STRING,
  city STRING,
  operator STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  max_power_kw DOUBLE,
  num_connectors INTEGER,
  tariff_per_kwh DOUBLE,
  status STRING
) WITH (
  KAFKA_TOPIC = 'charging_stations',
  KEY_FORMAT = 'KAFKA',
  VALUE_FORMAT = 'AVRO'
);


-- ============================================================
-- E.2 WINDOWED STREAM-STREAM JOIN
-- ============================================================
CREATE STREAM completed_sessions
WITH (
  KAFKA_TOPIC='completed_sessions',
  VALUE_FORMAT='AVRO',
  KEY_FORMAT='KAFKA'
) AS
SELECT 
    start.session_id as session_id,
    start.station_id as station_id,
    start.connector_id as connector_id,
    start.vehicle_id as vehicle_id,
    start.user_id as user_id,
    start.start_time as start_time,
    stop.stop_time as stop_time,
    (stop.stop_time - start.start_time) / 60000.0 AS duration_minutes,
    start.start_soc_pct as start_soc_pct,
    stop.end_soc_pct as end_soc_pct,
    stop.energy_kwh as energy_kwh,
    stop.stop_reason as stop_reason
FROM SESSION_START_STREAM start
INNER JOIN SESSION_STOP_STREAM stop
WITHIN 3 HOURS
ON start.session_id = stop.session_id
EMIT CHANGES;

-- ============================================================
-- E.3 RE-KEY AND STREAM-TABLE ENRICHMENT
-- ============================================================

CREATE STREAM completed_sessions_by_stations
WITH (
    KAFKA_TOPIC = 'completed_sessions_by_stations',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 3
) AS 
SELECT
    SESSION_ID,
    STATION_ID,
    CONNECTOR_ID,
    VEHICLE_ID,
    USER_ID,
    START_TIME,
    STOP_TIME,
    DURATION_MINUTES,
    START_SOC_PCT,
    END_SOC_PCT,
    ENERGY_KWH,
    STOP_REASON
FROM completed_sessions
PARTITION BY station_id
EMIT CHANGES;

CREATE STREAM enriched_sessions
WITH (
    KAFKA_TOPIC = 'enriched_sessions',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO'
) AS 
SELECT
    cs.SESSION_ID as session_id,
    cs.STATION_ID as station_id,
    cs.CONNECTOR_ID as connector_id,
    cs.VEHICLE_ID as vehicle_id,
    cs.USER_ID as user_id,
    cs.START_TIME as start_time,
    cs.STOP_TIME as stop_time,
    cs.DURATION_MINUTES as duration_minutes,
    cs.ENERGY_KWH as energy_kwh,
    cs.STOP_REASON as stop_reason,
    st.station_name as station_name,
    st.city as city,
    st.operator as operator,
    st.tariff_per_kwh as tariff_per_kwh,
    energy_kwh * tariff_per_kwh as session_cost
FROM completed_sessions_by_stations cs
INNER JOIN stations_table st
ON cs.station_id = st.station_id
EMIT CHANGES;

-- ============================================================
-- E.4 TUMBLING WINDOW - PER CITY
-- ============================================================

CREATE TABLE city_hourly_matrics
WITH (
    KAFKA_TOPIC = 'city_hourly_matrics',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO'
) AS 
SELECT
    city,
    TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss', 'Asia/Kolkata') AS window_start,
    TIMESTAMPTOSTRING(WINDOWEND, 'yyyy-MM-dd HH:mm:ss', 'Asia/Kolkata') AS window_end,
    SUM(energy_kwh) as total_energy_kwh,
    COUNT(*) as num_completed_sessions,
    SUM(session_cost) as total_session_cost
FROM enriched_sessions
WINDOW TUMBLING (
    SIZE 1 HOUR
)
GROUP BY city
EMIT CHANGES;

CREATE TABLE station_hopping_matrics
WITH (
    KAFKA_TOPIC = 'station_hopping_matrics',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO'
) AS 
SELECT
    station_id,
    TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss', 'Asia/Kolkata') as window_start,
    TIMESTAMPTOSTRING(WINDOWEND, 'yyyy-MM-dd HH:mm:ss', 'Asia/Kolkata') as window_end,
    SUM(energy_kwh) as total_energy_kwh,
    COUNT(*) as num_completed_sessions,
    SUM(session_cost) as total_session_cost
FROM enriched_sessions
WINDOW HOPPING (
    SIZE 1 HOUR,
    ADVANCE BY 15 MINUTES
)
GROUP BY station_id
EMIT CHANGES;









