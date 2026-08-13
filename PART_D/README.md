# Part D – Consumer Group and Rebalancing

## Objective

Demonstrate Kafka consumer-group mechanics using multiple consumer instances.

---

## 1. Consumer Group

Consumer Group:

```text
billing-consumer-group
```

All consumer instances use the same `group.id`.

The consumer logs:

- Consumer instance ID
- Assigned partitions
- Revoked partitions
- Lost partitions

---

## 2. Multiple Consumers

Run multiple instances of the consumer.

### Consumer 1

```powershell
$env:CONSUMER_INSTANCE_ID="consumer-1"
python -m PART_D.consumer.billing_consumer
```

### Consumer 2

```powershell
$env:CONSUMER_INSTANCE_ID="consumer-2"
python -m PART_D.consumer.billing_consumer
```

### Consumer 3

```powershell
$env:CONSUMER_INSTANCE_ID="consumer-3"
python -m PART_D.consumer.billing_consumer
```

---

## 3. Partition Assignment

Verify which partitions are assigned to each consumer.

Example:

```text
consumer-1 -> partition 0
consumer-2 -> partition 1
consumer-3 -> partition 2
```

The actual assignment depends on the number of partitions and consumer instances.

---

## 4. Rebalancing

### Scale Up

1. Start Consumer 1.
2. Start Consumer 2.
3. Start Consumer 3.
4. Capture the rebalance logs.

Expected logs:

```text
Partitions Revoked
Partitions Assigned
```

### Scale Down

1. Stop one consumer using `CTRL + C`.
2. Observe the rebalance.
3. Verify that the remaining consumers receive the partitions.

### Consumer Group Rebalancing


### 1. Initial State

1. Start Consumer 1.
2. Start Consumer 2.
3. Start Consumer 3.
   
![Initial Consumer Group State](screenshot/initial-state.png)

```text
consumer-1 -> partition 0
consumer-2 -> partition 1
consumer-3 -> partition 2
```

### 2. Consumer 2 Closed

![Consumer 2 Closed](screenshot/c2-closed.png)

```text
consumer-1 -> partition 0, 1
consumer-3 -> partition 2
```

### 3. Consumer 2 and Consumer 3 Closed

![Consumer 2 and Consumer 3 Closed](screenshot/c2-c3-closed.png)
```text
consumer-1 -> partition [0, 1, 2]

```

### 4. Consumer 2 Started

![Consumer 2 Started](screenshot/c2-start.png)

```text
consumer-1 -> partition [0, 1]
consumer-2 -> partition 2
```

---

## 5. Manual Offset Commit

Automatic commits are disabled:

```text
enable.auto.commit=False
```

The consumer follows:

```text
poll()
   |
   v
process message
   |
   v
commit offset
```

The offset is committed only after successful processing.

This provides **at-least-once delivery**.

Because a message can be processed again after a failure before its offset is committed, downstream processing should tolerate duplicates.

---

## 6. Consumer Configuration

### `session.timeout.ms`

Defines how long Kafka waits for a consumer heartbeat before considering the consumer dead.

```properties
session.timeout.ms=45000
```

If the consumer does not send heartbeats within this timeout, Kafka removes it from the consumer group and triggers a rebalance.

### `heartbeat.interval.ms`

Defines how frequently the consumer sends heartbeats to Kafka.

```properties
heartbeat.interval.ms=15000
```

The heartbeat interval should be lower than `session.timeout.ms`.

### `max.poll.interval.ms`

Defines the maximum time allowed between consecutive `poll()` calls.

```properties
max.poll.interval.ms=300000
```

If the consumer does not call `poll()` within this interval, Kafka considers it unresponsive and triggers a rebalance.

## CooperativeSticky Assignor

The consumer uses:

```properties
partition.assignment.strategy=cooperative-sticky
```

`CooperativeStickyAssignor` preserves existing partition assignments where possible. Only the partitions that need to move are revoked and reassigned, reducing disruption during a rebalance.

Example:

```text
Before:
Consumer 1 → Partition 0, 1
Consumer 2 → Partition 2, 3

After Consumer 3 joins:
Consumer 1 → Partition 0, 1
Consumer 2 → Partition 2
Consumer 3 → Partition 3
```

Only the required partition is moved.

## 7. Required Demonstration

- [x] Same `group.id` for multiple consumers
- [x] Show partition ownership
- [x] Scale consumer group up
- [x] Scale consumer group down
- [x] Capture partition revocation
- [x] Capture partition assignment
- [x] Use manual offset commits
- [x] Demonstrate at-least-once processing
- [x] Configure `session.timeout.ms`
- [x] Configure `heartbeat.interval.ms`
- [x] Configure `max.poll.interval.ms`
- [x] Use CooperativeSticky assignor
