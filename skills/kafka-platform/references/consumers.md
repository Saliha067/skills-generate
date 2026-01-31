# Consumers Reference

## Table of Contents
- [Consumer Offset Management](#consumer-offset-management)
- [Consumer Groups](#consumer-groups)
- [Consumer Lag](#consumer-lag)
- [Delivery Semantics](#delivery-semantics)
- [Troubleshooting](#troubleshooting)

## Consumer Offset Management

### Offset Concepts
```
Log Start Offset          Committed Offset      Current Position    Log End Offset
      |                          |                    |                   |
      v                          v                    v                   v
  [msg0][msg1][msg2][msg3][msg4][msg5][msg6][msg7][msg8][msg9][msg10]
  
  Lag = Log End Offset - Committed Offset
```

### Offset Storage
- Stored in internal topic: `__consumer_offsets`
- 50 partitions by default
- Compacted for efficiency

### Offset Retention
```properties
# How long to retain offsets after consumer group becomes empty
offsets.retention.minutes=10080  # 7 days default

# Warning: If consumer inactive > retention, offsets may be lost
```

### Commit Strategies

#### Auto Commit (Default)
```properties
enable.auto.commit=true
auto.commit.interval.ms=5000
```
⚠️ Risk: Data loss if crash before commit, duplicates if crash after processing

#### Manual Sync Commit
```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
    consumer.commitSync(); // Blocks until committed
}
```

#### Manual Async Commit
```java
consumer.commitAsync((offsets, exception) -> {
    if (exception != null) {
        log.error("Commit failed", exception);
    }
});
```

#### Commit Specific Offsets
```java
Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
offsets.put(new TopicPartition("topic", 0), new OffsetAndMetadata(lastOffset + 1));
consumer.commitSync(offsets);
```

## Consumer Groups

### Group Coordination
```
Group Coordinator (Broker)
    ↓
Consumer Group "my-group"
    ├── Consumer 1 (Leader) → Assigns partitions
    ├── Consumer 2
    └── Consumer 3
```

### Group States
| State | Description |
|-------|-------------|
| Empty | No active members |
| PreparingRebalance | Waiting for members to join |
| CompletingRebalance | Assigning partitions |
| Stable | Normal operation |
| Dead | Group metadata expired |

### Assignment Strategies
```properties
partition.assignment.strategy=
  org.apache.kafka.clients.consumer.RangeAssignor  # Default
  org.apache.kafka.clients.consumer.RoundRobinAssignor
  org.apache.kafka.clients.consumer.StickyAssignor
  org.apache.kafka.clients.consumer.CooperativeStickyAssignor  # Recommended
```

## Consumer Lag

### Understanding Lag
```
Lag = Messages produced - Messages consumed
High Lag = Consumer falling behind producer
```

### Monitoring Lag
```bash
# Check consumer lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --describe

# Output columns:
# TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
```

### Causes of High Lag
1. **Slow processing**: Consumer can't keep up
2. **Insufficient consumers**: Need more parallelism
3. **Rebalancing**: Consumers stopped during rebalance
4. **Network issues**: Slow fetch from broker
5. **Back pressure**: Downstream systems slow

### Reducing Lag
```properties
# Increase fetch size
fetch.min.bytes=1048576
fetch.max.bytes=52428800

# Increase records per poll
max.poll.records=1000

# Parallel processing
# Add more consumers (up to partition count)

# Increase consumer threads
# Use multi-threaded consumer pattern
```

## Delivery Semantics

### At-Most-Once
```java
// Process then commit (may lose messages on failure)
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
consumer.commitSync(); // Commit first
processRecords(records); // Then process - if crash, messages lost
```

### At-Least-Once (Default)
```java
// Commit after process (may duplicate on failure)
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
processRecords(records); // Process first
consumer.commitSync(); // Then commit - if crash, messages reprocessed
```

### Exactly-Once
```java
// Requires idempotent producer + transactional consumer
// Or Kafka Streams with exactly-once semantics
props.put("isolation.level", "read_committed");
```

## Troubleshooting

### Consumer Not Receiving Messages
```bash
# Check group membership
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --describe --members

# Check topic exists and has messages
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic my-topic --from-beginning --max-messages 1
```

**Common causes**:
- Wrong topic name
- No partitions assigned
- `auto.offset.reset=latest` and no new messages
- Consumer group rebalancing

### Consumer Stuck/Slow
```bash
# Check for long GC pauses
grep "GC" /var/log/kafka/consumer.log

# Check processing time vs poll interval
# If processing > max.poll.interval.ms, consumer kicked out
```

```properties
# Increase poll interval if processing is slow
max.poll.interval.ms=600000  # 10 minutes

# Or reduce records per poll
max.poll.records=100
```

### Rebalancing Storm
```bash
# Check for frequent rebalances
grep -c "rebalanc" /var/log/kafka/consumer.log
```

**Fixes**:
```properties
# Use static membership
group.instance.id=unique-consumer-id

# Use cooperative rebalancing
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor

# Tune heartbeat
session.timeout.ms=45000
heartbeat.interval.ms=15000
```

### Offset Out of Range
```
Error: OffsetOutOfRangeException
```

**Cause**: Requested offset no longer available (data deleted)  
**Fix**:
```properties
# Reset to earliest or latest
auto.offset.reset=earliest  # or latest

# Manual reset
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic --reset-offsets --to-earliest --execute
```

### Commands Reference
```bash
# List consumer groups
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Describe group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --describe

# Delete group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --delete

# Reset offsets
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic \
  --reset-offsets --to-datetime 2024-01-01T00:00:00.000 --execute
```
