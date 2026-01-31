# Log Compaction Reference

## Table of Contents
- [Overview](#overview)
- [How Compaction Works](#how-compaction-works)
- [Use Cases](#use-cases)
- [Configuration](#configuration)
- [Troubleshooting](#troubleshooting)

## Overview

Log compaction retains only the latest value for each key, enabling Kafka to act as a changelog or key-value store.

### Before vs After Compaction
```
Before Compaction:
Offset: 0    1    2    3    4    5    6
Key:    K1   K2   K3   K4   K1   K2   null
Value:  V1   V2   V3   V4   V5   V6   K3

After Compaction:
Offset: 3    4    5
Key:    K4   K1   K2
Value:  V4   V5   V6
(K3 deleted by tombstone)
```

### Key Concepts
- **Tombstone**: Message with null value, marks key for deletion
- **Dirty ratio**: Percentage of log eligible for compaction
- **Clean section**: Already compacted portion
- **Dirty section**: Not yet compacted portion

## How Compaction Works

### Segment-Based Compaction
```
Log Segments:
[Segment 0 - CLEAN] [Segment 1 - CLEAN] [Segment 2 - DIRTY] [Active Segment]
        ↑                    ↑                   ↑
   Already compacted    Already compacted    Eligible for compaction

Active segment is never compacted (still being written to)
```

### Compaction Process
1. Log cleaner thread selects partition with highest dirty ratio
2. Builds offset map of keys in dirty section
3. Copies messages, keeping only latest per key
4. Swaps old segments with compacted segments
5. Deletes old segments

### Tombstone Handling
```
Time 0: Key "user-123" = {"name": "John"}
Time 1: Key "user-123" = null  (tombstone)

After compaction:
- Tombstone retained for delete.retention.ms (24 hours default)
- Then tombstone removed
- Key "user-123" fully deleted
```

## Use Cases

### Event Sourcing / State Store
```
Topic: user-profiles (compacted)
Key: user-id
Value: latest user profile

Consumers can rebuild state by reading entire topic
Only latest profile per user retained
```

### Change Data Capture (CDC)
```
Topic: database-changes (compacted)
Key: primary-key
Value: latest row state

Kafka acts as distributed changelog
Downstream systems can sync by reading topic
```

### Caching / Broadcast
```
Topic: config-updates (compacted)
Key: config-key
Value: config-value

New consumers get current config state
Updates overwrite previous values
```

### Session Store / State Synchronization
```
Topic: sessions (compacted)
Key: session-id
Value: session-data

Distributed session management
Null value = session invalidated
```

## Configuration

### Topic-Level Settings
```bash
# Create compacted topic
kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --topic my-compacted-topic \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.5 \
  --config delete.retention.ms=86400000 \
  --config segment.ms=604800000

# Alter existing topic
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name my-topic \
  --alter --add-config cleanup.policy=compact
```

### Key Configurations

| Config | Default | Description |
|--------|---------|-------------|
| `cleanup.policy` | delete | Set to `compact` or `compact,delete` |
| `min.cleanable.dirty.ratio` | 0.5 | Minimum dirty ratio to trigger compaction |
| `delete.retention.ms` | 86400000 (24h) | How long to retain tombstones |
| `segment.ms` | 604800000 (7d) | How long before segment eligible |
| `min.compaction.lag.ms` | 0 | Minimum time before message can be compacted |
| `max.compaction.lag.ms` | MAX_LONG | Maximum time before forced compaction |

### Broker-Level Settings
```properties
# Number of compaction threads
log.cleaner.threads=1

# Memory for deduplication
log.cleaner.dedupe.buffer.size=134217728  # 128MB

# I/O buffer
log.cleaner.io.buffer.size=524288  # 512KB

# Enable/disable cleaner
log.cleaner.enable=true
```

## Compaction vs Deletion

### cleanup.policy Options
```properties
# Only delete based on retention
cleanup.policy=delete

# Only compact (keep latest per key)
cleanup.policy=compact

# Both: compact and delete old segments
cleanup.policy=compact,delete
```

### When to Use Each

| Policy | Use Case |
|--------|----------|
| `delete` | Event streams, logs, metrics |
| `compact` | State stores, CDC, latest-value topics |
| `compact,delete` | State stores with TTL |

## Troubleshooting

### Compaction Not Running
```bash
# Check cleaner status
grep -i "cleaner\|compaction" /var/log/kafka/server.log

# Check dirty ratio
kafka-log-dirs.sh --bootstrap-server localhost:9092 \
  --describe --topic-list my-topic
```

**Causes**:
- Dirty ratio below `min.cleanable.dirty.ratio`
- Active segment (not closed yet)
- Cleaner thread crashed
- Insufficient memory for dedup buffer

**Fixes**:
```properties
# Lower dirty ratio threshold
min.cleanable.dirty.ratio=0.1

# Force segment roll
segment.ms=3600000  # 1 hour

# Check cleaner threads
log.cleaner.threads=2
```

### Compaction Too Slow
```bash
# Check compaction lag
# Messages older than max.compaction.lag.ms not compacted
```

**Fixes**:
```properties
# More cleaner threads
log.cleaner.threads=4

# More dedup memory
log.cleaner.dedupe.buffer.size=268435456  # 256MB

# Smaller segments
segment.bytes=536870912  # 512MB
```

### Out of Memory During Compaction
```
Error: OutOfMemoryError in log cleaner
```

**Fix**:
```properties
# Reduce dedup buffer
log.cleaner.dedupe.buffer.size=67108864  # 64MB

# Or increase heap
KAFKA_HEAP_OPTS="-Xmx6g -Xms6g"
```

### Tombstones Not Deleted
```
# Tombstones remain after expected time
```

**Check**:
- `delete.retention.ms` setting
- Whether topic has `cleanup.policy=compact,delete`
- Compaction must run to remove tombstones

### Commands Reference
```bash
# Check log segment info
kafka-dump-log.sh --files /var/kafka-logs/my-topic-0/00000000000000000000.log \
  --print-data-log

# Check cleaner checkpoint
cat /var/kafka-logs/cleaner-offset-checkpoint

# Verify compaction
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic my-compacted-topic --from-beginning \
  --property print.key=true
```
