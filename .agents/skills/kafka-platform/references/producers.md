# Producers Reference

## Table of Contents
- [Producer Architecture](#producer-architecture)
- [Delivery Guarantees](#delivery-guarantees)
- [Batching and Compression](#batching-and-compression)
- [Idempotence and Transactions](#idempotence-and-transactions)
- [Troubleshooting](#troubleshooting)

## Producer Architecture

### Message Flow
```
Application
    ↓
Producer (serialization, partitioning)
    ↓
Record Accumulator (batching by partition)
    ↓
Sender Thread (network I/O)
    ↓
Broker
    ↓
Acks returned
```

### Key Components
- **Serializer**: Converts objects to bytes
- **Partitioner**: Determines target partition
- **Record Accumulator**: Buffers messages into batches
- **Sender**: Sends batches to brokers

## Delivery Guarantees

### Acks Configuration
```properties
# No acknowledgment (fastest, least reliable)
acks=0

# Leader acknowledgment (balanced)
acks=1

# All ISR acknowledgment (slowest, most reliable)
acks=all  # or acks=-1
```

### Acks Comparison
| acks | Durability | Latency | Use Case |
|------|------------|---------|----------|
| 0 | None | Lowest | Metrics, logs (loss acceptable) |
| 1 | Leader only | Medium | General use |
| all | Full ISR | Highest | Critical data |

### Retries
```properties
# Number of retries
retries=2147483647  # Default: MAX_INT (with delivery.timeout.ms)

# Time between retries
retry.backoff.ms=100

# Total time to retry
delivery.timeout.ms=120000  # 2 minutes default
```

⚠️ **Warning**: Retries can cause duplicates. Use idempotence for exactly-once.

## Batching and Compression

### Batching Configuration
```properties
# Batch size in bytes
batch.size=16384  # 16KB default

# Wait time for batch to fill
linger.ms=0  # Default: send immediately

# Recommendation for throughput
linger.ms=5  # Wait 5ms to batch more messages
batch.size=65536  # 64KB batches
```

### Compression
```properties
# Compression type
compression.type=none  # none, gzip, snappy, lz4, zstd

# Recommendations:
# - lz4: Best balance of speed and compression
# - zstd: Best compression ratio
# - snappy: Fast with decent compression
```

### Buffer Memory
```properties
# Total memory for batching
buffer.memory=33554432  # 32MB default

# Block if buffer full
max.block.ms=60000  # Wait up to 60s
```

## Idempotence and Transactions

### Idempotent Producer
```properties
# Enable idempotence (exactly-once per partition)
enable.idempotence=true

# Automatically sets:
# acks=all
# retries=MAX_INT
# max.in.flight.requests.per.connection=5
```

### Transactional Producer
```java
Properties props = new Properties();
props.put("transactional.id", "my-transactional-id");
props.put("enable.idempotence", true);

KafkaProducer<String, String> producer = new KafkaProducer<>(props);
producer.initTransactions();

try {
    producer.beginTransaction();
    producer.send(new ProducerRecord<>("topic1", "key", "value1"));
    producer.send(new ProducerRecord<>("topic2", "key", "value2"));
    producer.commitTransaction();
} catch (Exception e) {
    producer.abortTransaction();
}
```

### Transaction Isolation
```properties
# Consumer must read committed only
isolation.level=read_committed
```

## Configuration Best Practices

### High Throughput
```properties
linger.ms=20
batch.size=65536
compression.type=lz4
buffer.memory=67108864
acks=1
```

### High Reliability
```properties
acks=all
enable.idempotence=true
min.insync.replicas=2  # On broker/topic
retries=2147483647
delivery.timeout.ms=300000
```

### Low Latency
```properties
linger.ms=0
acks=1
compression.type=none
```

## Troubleshooting

### Messages Not Delivered
```bash
# Check for send errors in logs
grep -i "error\|exception" producer.log
```

**Common causes**:
- Broker unreachable
- Topic doesn't exist
- Authorization failure
- Serialization error

### High Latency
```bash
# Check producer metrics
# request-latency-avg, batch-size-avg, record-queue-time-avg
```

**Causes and fixes**:
- High `linger.ms` → Reduce for lower latency
- Slow network → Check broker connectivity
- Slow acks → Reduce `acks` level if acceptable

### Buffer Full
```
Error: TimeoutException: Failed to allocate memory within max.block.ms
```

**Fixes**:
```properties
# Increase buffer
buffer.memory=67108864

# Increase timeout
max.block.ms=120000

# Check if producer is faster than consumer/broker can handle
```

### Duplicate Messages
```
# Symptom: Same message appears multiple times
```

**Cause**: Retries without idempotence  
**Fix**:
```properties
enable.idempotence=true
```

### Out of Order Messages
```
# Symptom: Messages arrive out of sequence
```

**Cause**: Multiple in-flight requests with retries  
**Fix**:
```properties
# Option 1: Limit in-flight requests
max.in.flight.requests.per.connection=1

# Option 2: Enable idempotence (allows up to 5)
enable.idempotence=true
```

### Commands Reference
```bash
# Produce test message
kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic my-topic --property "parse.key=true" --property "key.separator=:"

# Produce with specific properties
kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic my-topic --producer-property acks=all

# Check producer performance
kafka-producer-perf-test.sh --topic my-topic \
  --num-records 1000000 --record-size 1000 \
  --throughput -1 --producer-props bootstrap.servers=localhost:9092
```
