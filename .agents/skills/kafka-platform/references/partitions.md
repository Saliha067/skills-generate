# Partitions Reference

## Table of Contents
- [Partitioning Basics](#partitioning-basics)
- [Partition Strategies](#partition-strategies)
- [Ordering Strategies](#ordering-strategies)
- [Partition Rebalancing](#partition-rebalancing)
- [Troubleshooting](#troubleshooting)

## Partitioning Basics

### How Partitioning Works
```
Producer → Partitioner → Partition Selection → Broker
                ↓
         Key present? 
         ├── Yes → hash(key) % numPartitions
         └── No  → Round-robin or Sticky
```

### Consumer Group Assignment
```
Consumer Group
    ├── Consumer #1 → Partition 0, 1
    ├── Consumer #2 → Partition 2, 3
    └── Consumer #3 → Partition 4
    
Rule: Each partition assigned to exactly one consumer in a group
Max parallelism = number of partitions
```

## Partition Strategies

### Round-Robin
```
Message 1 → Partition 0
Message 2 → Partition 1
Message 3 → Partition 2
Message 4 → Partition 0 (cycles back)
```

**Use case**: Load distribution when ordering not required  
**Pros**: Even distribution across partitions, maximum throughput  
**Cons**: No message ordering guarantee across partitions

### Key-Based (Hashing)
```
Key: "user-123" → hash() → Partition 2
Key: "user-456" → hash() → Partition 0
Key: "user-123" → hash() → Partition 2 (same partition)
```

**Use case**: Messages for same entity must be ordered (e.g., user events)  
**Pros**: Ordering guarantee for same key, logical grouping  
**Cons**: Potential hot partitions if keys are skewed

⚠️ **Caution**: Different languages use different hash algorithms:
- JVM: Murmur2 by default
- Python, C#: CRC32 (check `partitioner` config)

### Sticky Partitioner (Kafka 2.4+)
```
Batch 1: Messages 1-100 → Partition 0
Batch 2: Messages 101-200 → Partition 1
Batch 3: Messages 201-300 → Partition 2
```

**Use case**: Optimize producer performance by reducing partition switching  
**Pros**: Better batching, reduced latency  
**Cons**: No ordering across batches, uneven short-term distribution

### Custom Partitioner
```java
public class PriorityPartitioner implements Partitioner {
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {
        if (isPriorityMessage(value)) {
            return 0; // High priority partition
        }
        return hash(keyBytes) % cluster.partitionCountForTopic(topic);
    }
}
```

**Use case**: Business logic-based routing (priority queues, regional routing)  
**Pros**: Full control over distribution  
**Cons**: Complexity, potential for imbalance

## Ordering Strategies

### Within a Partition (Guaranteed)
- Messages processed in exact order written
- Use when strict ordering is critical
- Example: Event sourcing, financial transactions

### No Global Ordering (Default)
- Each partition processed independently
- Partitions may have different keys
- Use when parallelism > ordering

### Global Ordering (Single Partition)
```properties
# Topic with single partition
kafka-topics.sh --create --topic ordered-events \
  --partitions 1 --replication-factor 3
```

**Pros**: Perfect ordering  
**Cons**: Limited throughput (~10k msg/s per partition)

### Time-Based Ordering (Custom)
```
Producer buffers messages, reorders by timestamp, then sends
```

**Use case**: Event replay, audit logs with timestamps  
**Implementation**: Buffer in consumer, sort by event time

### Transactional Ordering (Streams API)
```java
// Exactly-once semantics
props.put("enable.idempotence", true);
props.put("transactional.id", "my-transactional-id");

producer.initTransactions();
producer.beginTransaction();
// send messages
producer.commitTransaction();
```

## Partition Rebalancing

### Rebalance Triggers
1. Consumer joins group
2. Consumer leaves/crashes
3. Consumer fails heartbeat (`session.timeout.ms`)
4. Partition count changes
5. Subscription pattern changes

### Rebalance Process
```
Before Rebalance:
Consumer 1 → [P0, P1, P2, P3]
Consumer 2 → (joins)

Rebalance:
1. Stop consumption
2. Revoke all partitions
3. Re-assign partitions
4. Resume consumption

After Rebalance:
Consumer 1 → [P0, P1]
Consumer 2 → [P2, P3]
```

### Performance Impact
- **Downtime**: Consumers stop during rebalance
- **Increased latency**: Partition reassignment takes time
- **Duplicate processing**: Messages may be reprocessed if not committed
- **Resource overhead**: Rebalance is computation-intensive

### Minimize Rebalancing
```properties
# Increase session timeout (default: 45s in newer versions)
session.timeout.ms=45000

# Increase heartbeat frequency
heartbeat.interval.ms=15000

# Cooperative sticky assignor (Kafka 2.4+)
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor

# Static membership (Kafka 2.3+)
group.instance.id=consumer-instance-1
```

## Troubleshooting

### Uneven Partition Distribution
```bash
# Check partition assignment
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --describe
```

**Causes**: Hot keys, insufficient partitions, bad partitioner  
**Fix**: Increase partitions, review key distribution

### Frequent Rebalancing
```bash
# Check for rebalance events
grep -i "rebalanc" /var/log/kafka/consumer.log
```

**Causes**: Unstable consumers, slow processing, network issues  
**Fix**: Tune timeouts, use static membership, check GC

### Partition Too Large
```bash
# Check partition sizes
du -sh /var/kafka-logs/topic-*/
```

**Fix**: Increase partitions for future data, adjust retention
