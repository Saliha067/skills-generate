# Brokers Reference

## Table of Contents
- [Broker Architecture](#broker-architecture)
- [Persistence and Replication](#persistence-and-replication)
- [Key Broker Metrics](#key-broker-metrics)
- [Troubleshooting](#troubleshooting)

## Broker Architecture

### Request Processing Flow
```
Client Request
    ↓
Socket Buffer (each request first arrives here)
    ↓
Network Threads (handle network I/O)
    ↓
IO Threads (process actual requests)
    ↓
Disk (append to commit log using page cache)
    ↓
Purgatory (requests awaiting replication)
    ↓
Replication to follower broker(s)
```

### Key Components
- **Socket Buffer**: Entry point for all client requests
- **Network Threads**: `num.network.threads` (default: 3)
- **IO Threads**: `num.io.threads` (default: 8)
- **Purgatory**: Holds requests until replication requirements met

## Persistence and Replication

### Storage
⚠️ **Warning**: Data is stored in plain text on disk. To secure data:
- Enable SSL/TLS for encryption in transit
- Use disk encryption for data at rest
- Configure `Mirrormaker`, `Replicator`, or `Confluent Cluster Linking` for cross-cluster replication

### Replication Configuration
```properties
# Minimum replicas that must acknowledge write
min.insync.replicas=2

# Producer acknowledgment level
acks=all  # Wait for all ISR replicas

# Replication factor for topics
default.replication.factor=3
```

### In-Sync Replicas (ISR)
- Replicas that are fully caught up with leader
- Controlled by `replica.lag.time.max.ms` (default: 30000)
- ISR shrinks when follower falls behind

## Key Broker Metrics

### Health and Availability

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| Broker Count | Active brokers in cluster | < expected |
| Under-Replicated Partitions | Partitions where ISR < replication factor | > 0 |
| Offline Partitions Count | Partitions without active leader | > 0 |

### Resource Utilization

| Metric | Description | Warning Sign |
|--------|-------------|--------------|
| CPU Usage | High = slow request processing | > 80% sustained |
| Memory Usage | Heap (JVM) + off-heap (page cache) | High GC activity |
| Disk I/O | Read/write operations | High await times |
| Network I/O | Messages in/out throughput | Near network limits |

### JVM and OS Level

| Metric | Concern |
|--------|---------|
| Thread Count | Sudden increase = resource contention |
| Open File Descriptors | Approaching limit = connection issues |
| Garbage Collection | Long GC pauses = latency spikes |

## Troubleshooting

### Broker Not Starting
```bash
# Check logs
tail -f /var/log/kafka/server.log

# Common causes:
# - Port already in use
# - ZooKeeper/KRaft connection failed
# - Insufficient disk space
# - Invalid configuration
```

### High CPU Usage
```bash
# Check thread dumps
jstack <kafka-pid> > thread_dump.txt

# Common causes:
# - Too many partitions
# - Message compression/decompression
# - SSL overhead
```

### Disk Full
```bash
# Check disk usage
df -h /var/kafka-logs

# Immediate actions:
# - Delete old log segments (check retention)
# - Increase disk or add brokers
# - Check for stuck compaction
```

### Network Issues
```bash
# Check connections
netstat -an | grep 9092 | wc -l

# Check for slow requests
grep "Slow" /var/log/kafka/server.log
```

### Commands Reference
```bash
# List brokers
kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Check broker configs
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-name 0 --describe

# Dynamic config update
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-name 0 \
  --alter --add-config log.cleaner.threads=2
```
