---
name: kafka-platform
description: Comprehensive Kafka troubleshooting and operations guide covering producers, consumers, topics, partitions, brokers, offsets, log segments, replication, and cluster management. Use this skill when (1) debugging Kafka producer/consumer issues, (2) troubleshooting partition rebalancing or lag, (3) analyzing broker health and metrics, (4) configuring partition strategies, (5) managing KRaft or ZooKeeper clusters, (6) investigating offset management issues, (7) understanding log compaction, (8) diagnosing replication problems, or any Kafka platform operations and troubleshooting tasks.
---

# Kafka Platform Troubleshooting

Expert guide for diagnosing and resolving Apache Kafka issues from basic to advanced.

## Quick Diagnosis Flow

```
Issue Type?
├── Producer issues → See references/producers.md
├── Consumer issues → See references/consumers.md  
├── Broker/Cluster issues → See references/brokers.md
├── Partition problems → See references/partitions.md
└── KRaft/ZooKeeper → See references/cluster-management.md
```

## Core Concepts Quick Reference

### Broker Architecture
```
Producer Request Flow:
Socket Buffer → Network Threads → IO Threads → Disk
                                      ↓
                              Purgatory (awaiting acks)
                                      ↓
                              Replication to followers
```

⚠️ **Critical**: Data stored in plain text. Enable encryption with SSL/TLS. Use `min.insync.replicas` + `acks=all` for durability.

### Partition Strategies

| Strategy | Use Case | Trade-off |
|----------|----------|-----------|
| Round-robin | Even distribution, ordering not needed | No message ordering guarantee |
| Key-based | Same key → same partition | Uneven distribution if key skewed |
| Sticky | Batch efficiency | No ordering across batches |
| Custom | Business logic routing | Implementation complexity |

### Consumer Offset States

```
Committed Offset: Last acknowledged position
Current Position: Being processed  
Log End Offset: Latest message in partition
Lag = Log End Offset - Committed Offset
```

## Common Issues & Solutions

### High Consumer Lag
1. Check consumer throughput vs producer rate
2. Verify partition count matches parallelism needs
3. Check for rebalancing storms: `grep -i rebalanc` in logs
4. Review `max.poll.records` and `max.poll.interval.ms`

### Partition Rebalancing Problems
```bash
# Check consumer group state
kafka-consumer-groups.sh --bootstrap-server $BROKER \
  --group $GROUP --describe

# Look for: PREPARING_REBALANCE, COMPLETING_REBALANCE states
```

**Causes**: Consumer crashes, `session.timeout.ms` exceeded, new consumer joins

### Under-Replicated Partitions
```bash
# Check ISR (In-Sync Replicas)
kafka-topics.sh --bootstrap-server $BROKER \
  --describe --under-replicated-partitions
```

**Resolution**: Check follower broker health, network latency, disk I/O

### Broker Offline
```bash
# Check broker status
kafka-broker-api-versions.sh --bootstrap-server $BROKER

# Check controller logs for leader election
grep -i "controller" /var/log/kafka/server.log
```

## Key Metrics to Monitor

### Broker Health
- `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` → Should be 0
- `kafka.server:type=KafkaServer,name=BrokerState` → Should be 3 (running)
- `kafka.controller:type=KafkaController,name=OfflinePartitionsCount` → Should be 0

### Consumer Health  
- `kafka.consumer:type=consumer-fetch-manager-metrics,client-id=*,name=records-lag-max`
- `kafka.consumer:type=consumer-coordinator-metrics,client-id=*,name=rebalance-latency-avg`

### Producer Health
- `kafka.producer:type=producer-metrics,client-id=*,name=record-error-rate`
- `kafka.producer:type=producer-metrics,client-id=*,name=request-latency-avg`

## Resources

Detailed troubleshooting by component:

- **[references/brokers.md](references/brokers.md)** - Broker internals, persistence, replication, metrics
- **[references/partitions.md](references/partitions.md)** - Partition strategies, rebalancing, ordering
- **[references/consumers.md](references/consumers.md)** - Offset management, consumer groups, lag
- **[references/producers.md](references/producers.md)** - Producer configs, delivery semantics
- **[references/cluster-management.md](references/cluster-management.md)** - KRaft, ZooKeeper, controller modes
- **[references/log-compaction.md](references/log-compaction.md)** - Compaction, retention, tombstones

Diagnostic scripts:
- **[scripts/kafka-health-check.sh](scripts/kafka-health-check.sh)** - Cluster health summary
- **[scripts/consumer-lag-check.sh](scripts/consumer-lag-check.sh)** - Consumer lag analysis
- **[scripts/kafka-consumer-topology.sh](scripts/kafka-consumer-topology.sh)** - Topic-to-consumer-group mapping (JSON output for visualization)
