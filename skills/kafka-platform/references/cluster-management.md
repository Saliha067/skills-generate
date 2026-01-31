# Cluster Management Reference

## Table of Contents
- [KRaft Overview](#kraft-overview)
- [Controller Deployment Strategies](#controller-deployment-strategies)
- [ZooKeeper (Legacy)](#zookeeper-legacy)
- [Key Metrics](#key-metrics)
- [Troubleshooting](#troubleshooting)

## KRaft Overview

KRaft (Kafka Raft) is Kafka's new architecture for managing metadata without ZooKeeper.

### Architecture
```
┌─────────────────────────────────────────────┐
│              KRaft Cluster (2n+1)           │
│  ┌────────────┐ ┌────────────┐ ┌──────────┐ │
│  │ Controller │→│ Controller │→│Controller│ │
│  │  (Leader)  │ │ (Follower) │ │(Follower)│ │
│  └────────────┘ └────────────┘ └──────────┘ │
└─────────────────────────────────────────────┘
              ↓ Raft Consensus
         Metadata Replication
```

### Key Benefits
- **Simplified architecture**: No ZooKeeper dependency
- **Better scalability**: Supports millions of partitions
- **Faster recovery**: Quicker controller failover
- **Single security model**: Unified authentication

### KRaft Configuration
```properties
# server.properties for KRaft
process.roles=broker,controller  # Combined mode
# or
process.roles=controller  # Dedicated controller
process.roles=broker  # Dedicated broker

# Controller quorum
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093

# Cluster ID (generate with kafka-storage.sh)
cluster.id=MkU3OEVBNTcwNTJENDM2Qk
```

### Election Process
```
Controller election triggers when:
- Current leader fails heartbeat (controller.quorum.election.timeout.ms)
- Leader explicitly resigns
- Cluster starts

Election: Raft consensus among controller quorum
```

## Controller Deployment Strategies

### Shared Mode (Combined)
```
┌──────────────────────────────────┐
│           Broker Node            │
│  ┌──────────┐  ┌──────────────┐  │
│  │  Broker  │  │  Controller  │  │
│  │ (data)   │  │  (metadata)  │  │
│  └──────────┘  └──────────────┘  │
└──────────────────────────────────┘
```

**Characteristics**:
- Each node runs both broker and controller
- Shared resources (CPU, memory, disk)
- Simpler to manage

**Use cases**:
- Small to medium clusters
- Development environments
- Resource-constrained deployments
- Cost savings prioritized

**Benefits**:
- Simplified management (single node type)
- Simpler architecture
- Efficient resource utilization
- Reduced infrastructure cost

⚠️ **Caution**: Not all vendors support Shared Mode. Confluent Cloud does not recommend Shared Mode.

### Dedicated Mode (Separated)
```
┌─────────────────┐    ┌─────────────────┐
│ Controller Node │    │   Broker Node   │
│  ┌───────────┐  │    │  ┌───────────┐  │
│  │Controller │  │    │  │  Broker   │  │
│  │ (metadata)│  │    │  │  (data)   │  │
│  └───────────┘  │    │  └───────────┘  │
└─────────────────┘    └─────────────────┘
```

**Characteristics**:
- Separate nodes for controllers and brokers
- Dedicated resources for each role
- Better isolation

**Use cases**:
- Large-scale clusters (thousands of partitions)
- High metadata activity (frequent topic creation, ACL updates)
- Strict separation requirements
- Production environments requiring isolation

**Benefits**:
- **Enhanced performance**: Controllers handle metadata requests more efficiently
- **Improved metadata responsiveness**: Faster response for metadata-intensive operations
- **Fault tolerance**: Controller issues don't affect data brokers
- **Isolation of concerns**: Metadata operations separated from data operations
- **Better resource allocation**: Dedicated CPU, memory for metadata tasks

## ZooKeeper (Legacy)

⚠️ **Deprecation Notice**: ZooKeeper is deprecated and will be removed. Migrate to KRaft.

### ZooKeeper Responsibilities
```
┌─────────────────────────────────────────┐
│               ZooKeeper                 │
├─────────────────────────────────────────┤
│ • Cluster management (broker registry)  │
│ • Configuration management              │
│ • Controller election                   │
│ • Health monitoring (broker heartbeats) │
│ • Distributed consensus (partition→broker) │
└─────────────────────────────────────────┘
```

### ZooKeeper Functions

| Function | Description |
|----------|-------------|
| Cluster Management | Tracks active brokers, updates on changes |
| Configuration | Stores topic, partition, broker configs |
| Controller Election | One broker elected as controller |
| Health Monitoring | Heartbeat-based failure detection |
| Distributed Consensus | Partition assignment to brokers |

### Migration to KRaft
```bash
# 1. Generate cluster ID
kafka-storage.sh random-uuid

# 2. Format storage
kafka-storage.sh format -t <cluster-id> -c /path/to/server.properties

# 3. Start in KRaft mode
kafka-server-start.sh /path/to/kraft/server.properties
```

## Key Metrics

### KRaft Metrics

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| Controller Elections | Number of elections | Frequent = instability |
| Active Controller Count | Should be exactly 1 | ≠ 1 |
| Last Applied Record Offset | Metadata sync position | Falling behind |
| Controller Quorum Size | Number of voters | < expected |

### ZooKeeper Metrics (Legacy)

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| Zookeeper Latency | Time to communicate | > 10ms average |
| Outstanding Requests | Pending ZK requests | > 10 |
| Session Expiration | ZK session timeouts | Any increase |

## Troubleshooting

### Controller Election Failure
```bash
# Check controller status
kafka-metadata.sh --snapshot /var/kafka-logs/__cluster_metadata-0/00000000000000000000.log \
  --command controller

# Check quorum
kafka-metadata.sh --snapshot /var/kafka-logs/__cluster_metadata-0/00000000000000000000.log \
  --command quorum
```

**Causes**:
- Network partition between controllers
- Insufficient controller quorum (need majority)
- Disk issues on controller nodes

### Split Brain (Multiple Controllers)
```
# Symptom: Active Controller Count > 1
```

**Resolution**:
1. Check network connectivity
2. Verify quorum configuration
3. May need to restart affected controllers

### Metadata Out of Sync
```bash
# Check metadata lag
kafka-metadata.sh --snapshot /path/to/snapshot --command metadata-lag
```

**Causes**:
- Slow follower controllers
- Network latency
- Disk I/O issues

### ZooKeeper Connection Issues (Legacy)
```bash
# Check ZK connection
echo "ruok" | nc localhost 2181

# Check ZK nodes
zkCli.sh -server localhost:2181 ls /brokers/ids
```

**Common fixes**:
```properties
# Increase session timeout
zookeeper.session.timeout.ms=18000

# Increase connection timeout
zookeeper.connection.timeout.ms=15000
```

### Commands Reference
```bash
# KRaft: Check cluster metadata
kafka-metadata.sh --snapshot /var/kafka-logs/__cluster_metadata-0/00000000000000000000.log

# KRaft: Describe quorum
kafka-metadata.sh --command quorum

# List brokers
kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Check cluster ID
kafka-cluster.sh cluster-id --bootstrap-server localhost:9092
```
