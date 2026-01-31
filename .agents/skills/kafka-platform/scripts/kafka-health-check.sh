#!/bin/bash
# Kafka Cluster Health Check Script
# Usage: ./kafka-health-check.sh <bootstrap-server>

BOOTSTRAP_SERVER="${1:-localhost:9092}"

echo "=============================================="
echo "Kafka Cluster Health Check"
echo "Bootstrap Server: $BOOTSTRAP_SERVER"
echo "Timestamp: $(date)"
echo "=============================================="

# Check broker connectivity
echo -e "\n[1/6] Checking Broker Connectivity..."
if kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP_SERVER" > /dev/null 2>&1; then
    echo "✅ Broker is reachable"
    kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP_SERVER" 2>/dev/null | head -5
else
    echo "❌ Cannot connect to broker at $BOOTSTRAP_SERVER"
    exit 1
fi

# List all brokers
echo -e "\n[2/6] Listing Cluster Brokers..."
kafka-metadata.sh --snapshot /var/kafka-logs/__cluster_metadata-0/*.log --command brokers 2>/dev/null || \
    echo "Note: Run from broker node to see full broker list"

# Check under-replicated partitions
echo -e "\n[3/6] Checking Under-Replicated Partitions..."
URP=$(kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --describe --under-replicated-partitions 2>/dev/null)
if [ -z "$URP" ]; then
    echo "✅ No under-replicated partitions"
else
    echo "⚠️  Under-replicated partitions found:"
    echo "$URP"
fi

# Check offline partitions
echo -e "\n[4/6] Checking Offline Partitions..."
OFFLINE=$(kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --describe --unavailable-partitions 2>/dev/null)
if [ -z "$OFFLINE" ]; then
    echo "✅ No offline partitions"
else
    echo "❌ Offline partitions found:"
    echo "$OFFLINE"
fi

# List topics summary
echo -e "\n[5/6] Topics Summary..."
TOPIC_COUNT=$(kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --list 2>/dev/null | wc -l)
echo "Total topics: $TOPIC_COUNT"
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --list 2>/dev/null | head -10
[ "$TOPIC_COUNT" -gt 10 ] && echo "... and $((TOPIC_COUNT - 10)) more"

# Consumer groups summary
echo -e "\n[6/6] Consumer Groups Summary..."
GROUP_COUNT=$(kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" --list 2>/dev/null | wc -l)
echo "Total consumer groups: $GROUP_COUNT"
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" --list 2>/dev/null | head -10
[ "$GROUP_COUNT" -gt 10 ] && echo "... and $((GROUP_COUNT - 10)) more"

echo -e "\n=============================================="
echo "Health check complete"
echo "=============================================="
