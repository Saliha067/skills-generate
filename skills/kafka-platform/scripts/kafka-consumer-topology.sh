#!/usr/bin/env bash
# Kafka Consumer Topology Script
# Generates a JSON mapping of topics to their subscribing consumer groups
# Usage: ./kafka-consumer-topology.sh [bootstrap-server]
#
# Output format:
# [
#   { "source": "topic-name", "target": "consumer-group-id" },
#   ...
# ]
#
# Use this output with visualization tools like D3.js to create dependency graphs

set -euo pipefail

KAFKA_BOOTSTRAP_SERVER="${1:-${KAFKA_BOOTSTRAP_SERVER:-localhost:9092}}"

# Check prerequisites
command -v kafka-consumer-groups.sh >/dev/null 2>&1 || {
    echo "Error: kafka-consumer-groups.sh not found in PATH" >&2
    exit 1
}

remove_headers() {
    sed '1,2d'
}

filter_topic_column() {
    awk '{print $1}' | grep -v "^$" | grep -v "^-"
}

remove_duplicates() {
    sort | uniq
}

echo_as_json_object() {
    local consumer_group="$1"
    while read -r topic; do
        [ -z "$topic" ] && continue
        echo "  { \"source\": \"$topic\", \"target\": \"$consumer_group\" },"
    done
}

list_subscribed_topics() {
    echo "["
    while read -r kafka_consumer_group_id; do
        [ -z "$kafka_consumer_group_id" ] && continue
        kafka-consumer-groups.sh \
            --bootstrap-server "$KAFKA_BOOTSTRAP_SERVER" \
            --group "$kafka_consumer_group_id" \
            --describe 2>/dev/null \
            | remove_headers \
            | filter_topic_column \
            | remove_duplicates \
            | echo_as_json_object "$kafka_consumer_group_id"
    done
    echo "]"
}

list_consumer_group_ids() {
    kafka-consumer-groups.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP_SERVER" \
        --list 2>/dev/null
}

# Main
echo "# Kafka Consumer Topology" >&2
echo "# Bootstrap Server: $KAFKA_BOOTSTRAP_SERVER" >&2
echo "# Generated: $(date)" >&2
echo "" >&2

list_consumer_group_ids | list_subscribed_topics
