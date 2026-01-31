# skills-generate
Collection of AI agent skills for platform troubleshooting.

## Kafka Consumer Topology

Generate a JSON mapping of topics to their subscribing consumer groups.

### Usage

```bash
export KAFKA_BOOTSTRAP_SERVER=<host:port>
./skills/kafka-platform/scripts/kafka-consumer-topology.sh | tee out.json
```
