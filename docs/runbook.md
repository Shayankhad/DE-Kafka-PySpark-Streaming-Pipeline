# Operational Runbook

## 1. Start Kafka (KRaft Mode) & Create Topics

```bash
cd "${KAFKA_HOME:-$HOME/kafka_server}"
bin/kafka-server-start.sh config/kraft/server.properties
```

Verify Kafka is listening on port `9092` (`nc -zv localhost 9092`), then create the required topics:

```bash
for topic in ashpaz.order ashpaz.valid ashpaz.error_log ashpaz.fraud_alerts; do
  bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
```

## 2. Run the Streaming Pipeline Manually

From the repository root:

```bash
# Terminal 1: Stateless validation consumer (ashpaz.order -> ashpaz.valid / ashpaz.error_log)
python -m src.ingestion.validator_consumer

# Terminal 2: Accelerated order producer (writes to ashpaz.order)
python -m src.producer.ashpaz_producer

# Terminal 3: Spark Structured Streaming fraud & analytics engine
spark-submit \
  --master local[*] \
  --jars jars/bson-4.8.2.jar,jars/commons-pool2-2.11.1.jar,jars/kafka-clients-3.5.0.jar,jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
  src/streaming/streaming_processor.py

# Terminal 4: Inspect real-time fraud alerts
"${KAFKA_HOME:-$HOME/kafka_server}/bin/kafka-console-consumer.sh" \
  --bootstrap-server localhost:9092 --topic ashpaz.fraud_alerts --from-beginning
```

Or launch all components together in `tmux`:

```bash
./scripts/run_ecosystem.sh
```

## 3. Run the Batch Analytics Pipeline

```bash
./scripts/run_batch.sh
```
