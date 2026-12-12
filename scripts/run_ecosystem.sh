#!/usr/bin/env bash
set -euo pipefail

SESSION="kafka_ecosystem"
PROJECT_DIR="${PROJECT_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka_server}"
JARS="$PROJECT_DIR/jars/bson-4.8.2.jar,$PROJECT_DIR/jars/commons-pool2-2.11.1.jar,$PROJECT_DIR/jars/kafka-clients-3.5.0.jar,$PROJECT_DIR/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,$PROJECT_DIR/jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar"

if ! command -v tmux &> /dev/null; then
    echo "tmux not found. Install with: sudo apt install tmux"
    exit 1
fi

tmux kill-session -t "$SESSION" 2>/dev/null || true

tmux new-session -d -s "$SESSION" -n "kafka"
tmux send-keys -t "$SESSION:0" "cd \"$KAFKA_HOME\" && bin/kafka-server-start.sh config/kraft/server.properties" C-m

tmux split-window -h -t "$SESSION:0"
sleep 5
tmux send-keys -t "$SESSION:0.1" "cd \"$KAFKA_HOME\" && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ashpaz.order --partitions 1 --replication-factor 1 && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ashpaz.valid --partitions 1 --replication-factor 1 && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ashpaz.error_log --partitions 1 --replication-factor 1 && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ashpaz.fraud_alerts --partitions 1 --replication-factor 1" C-m

tmux new-window -t "$SESSION" -n "consumers"
tmux send-keys -t "$SESSION:1" "cd \"$PROJECT_DIR\" && python -m src.ingestion.validator_consumer" C-m

tmux split-window -v -t "$SESSION:1"
tmux send-keys -t "$SESSION:1.1" "cd \"$PROJECT_DIR\" && python -m src.producer.ashpaz_producer" C-m

tmux new-window -t "$SESSION" -n "spark"
tmux send-keys -t "$SESSION:2" "cd \"$PROJECT_DIR\" && spark-submit --master local[*] --jars \"$JARS\" src/streaming/streaming_processor.py" C-m

tmux new-window -t "$SESSION" -n "fraud"
tmux send-keys -t "$SESSION:3" "cd \"$KAFKA_HOME\" && bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ashpaz.fraud_alerts --from-beginning" C-m

tmux attach-session -t "$SESSION"
