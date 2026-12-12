#!/bin/bash

SESSION="kafka_ecosystem"


if ! command -v tmux &> /dev/null; then
    echo "tmux not found. Install with: sudo apt install tmux"
    exit 1
fi

tmux kill-session -t $SESSION 2>/dev/null

tmux new-session -d -s $SESSION -n "kafka"

tmux send-keys -t $SESSION:0 "cd ~/kafka_server && bin/kafka-server-start.sh config/kraft/server.properties" C-m

tmux split-window -h -t $SESSION:0
sleep 5  
tmux send-keys -t $SESSION:0.1 "cd ~/kafka_server && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ashpaz.order --partitions 1 --replication-factor 1 && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ashpaz.valid --partitions 1 --replication-factor 1 && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ashpaz.error_log --partitions 1 --replication-factor 1 && \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ashpaz.fraud_alerts --partitions 1 --replication-factor 1" C-m

tmux new-window -t $SESSION -n "consumers"
tmux send-keys -t $SESSION:1 "cd ~/ml/4 && python ./kafka/validator_consumer.py" C-m

tmux split-window -v -t $SESSION:1
tmux send-keys -t $SESSION:1.1 "cd ~/ml/4 && python Ashpaz.py" C-m

tmux new-window -t $SESSION -n "spark"
tmux send-keys -t $SESSION:2 "cd ~/ml/4/spark_kafka/ && spark-submit \
    --master local[*] \
    --jars jars/bson-4.8.2.jar,jars/commons-pool2-2.11.1.jar,jars/kafka-clients-3.5.0.jar,jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
    streaming_processor.py" C-m

tmux new-window -t $SESSION -n "fraud"
tmux send-keys -t $SESSION:3 "cd ~/kafka_server && bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ashpaz.fraud_alerts --from-beginning" C-m

tmux attach-session -t $SESSION

echo "All services running in tmux session: $SESSION"
echo "Navigate with Ctrl+B then: 0-3 (windows), arrow keys (panes), d (detach)"