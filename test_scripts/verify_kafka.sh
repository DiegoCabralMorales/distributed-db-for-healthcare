set -euo pipefail

ZOOKEEPER_CONTAINER="zookeeper"
KAFKA_CONTAINER="kafka"
TOPIC="test-topic"
MSG='{"msg":"Olá Kafka!"}'

# 1. Verificar containers
for c in "$ZOOKEEPER_CONTAINER" "$KAFKA_CONTAINER"; do
  if docker ps --filter "name=$c" --filter status=running | grep -q $c; then
    echo "[OK] Container '$c' está UP"
  else
    echo "[ERRO] Container '$c' NÃO está UP" >&2
    exit 1
  fi
done

echo "Containers OK."

# 2. Criar tópico se não existir
if docker exec $KAFKA_CONTAINER \
     kafka-topics --bootstrap-server localhost:9092 --list | grep -q "^$TOPIC$"; then
  echo "[INFO] Tópico '$TOPIC' já existe"
else
  echo "Criando tópico '$TOPIC'..."
  docker exec $KAFKA_CONTAINER \
    kafka-topics --create \
      --topic $TOPIC \
      --bootstrap-server localhost:9092 \
      --partitions 1 \
      --replication-factor 1
  echo "[OK] Tópico '$TOPIC' criado"
fi

echo "Tópicos disponíveis:" 
 docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server localhost:9092

# 4. Produzir mensagem
echo "Produzindo mensagem de teste..."
echo "$MSG" | docker exec -i $KAFKA_CONTAINER \
  kafka-console-producer --broker-list localhost:9092 --topic $TOPIC

# 5. Consumir 1 mensagem 
echo "Consumindo mensagem de teste..."
docker exec $KAFKA_CONTAINER \
  kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic $TOPIC \
    --from-beginning \
    --max-messages 1 | tee /tmp/consumer_output.txt

# Verificação final
if grep -q "$MSG" /tmp/consumer_output.txt; then
  echo "[OK] Mensagem consumida corretamente"
  exit 0
else
  echo "[ERRO] Mensagem NÃO foi consumida" >&2
  exit 1
fi