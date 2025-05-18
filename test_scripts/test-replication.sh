#!/usr/bin/env bash
set -e

MASTER_HOST=localhost
MASTER_PORT=5432
REPLICA_PORT1=5433  # ajustar se mapeado
REPLICA_PORT2=5434
DB_NAME=hospital
USER=replicator
PASS=rep_pass

# 1. Cria tabela e insere no master
PGPASSWORD="$PASS" psql -h "$MASTER_HOST" -p "$MASTER_PORT" -U "$USER" -d "$DB_NAME" <<-EOSQL
DROP TABLE IF EXISTS replication_test;
CREATE TABLE replication_test(id SERIAL PRIMARY KEY, message TEXT);
INSERT INTO replication_test(message) VALUES('Olá réplicas!');
EOSQL

echo "Teste criado no master."

# 2. Aguarde aplicação de WAL
sleep 5

# 3. Verifica em cada réplica
echo "Verificando réplicas:"
for PORT in "$REPLICA_PORT1" "$REPLICA_PORT2"; do
  PGPASSWORD="$PASS" psql -h "$MASTER_HOST" -p "$PORT" -U "$USER" -d "$DB_NAME" -c \
    "SELECT 'Replica $PORT:' AS replica, * FROM replication_test;"
done