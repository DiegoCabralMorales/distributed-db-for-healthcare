#!/usr/bin/env bash
set -e

# 1. Aguarda master disponível
until pg_isready -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U replicator; do
  echo "Waiting for master ($PRIMARY_HOST) to be available..."
  sleep 2
done

# 2. Limpa dados existentes
rm -rf "$PGDATA"/*

# 3. Base backup via streaming
env PGPASSWORD="$POSTGRES_PASSWORD" pg_basebackup \
  -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" \
  -D "$PGDATA" -U replicator -v -P --wal-method=stream

# 4. Cria standby signal file
touch "$PGDATA/standby.signal"

# 5. Atualiza pg_hba.conf para conexões externas e replicação
cat >> "$PGDATA/pg_hba.conf" <<-EOF
# Replication connection
host replication replicator 0.0.0.0/0 md5
# Client connections
host all replicator 0.0.0.0/0 md5
EOF

# 6. Configura primary_conninfo para recuperação
cat >> "$PGDATA/postgresql.auto.conf" <<-EOF
primary_conninfo = 'host=$PRIMARY_HOST port=$PRIMARY_PORT user=replicator password=$POSTGRES_PASSWORD dbname=$POSTGRES_DB'
EOF

# 7. Ajusta permissões
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"

echo "Replica initialization complete."