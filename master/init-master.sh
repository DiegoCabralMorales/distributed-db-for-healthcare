#!/usr/bin/env bash
set -e

# 1. Ajusta postgresql.conf
cat >> "$PGDATA/postgresql.conf" <<-EOF
listen_addresses = '*'
wal_level = replica
max_wal_senders = 5
wal_keep_size = 64MB
archive_mode = off
hot_standby = on
EOF

# 2. Atualiza pg_hba.conf
cat >> "$PGDATA/pg_hba.conf" <<-EOF
host replication replicator 0.0.0.0/0 md5
EOF

# 3. Cria role de replicação apenas se não existir
# Usamos delimitador de heredoc entre aspas para evitar expansão de $$ pelo shell
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" -d "${POSTGRES_DB}" <<-'EOSQL'
DO $$
BEGIN
   IF NOT EXISTS (
     SELECT 1 FROM pg_roles WHERE rolname = 'replicator'
   ) THEN
     CREATE ROLE replicator REPLICATION LOGIN ENCRYPTED PASSWORD '${POSTGRES_PASSWORD}';
   END IF;
END
$$;
EOSQL

echo "Master configuration complete."