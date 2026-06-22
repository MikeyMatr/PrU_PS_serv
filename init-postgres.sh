# init-postgres.sh
#!/bin/bash
set -e

# Получаем пароль из переменной окружения
REPLICA_PASSWORD=${POSTGRES_REPLICA_PASSWORD}

# Убедитесь, что PostgreSQL готов принимать подключения
until pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"; do
    echo "Waiting for postgres..."
    sleep 2
done

echo "PostgreSQL is up and running!"

# Создание пользователя для репликации, если его нет
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    DO
    \$body\$
    BEGIN
        IF NOT EXISTS (
            SELECT
                FROM   pg_catalog.pg_user
            WHERE  usename = 'replica_user') THEN
            CREATE ROLE replica_user WITH REPLICATION PASSWORD '${REPLICA_PASSWORD}' LOGIN;
        END IF;
    END
    \$body\$
    LANGUAGE plpgsql;
EOSQL

# Создание логического слота репликации, если его нет
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT pg_create_logical_replication_slot('partners_slot', 'pgoutput')
    WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'partners_slot');
EOSQL

echo "Replication user and slot checked/created."
echo "PostgreSQL setup complete."