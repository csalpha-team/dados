#!/bin/bash
set -e

# This script creates the zone architecture databases using environment variables
echo "Creating zone architecture databases..."

# Falha cedo e com mensagem clara se alguma zona nao estiver definida, em vez de
# gerar "CREATE DATABASE ;" e deixar o volume inicializado pela metade.
for var in DB_RAW_ZONE DB_SILVER_ZONE DB_GOLD_ZONE DB_MATRICES_ZONE; do
  if [ -z "${!var}" ]; then
    echo "ERRO: variavel de ambiente $var nao definida. Verifique o .env e o docker-compose.yml." >&2
    exit 1
  fi
done

# Wait for PostgreSQL to be ready
# Check to see if server is up and accepting conections to default postgres database
until pg_isready -U "$POSTGRES_USER" -d "postgres"; do
  echo "Waiting for PostgreSQL to be ready..."
  sleep 2
done

# Process the template SQL file to replace environment variables
echo "Processing SQL template with zone names:"
echo "  - Raw:      $DB_RAW_ZONE"
echo "  - Silver:   $DB_SILVER_ZONE"
echo "  - Gold:     $DB_GOLD_ZONE"
echo "  - Matrices: $DB_MATRICES_ZONE"

# Create a temporary file with environment variables substituted
sed -e "s|\${DB_RAW_ZONE}|$DB_RAW_ZONE|g" \
    -e "s|\${DB_SILVER_ZONE}|$DB_SILVER_ZONE|g" \
    -e "s|\${DB_GOLD_ZONE}|$DB_GOLD_ZONE|g" \
    -e "s|\${DB_MATRICES_ZONE}|$DB_MATRICES_ZONE|g" \
    -e "s|\${POSTGRES_USER}|$POSTGRES_USER|g" \
    /docker-entrypoint-initdb.d/init.sql.template > /tmp/init_processed.sql

# Run the processed SQL script through psql
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" -f /tmp/init_processed.sql

echo "Zone architecture databases created successfully!"
