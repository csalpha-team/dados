#!/bin/bash
set -e

# Apply custom PostgreSQL configurations from environment variables if provided
if [ -n "$PG_SHARED_BUFFERS" ] || [ -n "$PG_WORK_MEM" ] || [ -n "$PG_MAINTENANCE_WORK_MEM" ]; then

  write_custom_conf() {
    cat > /tmp/custom_postgresql.conf << EOF
# Custom PostgreSQL configuration
shared_buffers = ${PG_SHARED_BUFFERS:-128MB}
work_mem = ${PG_WORK_MEM:-4MB}
maintenance_work_mem = ${PG_MAINTENANCE_WORK_MEM:-64MB}
track_commit_timestamp = on
EOF
  }

  if [ -s "$PGDATA/PG_VERSION" ]; then
    # Banco ja inicializado: aplica agora, sem duplicar o include.
    write_custom_conf
    if ! grep -qF "include = '/tmp/custom_postgresql.conf'" "$PGDATA/postgresql.conf"; then
      echo "include = '/tmp/custom_postgresql.conf'" >> "$PGDATA/postgresql.conf"
    fi
    echo "PostgreSQL custom configuration applied."
  else
    # Ainda nao inicializado: o PGDATA so existe depois do initdb, entao o
    # include e escrito por um hook pos-inicializacao auto-contido.
    echo "PostgreSQL data directory is not yet initialized. Will apply configuration after initialization."
    write_custom_conf
    cat > /docker-entrypoint-initdb.d/zzz_apply_config.sh << 'EOF'
#!/bin/bash
set -e
if ! grep -qF "include = '/tmp/custom_postgresql.conf'" "$PGDATA/postgresql.conf"; then
  echo "include = '/tmp/custom_postgresql.conf'" >> "$PGDATA/postgresql.conf"
fi
echo "PostgreSQL custom configuration applied."
EOF
    chmod +x /docker-entrypoint-initdb.d/zzz_apply_config.sh
  fi
fi

# Call the original entrypoint
exec docker-entrypoint.sh "$@"
