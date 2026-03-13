#!/bin/bash

################################################################################
# Script: connect_airflow_to_db.sh
#
# Description:
#   This script establishes a connection between Apache Airflow and a PostgreSQL
#   database. It dynamically retrieves the PostgreSQL port from a running Docker
#   container and configures the Airflow connection using environment variables.
#
# Usage:
#   ./connect_airflow_to_db.sh
#
# Prerequisites:
#   - Docker must be running
#   - A .env file must exist in the project root with the following variables:
#     - POSTGRES_HOST_CONN: PostgreSQL host
#     - POSTGRES_DB: Database name
#     - POSTGRES_USER: Database user
#     - POSTGRES_PASSWORD: Database password
#   - The Airflow webserver container must be running
#
# Example .env file:
#   POSTGRES_HOST_CONN=postgres
#   POSTGRES_DB=ecommerce
#   POSTGRES_USER=admin
#   POSTGRES_PASSWORD=secret
################################################################################

set -e  # Exit on any error
set -u  # Exit on undefined variable

# Script constants
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE=".env"
AIRFLOW_CONTAINER_NAME="ecommerce_airflow_db-airflow-webserver-1"
AIRFLOW_CONN_ID="my_prod_db"

# Logging functions
log_info() {
    echo "[INFO] $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_error() {
    echo "[ERROR] $(date '+%Y-%m-%d %H:%M:%S') - $1" >&2
}

# Check if .env file exists
if [ ! -f "$SCRIPT_DIR/$ENV_FILE" ]; then
    log_error "Environment file not found: $SCRIPT_DIR/$ENV_FILE"
    exit 1
fi

# Load environment variables from .env file
# Lines starting with '#' are comments and are ignored
log_info "Loading environment variables from $ENV_FILE"
while IFS='=' read -r key value; do
    [[ -n "$key" ]] && export "$key=$value"
done < <(grep -v '^#' "$SCRIPT_DIR/$ENV_FILE")

# Validate required environment variables
required_vars=("POSTGRES_HOST_CONN" "POSTGRES_DB" "POSTGRES_USER" "POSTGRES_PASSWORD")
for var in "${required_vars[@]}"; do
    if [ -z "${!var}" ]; then
        log_error "Required environment variable is not set: $var"
        exit 1
    fi
done

# Get the PostgreSQL port number dynamically from the running Docker container
# This searches for a container with 'postgres' in its image name and extracts the port
log_info "Retrieving PostgreSQL port from Docker containers..."
POSTGRES_PORT=$(docker ps --format "table {{.ID}}\t{{.Image}}\t{{.Ports}}" | \
    awk '$2 ~ /postgres/ {split($3, a, "->"); split(a[2], b, "/"); print b[1]}')

if [ -z "$POSTGRES_PORT" ]; then
    log_error "Could not find running PostgreSQL container"
    exit 1
fi

log_info "Found PostgreSQL running on port: $POSTGRES_PORT"

# Check if Airflow container is running
if ! docker ps --format '{{.Names}}' | grep -q "^${AIRFLOW_CONTAINER_NAME}$"; then
    log_error "Airflow container is not running: $AIRFLOW_CONTAINER_NAME"
    exit 1
fi

log_info "Configuring Airflow connection: $AIRFLOW_CONN_ID"

# Remove existing connection if it exists (ignore errors if it doesn't)
log_info "Removing existing connection (if any)..."
docker exec -it "$AIRFLOW_CONTAINER_NAME" airflow connections delete "$AIRFLOW_CONN_ID" 2>/dev/null || true

# Add the new PostgreSQL connection to Airflow
log_info "Creating new connection to PostgreSQL..."
docker exec -it "$AIRFLOW_CONTAINER_NAME" airflow connections add "$AIRFLOW_CONN_ID" \
    --conn-type 'postgres' \
    --conn-host "${POSTGRES_HOST_CONN}" \
    --conn-schema "${POSTGRES_DB}" \
    --conn-login "${POSTGRES_USER}" \
    --conn-password "${POSTGRES_PASSWORD}" \
    --conn-port "${POSTGRES_PORT}"

log_info "Successfully configured Airflow connection to PostgreSQL database"
log_info "Connection details:"
log_info "  - Host: ${POSTGRES_HOST_CONN}"
log_info "  - Database: ${POSTGRES_DB}"
log_info "  - User: ${POSTGRES_USER}"
log_info "  - Port: ${POSTGRES_PORT}"
