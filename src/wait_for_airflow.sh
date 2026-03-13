#!/bin/bash

################################################################################
# Script: wait_for_airflow.sh
#
# Description:
#   This script waits for Apache Airflow to be fully operational by checking
#   the health endpoint. It polls the Airflow health status until both the
#   metadatabase and scheduler report a 'healthy' status.
#
# Usage:
#   ./wait_for_airflow.sh
#
# Prerequisites:
#   - Docker must be running
#   - The Airflow webserver container must be running
#
# Exit Codes:
#   0 - Airflow is healthy and ready
#   1 - Error (container not found, curl failed, etc.)
################################################################################

set -e  # Exit on any error
set -u  # Exit on undefined variable

# Script constants
AIRFLOW_CONTAINER_NAME="ecommerce_airflow_db-airflow-webserver-1"
AIRFLOW_HEALTH_URL="http://localhost:8080/health"
MAX_RETRIES=30  # Maximum number of retry attempts
RETRY_INTERVAL=5  # Seconds between retries

# Logging functions
log_info() {
    echo "[INFO] $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_error() {
    echo "[ERROR] $(date '+%Y-%m-%d %H:%M:%S') - $1" >&2
}

# Check if Airflow container is running
check_container_running() {
    if ! docker ps --format '{{.Names}}' | grep -q "^${AIRFLOW_CONTAINER_NAME}$"; then
        log_error "Airflow container is not running: $AIRFLOW_CONTAINER_NAME"
        return 1
    fi
    return 0
}

# Check if Airflow is healthy by querying the health endpoint
check_airflow_health() {
    local response
    local metadatabase_status
    local scheduler_status

    # Query the health endpoint inside the container
    response=$(docker exec "$AIRFLOW_CONTAINER_NAME" curl -s "$AIRFLOW_HEALTH_URL") || {
        log_info "Failed to connect to Airflow health endpoint"
        return 1
    }

    # Check if response is empty
    if [ -z "$response" ]; then
        log_info "Empty response from Airflow health endpoint"
        return 1
    fi

    log_info "Health endpoint response: $response"

    # Parse metadatabase status from JSON response
    metadatabase_status=$(echo "$response" | python3 -c "
import sys
import json
try:
    data = json.load(sys.stdin)
    print(data.get('metadatabase', {}).get('status', ''))
except Exception as e:
    print('')
")

    # Parse scheduler status from JSON response
    scheduler_status=$(echo "$response" | python3 -c "
import sys
import json
try:
    data = json.load(sys.stdin)
    print(data.get('scheduler', {}).get('status', ''))
except Exception as e:
    print('')
")

    log_info "Metadatabase status: ${metadatabase_status:-'unknown'}"
    log_info "Scheduler status: ${scheduler_status:-'unknown'}"

    # Check if both are healthy
    if [ "$metadatabase_status" = "healthy" ] && [ "$scheduler_status" = "healthy" ]; then
        return 0
    fi

    return 1
}

# Main execution
main() {
    local retry_count=0

    log_info "Starting Airflow health check..."
    log_info "Container: $AIRFLOW_CONTAINER_NAME"
    log_info "Health URL: $AIRFLOW_HEALTH_URL"

    # Verify container is running first
    if ! check_container_running; then
        log_error "Please ensure the Airflow container is running"
        exit 1
    fi

    # Wait for Airflow to be healthy
    log_info "Waiting for Airflow to be ready..."

    while [ $retry_count -lt $MAX_RETRIES ]; do
        if check_airflow_health; then
            log_info "Airflow is up and running!"
            log_info "Metadatabase: healthy"
            log_info "Scheduler: healthy"
            exit 0
        fi

        retry_count=$((retry_count + 1))
        log_info "Airflow is not ready yet. Attempt $retry_count of $MAX_RETRIES. Waiting ${RETRY_INTERVAL}s..."
        sleep "$RETRY_INTERVAL"
    done

    log_error "Timeout: Airflow did not become healthy within ${MAX_RETRIES} attempts"
    exit 1
}

# Run main function
main
