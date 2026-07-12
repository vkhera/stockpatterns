#!/bin/bash
set -e

# Verify that config.json was mounted from the host before starting
if [ ! -f /app/config.json ]; then
    echo "ERROR: /app/config.json is not mounted. Please bind-mount your config.json file."
    echo "Example: docker run -v /host/path/config.json:/app/config.json ..."
    exit 1
fi

echo "=== stockpatterns container starting ==="
echo "config.json: found"
echo "Output dir:  /app/output"
echo "Logs dir:    /app/logs"
echo ""

# Start the cron daemon in the background
echo "Starting cron daemon (daily jobs at 11:00 AM)..."
cron

# Start the ETF performance service (foreground â€” this keeps the container alive)
echo "Starting ETF Performance Service on port 8000..."
exec python -u etf_performance_service.py
