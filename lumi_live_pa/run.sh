#!/usr/bin/env bash
set -euo pipefail

echo "[Lumi-PA Add-on] Starting Lumi Live PA receiver service..."
exec python3 /app/app/main.py
