#!/bin/bash
set -e

if [ "$1" = "debug" ] || [ "${DEBUG:-0}" = "1" ]; then
  exec python -m debugpy --listen 0.0.0.0:5678 --wait-for-client \
    --configure-subProcess true \
    -m uvicorn app:app --host 0.0.0.0 --port 8000 --reload --reload-dir /app --ws-max-size 1024
else
  exec uvicorn app:app --host 0.0.0.0 --port 8000 --ws-max-size 1024
fi