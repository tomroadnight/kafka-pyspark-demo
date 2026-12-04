#!/bin/sh
set -e

if [ "${DEBUG:-0}" = "1" ]; then
  exec python -m debugpy --listen 0.0.0.0:5690 --wait-for-client \
    --configure-subProcess true \
    -m watchfiles --filter python "python /app/worker.py" /app
else
  exec python /app/worker.py
fi
