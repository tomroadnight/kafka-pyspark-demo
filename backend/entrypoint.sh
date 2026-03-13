#!/bin/bash
set -e

if [ "$1" = "debug" ]; then
  python -m debugpy --listen 0.0.0.0:5678 --wait-for-client \
    -m uvicorn app:app --host 0.0.0.0 --port 8000
else
  uvicorn app:app --host 0.0.0.0 --port 8000
fi