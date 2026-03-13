# pi-kafka-spark-devcontainer

Simple Full Stack Application Leveraging Kafka Streaming and Apache PySpark for Data processing

Load-balanced demo: three frontends, three backends, three Spark worker, Kafka, Redis, NGINX LBs, PWA frontend, WebSocket backend.

## Quick start (with VS Code Dev Containers)

Open the root folder in VS Code and choose **Reopen in Container**. The default configuration
uses the Docker Compose file to start the full stack; after build you can visit:

- Frontend LB: http://localhost:5173
- Backend LB : http://localhost:8000

## Debugging the Backend

Debugger for backend and spark-worker.
1. **Backend Replicas:** Set to 1 during development (see `.devcontainer/docker-compose.yml`)
2. **Debug Enabler:** Set to DEBUG=1 (see `.devcontainer/docker-compose.yml`)
1. Select **"Attach Backend/Spark Worker Debugger"** from the run configuration dropdown
