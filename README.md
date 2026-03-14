# pi-kafka-spark-devcontainer

Simple Full Stack Application Leveraging Kafka Streaming and Apache PySpark for Data processing

Load-balanced demo: three frontends, three backends, three Spark worker, Kafka, Redis, NGINX LBs, PWA frontend, WebSocket backend.

1. NGINX load balance directs UI requests to each frontend container serving the PWA app to clients
2. NGINX load balance directs backend requests to each backend container serving the PWA app to clients (connection via websockets)
3. New spark requests are queued in kafka. Information about the socket request is stored in Redis.
4. Spark workers pick up new requests from the Kafka queue, and the response is appended into a different Kafka topic, where the backend listens and serves the response back the client through the WebSocket.

![Web UI](docs/img/web-ui.png "Web UI")

## Quick start (with VS Code Dev Containers)

Open the root folder in VS Code and choose **Reopen in Container**. The default configuration
uses the Docker Compose file to start the full stack; after build you can visit:

- Frontend LB: http://localhost:5173
- Kafka UI : http://localhost:8080

## Debugging the Backend

Debugger for backend and spark-worker.
1. **Backend Replicas:** Set to 1 during development (see `.devcontainer/docker-compose.yml`)
2. **Debug Enabler:** Set to DEBUG=1 (see `.devcontainer/docker-compose.yml`)
3. Select **"Attach Backend/Spark Worker Debugger"** from the run configuration dropdown
