# Pi with Kafka and PySpark

A local distributed demo that estimates pi with a Monte Carlo calculation.

A React frontend sends a sample count over WebSocket. FastAPI publishes the
job to Kafka, a PySpark worker calculates an estimate, and the result is
published back through Kafka to the backend instance that owns the
WebSocket connection.

## Stack

| Component | Purpose |
| --- | --- |
| React + Vite | Browser UI and PWA |
| NGINX | Local load balancers for frontend and WebSocket traffic |
| FastAPI + Uvicorn | WebSocket API and Kafka job/result routing |
| Apache Kafka | Request and result message transport |
| Apache Spark | Parallel Monte Carlo calculation |
| Redis | Maps a job ID to the backend instance handling it |
| Kafka UI | Read-only local view of topics and brokers |

The default Compose stack starts:

- Three Kafka brokers in KRaft mode
- One backend replica
- Three Spark worker replicas
- One Redis instance
- One Vite frontend instance
- NGINX frontend and backend load balancers
- Kafka UI

The Kafka brokers use combined broker/controller roles for local development.
This topology is not intended for production.

## Requirements

- Docker Desktop or Docker Engine
- Docker Compose plugin
- VS Code with Dev Containers (only for the optional Dev Container workflow)


## Quick start

From the repository root:

```sh
docker compose -f .devcontainer/docker-compose.yml up --build
```

Open:

- Frontend: <http://localhost:5173>
- Kafka UI: <http://localhost:8080>
- Backend WebSocket: `ws://localhost:8000/ws`

Enter a sample count between 1,000 and 10,000,000, then select **Run**.
The UI displays pi, the sample count, elapsed worker time, and the last raw
message.

## Stop and clean up

Stop the stack without removing containers:

```sh
docker compose -f .devcontainer/docker-compose.yml stop
```

Stop and remove containers and networks:

```sh
docker compose -f .devcontainer/docker-compose.yml down
```

Rebuilding the images:

```sh
docker compose -f .devcontainer/docker-compose.yml build
```

Kafka and Redis data is not persisted in Docker volumes. Recreating the
containers starts with empty data.

## Architecture

```text
Browser
  |
  | WebSocket
  v
NGINX backend load balancer
  |
  v
FastAPI backend
  |                          Redis
  | publish pi.requests       | job ID -> backend ID
  v                          |
Kafka ----------------------> Spark worker
  | publish pi.results             |
  v                                |
Backend result listener <----------+
  |
  | WebSocket
  v
Browser
```

### Request flow

1. The browser opens `/ws` and sends a `start` message containing `samples`.
2. The backend validates the request and creates a UUID job ID.
3. The backend stores the job's backend instance ID in Redis with a one-hour
   expiration.
4. The backend publishes a JSON request to `pi.requests`.
5. A Spark worker consumes the request and distributes random point generation
   across its local Spark context.
6. The worker publishes the estimate to `pi.results`.
7. Every backend consumes results, but only the instance identified in Redis
   sends the matching job result to its WebSocket client.
8. The backend removes the Redis job mapping after forwarding the result.

### WebSocket protocol

The backend accepts JSON text frames with a maximum size of 1024 bytes.

Start a job:

```json
{"type":"start","samples":200000}
```

The server first returns:

```json
{"type":"started","job_id":"<uuid>","samples":200000}
```

A successful result has this shape:

```json
{
  "type": "result",
  "job_id": "<uuid>",
  "pi": 3.141592,
  "samples": 200000,
  "elapsed_ms": 123,
  "computed_at": 1760000000.0
}
```

The sample count must be an integer from 1,000 to 10,000,000. Only one job is
allowed on a WebSocket at a time. Invalid JSON, unknown message types,
oversized frames, and out-of-range samples receive an error message.

## Configuration

The Compose stack defines these environment variables:

| Variable | Default | Used by |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP` | Compose Kafka addresses | Backend and workers |
| `REQUEST_TOPIC` | `pi.requests` | Backend and workers |
| `RESULT_TOPIC` | `pi.results` | Backend and workers |
| `REDIS_HOST` | `redis` | Backend |
| `REDIS_PORT` | `6379` | Backend |
| `ALLOWED_ORIGINS` | `localhost` frontend origins | Backend |
| `SPARK_WORKERS_COUNT` | `3` | Spark workers |
| `DEBUG` | `1` backend, `0` worker | Backend and workers |
| `LOG_LEVEL` | `INFO` | Backend and workers |

Kafka and Redis have no authentication in this demo and are reachable only
over the internal Compose network. The application ports are bound to
`127.0.0.1`, so they are not exposed to the LAN.

## Run with VS Code Dev Containers

Open the repository root in VS Code and select **Dev Containers: Reopen in
Container**.

The Dev Container opens in the frontend service and mounts the repository at
`/workspaces/pi-kafka-spark`. The Compose stack is started from
`.devcontainer/docker-compose.yml`, and frontend source changes trigger Vite
hot reload.

## Scaling

Backend scaling can be changed with the `deploy.replicas` setting in
`.devcontainer/docker-compose.yml` or at runtime with Docker Compose:

```sh
docker compose -f .devcontainer/docker-compose.yml up --build --scale backend=3
```

Backend WebSockets use NGINX `ip_hash` affinity to keep each connection attached
to one backend. Redis tracks the owning backend for result routing.

Scale the Spark consumer pool with Docker Compose:

```sh
docker compose -f .devcontainer/docker-compose.yml up --build --scale spark-worker=5
```

Scaling is for local experimentation. It is not a replacement for production
Kafka partition planning or Spark cluster configuration.

## Debug Python services

Debug mode is enabled for the backend by default in
`.devcontainer/docker-compose.yml`; the backend waits for a VS Code debugger
to attach on startup. Set `DEBUG: "0"` if normal startup is preferred.

Worker debugging is disabled by default. To debug a service, set its `DEBUG`
value to `1`, scale that service to one replica, and restart the stack:

```sh
docker compose -f .devcontainer/docker-compose.yml up --build --scale backend=1 --scale spark-worker=1
```

The backend debugger listens on `5678`; the Spark worker debugger listens on
`5690`. Both ports are internal to the Compose network.

In VS Code, use:

- **Attach Backend Debugger**
- **Attach Spark Worker Debugger**

Debug mode waits for a debugger to attach. The backend reloads when Python
files change. The worker is restarted by `watchfiles` when Python files change;
this interrupts work already in progress.

Rebuild the relevant image after changing dependencies or Dockerfiles:

```sh
docker compose -f .devcontainer/docker-compose.yml build backend spark-worker
```

## Troubleshooting

Check container status:

```sh
docker compose -f .devcontainer/docker-compose.yml ps
```

Follow service logs:

```sh
docker compose -f .devcontainer/docker-compose.yml logs -f kafka backend spark-worker
```

If a loopback port is already in use, stop the conflicting service or change
the corresponding `127.0.0.1` port mapping in
`.devcontainer/docker-compose.yml`.

To rebuild everything from scratch:

```sh
docker compose -f .devcontainer/docker-compose.yml down
docker compose -f .devcontainer/docker-compose.yml build --no-cache
docker compose -f .devcontainer/docker-compose.yml up
```

If the frontend cannot connect, verify that the stack is running and open
`http://localhost:5173` before testing `ws://localhost:8000/ws`. Browser
WebSocket origin validation allows the localhost frontend origins by default.

## Repository layout

```text
.devcontainer/       Compose stack and VS Code Dev Container configuration
.vscode/             Python debugger launch configurations
backend/             FastAPI WebSocket server
frontend/            React/Vite/PWA application
nginx/               Frontend and backend reverse-proxy configuration
spark-worker/        PySpark/Kafka worker
docs/                Documentation assets
```

## Security scope

This repository is a development demo, not a production deployment. Do not
expose it to an untrusted network. For production use, add authenticated and
encrypted Kafka and Redis connections, TLS for browser traffic, production
frontend hosting, identity and authorization checks, rate limits, persistent
storage, monitoring, and suitable Spark/Kafka topology and resource planning.
