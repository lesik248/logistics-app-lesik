# Logistics ETA Forecasting API

An asynchronous FastAPI service for interactive delivery ETA forecasting. It provides session-based planning, a Redis-backed forecast cache and history, an external ETA provider adapter, and a local fallback model.

## Features

- Create planning sessions, request forecasts, retrieve session history, and delete sessions.
- Select the primary forecast provider through configuration.
- Fall back to the local model when the external provider times out or returns a 5xx response.
- Validate request data and external provider responses.
- Cache successful primary-provider forecasts in Redis for five minutes. Fallback forecasts are not cached.
- Keep a configurable number of recent predictions for each session.
- Run the API, Redis, and a synthetic external ETA service with Docker Compose.

## Stack

- Python 3.13+
- FastAPI, Pydantic, and Pydantic Settings
- Redis
- HTTPX
- Docker Compose

## Run with Docker Compose

Docker Compose is the quickest way to start the full local stack:

```bash
docker compose up --build
```

- API: <http://localhost:8000>
- Swagger UI: <http://localhost:8000/docs>
- External model mock: <http://localhost:8001/docs>
- Session health endpoint: <http://localhost:8000/sessions/health>

Follow service logs with:

```bash
docker compose logs -f api external-model
```

Stop the stack with `docker compose down`.

The API container reads settings from `.env.docker`. Service URLs must use Compose service names, such as `redis` and `external-model`, rather than `localhost`.

## API

### Create a session

```http
POST /sessions
```

Returns a `session_id`.

### Request a forecast

```http
POST /sessions/{session_id}/predictions
Content-Type: application/json
```

Example request:

```json
{
  "route_id": "WAW-POZ",
  "distance_km": 310,
  "base_duration_min": 195,
  "departure_at": "2026-12-28T08:00:00+01:00",
  "vehicle_type": "truck"
}
```

The response includes the estimated duration and arrival time, the provider and model version, and the `cache_hit` and `fallback_used` flags.

### Read session history

```http
GET /sessions/{session_id}
```

Returns recent forecast results for the session.

### Delete a session

```http
DELETE /sessions/{session_id}
```

Returns `204 No Content` when the session is deleted. Requests for an unknown or expired session return `404`.

Invalid request data returns `422`. External provider errors that do not trigger fallback return `502`.

## External model mock

The mock service exposes `POST /v1/eta` for synthetic ETA responses and `GET /health` for its health check. Fault injection is available through:

- `POST /admin/fault` — configure response delay and periodic 5xx failures.
- `POST /admin/reset` — clear fault settings and reset the request counter.

## Configuration

Configuration is loaded from environment variables. `.env.example` contains local-run values; `.env.docker` contains service URLs for Docker Compose.

| Variable | Purpose | Default |
| --- | --- | --- |
| `REDIS_URL` | Redis connection URL | `redis://localhost:6379/0` |
| `PRIMARY_PROVIDER` | Primary provider: `external` or `local` | `external` |
| `EXTERNAL_MODEL_URL` | External ETA service base URL | Required for external primary |
| `EXTERNAL_MODEL_TIMEOUT_SEC` | External request timeout | `2.0` seconds |
| `CACHE_TTL_SEC` | Forecast cache lifetime | `300` seconds |
| `SESSION_TTL_SEC` | Session lifetime, refreshed on activity | `1800` seconds in `Config` |
| `SESSION_HISTORY_LIMIT` | Maximum predictions stored per session | `10` |


## Architecture Overview

![Архитектура logistics-app-lesik](architecture.png)
