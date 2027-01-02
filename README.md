# BridgeOps

### Enterprise Integration & Reliability Platform

BridgeOps is a backend event-processing platform designed to demonstrate reliable asynchronous processing in distributed systems. It provides REST-based event ingestion, PostgreSQL persistence, background processing, retry mechanisms, worker coordination, and Dead Letter Queue (DLQ) management.

The project focuses on handling event-processing failures, preventing duplicate processing, and recovering from worker interruptions.

## Architecture

```text
                 External Services
                        |
                        v
                +---------------+
                |   Flask API   |
                |  Port: 5000   |
                +---------------+
                        |
                        v
                +---------------+
                |  PostgreSQL   |
                |    Database   |
                +---------------+
                        |
                        v
                +---------------+
                | Background    |
                |    Worker     |
                +---------------+
                   |         |
             Success       Failure
                   |         |
                   v         v
               COMPLETED   Retry
                              |
                       Maximum Attempts
                              |
                              v
                    Dead Letter Queue
                              |
                              v
                       Manual Replay
```

## Key Features

- **REST API:** Accepts and retrieves events through Flask endpoints.
- **Event validation:** Validates incoming JSON payloads and required fields.
- **PostgreSQL persistence:** Stores events and their processing metadata.
- **Duplicate prevention:** Uses unique event IDs to reject duplicate submissions.
- **Asynchronous processing:** Separates event ingestion from background execution.
- **Automatic retries:** Retries failed events using exponential backoff.
- **Worker coordination:** Uses PostgreSQL row locking and `SKIP LOCKED` to coordinate event claiming.
- **Processing leases:** Tracks worker ownership using processing tokens and timestamps.
- **Heartbeat mechanism:** Renews processing leases to prevent active workers from being mistaken for crashed workers.
- **Crash recovery:** Reclaims abandoned events and handles events that exhaust their attempts.
- **Dead Letter Queue:** Stores permanently failed events for inspection.
- **Manual replay:** Allows eligible DLQ events to be queued for processing again.
- **Structured logging:** Records worker activity, failures, retries, and processing outcomes.
- **Automated testing:** Includes API and worker unit tests using pytest.
- **Containerization:** Runs the API, worker, and PostgreSQL using Docker Compose.
- **Continuous Integration:** Runs automated tests through GitHub Actions.

## Technology Stack

| Component | Technology |
|---|---|
| Backend | Python, Flask |
| Database | PostgreSQL |
| Database Driver | Psycopg 3 |
| Background Processing | Python Worker |
| Testing | Pytest |
| Containerization | Docker, Docker Compose |
| CI/CD | GitHub Actions |
| Version Control | Git, GitHub |

## Project Structure

```text
BridgeOps/
│
├── app/
│   ├── __init__.py
│   ├── database.py
│   │
│   └── routes/
│       ├── __init__.py
│       ├── events.py
│       └── dlq.py
│
├── tests/
│   ├── __init__.py
│   ├── test_api.py
│   └── test_worker.py
│
├── .github/
│   └── workflows/
│       └── tests.yml
│
├── worker.py
├── run.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .dockerignore
├── .gitignore
└── README.md
```

## API Endpoints

Base URL: `http://localhost:5000`

### 1. Health Check

`GET /health`

Checks whether the application is running.

### 2. Create Event

`POST /api/v1/events`

Accepts and stores a new event.

**Request body:**

```json
{
  "event_id": "evt_001",
  "event_type": "ORDER_CREATED",
  "source": "order_service",
  "payload": {
    "order_id": 101
  }
}
```

**Successful response:** `202 Accepted`

```json
{
  "message": "Event accepted successfully",
  "event": {
    "id": 1,
    "event_id": "evt_001",
    "event_type": "ORDER_CREATED",
    "source": "order_service",
    "payload": {
      "order_id": 101
    },
    "status": "PENDING",
    "created_at": "2027-01-01T12:00:00+00:00"
  }
}
```

**Possible responses:**

- `400 Bad Request` — Invalid JSON or missing/invalid fields.
- `409 Conflict` — Duplicate event ID.
- `500 Internal Server Error` — Database error.

### 3. Retrieve Events

`GET /api/v1/events`

Retrieves stored events, ordered by creation time.

**Successful response:** `200 OK`

```json
{
  "count": 1,
  "events": [
    {
      "id": 1,
      "event_id": "evt_001",
      "event_type": "ORDER_CREATED",
      "source": "order_service",
      "payload": {
        "order_id": 101
      },
      "status": "COMPLETED",
      "created_at": "2027-01-01T12:00:00+00:00"
    }
  ]
}
```

### 4. Retrieve Dead Letter Events

`GET /api/v1/dlq`

Retrieves events that exhausted their permitted processing attempts.

**Successful response:** `200 OK`

```json
{
  "count": 1,
  "dead_letter_events": [
    {
      "dlq_id": 1,
      "original_event_id": 1,
      "event_id": "evt_001",
      "event_type": "ORDER_CREATED",
      "source": "order_service",
      "payload": {
        "order_id": 101
      },
      "attempt_count": 3,
      "last_error": "Simulated permanent service failure",
      "failed_at": "2027-01-01T12:00:00+00:00"
    }
  ]
}
```

### 5. Replay Dead Letter Event

`POST /api/v1/dlq/{event_id}/replay`

Resets an eligible failed event for processing.

The operation:
- Resets the event status to `PENDING`.
- Resets its attempt counter.
- Clears its previous error and processing ownership information.
- Removes its existing DLQ record.
- Makes it eligible for processing again.

**Successful response:** `202 Accepted`

```json
{
  "message": "Event successfully queued for replay",
  "event_id": "evt_001",
  "status": "PENDING"
}
```

Returns `404 Not Found` if the event does not exist in the DLQ or is not in the `FAILED` state.

## Event Processing Lifecycle

Events follow the following lifecycle:

```text
PENDING
   |
   v
PROCESSING
   |
   +-----------> COMPLETED
   |
   v
   FAILED (temporary failure)
   |
   v
PENDING (retry scheduled)
   |
   v
PROCESSING
   |
   +-----------> COMPLETED
   |
   v
FAILED (maximum attempts exhausted)
   |
   v
DEAD LETTER QUEUE
   |
   v
MANUAL REPLAY
   |
   v
PENDING
```

## Reliability Mechanisms

### Exponential Backoff

Failed events are automatically rescheduled using exponential backoff.

The retry delay is calculated as:

`delay = BASE_DELAY × 2^(attempt_count - 1)`

With a base delay of 2 seconds, the retry intervals are:

| Attempt | Retry Delay |
|---|---:|
| 1 | 2 seconds |
| 2 | 4 seconds |
| 3 | Maximum attempts reached |

### Concurrent Worker Coordination

BridgeOps uses PostgreSQL transactions and `FOR UPDATE SKIP LOCKED` when claiming events.

This prevents multiple workers from claiming the same event simultaneously.

### Processing Leases and Heartbeats

Each claimed event receives a unique processing token and a processing timestamp.

The worker periodically renews its lease through a heartbeat mechanism. If the worker stops renewing its lease, another worker can reclaim the event after the lease expires.

Ownership checks prevent a worker that has lost its lease from updating or completing an event owned by another worker.

### Dead Letter Queue

Events that exhaust their maximum processing attempts are marked `FAILED` and transferred to the DLQ.

They can be inspected and manually replayed through the API.

## Getting Started

### Prerequisites

- Python 3.12+
- PostgreSQL (for running without Docker)
- Docker Desktop and Docker Compose (for containerized deployment)
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/mayankpvk/BridgeOps.git
cd BridgeOps
```

### 2. Configure Environment Variables

Create a `.env` file in the project root:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=bridgeops_db
DB_USER=postgres
DB_PASSWORD=your_password
```

Replace `your_password` with your PostgreSQL password.

### 3. Install Dependencies

Create and activate a virtual environment:

**Windows PowerShell:**

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements.txt
```

### 4. Database Setup

Create a PostgreSQL database named `bridgeops_db`.

Create the required `events` and `dead_letter_events` tables with the schema used by the application.

The database must include the event retry and worker coordination columns used by the worker.

### 5. Start the API

```bash
python run.py
```

The API will be available at:

`http://localhost:5000`

### 6. Start the Background Worker

Open another terminal, activate the virtual environment, and run:

```bash
python worker.py
```

The worker will continuously monitor PostgreSQL for events that are ready to process.

## Running with Docker

BridgeOps can run as three separate Docker Compose services:

- PostgreSQL database
- Flask API
- Background worker

Make sure the `.env` file exists and contains the database password used by the Compose configuration.

Build and start the containers:

```bash
docker compose up -d --build
```

Check running containers:

```bash
docker compose ps
```

View API logs:

```bash
docker compose logs -f api
```

View worker logs:

```bash
docker compose logs -f worker
```

Stop the services:

```bash
docker compose down
```

To also remove the persistent database volume:

```bash
docker compose down -v
```

**Warning:** The `-v` option deletes the PostgreSQL data stored in the Compose volume.

## Running Tests

Run the automated test suite:

```bash
pytest -v
```

The test suite covers API behavior, validation, database errors, duplicate events, DLQ retrieval, retry scheduling, worker ownership, lease renewal, and event completion.

## Continuous Integration

BridgeOps uses GitHub Actions for automated testing.

The workflow is located at:

`.github/workflows/tests.yml`

It runs automatically on:
- Pushes to the `main` branch.
- Pull requests targeting the `main` branch.

The workflow checks out the repository, sets up Python 3.12, installs dependencies, and executes the pytest suite.

## Current Scope

BridgeOps currently demonstrates event ingestion, persistence, simulated background event execution, failure handling, retries, worker recovery, and DLQ replay.

The simulated processing failures are used to test reliability behavior. Integration with real external business services is outside the current implementation.

## Author

**Mayank Pavuskar**

GitHub: [mayankpvk](https://github.com/mayankpvk)

Repository: [BridgeOps](https://github.com/mayankpvk/BridgeOps)