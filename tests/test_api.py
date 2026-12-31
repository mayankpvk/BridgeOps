from app import create_app
from unittest.mock import patch
import psycopg
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock
import worker

def test_health_endpoint():

    app = create_app()
    client = app.test_client()

    response = client.get("/health")

    assert response.status_code == 200
    assert response.json == {
        "status": "healthy",
        "application": "BridgeOps"
    }

def test_create_event_missing_required_field():

    app = create_app()
    client = app.test_client()

    response = client.post(
        "/api/v1/events",
        json={
            "event_type": "ORDER_CREATED",
            "source": "order-service",
            "payload": {}
        }
    )

    assert response.status_code == 400
    assert response.json["error"] == "Missing required field: event_id"


def test_create_event_invalid_payload_type():

    app = create_app()
    client = app.test_client()

    response = client.post(
        "/api/v1/events",
        json={
            "event_id": "evt_test_001",
            "event_type": "ORDER_CREATED",
            "source": "order-service",
            "payload": "invalid payload"
        }
    )

    assert response.status_code == 400
    assert response.json["error"] == "Payload must be a JSON object"

def test_create_event_database_error():

    app = create_app()
    client = app.test_client()

    with patch("app.routes.events.get_db_connection") as mock_db:

        mock_db.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.execute.side_effect = Exception

        response = client.post(
            "/api/v1/events",
            json={
                "event_id": "evt_test_001",
                "event_type": "ORDER_CREATED",
                "source": "order-service",
                "payload": {}
            }
        )

    assert response.status_code == 500

def test_create_duplicate_event():

    app = create_app()
    client = app.test_client()

    with patch("app.routes.events.get_db_connection") as mock_db:

        mock_db.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.execute.side_effect = psycopg.errors.UniqueViolation("Duplicate event")

        response = client.post(
            "/api/v1/events",
            json={
                "event_id": "evt_test_001",
                "event_type": "ORDER_CREATED",
                "source": "order-service",
                "payload": {}
            }
        )

    assert response.status_code == 409
    assert response.json["error"] == "Duplicate event detected"

def test_get_dlq_events():

    app = create_app()
    client = app.test_client()

    with patch("app.routes.dlq.get_db_connection") as mock_db:

        mock_connection = mock_db.return_value.__enter__.return_value
        mock_cursor = mock_connection.cursor.return_value.__enter__.return_value

        mock_cursor.fetchall.return_value = [
            (
                1,
                101,
                "evt_failed_001",
                "ORDER_CREATED",
                "order-service",
                {"order_id": 101},
                3,
                "Simulated failure",
                datetime.now(timezone.utc)
            )
        ]

        response = client.get("/api/v1/dlq")

    assert response.status_code == 200
    assert response.json["count"] == 1
    assert len(response.json["dead_letter_events"]) == 1
    assert response.json["dead_letter_events"][0]["event_id"] == "evt_failed_001"

def test_get_dlq_database_error():

    app = create_app()
    client = app.test_client()

    with patch("app.routes.dlq.get_db_connection") as mock_db:

        mock_db.side_effect = Exception("Database unavailable")

        response = client.get("/api/v1/dlq")

    assert response.status_code == 500
    assert response.json["error"] == "An unexpected error occurred."

def test_get_events():

    app = create_app()
    client = app.test_client()

    with patch("app.routes.events.get_db_connection") as mock_db:

        mock_connection = mock_db.return_value.__enter__.return_value
        mock_cursor = mock_connection.cursor.return_value.__enter__.return_value

        mock_cursor.fetchall.return_value = [
            (
                1,
                "evt_test_001",
                "ORDER_CREATED",
                "order-service",
                {"order_id": 101},
                "COMPLETED",
                datetime.now(timezone.utc)
            )
        ]

        response = client.get("/api/v1/events")

    assert response.status_code == 200
    assert response.json["count"] == 1
    assert len(response.json["events"]) == 1
    assert response.json["events"][0]["event_id"] == "evt_test_001"

