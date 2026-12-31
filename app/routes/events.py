from flask import Blueprint, request
from app.database import get_db_connection
import psycopg
from psycopg.types.json import Jsonb
import logging

logger = logging.getLogger("BridgeOps")

events_bp = Blueprint("events", __name__)


@events_bp.route("/api/v1/events", methods=["POST"])
def create_event():

    # Step 1: Read incoming JSON
    data = request.get_json(silent=True)

    # Step 2: Validate JSON
    if not isinstance(data, dict):
        return {
            "error": "Request body must be a valid JSON object"
        }, 400

    # Step 3: Validate required fields
    required_fields = ["event_id", "event_type", "source", "payload"]

    for field in required_fields:
        if field not in data:
            return {
                "error": f"Missing required field: {field}"
            }, 400

    # Step 4: Validate field types
    for field in ["event_id", "event_type", "source"]:
        if not isinstance(data[field], str) or not data[field].strip():
            return {
                "error": f"{field} must be a non-empty string"
            }, 400

    if not isinstance(data["payload"], dict):
        return {
            "error": "Payload must be a JSON object"
        }, 400

    # Step 5: Insert event into PostgreSQL
    try:
        with get_db_connection() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    INSERT INTO events
                    (event_id, event_type, source, payload)
                    VALUES (%s, %s, %s, %s)
                    RETURNING id, event_id, event_type, source, payload, status, created_at;
                    """,
                    (
                        data["event_id"],
                        data["event_type"],
                        data["source"],
                        Jsonb(data["payload"])
                    )
                )

                event = cursor.fetchone()

        return {
            "message": "Event accepted successfully",
            "event": {
                "id": event[0],
                "event_id": event[1],
                "event_type": event[2],
                "source": event[3],
                "payload": event[4],
                "status": event[5],
                "created_at": event[6].isoformat()
            }
        }, 202

    except psycopg.errors.UniqueViolation:
        logger.warning(
            "Duplicate event rejected: %s",
            data["event_id"]
        )

        return {
            "error": "Duplicate event detected",
            "event_id": data["event_id"]
        }, 409

    except psycopg.Error:
        logger.exception(
            "Database error while creating event: %s",
            data["event_id"]
        )

        return {
            "error": "Failed to save event. Please try again later."
        }, 500


@events_bp.route("/api/v1/events", methods=["GET"])
def get_events():

    try:
        with get_db_connection() as connection:

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT id, event_id, event_type, source,
                           payload, status, created_at
                    FROM events
                    ORDER BY created_at DESC;
                    """
                )

                rows = cursor.fetchall()

        events = []

        for row in rows:
            events.append({
                "id": row[0],
                "event_id": row[1],
                "event_type": row[2],
                "source": row[3],
                "payload": row[4],
                "status": row[5],
                "created_at": row[6].isoformat()
            })

        return {
            "count": len(events),
            "events": events
        }, 200

    except psycopg.Error:
        logger.exception("Database error while retrieving events")

        return {
            "error": "Failed to retrieve events. Please try again later."
        }, 500

    except Exception:
        logger.exception("Unexpected error while retrieving events")

        return {
            "error": "An unexpected error occurred."
        }, 500