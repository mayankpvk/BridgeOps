
from flask import Blueprint
from app.database import get_db_connection
import psycopg
import logging

logger = logging.getLogger("BridgeOps")

dlq_bp = Blueprint("dlq", __name__)


@dlq_bp.route("/api/v1/dlq", methods=["GET"])
def get_dead_letter_events():

    try:
        with get_db_connection() as connection:

            with connection.cursor() as cursor:

                cursor.execute("""
                    SELECT
                        id,
                        original_event_id,
                        event_id,
                        event_type,
                        source,
                        payload,
                        attempt_count,
                        last_error,
                        failed_at
                    FROM dead_letter_events
                    ORDER BY failed_at DESC;
                """)

                rows = cursor.fetchall()

        events = []

        for row in rows:
            events.append({
                "dlq_id": row[0],
                "original_event_id": row[1],
                "event_id": row[2],
                "event_type": row[3],
                "source": row[4],
                "payload": row[5],
                "attempt_count": row[6],
                "last_error": row[7],
                "failed_at": row[8].isoformat()
            })

        return {
            "count": len(events),
            "dead_letter_events": events
        }, 200

    except psycopg.Error:
        logger.exception("Database error while retrieving DLQ events")

        return {
            "error": "Failed to retrieve dead letter events."
        }, 500

    except Exception:
        logger.exception("Unexpected error while retrieving DLQ events")

        return {
            "error": "An unexpected error occurred."
        }, 500


@dlq_bp.route(
    "/api/v1/dlq/<string:event_id>/replay",
    methods=["POST"]
)
def replay_dead_letter_event(event_id):

    try:
        with get_db_connection() as connection:

            with connection.cursor() as cursor:

                # Find and lock the failed event and its DLQ record
                cursor.execute("""
                    SELECT d.original_event_id
                    FROM dead_letter_events d
                    JOIN events e
                        ON e.id = d.original_event_id
                    WHERE d.event_id = %s
                    AND e.status = 'FAILED'
                    FOR UPDATE OF d, e;
                """, (event_id,))

                result = cursor.fetchone()

                if not result:
                    return {
                        "error": "Event not found in DLQ or is not FAILED"
                    }, 404

                database_id = result[0]

                # Reset the original event for processing
                cursor.execute("""
                    UPDATE events
                    SET
                        status = 'PENDING',
                        attempt_count = 0,
                        next_retry_at = CURRENT_TIMESTAMP,
                        last_error = NULL,
                        processing_started_at = NULL,
                        processing_token = NULL
                    WHERE id = %s;
                """, (database_id,))

                # Remove its current DLQ entry
                cursor.execute("""
                    DELETE FROM dead_letter_events
                    WHERE original_event_id = %s;
                """, (database_id,))

        logger.info("Event %s successfully queued for replay.", event_id)

        return {
            "message": "Event successfully queued for replay",
            "event_id": event_id,
            "status": "PENDING"
        }, 202

    except psycopg.Error:
        logger.exception("Database error while replaying event: %s", event_id)

        return {
            "error": "Failed to replay event. Please try again later."
        }, 500

    except Exception:
        logger.exception("Unexpected error while replaying event: %s", event_id)

        return {
            "error": "An unexpected error occurred."
        }, 500
