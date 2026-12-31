import time
import uuid
import threading
import logging

from app.database import get_db_connection

BASE_DELAY = 2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("BridgeOps")

def move_exhausted_events_to_dlq():

    with get_db_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                WITH exhausted_events AS (
                    SELECT id
                    FROM events
                    WHERE status = 'PROCESSING'
                    AND processing_started_at <
                        CURRENT_TIMESTAMP - INTERVAL '60 seconds'
                    AND attempt_count >= max_attempts
                    FOR UPDATE SKIP LOCKED
                ),
                failed_events AS (
                    UPDATE events AS e
                    SET
                        status = 'FAILED',
                        last_error = COALESCE(
                            last_error,
                            'Worker crashed after maximum attempts'
                        ),
                        processing_started_at = NULL,
                        processing_token = NULL
                    FROM exhausted_events AS x
                    WHERE e.id = x.id
                    RETURNING
                        e.id,
                        e.event_id,
                        e.event_type,
                        e.source,
                        e.payload,
                        e.attempt_count,
                        e.last_error
                )
                INSERT INTO dead_letter_events (
                    original_event_id,
                    event_id,
                    event_type,
                    source,
                    payload,
                    attempt_count,
                    last_error
                )
                SELECT
                    id,
                    event_id,
                    event_type,
                    source,
                    payload,
                    attempt_count,
                    last_error
                FROM failed_events
                ON CONFLICT (original_event_id) DO NOTHING;
            """)

            if cursor.rowcount > 0:
                logger.error(
                    "Moved %s exhausted event(s) to DLQ.",
                    cursor.rowcount
                )

def claim_event():

    processing_token = str(uuid.uuid4())

    with get_db_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                WITH next_event AS (
                    SELECT id
                    FROM events
                    WHERE
                        (
                            status = 'PENDING'
                            AND next_retry_at <= CURRENT_TIMESTAMP
                        )
                        OR
                        (
                            status = 'PROCESSING'
                            AND processing_started_at <
                                CURRENT_TIMESTAMP - INTERVAL '60 seconds'
                            AND attempt_count < max_attempts
                        )
                    ORDER BY created_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE events
                SET
                    status = 'PROCESSING',
                    attempt_count = attempt_count + 1,
                    processing_started_at = CURRENT_TIMESTAMP,
                    processing_token = %s
                WHERE id = (SELECT id FROM next_event)
                RETURNING id, event_id, event_type,
                          source, payload, attempt_count,
                          max_attempts, processing_token;
            """, (processing_token,))

            event = cursor.fetchone()

    return event

def renew_lease(database_id, processing_token):

    with get_db_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                UPDATE events
                SET processing_started_at = CURRENT_TIMESTAMP
                WHERE id = %s
                AND status = 'PROCESSING'
                AND processing_token = %s;
            """, (database_id, processing_token))

            return cursor.rowcount == 1

def heartbeat(database_id, processing_token, stop_event, lease_lost_event):

    while not stop_event.wait(20):

        renewed = renew_lease(database_id, processing_token)

        if not renewed:
            logger.warning(
                "Lease renewal failed. Worker no longer owns event ID: %s",
                database_id
            )
            lease_lost_event.set()
            return

        logger.info("Lease renewed for event ID: %s", database_id)

def schedule_retry(database_id, attempt_count, max_attempts, error, processing_token):

    with get_db_connection() as connection:

        with connection.cursor() as cursor:

            # Verify that this worker still owns the event
            cursor.execute("""
                SELECT id
                FROM events
                WHERE id = %s
                AND status = 'PROCESSING'
                AND processing_token = %s
                FOR UPDATE;
            """, (database_id, processing_token))

            if cursor.fetchone() is None:
                logger.warning("Worker no longer owns event ID: %s. Skipping update.", database_id)
                return

            if attempt_count >= max_attempts:

                # Step 1: Mark the original event as FAILED
                cursor.execute("""
                    UPDATE events
                    SET
                        status = 'FAILED',
                        last_error = %s,
                        processing_token = NULL,
                        processing_started_at = NULL
                    WHERE id = %s;
                """, (str(error), database_id))

                # Step 2: Copy the failed event into the DLQ
                cursor.execute("""
                    INSERT INTO dead_letter_events (
                        original_event_id,
                        event_id,
                        event_type,
                        source,
                        payload,
                        attempt_count,
                        last_error
                    )
                    SELECT
                        id,
                        event_id,
                        event_type,
                        source,
                        payload,
                        attempt_count,
                        last_error
                    FROM events
                    WHERE id = %s
                    ON CONFLICT (original_event_id) DO NOTHING;
                """, (database_id,))

                logger.error(
                    "Event %s exhausted maximum attempts and was moved to DLQ.",
                    database_id
                )

            else:

                delay = BASE_DELAY * (2 ** (attempt_count - 1))

                cursor.execute("""
                    UPDATE events
                    SET
                        status = 'PENDING',
                        next_retry_at = CURRENT_TIMESTAMP
                            + (%s * INTERVAL '1 second'),
                        last_error = %s,
                        processing_token = NULL,
                        processing_started_at = NULL
                    WHERE id = %s;
                """, (delay, str(error), database_id))

                logger.warning(
                    "Retry scheduled for event ID: %s in %s seconds.",
                    database_id,
                    delay
                )

def mark_completed(database_id, processing_token):

    with get_db_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                UPDATE events
                SET
                    status = 'COMPLETED',
                    last_error = NULL,
                    processing_started_at = NULL,
                    processing_token = NULL
                WHERE id = %s
                AND status = 'PROCESSING'
                AND processing_token = %s;
            """, (database_id, processing_token))

            return cursor.rowcount == 1


def process_event(event, lease_lost_event):

    (
        database_id,
        event_id,
        event_type,
        source,
        payload,
        attempt_count,
        max_attempts,
        processing_token
    ) = event

    logger.info("Processing event: %s", event_id)
    logger.info(
        "Attempt %s/%s for event: %s",
        attempt_count,
        max_attempts,
        event_id
    )

    if payload.get("simulate_long_processing"):
        logger.info("Simulating long-running event processing: %s", event_id)
        time.sleep(65)
    else:
        time.sleep(1)

    if lease_lost_event.is_set():
        logger.warning(
            "Processing stopped because worker lost ownership of event: %s",
            event_id
        )
        return

    # Testing: simulate permanent failure
    if payload.get("simulate_permanent_failure"):
        raise RuntimeError("Simulated permanent service failure")

    # Testing: simulate temporary failure
    if payload.get("simulate_failure") and attempt_count < 3:
        raise RuntimeError("Simulated temporary service failure")

    logger.info("Event type: %s", event_type)
    logger.info("Source: %s", source)
    logger.info("Payload: %s", payload)

    if lease_lost_event.is_set():
        logger.warning(
            "Worker lost ownership of event %s. Skipping completion.",
            event_id
        )
        return

    completed = mark_completed(database_id, processing_token)

    if completed:
        logger.info("Event %s completed successfully.", event_id)
    else:
        logger.warning(
            "Could not complete event %s: worker no longer owns it.",
            event_id
        )


def run_worker():

    logger.info("BridgeOps Worker Started.")
    logger.info("Waiting for events...")

    while True:

        move_exhausted_events_to_dlq()
        event = claim_event()

        if event:

            (
                database_id,
                event_id,
                event_type,
                source,
                payload,
                attempt_count,
                max_attempts,
                processing_token
            ) = event

            stop_event = threading.Event()
            lease_lost_event = threading.Event()

            heartbeat_thread = threading.Thread(
                target=heartbeat,
                args=(
                    database_id,
                    processing_token,
                    stop_event,
                    lease_lost_event
                ),
                daemon=True
            )

            heartbeat_thread.start()

            try:
                process_event(event, lease_lost_event)

            except Exception as error:

                logger.exception(
                    "Processing failed for event ID: %s",
                    database_id
                )

                if lease_lost_event.is_set():
                    logger.warning(
                        "Worker lost ownership of event ID: %s. Skipping retry.",
                        database_id
                    )
                else:
                    schedule_retry(
                        database_id,
                        attempt_count,
                        max_attempts,
                        error,
                        processing_token
                    )

            finally:
                stop_event.set()
                heartbeat_thread.join()

        else:
            time.sleep(1)


if __name__ == "__main__":

    try:
        run_worker()

    except KeyboardInterrupt:
        logger.info("BridgeOps Worker stopped.")