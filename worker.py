import time
import uuid
from app.database import get_db_connection
import threading

BASE_DELAY = 2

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
                print(f"Moved {cursor.rowcount} exhausted event(s) to DLQ.")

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
            print("Lease renewal failed. Worker no longer owns this event.")
            lease_lost_event.set()
            return

        print(f"Lease renewed for event ID: {database_id}")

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
                print("Worker no longer owns this event. Skipping update.")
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

                print("Maximum attempts reached.")
                print("Event moved to Dead Letter Queue.")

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

                print(f"Retry scheduled in {delay} seconds.")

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

    print(f"\nProcessing event: {event_id}")
    print(f"Attempt: {attempt_count}/{max_attempts}")

    if payload.get("simulate_long_processing"):
        print("Simulating long-running event processing...")
        time.sleep(65)
    else:
        time.sleep(1)

    if lease_lost_event.is_set():
        print("Processing stopped: worker lost ownership.")
        return

    # Testing: simulate permanent failure
    if payload.get("simulate_permanent_failure"):
        raise RuntimeError("Simulated permanent service failure")

    # Testing: simulate temporary failure
    if payload.get("simulate_failure") and attempt_count < 3:
        raise RuntimeError("Simulated temporary service failure")

    print(f"Event type: {event_type}")
    print(f"Source: {source}")
    print(f"Payload: {payload}")

    if lease_lost_event.is_set():
        print("Worker lost ownership. Skipping completion.")
        return

    completed = mark_completed(database_id, processing_token)

    if completed:
        print(f"Event {event_id} completed successfully!")
    else:
        print(f"Could not complete {event_id}: worker no longer owns it.")


def run_worker():

    print("BridgeOps Worker Started.")
    print("Waiting for events...")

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

                print(f"Processing failed: {error}")

                if lease_lost_event.is_set():
                    print("Worker lost ownership. Skipping retry.")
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
        print("\nWorker stopped.")