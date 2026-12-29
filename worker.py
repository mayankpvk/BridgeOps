import time

from app.database import get_db_connection


BASE_DELAY = 2


def claim_event():

    with get_db_connection() as connection:

        with connection.cursor() as cursor:

            cursor.execute("""
                WITH next_event AS (
                    SELECT id
                    FROM events
                    WHERE status = 'PENDING'
                    AND next_retry_at <= CURRENT_TIMESTAMP
                    ORDER BY created_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE events
                SET
                    status = 'PROCESSING',
                    attempt_count = attempt_count + 1
                WHERE id = (SELECT id FROM next_event)
                RETURNING id, event_id, event_type,
                          source, payload, attempt_count, max_attempts;
            """)

            event = cursor.fetchone()

    return event


def schedule_retry(database_id, attempt_count, max_attempts, error):

    with get_db_connection() as connection:

        with connection.cursor() as cursor:

            if attempt_count >= max_attempts:

                # Step 1: Mark the original event as FAILED
                cursor.execute("""
                    UPDATE events
                    SET
                        status = 'FAILED',
                        last_error = %s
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
                        last_error = %s
                    WHERE id = %s;
                """, (delay, str(error), database_id))

                print(f"Retry scheduled in {delay} seconds.")


def mark_completed(database_id):

    with get_db_connection() as connection:

        with connection.cursor() as cursor:

            cursor.execute("""
                UPDATE events
                SET
                    status = 'COMPLETED',
                    last_error = NULL
                WHERE id = %s;
            """, (database_id,))


def process_event(event):

    (
        database_id,
        event_id,
        event_type,
        source,
        payload,
        attempt_count,
        max_attempts
    ) = event

    print(f"\nProcessing event: {event_id}")
    print(f"Attempt: {attempt_count}/{max_attempts}")

    # Simulate processing work
    time.sleep(1)

    # Testing: simulate temporary failures
    if payload.get("simulate_permanent_failure"):
        raise RuntimeError("Simulated permanent service failure")

    if payload.get("simulate_failure") and attempt_count < 3:
        raise RuntimeError("Simulated temporary service failure")

    # Actual processing placeholder
    print(f"Event type: {event_type}")
    print(f"Source: {source}")
    print(f"Payload: {payload}")

    mark_completed(database_id)

    print(f"Event {event_id} completed successfully!")


def run_worker():

    print("BridgeOps Worker Started.")
    print("Waiting for events...")

    while True:

        event = claim_event()

        if event:

            database_id = event[0]
            attempt_count = event[5]
            max_attempts = event[6]

            try:
                process_event(event)

            except Exception as error:

                print(f"Processing failed: {error}")

                schedule_retry(
                    database_id,
                    attempt_count,
                    max_attempts,
                    error
                )

        else:
            time.sleep(1)


if __name__ == "__main__":

    try:
        run_worker()

    except KeyboardInterrupt:
        print("\nWorker stopped.")