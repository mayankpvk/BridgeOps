from unittest.mock import patch, MagicMock
import worker


def test_schedule_retry_when_attempts_remain():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.fetchone.return_value = (1,)

    with patch("worker.get_db_connection", return_value=mock_connection):

        worker.schedule_retry(
            database_id=1,
            attempt_count=1,
            max_attempts=3,
            error=RuntimeError("Temporary failure"),
            processing_token="test-token"
        )

    assert mock_cursor.execute.call_count == 2

    retry_query = mock_cursor.execute.call_args_list[1]

    assert "PENDING" in retry_query.args[0]
    assert retry_query.args[1] == (
        2,
        "Temporary failure",
        1
    )

def test_schedule_retry_moves_exhausted_event_to_dlq():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.fetchone.return_value = (1,)

    with patch("worker.get_db_connection", return_value=mock_connection):

        worker.schedule_retry(
            database_id=1,
            attempt_count=3,
            max_attempts=3,
            error=RuntimeError("Permanent failure"),
            processing_token="test-token"
        )

    assert mock_cursor.execute.call_count == 3

    failed_query = mock_cursor.execute.call_args_list[1]
    dlq_query = mock_cursor.execute.call_args_list[2]

    assert "FAILED" in failed_query.args[0]
    assert failed_query.args[1] == ("Permanent failure", 1)

    assert "INSERT INTO dead_letter_events" in dlq_query.args[0]
    assert dlq_query.args[1] == (1,)

def test_schedule_retry_skips_event_when_worker_loses_ownership():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.fetchone.return_value = None

    with patch("worker.get_db_connection", return_value=mock_connection):

        worker.schedule_retry(
            database_id=1,
            attempt_count=1,
            max_attempts=3,
            error=RuntimeError("Temporary failure"),
            processing_token="expired-token"
        )

    assert mock_cursor.execute.call_count == 1
    assert "SELECT id" in mock_cursor.execute.call_args.args[0]

def test_mark_completed_successfully():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.rowcount = 1

    with patch("worker.get_db_connection", return_value=mock_connection):

        result = worker.mark_completed(
            database_id=1,
            processing_token="test-token"
        )

    assert result is True
    assert mock_cursor.execute.call_count == 1
    assert "COMPLETED" in mock_cursor.execute.call_args.args[0]
    assert mock_cursor.execute.call_args.args[1] == (1, "test-token")

def test_mark_completed_when_worker_loses_ownership():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.rowcount = 0

    with patch("worker.get_db_connection", return_value=mock_connection):

        result = worker.mark_completed(
            database_id=1,
            processing_token="expired-token"
        )

    assert result is False
    assert mock_cursor.execute.call_count == 1

def test_renew_lease_successfully():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.rowcount = 1

    with patch("worker.get_db_connection", return_value=mock_connection):

        result = worker.renew_lease(
            database_id=1,
            processing_token="test-token"
        )

    assert result is True
    assert mock_cursor.execute.call_count == 1
    assert "processing_started_at = CURRENT_TIMESTAMP" in mock_cursor.execute.call_args.args[0]
    assert mock_cursor.execute.call_args.args[1] == (1, "test-token")

def test_renew_lease_when_worker_loses_ownership():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.__enter__.return_value = mock_connection
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.rowcount = 0

    with patch("worker.get_db_connection", return_value=mock_connection):

        result = worker.renew_lease(
            database_id=1,
            processing_token="test-token"
        )

    assert result is False
    assert mock_cursor.execute.call_count == 1