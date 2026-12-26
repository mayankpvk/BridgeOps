from flask import Blueprint, request

events_bp = Blueprint("events", __name__)

# Temporary in-memory event storage.
# We will replace this with PostgreSQL on Day 2.
events_store = {}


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

    # Step 4: Validate field types and values
    for field in ["event_id", "event_type", "source"]:
        if not isinstance(data[field], str) or not data[field].strip():
            return {
                "error": f"{field} must be a non-empty string"
            }, 400

    if not isinstance(data["payload"], dict):
        return {
            "error": "Payload must be a JSON object"
        }, 400

    # Step 5: Check for duplicate events
    event_id = data["event_id"]

    if event_id in events_store:
        return {
            "error": "Duplicate event detected",
            "event_id": event_id
        }, 409

    # Step 6: Store the event
    event = {
        "event_id": event_id,
        "event_type": data["event_type"],
        "source": data["source"],
        "payload": data["payload"],
        "status": "PENDING"
    }

    events_store[event_id] = event

    # Step 7: Return response
    return {
        "message": "Event accepted successfully",
        "event": event
    }, 202


@events_bp.route("/api/v1/events", methods=["GET"])
def get_events():

    return {
        "count": len(events_store),
        "events": list(events_store.values())
    }, 200