from flask import Flask
from app.routes.events import events_bp
from app.routes.dlq import dlq_bp

def create_app():

    app = Flask(__name__)

    # Register event routes
    app.register_blueprint(events_bp)
    app.register_blueprint(dlq_bp)

    @app.route("/health", methods=["GET"])
    def health():
        return {
            "status": "healthy",
            "application": "BridgeOps"
        }, 200

    return app