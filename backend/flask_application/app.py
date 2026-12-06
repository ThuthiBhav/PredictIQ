
from flask import Flask, request, jsonify
from flask_cors import CORS
import threading
import os

from utils import predict_machine
from routes import start_mqtt_listener, get_latest_result


app = Flask(__name__)

CORS(app)


# Track which process has started the MQTT listener
mqtt_started_pid = None
mqtt_start_lock = threading.Lock()


@app.route("/")
def home():

    return jsonify({
        "message": "AI Predictive Maintenance API Running Successfully"
    })


@app.route("/predict", methods=["POST"])
def predict():

    try:

        data = request.get_json()

        result = predict_machine(data)

        return jsonify(result)

    except Exception as e:

        import traceback
        traceback.print_exc()

        return jsonify({
            "error": str(e)
        }), 500


@app.route("/mqtt-result", methods=["GET"])
def mqtt_result():

    return get_latest_result()


def start_background_mqtt():

    global mqtt_started_pid

    current_pid = os.getpid()

    with mqtt_start_lock:

        # Do not start another listener in the same process
        if mqtt_started_pid == current_pid:
            return

        print(
            f"[APP] Starting MQTT listener inside worker | PID={current_pid}",
            flush=True
        )

        mqtt_thread = threading.Thread(
            target=start_mqtt_listener,
            daemon=True,
            name="MQTTListener"
        )

        mqtt_thread.start()

        mqtt_started_pid = current_pid

        print(
            f"[APP] MQTT listener thread started | PID={current_pid}",
            flush=True
        )


# This executes inside the process handling the HTTP request
@app.before_request
def initialize_mqtt_listener():

    start_background_mqtt()


print(
    f"[APP] Flask application imported | PID={os.getpid()}",
    flush=True
)


if __name__ == "__main__":

    start_background_mqtt()

    app.run(
        host="0.0.0.0",
        port=5000,
        debug=True,
        use_reloader=False
    )
