
from flask import Flask, request, jsonify
from flask_cors import CORS
import threading
import os

from utils import predict_machine
from routes import start_mqtt_listener, get_latest_result


app = Flask(__name__)

CORS(app)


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

    print(
        f"[APP] Starting MQTT thread | PID={os.getpid()}",
        flush=True
    )

    mqtt_thread = threading.Thread(
        target=start_mqtt_listener,
        daemon=True,
        name="MQTTListener"
    )

    mqtt_thread.start()

    print(
        f"[APP] MQTT thread started | PID={os.getpid()}",
        flush=True
    )


print(
    f"[APP] Flask application loaded | PID={os.getpid()}",
    flush=True
)

start_background_mqtt()


if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=5000,
        debug=True,
        use_reloader=False
    )
