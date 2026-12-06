
import json
import os
import ssl
import threading

import paho.mqtt.client as mqtt
from flask import jsonify
from dotenv import load_dotenv

from utils import predict_machine


load_dotenv()


# =========================
# EMQX CONFIGURATION
# =========================

BROKER = os.getenv(
    "MQTT_BROKER",
    "dd2f9c99.ala.asia-southeast1.emqxsl.com"
)

PORT = int(os.getenv("MQTT_PORT", "8883"))

MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

CA_CERT = os.path.join(
    os.path.dirname(__file__),
    "mqtt",
    "certs",
    "emqx-ca.crt"
)


# =========================
# MQTT TOPICS
# =========================

SENSOR_TOPIC = "factory/machine/+/sensors"
RESULT_TOPIC = "factory/machine/result"


# =========================
# SHARED DATA
# =========================

latest_sensor_data = {
    "Type": "L",
    "Air temperature [K]": 0,
    "Process temperature [K]": 0,
    "Rotational speed [rpm]": 0,
    "Torque [Nm]": 0,
    "Tool wear [min]": 0
}

latest_result = {
    "machine_failure": False,
    "failure_probability": 0,
    "failure_type": None,
    "alert": "Waiting for sensor data..."
}

data_lock = threading.Lock()


# =========================
# MQTT CALLBACKS
# =========================

def on_connect(
    client,
    userdata,
    flags,
    reason_code,
    properties=None
):

    if reason_code == 0:

        print(
            f"[MQTT] Connected. PID={os.getpid()}",
            flush=True
        )

        client.subscribe(SENSOR_TOPIC)

        print(
            f"[MQTT] Subscribed to {SENSOR_TOPIC}",
            flush=True
        )

    else:

        print(
            f"[MQTT] Connection failed: {reason_code}",
            flush=True
        )


def on_message(client, userdata, msg):

    global latest_sensor_data
    global latest_result

    try:

        payload = msg.payload.decode()
        data = json.loads(payload)

        print(
            f"\n[MQTT] Message received | PID={os.getpid()}",
            flush=True
        )

        print(
            f"[MQTT] Topic: {msg.topic}",
            flush=True
        )

        print(
            f"[MQTT] Payload: {payload}",
            flush=True
        )

        if not (
            msg.topic.startswith("factory/machine/")
            and msg.topic.endswith("/sensors")
        ):
            return

        # Update sensor data
        with data_lock:
            latest_sensor_data = data.copy()

        print(
            f"[MQTT] Sensor data updated | PID={os.getpid()}",
            flush=True
        )

        # Run prediction
        print(
            "[ML] Running prediction...",
            flush=True
        )

        prediction = predict_machine(data)

        print(
            f"[ML] Prediction: {prediction}",
            flush=True
        )

        # Prepare MQTT result
        mqtt_result = {
            "sensor_data": data,
            "machine_failure": prediction.get(
                "machine_failure", False
            ),
            "failure_probability": prediction.get(
                "failure_probability", 0
            ),
            "failure_type": prediction.get(
                "failure_type"
            ),
            "alert": prediction.get(
                "alert", ""
            )
        }

        # Update shared prediction
        result_state = {
            "machine_failure": mqtt_result["machine_failure"],
            "failure_probability": mqtt_result["failure_probability"],
            "failure_type": mqtt_result["failure_type"],
            "alert": mqtt_result["alert"]
        }

        with data_lock:
            latest_result = result_state.copy()

        print(
            f"[STATE] Sensor and prediction updated | PID={os.getpid()}",
            flush=True
        )

        # Publish result for any other MQTT consumers
        result_message = json.dumps(mqtt_result)

        publish_result = client.publish(
            RESULT_TOPIC,
            result_message
        )

        print(
            f"[MQTT] Result published | RC={publish_result.rc}",
            flush=True
        )

    except Exception as e:

        print(
            f"[MQTT ERROR] {e}",
            flush=True
        )

        import traceback
        traceback.print_exc()


# =========================
# START MQTT LISTENER
# =========================

def start_mqtt_listener():

    print(
        f"[MQTT] Listener starting | PID={os.getpid()}",
        flush=True
    )

    print(
        f"[MQTT] Broker: {BROKER}:{PORT}",
        flush=True
    )

    if not MQTT_USERNAME or not MQTT_PASSWORD:

        print(
            "[MQTT ERROR] MQTT credentials are missing.",
            flush=True
        )
        return

    if not os.path.exists(CA_CERT):

        print(
            f"[MQTT ERROR] Certificate not found: {CA_CERT}",
            flush=True
        )
        return

    try:

        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2
        )

        client.username_pw_set(
            MQTT_USERNAME,
            MQTT_PASSWORD
        )

        client.tls_set(
            ca_certs=CA_CERT,
            tls_version=ssl.PROTOCOL_TLS
        )

        client.on_connect = on_connect
        client.on_message = on_message

        print(
            "[MQTT] Connecting to EMQX...",
            flush=True
        )

        client.connect(
            BROKER,
            PORT,
            60
        )

        client.loop_forever()

    except Exception as e:

        print(
            f"[MQTT CONNECTION ERROR] {e}",
            flush=True
        )

        import traceback
        traceback.print_exc()


# =========================
# API RESPONSE
# =========================

def get_latest_result():

    with data_lock:

        sensor_snapshot = latest_sensor_data.copy()
        prediction_snapshot = latest_result.copy()

    print(
        f"[API] Request served | PID={os.getpid()}",
        flush=True
    )

    print(
        f"[API] Sensor data: {sensor_snapshot}",
        flush=True
    )

    print(
        f"[API] Prediction: {prediction_snapshot}",
        flush=True
    )

    return jsonify({
        "sensor_data": sensor_snapshot,
        "prediction": prediction_snapshot
    })
