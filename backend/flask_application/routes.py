import json
import os
import ssl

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

PORT = int(
    os.getenv("MQTT_PORT", "8883")
)

MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")


# =========================
# EMQX CA CERTIFICATE
# =========================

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
# LATEST DATA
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


# =========================
# MQTT CALLBACK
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
            "Connected to EMQX MQTT broker",
            flush=True
        )

        client.subscribe(SENSOR_TOPIC)

        print(
            f"Subscribed to: {SENSOR_TOPIC}",
            flush=True
        )

        client.subscribe(RESULT_TOPIC)

        print(
            f"Subscribed to: {RESULT_TOPIC}",
            flush=True
        )

    else:

        print(
            f"MQTT connection failed. Reason code: {reason_code}",
            flush=True
        )


def on_message(client, userdata, msg):

    global latest_sensor_data
    global latest_result

    try:

        payload = msg.payload.decode()

        print(
            "\nMQTT message received:",
            flush=True
        )

        print(
            f"Topic: {msg.topic}",
            flush=True
        )

        print(
            f"Payload: {payload}",
            flush=True
        )

        data = json.loads(payload)


        # ==================================================
        # SENSOR DATA RECEIVED
        # ==================================================

        if (
            msg.topic.startswith("factory/machine/")
            and msg.topic.endswith("/sensors")
        ):

            latest_sensor_data = data

            print(
                "Updated sensor data:",
                flush=True
            )

            print(
                latest_sensor_data,
                flush=True
            )


            # ==============================================
            # RUN ML PREDICTION
            # ==============================================

            print(
                "Running machine failure prediction...",
                flush=True
            )

            prediction = predict_machine(data)

            print(
                "ML Prediction:",
                flush=True
            )

            print(
                prediction,
                flush=True
            )


            # ==============================================
            # BUILD RESULT MESSAGE
            # ==============================================

            mqtt_result = {
                "sensor_data": data,

                "machine_failure": prediction.get(
                    "machine_failure",
                    False
                ),

                "failure_probability": prediction.get(
                    "failure_probability",
                    0
                ),

                "failure_type": prediction.get(
                    "failure_type",
                    None
                ),

                "alert": prediction.get(
                    "alert",
                    ""
                )
            }


            # ==============================================
            # STORE LATEST RESULT
            # ==============================================

            latest_result = {
                "machine_failure": mqtt_result[
                    "machine_failure"
                ],

                "failure_probability": mqtt_result[
                    "failure_probability"
                ],

                "failure_type": mqtt_result[
                    "failure_type"
                ],

                "alert": mqtt_result[
                    "alert"
                ]
            }


            # ==============================================
            # PUBLISH PREDICTION
            # ==============================================

            result_message = json.dumps(
                mqtt_result
            )

            publish_result = client.publish(
                RESULT_TOPIC,
                result_message
            )

            print(
                "\nPrediction published to MQTT:",
                flush=True
            )

            print(
                f"Topic: {RESULT_TOPIC}",
                flush=True
            )

            print(
                f"Payload: {result_message}",
                flush=True
            )

            print(
                f"Publish result code: {publish_result.rc}",
                flush=True
            )


        # ==================================================
        # PREDICTION RESULT RECEIVED
        # ==================================================

        elif msg.topic == RESULT_TOPIC:

            latest_result = {
                "machine_failure": data.get(
                    "machine_failure",
                    False
                ),

                "failure_probability": data.get(
                    "failure_probability",
                    0
                ),

                "failure_type": data.get(
                    "failure_type",
                    None
                ),

                "alert": data.get(
                    "alert",
                    ""
                )
            }

            print(
                "Updated prediction:",
                flush=True
            )

            print(
                latest_result,
                flush=True
            )

    except Exception as e:

        print(
            "Error processing MQTT message:",
            flush=True
        )

        print(
            str(e),
            flush=True
        )

        import traceback

        traceback.print_exc()


# =========================
# START MQTT LISTENER
# =========================

def start_mqtt_listener():

    print(
        "Starting MQTT listener...",
        flush=True
    )

    print(
        f"MQTT broker: {BROKER}",
        flush=True
    )

    print(
        f"MQTT port: {PORT}",
        flush=True
    )

    print(
        f"MQTT username: {MQTT_USERNAME}",
        flush=True
    )

    print(
        f"CA certificate path: {CA_CERT}",
        flush=True
    )


    # ==============================================
    # CHECK CERTIFICATE
    # ==============================================

    if not os.path.exists(CA_CERT):

        print(
            "ERROR: EMQX CA certificate not found.",
            flush=True
        )

        print(
            f"Expected certificate path: {CA_CERT}",
            flush=True
        )

        return


    print(
        "EMQX CA certificate found.",
        flush=True
    )


    # ==============================================
    # CREATE MQTT CLIENT
    # ==============================================

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2
    )


    # ==============================================
    # MQTT AUTHENTICATION
    # ==============================================

    client.username_pw_set(
        MQTT_USERNAME,
        MQTT_PASSWORD
    )


    # ==============================================
    # TLS CONFIGURATION
    # ==============================================

    client.tls_set(
        ca_certs=CA_CERT,
        tls_version=ssl.PROTOCOL_TLS
    )


    # ==============================================
    # CALLBACKS
    # ==============================================

    client.on_connect = on_connect
    client.on_message = on_message


    # ==============================================
    # CONNECT TO EMQX
    # ==============================================

    print(
        "Connecting to EMQX MQTT broker...",
        flush=True
    )

    client.connect(
        BROKER,
        PORT,
        60
    )


    print(
        "MQTT client connected successfully.",
        flush=True
    )


    # ==============================================
    # KEEP MQTT CONNECTION ALIVE
    # ==============================================

    print(
        "Starting MQTT event loop...",
        flush=True
    )

    client.loop_forever()


# =========================
# API RESPONSE
# =========================

def get_latest_result():

    return jsonify({

        "sensor_data": latest_sensor_data,

        "prediction": latest_result

    })